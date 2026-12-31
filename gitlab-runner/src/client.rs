use reqwest::multipart::{Form, Part};
use reqwest::{Body, StatusCode};
use serde::de::Deserializer;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::ops::Not;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use url::Url;
use zip::result::ZipError;

use crate::JobResult;

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    let opt = Option::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

const GITLAB_TRACE_UPDATE_INTERVAL: &str = "X-GitLab-Trace-Update-Interval";

#[derive(Debug, Default, Clone, Serialize)]
struct FeaturesInfo {
    #[serde(skip_serializing_if = "Not::not")]
    variables: bool,
    #[serde(skip_serializing_if = "Not::not")]
    image: bool,
    #[serde(skip_serializing_if = "Not::not")]
    services: bool,
    #[serde(skip_serializing_if = "Not::not")]
    artifacts: bool,
    #[serde(skip_serializing_if = "Not::not")]
    cache: bool,
    #[serde(skip_serializing_if = "Not::not")]
    shared: bool,
    #[serde(skip_serializing_if = "Not::not")]
    upload_multiple_artifacts: bool,
    #[serde(skip_serializing_if = "Not::not")]
    upload_raw_artifacts: bool,
    #[serde(skip_serializing_if = "Not::not")]
    session: bool,
    #[serde(skip_serializing_if = "Not::not")]
    terminal: bool,
    #[serde(skip_serializing_if = "Not::not")]
    refspecs: bool,
    #[serde(skip_serializing_if = "Not::not")]
    masking: bool,
    #[serde(skip_serializing_if = "Not::not")]
    proxy: bool,
    #[serde(skip_serializing_if = "Not::not")]
    raw_variables: bool,
    #[serde(skip_serializing_if = "Not::not")]
    artifacts_exclude: bool,
    #[serde(skip_serializing_if = "Not::not")]
    multi_build_steps: bool,
    #[serde(skip_serializing_if = "Not::not")]
    trace_reset: bool,
    #[serde(skip_serializing_if = "Not::not")]
    trace_checksum: bool,
    #[serde(skip_serializing_if = "Not::not")]
    trace_size: bool,
    #[serde(skip_serializing_if = "Not::not")]
    vault_secrets: bool,
    #[serde(skip_serializing_if = "Not::not")]
    cancelable: bool,
    #[serde(skip_serializing_if = "Not::not")]
    return_exit_code: bool,
    #[serde(skip_serializing_if = "Not::not")]
    service_variables: bool,
}

#[derive(Debug, Clone, Serialize)]
struct VersionInfo<'a> {
    #[serde(flatten)]
    metadata: &'a ClientMetadata,
    features: FeaturesInfo,
}

#[derive(Debug, Clone, Serialize)]
struct JobRequest<'a> {
    token: &'a str,
    system_id: &'a str,
    info: VersionInfo<'a>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "state", rename_all = "lowercase")]
pub(crate) enum JobState {
    Running,
    Success,
    Failed {
        #[serde(skip_serializing_if = "Option::is_none")]
        failure_reason: Option<FailureReason>,
        #[serde(skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
    },
}

#[derive(Debug, Serialize)]
struct JobUpdate<'a> {
    token: &'a str,
    #[serde(flatten)]
    state: JobState,
}

/// Why a job failed. The runner maps newer reasons to compatible ones when
/// the GitLab instance does not advertise support for them.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureReason {
    /// The script or its inputs failed.
    ScriptFailure,
    /// The runner itself failed.
    RunnerSystemFailure,
    /// The job exceeded its execution timeout.
    JobExecutionTimeout,
    /// The runner could not pull a container image.
    ImagePullFailure,
    /// The runner detected a configuration error.
    RunnerConfigurationError,
    /// An external service needed by the runner failed.
    RunnerExternalDependencyFailure,
    /// The runner was interrupted by an external actor.
    RunnerInterrupted,
    /// A suspended job's runtime environment could not be resumed.
    RuntimeEnvironmentUnavailable,
    /// GitLab has no more specific reason for this failure.
    #[serde(other)]
    UnknownFailure,
}

#[derive(Debug, Default, Clone, Deserialize, PartialEq, Eq)]
struct JobFeatures {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    failure_reasons: Vec<FailureReason>,
}

impl JobFeatures {
    // Keep the baseline and fallbacks in sync with GitLab Runner's
    // alwaysSupportedFailureReasons and failureReasonsCompatibilityMap in common/network.go.
    fn supported_reason(&self, reason: FailureReason) -> FailureReason {
        use FailureReason::*;
        if self.failure_reasons.contains(&reason) {
            return reason;
        }
        match reason {
            ScriptFailure | RunnerSystemFailure | JobExecutionTimeout => reason,
            RunnerConfigurationError => ScriptFailure,
            ImagePullFailure | RunnerExternalDependencyFailure | RuntimeEnvironmentUnavailable => {
                RunnerSystemFailure
            }
            RunnerInterrupted | UnknownFailure => UnknownFailure,
        }
    }
}

#[derive(Debug, Clone)]
pub struct JobUpdateReply {
    // GitLabs job update endpoint can include a suggested request rate in the response's HTTP header.
    // Currently we only use this value from trace calls (e.g. appending to the jobs log).
    // This field is kept around to document it's existence.
    #[allow(dead_code)]
    pub trace_update_interval: Option<Duration>,
}

#[derive(Debug, Clone)]
pub struct TraceReply {
    pub trace_update_interval: Option<Duration>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub(crate) struct JobVariable {
    pub key: String,
    #[serde(deserialize_with = "deserialize_null_default")]
    pub value: String,
    pub public: bool,
    pub masked: bool,
}

fn variable_hash<'de, D>(deserializer: D) -> Result<HashMap<String, JobVariable>, D::Error>
where
    D: Deserializer<'de>,
{
    let hash = Vec::<JobVariable>::deserialize(deserializer)?
        .drain(..)
        .map(|v| (v.key.clone(), v))
        .collect();
    Ok(hash)
}

#[derive(Copy, Clone, Deserialize, Debug, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum JobStepWhen {
    Always,
    OnFailure,
    OnSuccess,
}

/// Phase of the gitlab job steps
#[derive(Copy, Clone, Deserialize, Debug, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// script step; Practically this is before_script + script as defined in the gitlab job yaml
    Script,
    /// after_script step
    AfterScript,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub(crate) struct JobStep {
    pub name: Phase,
    pub script: Vec<String>,
    pub timeout: u32,
    pub when: JobStepWhen,
    pub allow_failure: bool,
}

#[derive(Copy, Clone, Deserialize, Debug, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum ArtifactWhen {
    Always,
    OnFailure,
    #[default]
    OnSuccess,
}

#[derive(Copy, Clone, Deserialize, Debug, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum ArtifactFormat {
    #[default]
    Zip,
    Gzip,
    Raw,
}

impl std::fmt::Display for ArtifactFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            Self::Zip => "zip",
            Self::Gzip => "gzip",
            Self::Raw => "raw",
        };
        write!(f, "{s}")
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub(crate) struct JobArtifact {
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub untracked: bool,
    pub paths: Vec<String>,
    #[serde(deserialize_with = "deserialize_null_default")]
    pub when: ArtifactWhen,
    pub artifact_type: String,
    #[serde(deserialize_with = "deserialize_null_default")]
    pub artifact_format: ArtifactFormat,
    pub expire_in: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub(crate) struct JobArtifactFile {
    pub filename: String,
    pub size: usize,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub(crate) struct JobDependency {
    pub id: u64,
    pub name: String,
    pub token: String,
    pub artifacts_file: Option<JobArtifactFile>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub(crate) struct JobResponse {
    pub id: u64,
    pub token: String,
    pub allow_git_fetch: bool,
    #[serde(deserialize_with = "variable_hash")]
    pub variables: HashMap<String, JobVariable>,
    pub steps: Vec<JobStep>,
    #[serde(deserialize_with = "deserialize_null_default")]
    pub dependencies: Vec<JobDependency>,
    #[serde(deserialize_with = "deserialize_null_default")]
    pub artifacts: Vec<JobArtifact>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    features: JobFeatures,
    #[serde(flatten)]
    unparsed: JsonValue,
}

impl JobResponse {
    pub fn step(&self, name: Phase) -> Option<&JobStep> {
        self.steps.iter().find(|s| s.name == name)
    }

    pub fn final_state(&self, result: JobResult) -> JobState {
        match result {
            Ok(()) => JobState::Success,
            Err(error) => JobState::Failed {
                failure_reason: error.reason.map(|r| self.features.supported_reason(r)),
                exit_code: error.exit_code,
            },
        }
    }
}

#[derive(Error, Debug)]
pub enum Error {
    #[error("Unexpected reply code {0}")]
    UnexpectedStatus(StatusCode),
    // May occur if the job was cancelled, in which case the job token we're
    // using gets invalidated.
    #[error("Forbidden")]
    Forbidden,
    #[error("Request failure {0}")]
    Request(#[from] reqwest::Error),
    #[error("Failed to write to destination {0}")]
    WriteFailure(#[source] futures::io::Error),
    #[error("Failed to parse zip file: {0}")]
    ZipFile(#[from] ZipError),
    #[error("Empty trace")]
    EmptyTrace,
}

pub(crate) struct ArtifactInfo<'a> {
    pub name: &'a str,
    pub artifact_format: &'a str,
    pub artifact_type: &'a str,
    pub expire_in: Option<&'a str>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct ClientMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) platform: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) architecture: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct Client {
    client: reqwest::Client,
    url: Url,
    token: String,
    system_id: String,
    metadata: ClientMetadata,
}

impl Client {
    pub fn new(url: Url, token: String, system_id: String, metadata: ClientMetadata) -> Self {
        Self {
            client: reqwest::Client::new(),
            url,
            token,
            system_id,
            metadata,
        }
    }

    fn job_request(&self) -> JobRequest<'_> {
        JobRequest {
            token: &self.token,
            system_id: &self.system_id,
            info: VersionInfo {
                // Setting `refspecs` is required to run detached MR pipelines.
                features: FeaturesInfo {
                    refspecs: true,
                    upload_multiple_artifacts: true,
                    return_exit_code: true,
                    ..Default::default()
                },
                metadata: &self.metadata,
            },
        }
    }

    pub async fn request_job(&self) -> Result<Option<JobResponse>, Error> {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .unwrap()
            .extend(&["api", "v4", "jobs", "request"]);

        let r = self
            .client
            .post(url)
            .json(&self.job_request())
            .send()
            .await?
            .error_for_status()?;

        match r.status() {
            StatusCode::CREATED => Ok(Some(r.json().await?)),
            StatusCode::NO_CONTENT => Ok(None),
            _ => Err(Error::UnexpectedStatus(r.status())),
        }
    }

    pub async fn update_job(
        &self,
        id: u64,
        token: &str,
        state: JobState,
    ) -> Result<JobUpdateReply, Error> {
        let mut url = self.url.clone();
        let id_s = format!("{id}");
        url.path_segments_mut()
            .unwrap()
            .extend(&["api", "v4", "jobs", &id_s]);

        let update = JobUpdate { token, state };

        let r = self.client.put(url).json(&update).send().await?;

        let trace_update_interval = r
            .headers()
            .get(GITLAB_TRACE_UPDATE_INTERVAL)
            .and_then(|v| Some(Duration::from_secs(v.to_str().ok()?.parse().ok()?)));
        match r.status() {
            StatusCode::OK => Ok(JobUpdateReply {
                trace_update_interval,
            }),
            StatusCode::FORBIDDEN => Err(Error::Forbidden),
            _ => Err(Error::UnexpectedStatus(r.status())),
        }
    }

    pub async fn trace<B>(
        &self,
        id: u64,
        token: &str,
        body: B,
        start: usize,
        length: usize,
    ) -> Result<TraceReply, Error>
    where
        B: Into<Body>,
    {
        if length == 0 {
            return Err(Error::EmptyTrace);
        }

        let mut url = self.url.clone();
        let id_s = format!("{id}");
        url.path_segments_mut()
            .unwrap()
            .extend(&["api", "v4", "jobs", &id_s, "trace"]);

        let range = format!("{}-{}", start, start + length - 1);

        let r = self
            .client
            .patch(url)
            .header("JOB-TOKEN", token)
            .header(reqwest::header::CONTENT_RANGE, range)
            .header(reqwest::header::CONTENT_TYPE, "text/plain")
            .body(body)
            .send()
            .await?;

        let trace_update_interval = r
            .headers()
            .get(GITLAB_TRACE_UPDATE_INTERVAL)
            .and_then(|v| Some(Duration::from_secs(v.to_str().ok()?.parse().ok()?)));

        match r.status() {
            StatusCode::ACCEPTED => Ok(TraceReply {
                trace_update_interval,
            }),
            StatusCode::FORBIDDEN => Err(Error::Forbidden),
            _ => Err(Error::UnexpectedStatus(r.status())),
        }
    }

    pub async fn download_artifact<D: AsyncWrite + Unpin>(
        &self,
        id: u64,
        token: &str,
        mut dest: D,
    ) -> Result<(), Error> {
        let mut url = self.url.clone();
        let id_s = format!("{id}");
        url.path_segments_mut()
            .unwrap()
            .extend(&["api", "v4", "jobs", &id_s, "artifacts"]);

        let mut r = self
            .client
            .get(url)
            .header("JOB-TOKEN", token)
            .send()
            .await?;

        match r.status() {
            StatusCode::OK => {
                while let Some(ref chunk) = r.chunk().await? {
                    dest.write_all(chunk).await.map_err(Error::WriteFailure)?
                }
                Ok(())
            }
            _ => Err(Error::UnexpectedStatus(r.status())),
        }
    }

    pub async fn upload_artifact<D>(
        &self,
        id: u64,
        token: &str,
        info: ArtifactInfo<'_>,
        data: D,
    ) -> Result<(), Error>
    where
        D: Into<Body>,
    {
        let part = Part::stream(data).file_name(info.name.to_string());
        let form = Form::new()
            .part("file", part)
            .text("artifact_format", info.artifact_format.to_string())
            .text("artifact_type", info.artifact_type.to_string());

        let form = if let Some(expiry) = info.expire_in {
            form.text("expire_in", expiry.to_string())
        } else {
            form
        };

        let mut url = self.url.clone();
        let id_s = format!("{id}");
        url.path_segments_mut()
            .unwrap()
            .extend(&["api", "v4", "jobs", &id_s, "artifacts"]);

        let r = self
            .client
            .post(url)
            .header("JOB-TOKEN", token)
            .multipart(form)
            .send()
            .await?;

        match r.status() {
            StatusCode::CREATED => Ok(()),
            _ => Err(Error::UnexpectedStatus(r.status())),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::JobError;
    use gitlab_runner_mock::GitlabRunnerMock;
    use serde_json::json;

    #[test]
    fn advertises_exit_codes() {
        let client = Client::new(
            "https://gitlab.example.org".parse().unwrap(),
            "token".into(),
            "system".into(),
            ClientMetadata::default(),
        );
        let request = serde_json::to_value(client.job_request()).unwrap();
        assert_eq!(request["info"]["features"]["return_exit_code"], true);
    }

    fn job_response(features: Option<JsonValue>) -> JobResponse {
        let mut job = json!({
            "id": 1, "token": "t", "allow_git_fetch": true, "variables": [],
            "steps": [], "dependencies": [], "artifacts": []
        });
        if let Some(features) = features {
            job["features"] = features;
        }
        serde_json::from_value(job).unwrap()
    }

    #[test]
    fn update_only_reports_known_failure_details() {
        let job = job_response(None);
        let update = |state| serde_json::to_value(JobUpdate { token: "t", state }).unwrap();
        assert_eq!(
            update(JobState::Running),
            json!({"token":"t", "state":"running"})
        );
        assert_eq!(
            update(job.final_state(Ok(()))),
            json!({"token":"t", "state":"success"})
        );
        assert_eq!(
            update(job.final_state(Err(().into()))),
            json!({"token":"t", "state":"failed"})
        );
        assert_eq!(
            update(job.final_state(Err(JobError {
                reason: None,
                exit_code: Some(3)
            }))),
            json!({"token":"t", "state":"failed", "exit_code":3})
        );
        assert_eq!(
            update(job.final_state(Err(FailureReason::ScriptFailure.into()))),
            json!({"token":"t", "state":"failed", "failure_reason":"script_failure"})
        );
    }

    #[test]
    fn negotiate_failure_reason_per_job() {
        use FailureReason::*;
        let job = job_response(Some(json!({
            "failure_reasons": ["new_server_reason", "runner_external_dependency_failure"]
        })));
        let error = JobError {
            reason: Some(RunnerExternalDependencyFailure),
            exit_code: Some(4),
        };
        let update = |job: &JobResponse| {
            serde_json::to_value(JobUpdate {
                token: &job.token,
                state: job.final_state(Err(error)),
            })
            .unwrap()
        };
        assert_eq!(
            update(&job),
            json!({
                "token": "t", "state": "failed", "failure_reason": "runner_external_dependency_failure", "exit_code": 4
            })
        );
        for features in [
            None,
            Some(json!(null)),
            Some(json!({})),
            Some(json!({"failure_reasons": null})),
            Some(json!({"failure_reasons": []})),
            Some(json!({"failure_reasons": ["image_pull_failure"]})),
        ] {
            assert_eq!(
                update(&job_response(features)),
                json!({
                    "token": "t", "state": "failed", "failure_reason": "runner_system_failure", "exit_code": 4
                })
            );
        }
    }

    #[test]
    fn failure_reason_fallbacks() {
        use FailureReason::*;
        for (reason, fallback) in [
            (ScriptFailure, ScriptFailure),
            (RunnerSystemFailure, RunnerSystemFailure),
            (JobExecutionTimeout, JobExecutionTimeout),
            (ImagePullFailure, RunnerSystemFailure),
            (RunnerConfigurationError, ScriptFailure),
            (RunnerExternalDependencyFailure, RunnerSystemFailure),
            (RunnerInterrupted, UnknownFailure),
            (RuntimeEnvironmentUnavailable, RunnerSystemFailure),
            (UnknownFailure, UnknownFailure),
        ] {
            assert_eq!(JobFeatures::default().supported_reason(reason), fallback);
            let features = JobFeatures {
                failure_reasons: vec![reason],
            };
            assert_eq!(features.supported_reason(reason), reason);
        }
    }

    #[test]
    fn deserialize_variables() {
        #[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
        struct Test {
            #[serde(deserialize_with = "variable_hash")]
            variables: HashMap<String, JobVariable>,
        }

        let json = json!({
            "variables": [
                { "key": "VAR1", "value": "1", "public": true, "masked": false },
                { "key": "VAR2", "value": "2", "public": false, "masked": true }
            ]
        });

        let t: Test = serde_json::from_str(&json.to_string()).expect("Failed to deserialize json");
        assert_eq!(2, t.variables.len());
        let v = t.variables.get("VAR1").unwrap();
        assert_eq!(
            &JobVariable {
                key: "VAR1".to_string(),
                value: "1".to_string(),
                public: true,
                masked: false
            },
            v
        );
        let v = t.variables.get("VAR2").unwrap();
        assert_eq!(
            &JobVariable {
                key: "VAR2".to_string(),
                value: "2".to_string(),
                public: false,
                masked: true
            },
            v
        );
    }

    #[tokio::test]
    async fn no_job() {
        let mock = GitlabRunnerMock::start().await;

        let client = Client::new(
            mock.uri(),
            mock.runner_token().to_string(),
            "s_ystem_id1234".to_string(),
            ClientMetadata::default(),
        );

        let job = client.request_job().await.unwrap();

        assert_eq!(None, job);
    }

    #[tokio::test]
    async fn process_job() {
        let mock = GitlabRunnerMock::start().await;
        mock.add_dummy_job("process job".to_string());

        let client = Client::new(
            mock.uri(),
            mock.runner_token().to_string(),
            "s_ystem_id1234".to_string(),
            ClientMetadata::default(),
        );

        if let Some(job) = client.request_job().await.unwrap() {
            client
                .update_job(job.id, &job.token, JobState::Success)
                .await
                .unwrap();
        } else {
            panic!("No job!")
        }

        let job = client.request_job().await.unwrap();
        assert_eq!(None, job);
    }
}
