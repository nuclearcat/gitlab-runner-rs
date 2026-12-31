# gitlab-runner-rs

A crate to help build custom gitlab runner implementations.

## Implementing a custom runner

The overall idea is that this crate handles all interaction with the gitlab
server and drives the executions while the the runner implementation focus on
how to handle jobs from gitlab.

As the focus for an implementer of a custom runner is to implement the async
JobHandler trait, which gets calle during job executation. An absolute minimal
runner can be implement as such:

```rust,no_run
use gitlab_runner::{outputln, GitlabLayer, RunnerBuilder, JobHandler, JobResult, Phase};
use tracing_subscriber::prelude::*;
use std::path::PathBuf;

#[derive(Debug)]
struct Run {}

#[async_trait::async_trait]
impl JobHandler for Run {
      async fn step(&mut self, script: &[String], phase: Phase) -> JobResult {
          outputln!("Running script for phase {:?}", phase);
          for s in script {
            outputln!("Step: {}", s);
          }
          Ok(())
      }
}

#[tokio::main]
async fn main() {
    let (layer, jobs) = GitlabLayer::new();

    // By default show logs from my_runner and warnings, the gitlab_runner::gitlab::job span which
    // sets the gitlab.job field is always enabled regardless of the over all log level.
    let env = std::env::var("RUNNER_LOG").unwrap_or_else(|_| "my_runner=info,warn".to_string());
    let envfilter = tracing_subscriber::EnvFilter::builder()
        .parse(&env)
        .unwrap_or_else(|_| panic!("Failed to parse RUNNER_LOG env var: {env}"))
        .add_directive("gitlab_runner::gitlab::job=error".parse().unwrap());

    tracing_subscriber::Registry::default()
        .with(
            tracing_subscriber::fmt::Layer::new()
               .pretty()
               .with_filter(envfilter),
        )
        .with(layer)
        .init();
    let mut runner = RunnerBuilder::new(
        "https://gitlab.example.com".try_into().expect("failed to parse url"),
        "runner token",
        "/tmp",
        jobs
    )
    .build()
    .await;
    runner.run(move | _job | async move { Ok(Run{}) }, 16).await.unwrap();
}
```

When setting up the tracing subscriber only per-layer filtering should be used,
to ensure logs intended for gitlab don't get filtered out. For other logging
outputs the `gitlab_runner::gitlab::job` target should always be enabled to
get the gitlab.job field which contains the gitlab job id.

## Reporting job failures

A handler step or its factory can return a `JobError` with a failure reason,
an exit code, or both. For example, a runner that executes a command can
report the command's exit code like this.

```rust
use gitlab_runner::{FailureReason, JobError, JobResult};

fn command_result(code: i32) -> JobResult {
    if code == 0 {
        return Ok(());
    }
    Err(JobError {
        reason: Some(FailureReason::ScriptFailure),
        exit_code: Some(code),
    })
}
# assert_eq!(command_result(42).unwrap_err().exit_code, Some(42));
```

GitLab uses the reason for `retry:when` and the code for `retry:exit_codes`
and `allow_failure:exit_codes`. The runner advertises `return_exit_code`.
It omits unknown fields, including both fields for `JobError::default()`.
A failed script takes precedence over a subsequent artifact upload failure.
The result of `after_script` is ignored.

Artifact upload failures report `runner_system_failure` for temporary file
errors, compression worker failures, transport failures and HTTP 5xx responses.
The runner leaves the reason and exit code unset for unsupported raw artifacts,
multiple files in one gzip artifact, invalid ZIP entries, handler read errors
and HTTP 4xx responses such as a rejected oversized upload (413). These still
fail the job without matching a `retry:when` rule for `runner_system_failure`.

The runner checks `features.failure_reasons` on each job. Older GitLab
instances receive `runner_system_failure` for image pulls, external dependency
failures and unavailable runtime environments, `script_failure` for runner
configuration errors, and `unknown_failure` for runner interruptions.
The exit code is preserved.

When migrating from 0.4, change explicit handler factory return types to
`JobResult<MyHandler>` and replace `Err(())` in steps and factories with
`Err(().into())` for an unclassified failure. The `?` operator still converts
unit errors. The artifact callbacks keep their existing signatures.

## Gitlab runner creation

This crate does not support creating new runners on the GitLab server. This can
be done using the
[runner creation API](https://docs.gitlab.com/ee/api/users.html#create-a-runner-linked-to-a-user),
or manually in the GitLab
[runner management web interface](https://docs.gitlab.com/ee/ci/runners/runners_scope.html).
Make sure to follow the runner creation with an authentication token workflow,
as the registration token workflow is deprecated.

One key parameter provided when creating the runner is `run_untagged=false` (or
leaving the `Run untagged jobs` box unchecked in the web interface), which will
make the runner *only* pickup jobs which matches its tags. This is important to
prevent the runner from picking up "normal" jobs which it will not be able to
process.

When the runner is created GitLab provides an authentication token starting
with `glrt-`. This token should be provided to the runner for its GitLab
connection.

The token can be verified using a curl command like:

```shell
curl --request POST "https://GITLAB_URL/api/v4/runners/verify"  \
  --form "token=AUTHENTICATION_TOKEN"
```

This step is optional.
