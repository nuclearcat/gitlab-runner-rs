//! Helpers to upload to gitlab
use std::fs::File;
use std::io::{Seek, Write};
use std::path::Path;
use std::task::Poll;
use std::thread;

use flate2::{Compression, GzBuilder};
use futures::{AsyncRead, AsyncWrite, FutureExt, future::BoxFuture};
use reqwest::Body;
use tokio::fs::File as AsyncFile;
use tokio::sync::{mpsc, oneshot};
use tokio_util::io::ReaderStream;
use tracing::{error, warn};
use zip::result::ZipError;

use crate::client::{ArtifactFormat, ArtifactInfo, Client, Error as ClientError, JobArtifact};
use crate::{FailureReason, JobError, JobResult};

const DEFAULT_ARTIFACT_NAME: &str = "default";

#[derive(Debug)]
enum UploadRequest {
    NewFile(String, oneshot::Sender<JobResult>),
    WriteData(Vec<u8>, oneshot::Sender<JobResult<usize>>),
    Finish(oneshot::Sender<JobResult<File>>),
}

async fn request<T>(
    worker: &mpsc::Sender<UploadRequest>,
    build: impl FnOnce(oneshot::Sender<JobResult<T>>) -> UploadRequest,
) -> JobResult<T> {
    let (tx, rx) = oneshot::channel();
    worker.send(build(tx)).await.map_err(compression_error)?;
    rx.await.map_err(compression_error)?
}

fn compression_error(error: impl std::fmt::Display) -> JobError {
    warn!("Failed to compress artifacts: {error}");
    FailureReason::RunnerSystemFailure.into()
}

fn zip_error(error: impl Into<ZipError>) -> JobError {
    // ZIP also uses I/O errors for limits such as an oversized entry.
    // Only attribute errors from the underlying file to the runner.
    match error.into() {
        ZipError::Io(e) if e.raw_os_error().is_some() => compression_error(e),
        error => {
            warn!("Failed to build ZIP archive: {error}");
            JobError::default()
        }
    }
}

fn upload_error(error: ClientError) -> JobError {
    warn!("Failed to upload artifacts: {error}");
    match error {
        ClientError::Request(e) if e.is_request() || e.is_timeout() || e.is_body() => {
            FailureReason::RunnerSystemFailure.into()
        }
        ClientError::UnexpectedStatus(status) if status.is_server_error() => {
            FailureReason::RunnerSystemFailure.into()
        }
        // A rejected archive (e.g. HTTP 413) may fail again on every retry.
        _ => JobError::default(),
    }
}

fn zip_thread(temp: File, mut rx: mpsc::Receiver<UploadRequest>) {
    let mut zip = zip::ZipWriter::new(temp);
    let options =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);

    while let Some(request) = rx.blocking_recv() {
        match request {
            UploadRequest::NewFile(s, tx) => {
                let _ = tx.send(zip.start_file(s, options).map_err(zip_error));
            }
            UploadRequest::WriteData(v, tx) => {
                let _ = tx.send(zip.write(&v).map_err(zip_error));
            }
            UploadRequest::Finish(tx) => {
                let reply = zip.finish().map_err(zip_error).and_then(|mut file| {
                    file.rewind().map_err(compression_error)?;
                    Ok(file)
                });
                let _ = tx.send(reply);
                return;
            }
        }
    }
}

fn gzip_thread(mut temp: File, mut rx: mpsc::Receiver<UploadRequest>) {
    let Some(UploadRequest::NewFile(name, tx)) = rx.blocking_recv() else {
        return;
    };
    // GzBuilder::filename panics on an embedded NUL.
    if name.contains('\0') {
        warn!("Invalid gzip filename");
        let _ = tx.send(Err(JobError::default()));
        return;
    }
    let mut gz = GzBuilder::new()
        .filename(name)
        .write(&mut temp, Compression::default());
    let _ = tx.send(Ok(()));

    while let Some(request) = rx.blocking_recv() {
        match request {
            UploadRequest::NewFile(_, tx) => {
                warn!("Multiple files are not permitted in a gzip artifact");
                let _ = tx.send(Err(JobError::default()));
                return;
            }
            UploadRequest::WriteData(v, tx) => {
                let _ = tx.send(gz.write(&v).map_err(compression_error));
            }
            UploadRequest::Finish(tx) => {
                let reply = gz
                    .finish()
                    .and_then(|file| file.rewind())
                    .map(|()| temp)
                    .map_err(compression_error);
                let _ = tx.send(reply);
                return;
            }
        }
    }
}

/// Single file to be uploaded
pub struct UploadFile<'a> {
    tx: &'a mpsc::Sender<UploadRequest>,
    pending: Option<BoxFuture<'a, JobResult<usize>>>,
    write_error: Option<JobError>,
}

impl UploadFile<'_> {
    pub(crate) async fn copy_from(mut self, data: impl AsyncRead + Unpin) -> JobResult {
        // copy() returns a single I/O error for either side. Only a failed
        // write is ours. A failed read comes from the handler.
        futures::io::copy(data, &mut self).await.map_err(|e| {
            warn!("Failed to upload file: {e}");
            self.write_error.unwrap_or_default()
        })?;
        Ok(())
    }
}

impl AsyncWrite for UploadFile<'_> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let write = this.pending.get_or_insert_with(|| {
            let data = buf.to_vec();
            request(this.tx, |tx| UploadRequest::WriteData(data, tx)).boxed()
        });
        let result = futures::ready!(write.poll_unpin(cx));
        this.pending = None;
        Poll::Ready(result.map_err(|error| {
            this.write_error = Some(error);
            std::io::Error::other(error)
        }))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn make_artifact_name(base: Option<&str>, format: &ArtifactFormat) -> String {
    let name = base.unwrap_or(DEFAULT_ARTIFACT_NAME);
    match format {
        ArtifactFormat::Zip => format!("{name}.zip"),
        ArtifactFormat::Gzip => format!("{name}.gz"),
        ArtifactFormat::Raw => unimplemented!("Raw artifacts are not supported."),
    }
}

/// An upload to gitlab
pub struct Uploader<'a> {
    client: Client,
    job_id: u64,
    job_token: String,
    artifact: &'a JobArtifact,
    tx: mpsc::Sender<UploadRequest>,
}

impl<'a> Uploader<'a> {
    pub(crate) fn new(
        client: Client,
        build_dir: &Path,
        job_id: u64,
        job_token: String,
        artifact: &'a JobArtifact,
    ) -> JobResult<Self> {
        let compress = match artifact.artifact_format {
            ArtifactFormat::Zip => zip_thread,
            ArtifactFormat::Gzip => gzip_thread,
            ArtifactFormat::Raw => {
                error!("Raw artifacts are currently unsupported.");
                return Err(JobError::default());
            }
        };
        let temp = tempfile::tempfile_in(build_dir).map_err(|e| {
            warn!("Failed to create artifacts temp file: {e}");
            FailureReason::RunnerSystemFailure
        })?;
        let (tx, rx) = mpsc::channel(2);
        thread::Builder::new()
            .spawn(move || compress(temp, rx))
            .map_err(compression_error)?;
        Ok(Self {
            client,
            job_id,
            job_token,
            artifact,
            tx,
        })
    }

    /// Create a new file to be uploaded
    pub(crate) async fn file(&mut self, name: String) -> JobResult<UploadFile<'_>> {
        request(&self.tx, |tx| UploadRequest::NewFile(name, tx)).await?;
        Ok(UploadFile {
            tx: &self.tx,
            pending: None,
            write_error: None,
        })
    }

    pub(crate) async fn upload(self) -> JobResult {
        let file = AsyncFile::from_std(request(&self.tx, UploadRequest::Finish).await?);
        let reader = ReaderStream::new(file);
        self.client
            .upload_artifact(
                self.job_id,
                &self.job_token,
                ArtifactInfo {
                    name: &make_artifact_name(
                        self.artifact.name.as_deref(),
                        &self.artifact.artifact_format,
                    ),
                    artifact_format: &self.artifact.artifact_format.to_string(),
                    artifact_type: &self.artifact.artifact_type,
                    expire_in: self.artifact.expire_in.as_deref(),
                },
                Body::wrap_stream(reader),
            )
            .await
            .map_err(upload_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;

    #[test]
    fn zip_limits_are_unclassified() {
        assert_eq!(
            zip_error(std::io::Error::other("archive limit")),
            JobError::default()
        );
    }

    #[tokio::test]
    async fn copy_distinguishes_handler_reads_from_worker_failures() {
        let (tx, mut rx) = mpsc::channel(1);
        let file = || UploadFile {
            tx: &tx,
            pending: None,
            write_error: None,
        };
        let data = futures::stream::iter([Err::<Vec<u8>, _>(std::io::Error::other("read failed"))])
            .into_async_read();
        assert_eq!(file().copy_from(data).await, Err(JobError::default()));

        let failed_write = async {
            let Some(UploadRequest::WriteData(_, reply)) = rx.recv().await else {
                panic!("expected a write");
            };
            reply.send(Err(compression_error("disk full"))).unwrap();
        };
        let (result, ()) = tokio::join!(file().copy_from(b"data".as_slice()), failed_write);
        assert_eq!(result, Err(FailureReason::RunnerSystemFailure.into()));

        drop(rx);
        assert_eq!(
            file().copy_from(b"data".as_slice()).await,
            Err(FailureReason::RunnerSystemFailure.into())
        );
    }

    #[tokio::test]
    async fn archive_inputs_are_distinct_from_temporary_file_errors() {
        let client = Client::new(
            "https://example.invalid/".parse().unwrap(),
            "token".into(),
            "system".into(),
            Default::default(),
        );
        let dir = tempfile::tempdir().unwrap();
        let mut artifact = JobArtifact {
            name: None,
            untracked: false,
            paths: vec![],
            when: Default::default(),
            artifact_type: "archive".into(),
            artifact_format: ArtifactFormat::Zip,
            expire_in: None,
        };
        assert_eq!(
            Uploader::new(
                client.clone(),
                &dir.path().join("missing"),
                1,
                "t".into(),
                &artifact
            )
            .err(),
            Some(FailureReason::RunnerSystemFailure.into())
        );

        let mut zip = Uploader::new(client.clone(), dir.path(), 1, "t".into(), &artifact).unwrap();
        zip.file("duplicate".into()).await.unwrap();
        assert_eq!(
            zip.file("duplicate".into()).await.err(),
            Some(JobError::default())
        );
        drop(zip);

        artifact.artifact_format = ArtifactFormat::Gzip;
        let mut gzip = Uploader::new(client, dir.path(), 1, "t".into(), &artifact).unwrap();
        assert_eq!(
            gzip.file("invalid\0name".into()).await.err(),
            Some(JobError::default())
        );
    }
}
