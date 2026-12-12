use crate::admission::{AdmissionReject, RequestGuard};
use anyhow::{bail, Context, Result};
use axum::extract::Request;
use axum::http::header;
use futures::StreamExt;
use rearm_protocol::FileEntry;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::fs::{self, File};
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

/// Quotas applied while parsing `multipart/form-data`.
#[derive(Debug, Clone, Copy)]
pub struct MultipartLimits {
    pub max_parts: usize,
    pub max_field_bytes: u64,
    pub max_file_bytes: u64,
    pub max_total_bytes: u64,
}

impl Default for MultipartLimits {
    fn default() -> Self {
        Self {
            max_parts: 128,
            max_field_bytes: 1024 * 1024,
            max_file_bytes: 64 * 1024 * 1024,
            max_total_bytes: 64 * 1024 * 1024,
        }
    }
}

/// RAII owner of multipart temp files. Deletes on drop.
#[derive(Debug, Default)]
pub struct UploadCleanup {
    paths: Vec<PathBuf>,
}

impl UploadCleanup {
    pub fn new() -> Self {
        Self { paths: Vec::new() }
    }

    pub fn track(&mut self, path: PathBuf) {
        self.paths.push(path);
    }

    #[cfg(test)]
    pub fn paths(&self) -> &[PathBuf] {
        &self.paths
    }
}

impl Drop for UploadCleanup {
    fn drop(&mut self) {
        for path in &self.paths {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Parsed multipart payload ready for the PHP worker protocol.
#[derive(Debug)]
pub struct ParsedMultipart {
    pub form: HashMap<String, String>,
    pub files: Vec<FileEntry>,
    /// Empty body — file bytes live on disk.
    pub body: Vec<u8>,
    /// Temp upload paths; dropped only after PHP finishes (or on failure).
    pub cleanup: UploadCleanup,
}

impl Default for ParsedMultipart {
    fn default() -> Self {
        Self {
            form: HashMap::new(),
            files: Vec::new(),
            body: Vec::new(),
            cleanup: UploadCleanup::new(),
        }
    }
}

/// Returns true when the request looks like `multipart/form-data`.
pub fn is_multipart(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.to_ascii_lowercase().starts_with("multipart/form-data"))
        .unwrap_or(false)
}

/// Stream multipart parts: text fields into `form`, file parts onto `upload_dir`.
///
/// Form text charges ingress RAM when `charge_form_ingress` is true; file bytes
/// always charge disk. Temp files are owned by `ParsedMultipart::cleanup`.
///
/// When the raw body was already charged (H3 full buffer), pass
/// `charge_form_ingress = false` so RAM is not double-counted while the buffer lives.
pub async fn parse_multipart(
    req: Request,
    upload_dir: &Path,
    limits: MultipartLimits,
    req_guard: &mut RequestGuard,
    charge_form_ingress: bool,
) -> Result<ParsedMultipart> {
    fs::create_dir_all(upload_dir)
        .await
        .with_context(|| format!("create upload dir {}", upload_dir.display()))?;

    let boundary = multer::parse_boundary(
        req.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or(""),
    )
    .context("missing multipart boundary")?;

    let stream = req.into_body().into_data_stream();
    let mut multipart = multer::Multipart::new(stream, boundary);

    let mut parsed = ParsedMultipart::default();
    let mut total_bytes: u64 = 0;
    let mut parts: usize = 0;

    while let Some(field) = multipart.next_field().await.context("multipart field")? {
        parts += 1;
        if parts > limits.max_parts {
            bail!("multipart too many parts");
        }

        let name = field.name().unwrap_or("").to_string();
        let filename = field.file_name().map(|s| s.to_string());
        let content_type = field
            .content_type()
            .map(|m| m.to_string())
            .unwrap_or_else(|| "application/octet-stream".into());

        if let Some(original_name) = filename {
            let dest = unique_upload_path(upload_dir, &original_name);
            // Track before write so Drop cleans a half-written file.
            parsed.cleanup.track(dest.clone());
            let size = stream_field_to_file(
                field,
                &dest,
                limits.max_file_bytes,
                &mut total_bytes,
                limits,
                req_guard,
            )
            .await
            .inspect_err(|_| {
                let _ = std::fs::remove_file(&dest);
            })?;
            parsed.files.push(FileEntry {
                field: name,
                path: dest.to_string_lossy().into_owned(),
                original_name,
                mime: content_type,
                size,
            });
        } else {
            let text = read_field_text(
                field,
                limits.max_field_bytes,
                &mut total_bytes,
                limits,
                req_guard,
                charge_form_ingress,
            )
            .await
            .context("read form field")?;
            // Last value wins for duplicate keys (same as prior HashMap behaviour).
            parsed.form.insert(name, text);
        }
    }

    Ok(parsed)
}

fn unique_upload_path(upload_dir: &Path, original_name: &str) -> PathBuf {
    let safe: String = Path::new(original_name)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("upload")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    upload_dir.join(format!("{}-{}", Uuid::new_v4(), safe))
}

fn map_admission(err: AdmissionReject) -> anyhow::Error {
    match err {
        // Global budget exhaustion → 503 (not per-request 413).
        AdmissionReject::TooManyBytes
        | AdmissionReject::TooManyDisk
        | AdmissionReject::TooManyEgress => {
            anyhow::anyhow!("too many pending requests (queue full)")
        }
        AdmissionReject::TooManyInflight
        | AdmissionReject::TooManyConnections
        | AdmissionReject::ShuttingDown => {
            anyhow::anyhow!("too many pending requests (queue full)")
        }
    }
}

async fn stream_field_to_file(
    mut field: multer::Field<'_>,
    dest: &Path,
    max_file_bytes: u64,
    total_bytes: &mut u64,
    limits: MultipartLimits,
    req_guard: &mut RequestGuard,
) -> Result<u64> {
    let mut file = File::create(dest)
        .await
        .with_context(|| format!("create upload {}", dest.display()))?;
    let mut size = 0u64;
    while let Some(chunk) = field.next().await {
        let chunk = chunk.context("read multipart chunk")?;
        let chunk_len = chunk.len() as u64;
        size = size.saturating_add(chunk_len);
        *total_bytes = total_bytes.saturating_add(chunk_len);
        if size > max_file_bytes || *total_bytes > limits.max_total_bytes {
            bail!("multipart payload too large");
        }
        req_guard
            .try_charge_disk(chunk.len())
            .map_err(map_admission)?;
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    Ok(size)
}

async fn read_field_text(
    mut field: multer::Field<'_>,
    max_field_bytes: u64,
    total_bytes: &mut u64,
    limits: MultipartLimits,
    req_guard: &mut RequestGuard,
    charge_form_ingress: bool,
) -> Result<String> {
    let mut buf = Vec::new();
    while let Some(chunk) = field.next().await {
        let chunk = chunk.context("read multipart text chunk")?;
        let chunk_len = chunk.len() as u64;
        *total_bytes = total_bytes.saturating_add(chunk_len);
        if (buf.len() as u64).saturating_add(chunk_len) > max_field_bytes
            || *total_bytes > limits.max_total_bytes
        {
            bail!("multipart payload too large");
        }
        if charge_form_ingress {
            req_guard
                .try_charge_ingress(chunk.len())
                .map_err(map_admission)?;
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::Admission;

    #[test]
    fn upload_cleanup_removes_files_on_drop() {
        let dir = std::env::temp_dir().join(format!("rearm-upload-guard-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("orphan.bin");
        std::fs::write(&path, b"x").unwrap();
        assert!(path.exists());
        {
            let mut cleanup = UploadCleanup::new();
            cleanup.track(path.clone());
        }
        assert!(!path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn upload_cleanup_survives_across_move() {
        let dir = std::env::temp_dir().join(format!("rearm-upload-keep-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("keep.bin");
        std::fs::write(&path, b"x").unwrap();
        let cleanup = {
            let mut c = UploadCleanup::new();
            c.track(path.clone());
            c
        };
        assert!(path.exists());
        assert_eq!(cleanup.paths(), std::slice::from_ref(&path));
        drop(cleanup);
        assert!(!path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn disk_charge_rejects_before_write_budget_exceeded() {
        let a = Admission::new(10, 1024 * 1024, 1024 * 1024, 32, 10);
        let mut g = a.try_begin_request(0).unwrap();
        g.try_charge_disk(20).unwrap();
        assert!(matches!(
            g.try_charge_disk(20),
            Err(AdmissionReject::TooManyDisk)
        ));
    }
}
