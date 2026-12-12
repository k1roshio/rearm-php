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

/// Parsed multipart payload ready for the PHP worker protocol.
#[derive(Debug, Default)]
pub struct ParsedMultipart {
    pub form: HashMap<String, String>,
    pub files: Vec<FileEntry>,
    /// Empty body — file bytes live on disk.
    pub body: Vec<u8>,
    /// Temp upload paths to delete after PHP finishes (or on cancel).
    pub temp_paths: Vec<PathBuf>,
}

/// Tracks files created during parse; deletes them on drop unless paths are taken.
struct UploadGuard {
    paths: Vec<PathBuf>,
    taken: bool,
}

impl UploadGuard {
    fn new() -> Self {
        Self {
            paths: Vec::new(),
            taken: false,
        }
    }

    fn track(&mut self, path: PathBuf) {
        self.paths.push(path);
    }

    fn take_paths(mut self) -> Vec<PathBuf> {
        self.taken = true;
        std::mem::take(&mut self.paths)
    }
}

impl Drop for UploadGuard {
    fn drop(&mut self) {
        if self.taken {
            return;
        }
        for path in &self.paths {
            let _ = std::fs::remove_file(path);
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
pub async fn parse_multipart(
    req: Request,
    upload_dir: &Path,
    limits: MultipartLimits,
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
    let mut guard = UploadGuard::new();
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
            guard.track(dest.clone());
            let size =
                stream_field_to_file(field, &dest, limits.max_file_bytes, &mut total_bytes, limits)
                    .await
                    .map_err(|err| {
                        let _ = std::fs::remove_file(&dest);
                        err
                    })?;
            parsed.files.push(FileEntry {
                field: name,
                path: dest.to_string_lossy().into_owned(),
                original_name,
                mime: content_type,
                size,
            });
        } else {
            let text = read_field_text(field, limits.max_field_bytes, &mut total_bytes, limits)
                .await
                .context("read form field")?;
            // Last value wins for duplicate keys (same as prior HashMap behaviour).
            parsed.form.insert(name, text);
        }
    }

    parsed.temp_paths = guard.take_paths();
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

async fn stream_field_to_file(
    mut field: multer::Field<'_>,
    dest: &Path,
    max_file_bytes: u64,
    total_bytes: &mut u64,
    limits: MultipartLimits,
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
        buf.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_guard_cleans_untaken_files() {
        let dir = std::env::temp_dir().join(format!("rearm-upload-guard-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("orphan.bin");
        std::fs::write(&path, b"x").unwrap();
        assert!(path.exists());
        {
            let mut guard = UploadGuard::new();
            guard.track(path.clone());
        }
        assert!(!path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn upload_guard_take_paths_transfers_ownership() {
        let dir = std::env::temp_dir().join(format!("rearm-upload-keep-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("keep.bin");
        std::fs::write(&path, b"x").unwrap();
        let paths = {
            let mut guard = UploadGuard::new();
            guard.track(path.clone());
            guard.take_paths()
        };
        assert!(path.exists());
        assert_eq!(paths, vec![path.clone()]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
