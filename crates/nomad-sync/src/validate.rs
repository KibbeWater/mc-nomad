use std::fs;
use std::path::{Path, PathBuf};

use thiserror::Error;
use tracing::{info, warn};

#[derive(Debug, Error)]
pub enum ValidationError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("directory does not exist: {0}")]
    NotFound(PathBuf),
    #[error("walkdir error: {0}")]
    WalkDir(#[from] walkdir::Error),
}

pub struct ValidationResult {
    pub files_checked: u32,
    pub failures: Vec<String>,
}

const MAX_FAILURES: usize = 100;

/// Walk `dir` recursively and verify every file is readable and writable.
///
/// Returns a `ValidationResult` with the count of files checked and any paths
/// that failed the permission check. The caller decides how to handle failures.
pub async fn validate_permissions(dir: &Path) -> Result<ValidationResult, ValidationError> {
    let dir = dir.to_path_buf();
    tokio::task::spawn_blocking(move || validate_permissions_blocking(&dir))
        .await
        .map_err(|e| ValidationError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?
}

fn validate_permissions_blocking(dir: &Path) -> Result<ValidationResult, ValidationError> {
    if !dir.exists() {
        return Err(ValidationError::NotFound(dir.to_path_buf()));
    }

    let mut files_checked: u32 = 0;
    let mut failures: Vec<String> = Vec::new();

    for entry in walkdir::WalkDir::new(dir).follow_links(false) {
        let entry = entry?;

        // Skip symlinks
        if entry.path_is_symlink() {
            continue;
        }

        let path = entry.path();

        if entry.file_type().is_file() {
            files_checked += 1;
            if !check_file_rw(path) && failures.len() < MAX_FAILURES {
                failures.push(path.display().to_string());
            }
        } else if entry.file_type().is_dir() {
            files_checked += 1;
            if !check_dir_accessible(path) && failures.len() < MAX_FAILURES {
                failures.push(path.display().to_string());
            }
        }
    }

    if failures.is_empty() {
        info!(files_checked, "Permission validation passed");
    } else {
        warn!(
            files_checked,
            failures_count = failures.len(),
            first = %failures[0],
            "Permission validation found inaccessible files"
        );
    }

    Ok(ValidationResult {
        files_checked,
        failures,
    })
}

/// Check that a file can be opened for both reading and writing.
fn check_file_rw(path: &Path) -> bool {
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .is_ok()
}

/// Check that a directory can be listed (read access) and is not read-only.
fn check_dir_accessible(path: &Path) -> bool {
    if fs::read_dir(path).is_err() {
        return false;
    }
    match fs::metadata(path) {
        Ok(meta) => !meta.permissions().readonly(),
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;

    #[tokio::test]
    async fn validate_normal_directory() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("test.txt");
        let mut f = File::create(&file_path).unwrap();
        f.write_all(b"hello").unwrap();

        let result = validate_permissions(dir.path()).await.unwrap();
        assert!(result.failures.is_empty());
        assert!(result.files_checked >= 1);
    }

    #[tokio::test]
    async fn validate_nonexistent_directory() {
        let result = validate_permissions(Path::new("/nonexistent/path/abc123")).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn validate_readonly_file() {
        use std::os::unix::fs::PermissionsExt;

        // Root can read/write any file regardless of permissions, skip test
        if is_root() {
            eprintln!("Skipping test: running as root");
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("readonly.txt");
        let mut f = File::create(&file_path).unwrap();
        f.write_all(b"data").unwrap();

        // Make file read-only
        let perms = std::fs::Permissions::from_mode(0o444);
        std::fs::set_permissions(&file_path, perms).unwrap();

        let result = validate_permissions(dir.path()).await.unwrap();
        assert!(!result.failures.is_empty());
        assert!(result.failures.iter().any(|p| p.contains("readonly.txt")));

        // Restore permissions for cleanup
        let perms = std::fs::Permissions::from_mode(0o644);
        std::fs::set_permissions(&file_path, perms).unwrap();
    }

    #[cfg(unix)]
    fn is_root() -> bool {
        std::process::Command::new("id")
            .arg("-u")
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim() == "0")
            .unwrap_or(false)
    }
}
