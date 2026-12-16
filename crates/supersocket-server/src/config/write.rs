use std::{
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, fchown};
use tempfile::NamedTempFile;

use super::{ConfigError, ConfigSource};

/// A fully written sibling file. Dropping it leaves the live configuration alone.
pub(crate) struct PreparedWrite {
    path: PathBuf,
    target: PathBuf,
    permissions: fs::Permissions,
    #[cfg(unix)]
    owner: (u32, u32),
    expected: Arc<String>,
    replacement: String,
    staged: NamedTempFile,
}

impl ConfigSource {
    pub(crate) fn prepare_write(
        &self,
        expected: Arc<String>,
        replacement: String,
    ) -> Result<PreparedWrite, ConfigError> {
        let (target, original) = checked_target(&self.path, &expected)?;
        let directory = target.parent().expect("an absolute file path has a parent");
        let write_error = |source| ConfigError::Write {
            path: self.path.clone(),
            source,
        };
        let mut staged = NamedTempFile::new_in(directory).map_err(write_error)?;
        staged
            .write_all(replacement.as_bytes())
            .map_err(write_error)?;
        staged.as_file().sync_all().map_err(write_error)?;

        Ok(PreparedWrite {
            path: self.path.clone(),
            target,
            permissions: original.permissions(),
            #[cfg(unix)]
            owner: (original.uid(), original.gid()),
            expected,
            replacement,
            staged,
        })
    }
}

impl PreparedWrite {
    /// Recheck after startup hooks, then replace the target without unlinking its symlink.
    pub(crate) fn commit(self) -> Result<String, ConfigError> {
        let (target, current) = checked_target(&self.path, &self.expected)?;
        if target != self.target || current.permissions() != self.permissions {
            return Err(ConfigError::Changed(self.path));
        }

        // Keep the staged contents private until publication.
        let write_error = |source| ConfigError::Write {
            path: self.path.clone(),
            source,
        };

        #[cfg(unix)]
        {
            let (uid, gid) = (current.uid(), current.gid());
            if (uid, gid) != self.owner {
                return Err(ConfigError::Changed(self.path));
            }

            // Mode bits alone could give a different group access after replacement.
            let file = self.staged.as_file();
            let staged = file.metadata().map_err(write_error)?;
            if (uid, gid) != (staged.uid(), staged.gid()) {
                fchown(file, Some(uid), Some(gid)).map_err(write_error)?;
            }
        }

        self.staged
            .as_file()
            .set_permissions(self.permissions)
            .map_err(write_error)?;
        self.staged
            .persist(target)
            .map_err(|error| write_error(error.error))?;
        Ok(self.replacement)
    }
}

fn checked_target(path: &Path, expected: &str) -> Result<(PathBuf, fs::Metadata), ConfigError> {
    let write_error = |source| ConfigError::Write {
        path: path.to_owned(),
        source,
    };
    let target = fs::canonicalize(path).map_err(write_error)?;
    let metadata = fs::symlink_metadata(&target).map_err(write_error)?;
    if !metadata.is_file() || metadata.permissions().readonly() {
        return Err(write_error(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the configuration must be a writable regular file",
        )));
    }

    // Renaming into a writable directory alone would bypass file write permissions.
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&target)
        .map_err(write_error)?;
    let mut current = Vec::new();
    file.take(expected.len() as u64 + 1)
        .read_to_end(&mut current)
        .map_err(write_error)?;
    if current != expected.as_bytes() {
        return Err(ConfigError::Changed(path.to_owned()));
    }

    Ok((target, metadata))
}

#[cfg(test)]
mod tests {
    use super::*;

    const OLD: &str = r#"{"servers":[]}"#;
    const NEXT: &str = r#"{"servers":[{"name":"one","server_type":"echo"}]}"#;

    fn prepare(source: &ConfigSource) -> Result<PreparedWrite, ConfigError> {
        source.prepare_write(Arc::new(OLD.into()), NEXT.into())
    }

    #[test]
    fn only_commit_replaces_the_file_and_cancelled_writes_leave_no_debris() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        fs::write(&path, OLD).unwrap();
        let source = ConfigSource::new(&path, "APP", []).unwrap();

        let cancelled = prepare(&source).unwrap();
        assert_eq!(source.read().unwrap(), OLD);
        drop(cancelled);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        assert_eq!(source.read().unwrap(), OLD);

        let text = prepare(&source).unwrap().commit().unwrap();

        assert_eq!(text, NEXT);
        assert_eq!(source.read().unwrap(), NEXT);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn intervening_edits_are_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        fs::write(&path, OLD).unwrap();
        let source = ConfigSource::new(&path, "APP", []).unwrap();
        let pending = prepare(&source).unwrap();

        fs::write(&path, "external edit").unwrap();

        assert!(matches!(pending.commit(), Err(ConfigError::Changed(_))));
        assert!(matches!(prepare(&source), Err(ConfigError::Changed(_))));
        assert_eq!(source.read().unwrap(), "external edit");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn missing_read_only_and_non_file_targets_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        let source = ConfigSource::new(&path, "APP", []).unwrap();
        assert!(prepare(&source).is_err());
        assert!(!path.exists());

        fs::write(&path, OLD).unwrap();
        let pending = prepare(&source).unwrap();
        let original = fs::metadata(&path).unwrap().permissions();
        let mut read_only = original.clone();
        read_only.set_readonly(true);
        fs::set_permissions(&path, read_only).unwrap();

        let result = pending.commit();
        let second = prepare(&source);
        fs::set_permissions(&path, original).unwrap();

        assert!(result.is_err());
        assert!(second.is_err());
        assert_eq!(source.read().unwrap(), OLD);
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(prepare(&source).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn symlink_target_and_mode_are_preserved_and_redirection_is_detected() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        let target = dir.path().join("actual.json");
        fs::write(&target, OLD).unwrap();
        fs::set_permissions(&target, fs::Permissions::from_mode(0o640)).unwrap();
        let original = fs::metadata(&target).unwrap();
        symlink("actual.json", &path).unwrap();
        let source = ConfigSource::new(&path, "APP", []).unwrap();

        prepare(&source).unwrap().commit().unwrap();

        assert!(path.is_symlink());
        assert_eq!(fs::read_to_string(&target).unwrap(), NEXT);
        let saved = fs::metadata(&target).unwrap();
        assert_eq!((saved.uid(), saved.gid()), (original.uid(), original.gid()));
        assert_eq!(
            fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o640
        );

        fs::write(&target, OLD).unwrap();
        let pending = prepare(&source).unwrap();
        let other = dir.path().join("other.json");
        fs::copy(&target, &other).unwrap();
        fs::remove_file(&path).unwrap();
        symlink("other.json", &path).unwrap();

        assert!(matches!(pending.commit(), Err(ConfigError::Changed(_))));
        assert_eq!(fs::read_to_string(target).unwrap(), OLD);
        assert_eq!(fs::read_to_string(other).unwrap(), OLD);
    }
}
