use crate::{Error, Result};
use std::{
    ffi::OsStr,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

/// Validate the directory before SQLite can create the database or journal.
pub(super) fn prepare(path: &Path) -> Result<PathBuf> {
    let raw = path.as_os_str();
    if raw == OsStr::new(":memory:") {
        return Ok(path.to_owned());
    }
    if raw.as_encoded_bytes().starts_with(b"file:") || raw.as_encoded_bytes().contains(&0) {
        return Err(Error::Configuration);
    }
    let name = path.file_name().ok_or(Error::Configuration)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = fs::canonicalize(parent).map_err(|_| Error::Storage)?;
    #[cfg(unix)]
    check_ancestors(&parent)?;
    let info = fs::symlink_metadata(&parent).map_err(|_| Error::Storage)?;
    check(&parent, &info, true)?;
    let path = parent.join(name);
    for suffix in ["-journal", "-wal", "-shm"] {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(suffix);
        check_existing(Path::new(&sidecar))?;
    }
    if !check_existing(&path)? {
        create(&path)?;
        if !check_existing(&path)? {
            return Err(Error::Storage);
        }
    }
    Ok(path)
}

fn check_existing(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(info) => match check(path, &info, false) {
            Ok(()) => Ok(true),
            // A concurrent commit can unlink a rollback journal while checking its ACL.
            Err(_)
                if fs::symlink_metadata(path).is_err_and(|e| e.kind() == ErrorKind::NotFound) =>
            {
                Ok(false)
            }
            Err(e) => Err(e),
        },
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(_) => Err(Error::Storage),
    }
}

#[cfg(unix)]
fn create(path: &Path) -> Result<()> {
    // Close the 0600 temporary inode before publishing it. Closing a second fd for an
    // already-open SQLite inode can release another connection's POSIX advisory locks.
    let temp = tempfile::NamedTempFile::new_in(path.parent().ok_or(Error::Configuration)?)
        .map_err(|_| Error::Storage)?
        .into_temp_path();
    match temp.persist_noclobber(path) {
        Ok(()) => Ok(()),
        Err(e) if e.error.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(_) => Err(Error::Storage),
    }
}

#[cfg(unix)]
fn check_ancestors(parent: &Path) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let uid = rustix::process::geteuid().as_raw();
    for path in parent.ancestors().skip(1) {
        let m = fs::symlink_metadata(path).map_err(|_| Error::Storage)?;
        // A trusted sticky directory such as /tmp protects its trusted owners' children.
        if (m.uid() != uid && m.uid() != 0) || (m.mode() & 0o022 != 0 && m.mode() & 0o1000 == 0) {
            return Err(Error::Permissions);
        }
    }
    Ok(())
}

#[cfg(unix)]
fn check(_: &Path, m: &fs::Metadata, directory: bool) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    if !directory && m.is_dir() {
        return Err(Error::Storage);
    }
    let expected_type = if directory {
        m.is_dir()
    } else {
        m.is_file() && m.nlink() == 1
    };
    if !expected_type || m.uid() != rustix::process::geteuid().as_raw() || m.mode() & 0o077 != 0 {
        return Err(Error::Permissions);
    }
    Ok(())
}

#[cfg(windows)]
fn create(path: &Path) -> Result<()> {
    // The validated directory supplies an inheritable DACL at file creation.
    match fs::File::create_new(path) {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(_) => Err(Error::Storage),
    }
}

#[cfg(windows)]
fn check(path: &Path, m: &fs::Metadata, directory: bool) -> Result<()> {
    use std::os::windows::fs::MetadataExt;
    use windows_permissions::{
        constants::{AceFlags, AceType, SeObjectType, SecurityInformation},
        utilities::current_process_sid,
        wrappers::GetNamedSecurityInfo,
        LocalBox, Sid,
    };
    if !directory && m.is_dir() {
        return Err(Error::Storage);
    }
    if m.file_attributes() & 0x400 != 0
        || (directory && !m.is_dir())
        || (!directory && !m.is_file())
    {
        return Err(Error::Permissions);
    }
    let sd = GetNamedSecurityInfo(
        path.as_os_str(),
        SeObjectType::SE_FILE_OBJECT,
        SecurityInformation::Owner | SecurityInformation::Dacl,
    )
    .map_err(|_| Error::Permissions)?;
    let user = current_process_sid().map_err(|_| Error::Permissions)?;
    let system: LocalBox<Sid> = "S-1-5-18".parse().map_err(|_| Error::Permissions)?;
    let admins: LocalBox<Sid> = "S-1-5-32-544".parse().map_err(|_| Error::Permissions)?;
    let trusted = |sid: &Sid| sid == &*user || sid == &*system || sid == &*admins;
    if !sd.owner().is_some_and(trusted) {
        return Err(Error::Permissions);
    }
    let acl = sd.dacl().ok_or(Error::Permissions)?;
    let mut inheritable = false;
    for i in 0..acl.len() {
        let ace = acl.get_ace(i).ok_or(Error::Permissions)?;
        if ace.ace_type() != AceType::ACCESS_ALLOWED_ACE_TYPE || !ace.sid().is_some_and(trusted) {
            return Err(Error::Permissions);
        }
        inheritable |= ace.flags().contains(AceFlags::ObjectInherit);
    }
    if directory && !inheritable {
        return Err(Error::Permissions);
    }
    Ok(())
}
