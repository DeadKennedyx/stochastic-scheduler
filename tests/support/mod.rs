pub fn private_dir() -> tempfile::TempDir {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let dir = builder.prefix("queue-test-").tempdir().unwrap();
    #[cfg(windows)]
    set_test_acl(dir.path(), "");
    dir
}

#[cfg(windows)]
pub fn set_test_acl(path: &std::path::Path, extra: &str) {
    use windows_permissions::{
        constants::{SeObjectType, SecurityInformation},
        utilities::current_process_sid,
        wrappers::SetNamedSecurityInfo,
        LocalBox, SecurityDescriptor,
    };
    let sid = current_process_sid().unwrap();
    let sd: LocalBox<SecurityDescriptor> = format!("D:P(A;OICI;FA;;;{}){}", *sid, extra)
        .parse()
        .unwrap();
    SetNamedSecurityInfo(
        path.as_os_str(),
        SeObjectType::SE_FILE_OBJECT,
        SecurityInformation::ProtectedDacl | SecurityInformation::Dacl,
        None,
        None,
        sd.dacl(),
        None,
    )
    .unwrap();
}
