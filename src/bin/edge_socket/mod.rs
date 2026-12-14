//! Direct, same-host nginx ingress. The gateway itself owns the listening socket.
use std::{
    fs, io,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};
use tokio::net::UnixListener;

pub(super) struct SocketFile {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        // Never unlink a file installed by someone else during shutdown.
        if let Ok(file) = fs::symlink_metadata(&self.path)
            && file.file_type().is_socket()
            && (file.dev(), file.ino()) == (self.device, self.inode)
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(super) fn bind(path: &Path) -> io::Result<(UnixListener, SocketFile)> {
    let parent = path
        .parent()
        .filter(|_| path.is_absolute() && path.file_name().is_some())
        .ok_or_else(|| io::Error::other("Use an absolute gateway socket path"))?;
    let dir = fs::symlink_metadata(parent)?;
    // The setgid directory gives only the trusted proxy group search access.
    // A private directory is also useful for single-account installations.
    if !dir.is_dir()
        || dir.uid() != unsafe { libc::geteuid() }
        || !matches!(dir.mode() & 0o7777, 0o700 | 0o2710)
        || parent.canonicalize()? != parent
    {
        return Err(io::Error::other(
            "Use a gateway-owned 0700 or 2710 directory with a canonical path",
        ));
    }
    // A stale path needs explicit inspection. Never replace a running listener.
    let listener = UnixListener::bind(path)?;
    let file = fs::symlink_metadata(path)?;
    if !file.file_type().is_socket() || file.uid() != dir.uid() {
        return Err(io::Error::other("Unexpected gateway socket ownership"));
    }
    let guard = SocketFile {
        path: path.to_owned(),
        device: file.dev(),
        inode: file.ino(),
    };
    let mode = if dir.mode() & 0o010 != 0 {
        if file.gid() != dir.gid() {
            return Err(io::Error::other(
                "Gateway socket did not inherit the proxy group",
            ));
        }
        0o660
    } else {
        0o600
    };
    fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    Ok((listener, guard))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{DirBuilderExt, symlink};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
                "kr-{}",
                &uuid::Uuid::new_v4().simple().to_string()[..12]
            ));
            fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[tokio::test]
    async fn only_serves_the_local_socket_and_removes_its_own_file() {
        let dir = Fixture::new();
        let path = dir.0.join("gateway.sock");
        for (parent, mode) in [(0o700, 0o600), (0o2710, 0o660)] {
            fs::set_permissions(&dir.0, fs::Permissions::from_mode(parent)).unwrap();
            let (listener, guard) = bind(&path).unwrap();
            assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, mode);
            assert!(bind(&path).is_err());
            let mut client = tokio::net::UnixStream::connect(&path).await.unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            client.write_all(b"ok").await.unwrap();
            let mut body = [0; 2];
            server.read_exact(&mut body).await.unwrap();
            assert_eq!(&body, b"ok");
            drop(listener);
            drop(guard);
            assert!(!path.exists());
        }
    }

    #[tokio::test]
    async fn rejects_unsafe_parents_and_never_clobbers_existing_files() {
        let dir = Fixture::new();
        let path = dir.0.join("gateway.sock");
        assert!(bind(Path::new("relative")).is_err());
        for mode in [0o755, 0o770, 0o777, 0o710] {
            fs::set_permissions(&dir.0, fs::Permissions::from_mode(mode)).unwrap();
            assert!(bind(&path).is_err());
            assert!(!path.exists());
        }
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
        let alias = dir.0.join("alias");
        symlink(&dir.0, &alias).unwrap();
        assert!(bind(&alias.join("gateway.sock")).is_err());
        let (_listener, guard) = bind(&path).unwrap();
        fs::remove_file(&path).unwrap();
        fs::write(&path, "keep").unwrap();
        drop(guard);
        assert!(bind(&path).is_err());
        assert_eq!(fs::read(&path).unwrap(), b"keep");
    }
}
