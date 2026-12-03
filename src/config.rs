use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RootConfig {
    #[serde(default = "default_root_path")]
    pub path: String,
}

fn default_root_path() -> String {
    ".".to_string()
}

impl Default for RootConfig {
    fn default() -> Self {
        Self {
            path: default_root_path(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LanguagesConfig {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct IgnoreConfig {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RepoConfig {
    pub name: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub languages: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ignore: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub mcp_port: u16,
    #[serde(default = "default_http_port")]
    pub http_port: u16,
    #[serde(default = "default_query_timeout_ms")]
    pub query_timeout_ms: u64,
    #[serde(default = "default_worktree_refresh_ms")]
    pub worktree_refresh_ms: u64,
    #[serde(default = "default_result_limit")]
    pub default_result_limit: usize,
    #[serde(default = "default_max_result_limit")]
    pub max_result_limit: usize,
    #[serde(default = "default_body_line_limit")]
    pub default_body_line_limit: usize,
    #[serde(default = "default_max_body_line_limit")]
    pub max_body_line_limit: usize,
    #[serde(default = "default_capture_char_limit")]
    pub capture_char_limit: usize,
    /// Hard ceiling on the serialized byte length of a `find_references`
    /// response. When the page selected by `limit`/`offset` would serialize
    /// larger than this, the server shrinks the kept reference count until
    /// it fits (adjusting `returned`/`next_offset` accordingly) so the
    /// payload can never be rejected by the MCP client's tool-result cap.
    /// `0` disables the budget — page size is then governed by `limit` alone.
    #[serde(default = "default_max_response_chars")]
    pub max_response_chars: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            mcp_port: 0,
            http_port: default_http_port(),
            query_timeout_ms: default_query_timeout_ms(),
            worktree_refresh_ms: default_worktree_refresh_ms(),
            default_result_limit: default_result_limit(),
            max_result_limit: default_max_result_limit(),
            default_body_line_limit: default_body_line_limit(),
            max_body_line_limit: default_max_body_line_limit(),
            capture_char_limit: default_capture_char_limit(),
            max_response_chars: default_max_response_chars(),
        }
    }
}

fn default_http_port() -> u16 {
    7337
}

fn default_query_timeout_ms() -> u64 {
    2_000
}

fn default_worktree_refresh_ms() -> u64 {
    2_000
}

// Page sizes are bounded by the MCP client's tool-result cap, not by taste.
// Measured against Claude Code on a 1,607-reference identifier at
// `snippet_lines: 0` (~134 chars/ref): 200 refs = 28 KB accepted, 300 = 45 KB
// accepted, 500 = 67 KB HARD-REJECTED ("exceeds maximum allowed tokens") and
// spilled to a file, which makes the call useless. Keep the default well
// inside the accepted range and the ceiling at the largest proven-safe page.
// NOTE: `limit` alone is not a guarantee — `snippet_lines: 3` roughly doubles
// bytes per reference, so 300 refs can still exceed the cap. A byte budget on
// the serialized response is the only real fix.
fn default_result_limit() -> usize {
    200
}

fn default_max_result_limit() -> usize {
    300
}

fn default_body_line_limit() -> usize {
    120
}

fn default_max_body_line_limit() -> usize {
    1_000
}

fn default_capture_char_limit() -> usize {
    2_000
}

// Byte budget for a serialized `find_references` response. `limit` alone is
// not a sufficient guard against the MCP client's tool-result cap because
// `snippet_lines` roughly doubles chars per reference, so even a 300-ref page
// can exceed it. 45,000 sits just above the largest proven-accepted payload
// (39,325 chars at 300 refs / snippet_lines=0) and well under the rejected one
// (67,278 at 500 refs). A configured value of `0` means UNLIMITED — the budget
// is disabled and page size is governed by `limit` alone.
fn default_max_response_chars() -> usize {
    45_000
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TsIndexConfig {
    #[serde(default)]
    pub root: RootConfig,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<RepoConfig>,
    #[serde(default)]
    pub languages: LanguagesConfig,
    #[serde(default)]
    pub ignore: IgnoreConfig,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub grammars: BTreeMap<String, String>,
    #[serde(default)]
    pub server: ServerConfig,
}

impl TsIndexConfig {
    pub fn load(root: &Path) -> Result<Self> {
        let path = config_path(root);
        let raw = fs::read_to_string(&path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let config: TsIndexConfig = toml::from_str(&raw)
            .with_context(|| format!("failed to parse config {}", path.display()))?;
        Ok(config)
    }

    pub fn load_or_default(root: &Path) -> Result<Self> {
        let path = config_path(root);
        if path.exists() {
            Self::load(root)
        } else {
            Ok(Self::default())
        }
    }

    pub fn write(&self, root: &Path) -> Result<PathBuf> {
        use std::io::Write;
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

        let config_dir = root.join(".tsindex");
        fs::create_dir_all(&config_dir)
            .with_context(|| format!("failed to create {}", config_dir.display()))?;
        let path = config_dir.join("config.toml");
        let target = match fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_symlink() => {
                let resolved = crate::maintenance::canonical_target(&path)
                    .with_context(|| format!("failed to resolve {}", path.display()))?;
                if fs::symlink_metadata(&resolved)
                    .is_ok_and(|target_meta| target_meta.file_type().is_symlink())
                {
                    anyhow::bail!(
                        "failed to resolve {}: too many levels of symbolic links",
                        path.display()
                    );
                }
                resolved
            }
            Ok(_) => path.clone(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => path.clone(),
            Err(error) => {
                return Err(error).with_context(|| format!("failed to write {}", path.display()));
            }
        };
        let mut existing = fs::OpenOptions::new();
        // Opening without truncation checks the caller's actual write access,
        // including ACLs, before rename can replace a read-only catalog.
        existing.write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            existing.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
        }
        let existing_target = match existing.open(&target) {
            Ok(file) => {
                let meta = file.metadata()?;
                anyhow::ensure!(
                    meta.is_file(),
                    "config is not a regular file: {}",
                    path.display()
                );
                #[cfg(unix)]
                let links = std::os::unix::fs::MetadataExt::nlink(&meta);
                #[cfg(windows)]
                let links = winapi_util::file::information(&file)?.number_of_links();
                #[cfg(any(unix, windows))]
                anyhow::ensure!(
                    links <= 1,
                    "cannot atomically update hard-linked config {}; use symlinks to one shared config",
                    target.display()
                );
                Some((file, meta))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => {
                return Err(error).with_context(|| format!("failed to write {}", path.display()));
            }
        };
        let target_dir = target
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .ok_or_else(|| anyhow::anyhow!("failed to write {}: missing parent", path.display()))?;
        let target_name = target
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .ok_or_else(|| {
                anyhow::anyhow!("failed to write {}: missing file name", path.display())
            })?;
        let raw = toml::to_string_pretty(self).context("failed to serialize config")?;
        // Publish atomically so concurrent readers (e.g. managed clients joining
        // a linked checkout during preparation) never see an empty or partial file.
        let pid = std::process::id();
        let (temporary, mut file) = loop {
            let seq = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
            let candidate = target_dir.join(format!(".{target_name}.{pid}.{seq}.tmp"));
            let mut options = fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            match options.open(&candidate) {
                Ok(file) => break (candidate, file),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("failed to write {}", path.display()));
                }
            }
        };
        let result = (|| -> Result<()> {
            file.write_all(raw.as_bytes())?;
            file.sync_all()?;
            if let Some((existing_file, existing_meta)) = existing_target {
                preserve_existing_metadata(&existing_file, &existing_meta, &file, &target)?;
                drop(existing_file);
            }
            drop(file);
            match fs::rename(&temporary, &target) {
                Ok(()) => Ok(()),
                #[cfg(windows)]
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let _ = fs::remove_file(&target);
                    fs::rename(&temporary, &target)?;
                    Ok(())
                }
                Err(error) => Err(error.into()),
            }
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result.with_context(|| format!("failed to write {}", path.display()))?;
        Ok(path)
    }

    /// Any configured ignore file (`[ignore].extra` or `[[repos]].ignore`) is
    /// passed to `ignore::WalkBuilder::add_ignore`, which opens relative paths
    /// and anchors patterns against the process working directory.
    pub fn has_explicit_ignore_files(&self) -> bool {
        !self.ignore.extra.is_empty() || self.repos.iter().any(|repo| !repo.ignore.is_empty())
    }
}

pub fn config_path(root: &Path) -> PathBuf {
    root.join(".tsindex").join("config.toml")
}

pub fn db_path(root: &Path) -> PathBuf {
    root.join(".tsindex").join("index.db")
}

#[cfg(unix)]
fn preserve_ownership(
    temporary: &fs::File,
    expected_uid: u32,
    expected_gid: u32,
    target: &Path,
) -> Result<()> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;

    let temp_meta = temporary.metadata()?;
    let need_uid = temp_meta.uid() != expected_uid;
    let need_gid = temp_meta.gid() != expected_gid;
    if !need_uid && !need_gid {
        return Ok(());
    }
    // `uid_t`/`gid_t` are `i32` or `u16` on some Unix targets and `u32` on others.
    #[allow(clippy::unnecessary_cast)]
    let uid = if need_uid {
        expected_uid as libc::uid_t
    } else {
        (-1_i32) as libc::uid_t
    };
    #[allow(clippy::unnecessary_cast)]
    let gid = if need_gid {
        expected_gid as libc::gid_t
    } else {
        (-1_i32) as libc::gid_t
    };
    if unsafe { libc::fchown(temporary.as_raw_fd(), uid, gid) } != 0 {
        return Err(std::io::Error::last_os_error()).with_context(|| {
            format!(
                "cannot preserve ownership ({expected_uid}:{expected_gid}) on {}; leaving existing config unchanged",
                target.display()
            )
        });
    }
    let updated_meta = temporary.metadata()?;
    anyhow::ensure!(
        updated_meta.uid() == expected_uid && updated_meta.gid() == expected_gid,
        "cannot preserve ownership ({expected_uid}:{expected_gid}) on {}; leaving existing config unchanged",
        target.display()
    );
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn preserve_linux_posix_acl(
    existing: &fs::File,
    temporary: &fs::File,
    target: &Path,
) -> Result<()> {
    use std::os::fd::AsRawFd;

    const ACL_XATTR: &std::ffi::CStr = c"system.posix_acl_access";
    let mut buf = Vec::new();
    loop {
        let size = unsafe {
            libc::fgetxattr(
                existing.as_raw_fd(),
                ACL_XATTR.as_ptr(),
                std::ptr::null_mut(),
                0,
            )
        };
        if size < 0 {
            let error = std::io::Error::last_os_error();
            let raw = error.raw_os_error();
            if raw == Some(libc::ENODATA)
                || raw == Some(libc::ENOTSUP)
                || raw == Some(libc::EOPNOTSUPP)
            {
                return Ok(());
            }
            return Err(error).with_context(|| {
                format!(
                    "cannot inspect ACL metadata on {}; leaving existing config unchanged",
                    target.display()
                )
            });
        }
        if size == 0 {
            return Ok(());
        }
        buf.resize(size as usize, 0u8);
        let read = unsafe {
            libc::fgetxattr(
                existing.as_raw_fd(),
                ACL_XATTR.as_ptr(),
                buf.as_mut_ptr().cast(),
                buf.len(),
            )
        };
        if read < 0 {
            let error = std::io::Error::last_os_error();
            let raw = error.raw_os_error();
            if raw == Some(libc::ERANGE) {
                continue;
            }
            if raw == Some(libc::ENODATA)
                || raw == Some(libc::ENOTSUP)
                || raw == Some(libc::EOPNOTSUPP)
            {
                return Ok(());
            }
            return Err(error).with_context(|| {
                format!(
                    "cannot read ACL metadata on {}; leaving existing config unchanged",
                    target.display()
                )
            });
        }
        buf.truncate(read as usize);
        break;
    }
    if unsafe {
        libc::fsetxattr(
            temporary.as_raw_fd(),
            ACL_XATTR.as_ptr(),
            buf.as_ptr().cast(),
            buf.len(),
            0,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error()).with_context(|| {
            format!(
                "cannot preserve ACL metadata on {}; leaving existing config unchanged",
                target.display()
            )
        });
    }
    Ok(())
}

fn preserve_existing_metadata(
    existing: &fs::File,
    existing_meta: &fs::Metadata,
    temporary: &fs::File,
    target: &Path,
) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // Restore ownership while the temporary file is still private (0o600),
        // before widening mode bits or copying ACL entries.
        preserve_ownership(temporary, existing_meta.uid(), existing_meta.gid(), target)?;
    }

    temporary.set_permissions(existing_meta.permissions())?;

    #[cfg(target_vendor = "apple")]
    {
        use std::os::fd::AsRawFd;

        if unsafe {
            libc::fcopyfile(
                existing.as_raw_fd(),
                temporary.as_raw_fd(),
                std::ptr::null_mut(),
                libc::COPYFILE_ACL,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error()).with_context(|| {
                format!(
                    "cannot preserve ACL metadata on {}; leaving existing config unchanged",
                    target.display()
                )
            });
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        preserve_linux_posix_acl(existing, temporary, target)?;
    }

    #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
    let _ = (existing, target);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::thread;

    #[test]
    fn config_write_publishes_atomically_under_concurrent_reads() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().to_path_buf();
        let mut config = TsIndexConfig::default();
        config.repos.push(RepoConfig {
            name: "alpha".into(),
            path: ".".into(),
            languages: vec!["rust".into(), "python".into()],
            ignore: vec!["custom.ignore".into()],
        });
        config.write(&root)?;

        let done = Arc::new(AtomicBool::new(false));
        let reader_done = Arc::clone(&done);
        let reader_root = root.clone();
        let reader = thread::spawn(move || -> Result<usize> {
            let mut reads = 0usize;
            while !reader_done.load(Ordering::Relaxed) || reads < 50 {
                let loaded = TsIndexConfig::load(&reader_root)?;
                anyhow::ensure!(
                    loaded.repos.len() == 1 && loaded.repos[0].name == "alpha",
                    "observed partial or default config during concurrent write"
                );
                reads += 1;
            }
            Ok(reads)
        });

        for _ in 0..80 {
            config.write(&root)?;
        }
        done.store(true, Ordering::Relaxed);
        let reads = reader.join().expect("reader thread panicked")?;
        assert!(reads >= 50);

        let leftovers: Vec<_> = fs::read_dir(root.join(".tsindex"))?
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "unexpected temporary config files left behind: {leftovers:?}"
        );
        Ok(())
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn config_write_preserves_hard_linked_catalogs() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let mut config = TsIndexConfig::default();
        let path = config.write(directory.path())?;
        let alias = directory.path().join("shared.toml");
        fs::hard_link(&path, &alias)?;
        let before = fs::read(&path)?;
        config.root.path = "changed".into();
        let error = config.write(directory.path()).unwrap_err();
        assert!(
            error.to_string().contains("hard-linked config"),
            "{error:#}"
        );
        assert_eq!(fs::read(&path)?, before);
        assert_eq!(fs::read(&alias)?, before);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn config_write_honors_existing_write_access_in_writable_directory() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir()?;
        let mut config = TsIndexConfig::default();
        let path = config.write(directory.path())?;
        let before = fs::read(&path)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o444))?;
        // Privileged test runners can legitimately open mode-0444 files for
        // writing. Check the kernel's access decision for the effective user.
        if fs::OpenOptions::new().write(true).open(&path).is_err() {
            config.root.path = "changed".into();
            let error = config.write(directory.path()).unwrap_err();
            let io_error = error.downcast_ref::<std::io::Error>().unwrap();
            assert_eq!(io_error.kind(), std::io::ErrorKind::PermissionDenied);
            assert_eq!(fs::read(path)?, before);
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn config_write_preserves_permissions_and_follows_symlinks() -> Result<()> {
        use std::os::unix::fs::{PermissionsExt, symlink};

        // 1. New config files are created privately and existing modes are preserved.
        let dir = tempfile::tempdir()?;
        let root = dir.path().to_path_buf();
        let mut config = TsIndexConfig::default();
        config.repos.push(RepoConfig {
            name: "alpha".into(),
            path: ".".into(),
            languages: vec!["rust".into()],
            ignore: vec![],
        });
        let path = config.write(&root)?;
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);

        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        config.repos.push(RepoConfig {
            name: "beta".into(),
            path: "beta".into(),
            languages: vec![],
            ignore: vec![],
        });
        config.write(&root)?;
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);

        fs::set_permissions(&path, fs::Permissions::from_mode(0o640))?;
        config.write(&root)?;
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o640);

        // 2. Existing config symlink updates the resolved target and preserves
        // both the symlink and the target's mode.
        let linked_root = dir.path().join("linked-root");
        let shared_dir = dir.path().join("shared");
        fs::create_dir_all(linked_root.join(".tsindex"))?;
        fs::create_dir_all(&shared_dir)?;
        let shared_target = shared_dir.join("team-config.toml");
        fs::write(&shared_target, "")?;
        fs::set_permissions(&shared_target, fs::Permissions::from_mode(0o600))?;
        let link_path = linked_root.join(".tsindex").join("config.toml");
        symlink(&shared_target, &link_path)?;

        let written = config.write(&linked_root)?;
        assert_eq!(written, link_path);
        assert!(
            fs::symlink_metadata(&link_path)?.file_type().is_symlink(),
            "config.toml symlink was replaced instead of updating its target"
        );
        assert_eq!(fs::read_link(&link_path)?, shared_target);
        assert_eq!(
            fs::metadata(&shared_target)?.permissions().mode() & 0o777,
            0o600
        );
        let target_raw = fs::read_to_string(&shared_target)?;
        let target_parsed: TsIndexConfig = toml::from_str(&target_raw)?;
        assert_eq!(target_parsed.repos.len(), 2);

        // 3. Dangling config symlink publishes to its resolved target without
        // replacing the symlink.
        let dangling_root = dir.path().join("dangling-root");
        fs::create_dir_all(dangling_root.join(".tsindex"))?;
        let later_target = shared_dir.join("later-config.toml");
        let dangling_link = dangling_root.join(".tsindex").join("config.toml");
        symlink(&later_target, &dangling_link)?;
        config.write(&dangling_root)?;
        assert!(
            fs::symlink_metadata(&dangling_link)?
                .file_type()
                .is_symlink()
        );
        assert!(later_target.is_file());
        assert_eq!(
            fs::metadata(&later_target)?.permissions().mode() & 0o777,
            0o600
        );

        // 4. Symlink loop fails cleanly without replacing the symlink.
        let loop_root = dir.path().join("loop-root");
        fs::create_dir_all(loop_root.join(".tsindex"))?;
        let loop_a = loop_root.join(".tsindex").join("config.toml");
        let loop_b = loop_root.join(".tsindex").join("loop-b.toml");
        symlink(&loop_b, &loop_a)?;
        symlink(&loop_a, &loop_b)?;
        assert!(config.write(&loop_root).is_err());
        assert!(fs::symlink_metadata(&loop_a)?.file_type().is_symlink());

        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn config_write_preserves_group_and_rejects_unpreservable_ownership() -> Result<()> {
        use std::os::fd::AsRawFd;
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        // Create under /tmp so on BSD/macOS the directory group (typically wheel)
        // differs from a supplementary group such as staff or admin.
        let dir = tempfile::tempdir_in("/tmp")?;
        let root = dir.path().to_path_buf();
        let mut config = TsIndexConfig::default();
        let path = config.write(&root)?;
        let dir_gid = fs::metadata(root.join(".tsindex"))?.gid();

        let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
        let mut groups = if count > 0 {
            let mut gids = vec![0 as libc::gid_t; count as usize];
            let got = unsafe { libc::getgroups(gids.len() as libc::c_int, gids.as_mut_ptr()) };
            if got > 0 {
                gids.truncate(got as usize);
                gids
            } else {
                Vec::new()
            }
        } else {
            Vec::new()
        };
        let egid = unsafe { libc::getegid() };
        if !groups.contains(&egid) {
            groups.push(egid);
        }

        #[allow(clippy::unnecessary_cast)]
        if let Some(alt_gid) = groups
            .iter()
            .copied()
            .map(|gid| gid as u32)
            .find(|&gid| gid != dir_gid)
        {
            let file = fs::OpenOptions::new().write(true).open(&path)?;
            #[allow(clippy::unnecessary_cast)]
            let rc = unsafe {
                libc::fchown(
                    file.as_raw_fd(),
                    (-1_i32) as libc::uid_t,
                    alt_gid as libc::gid_t,
                )
            };
            assert_eq!(rc, 0, "fchown to supplementary group failed");
            drop(file);
            fs::set_permissions(&path, fs::Permissions::from_mode(0o640))?;
            assert_eq!(fs::metadata(&path)?.gid(), alt_gid);

            config.root.path = "updated".into();
            config.write(&root)?;
            let after = fs::metadata(&path)?;
            assert_eq!(
                after.gid(),
                alt_gid,
                "atomic config rewrite dropped existing group ownership"
            );
            assert_eq!(after.permissions().mode() & 0o777, 0o640);
        }

        // Unprivileged callers cannot reassign ownership to a different uid;
        // verify preserve_ownership rejects instead of silently changing ownership.
        if unsafe { libc::geteuid() } != 0 {
            let file = fs::OpenOptions::new().write(true).open(&path)?;
            let meta = file.metadata()?;
            let foreign_uid = meta.uid().wrapping_add(1);
            let error = preserve_ownership(&file, foreign_uid, meta.gid(), &path).unwrap_err();
            assert!(
                error.to_string().contains("cannot preserve ownership"),
                "{error:#}"
            );
        }

        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn config_write_preserves_macos_acl() -> Result<()> {
        use std::process::Command;

        let dir = tempfile::tempdir_in("/tmp")?;
        let root = dir.path().to_path_buf();
        let mut config = TsIndexConfig::default();
        let path = config.write(&root)?;

        let status = Command::new("/bin/chmod")
            .args(["+a", "group:staff allow read"])
            .arg(&path)
            .status()?;
        if !status.success() {
            anyhow::ensure!(
                std::env::var("TSINDEX_REQUIRE_ACL").as_deref() != Ok("1"),
                "required macOS ACL support is unavailable on /tmp"
            );
            // Skip if the test volume does not support ACLs.
            return Ok(());
        }

        config.root.path = "acl-updated".into();
        config.write(&root)?;

        let output = Command::new("/bin/ls").args(["-le"]).arg(&path).output()?;
        assert!(output.status.success());
        let listing = String::from_utf8_lossy(&output.stdout);
        assert!(
            listing.contains("group:staff allow read"),
            "expected preserved macOS ACL in ls -le output, got:\n{listing}"
        );
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn config_write_preserves_linux_posix_acl() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        use std::process::Command;

        let dir = tempfile::tempdir_in("/tmp")?;
        let root = dir.path().to_path_buf();
        let mut config = TsIndexConfig::default();
        let path = config.write(&root)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o640))?;

        let setfacl = Command::new("setfacl")
            .args(["-m", "u:nobody:r"])
            .arg(&path)
            .output();
        match setfacl {
            Ok(output) if output.status.success() => {}
            other => {
                anyhow::ensure!(
                    std::env::var("TSINDEX_REQUIRE_ACL").as_deref() != Ok("1"),
                    "required Linux POSIX ACL support is unavailable: {other:?}"
                );
                // Skip if `setfacl` is missing or `/tmp` does not support POSIX ACLs.
                return Ok(());
            }
        }

        let before_mode = fs::metadata(&path)?.permissions().mode() & 0o777;
        assert_eq!(before_mode, 0o640);
        let before_output = Command::new("getfacl")
            .arg("--absolute-names")
            .arg(&path)
            .output()?;
        assert!(
            before_output.status.success(),
            "getfacl failed before rewrite: {}",
            String::from_utf8_lossy(&before_output.stderr)
        );
        let before_acl = String::from_utf8_lossy(&before_output.stdout).into_owned();
        assert!(
            before_acl.contains("user:nobody:r--"),
            "expected setfacl entry in getfacl output before rewrite, got:\n{before_acl}"
        );

        config.root.path = "acl-updated".into();
        config.write(&root)?;

        let after_mode = fs::metadata(&path)?.permissions().mode() & 0o777;
        assert_eq!(
            after_mode, before_mode,
            "atomic config rewrite changed mode bits on ACL-protected file"
        );
        let after_output = Command::new("getfacl")
            .arg("--absolute-names")
            .arg(&path)
            .output()?;
        assert!(
            after_output.status.success(),
            "getfacl failed after rewrite: {}",
            String::from_utf8_lossy(&after_output.stderr)
        );
        let after_acl = String::from_utf8_lossy(&after_output.stdout);
        assert_eq!(
            after_acl.as_ref(),
            before_acl.as_str(),
            "atomic config rewrite dropped or altered Linux POSIX ACL"
        );
        Ok(())
    }
}
