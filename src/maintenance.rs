//! Cross-process writer ownership and primary-index freshness.
//!
//! Notification resources are an optimization: failed or absent watchers must
//! leave a bounded on-demand path that can establish freshness before reads.
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::index::Runtime;

/// An advisory lease whose OS handle releases ownership on process exit.
/// The pathname is never removed: unlinking a leased inode would allow two
/// different owners to lock different files at the same logical location.
pub struct FileLease {
    #[cfg(unix)]
    _file: File,
    #[cfg(not(unix))]
    _connection: rusqlite::Connection,
}

impl FileLease {
    pub fn try_acquire(path: impl AsRef<Path>) -> Result<Option<Self>> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            use std::os::unix::fs::OpenOptionsExt;
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
                .open(path)
                .with_context(|| format!("failed to open lease {}", path.display()))?;
            // flock owns the open file description, so a crash or kill releases
            // this lease without PID files, stale timeouts, or owner guessing.
            // https://man7.org/linux/man-pages/man2/flock.2.html
            if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
                return Ok(Some(Self { _file: file }));
            }
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return Ok(None);
            }
            Err(error).with_context(|| format!("failed to lock {}", path.display()))
        }
        #[cfg(not(unix))]
        {
            // SQLite's process-safe file locking supplies the same lease on
            // platforms without flock. No index data lives in this lock DB.
            let connection = rusqlite::Connection::open(path)?;
            connection.busy_timeout(Duration::ZERO)?;
            match connection.execute_batch("BEGIN EXCLUSIVE") {
                Ok(()) => Ok(Some(Self {
                    _connection: connection,
                })),
                Err(rusqlite::Error::SqliteFailure(code, _))
                    if matches!(
                        code.code,
                        rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                    ) =>
                {
                    Ok(None)
                }
                Err(error) => Err(error.into()),
            }
        }
    }

    pub fn acquire(path: impl AsRef<Path>, timeout: Duration) -> Result<Self> {
        let path = path.as_ref();
        let started = Instant::now();
        loop {
            if let Some(lease) = Self::try_acquire(path)? {
                return Ok(lease);
            }
            if started.elapsed() >= timeout {
                bail!("index writer is busy at {}; retry shortly", path.display());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

pub fn writer_lease_path(db_path: &Path) -> PathBuf {
    // Keep the original writer-lock name so older overlay binaries still
    // serialize writes with this version. Same-stem custom databases may
    // contend on this lock, but never share freshness or watcher ownership.
    db_path.with_extension("ingest.lock")
}

pub(crate) type WriterLease = (FileLease, Option<FileLease>);

/// Serialize writes to the database target while remaining compatible with
/// older writers that lock only the basename supplied on their command line.
pub(crate) fn acquire_writer(
    database: &Path,
    supplied_lease: Option<&Path>,
) -> Result<WriterLease> {
    let database = std::path::absolute(database)?;
    let canonical = writer_lease_path(&canonical_target(&database)?);
    let supplied = supplied_lease.map_or_else(|| writer_lease_path(&database), Path::to_owned);
    let timeout = Duration::from_secs(30);
    if supplied == canonical {
        return Ok((FileLease::acquire(canonical, timeout)?, None));
    }

    // Normalize the directory, leaving the final component subject to the
    // lease's no-follow open. Order both names so cross-alias writers agree.
    let supplied = std::path::absolute(supplied)?;
    let supplied = canonical_target(supplied.parent().context("writer lease has no parent")?)?
        .join(supplied.file_name().context("writer lease has no name")?);
    let mut paths = [canonical.as_path(), supplied.as_path()];
    paths.sort_unstable();
    let [first, second] = paths;
    if first == second {
        return Ok((FileLease::acquire(first, timeout)?, None));
    }
    let started = Instant::now();
    loop {
        if let Some(lease) = FileLease::try_acquire(first)? {
            // Case aliases and hard-linked leases can name an already-locked
            // inode. Reopening it to acquire a second lock would self-block.
            if fs::symlink_metadata(second).is_ok_and(|meta| meta.is_file())
                && same_file::is_same_file(first, second)?
            {
                return Ok((lease, None));
            }
            if let Some(other) = FileLease::try_acquire(second)? {
                return Ok((lease, Some(other)));
            }
            // Release the first before waiting: even mounts or hard links that
            // give two processes different path orderings cannot deadlock.
        }
        if started.elapsed() >= timeout {
            bail!(
                "index writer is busy at {}; retry shortly",
                database.display()
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut path = db_path.as_os_str().to_os_string();
    path.push(".");
    path.push(suffix);
    PathBuf::from(path)
}

pub fn watcher_lease_path(runtime: &Runtime) -> Result<PathBuf> {
    Ok(sidecar_path(
        &key(&runtime.db_path),
        &format!("watch-{}.lock", configuration(runtime)?),
    ))
}

pub fn refresh_lease_path(db_path: &Path) -> PathBuf {
    sidecar_path(&key(db_path), "refresh.lock")
}

struct Primary {
    watcher: Option<Arc<WatchFactory>>,
    watcher_running: AtomicBool,
    retry_after: Mutex<Option<Instant>>,
    refresh: Mutex<()>,
}

type WatchFactory = dyn Fn(&Runtime) -> Result<()> + Send + Sync;

#[derive(Serialize, Deserialize)]
struct RefreshMarker {
    configuration: String,
    completed_ms: u128,
    generation: i64,
    // Old markers have no database witness; one full refresh upgrades them.
    #[serde(default)]
    publication: Option<i64>,
}

pub(crate) struct Reconciliation {
    completed_at: Instant,
    publication: Option<i64>,
}

#[derive(Debug)]
pub(crate) struct PublicationChanged;

impl std::fmt::Display for PublicationChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("index publication changed during lookup; retry or use separate databases for conflicting settings")
    }
}

impl std::error::Error for PublicationChanged {}

impl Reconciliation {
    pub(crate) fn require_publication(&self) -> Result<i64> {
        self.publication.ok_or_else(|| PublicationChanged.into())
    }

    pub(crate) fn is_current(&self, runtime: &Runtime, interval: Duration) -> bool {
        self.completed_at.elapsed() < interval
            && self
                .publication
                .is_some_and(|expected| current_publication(runtime) == Some(expected))
    }
}

fn configuration(runtime: &Runtime) -> Result<String> {
    let database = key(&runtime.db_path);
    let mut languages = runtime.languages.clone();
    languages.sort();
    languages.dedup();
    let input = serde_json::to_vec(&(
        // Generations are local to one database. A copied or misplaced marker
        // must not certify another index with an equal generation number.
        // Native path bytes also preserve valid non-UTF-8 database filenames.
        database.as_os_str().as_encoded_bytes(),
        &runtime.root,
        &runtime.config,
        &languages,
        runtime.prune_repos,
        env!("CARGO_PKG_VERSION"),
        crate::index::SCHEMA_VERSION,
    ))?;
    let mut digest = Sha256::new();
    digest.update(input);
    // Global Git exclude inputs come from each process's environment (HOME,
    // XDG_CONFIG_HOME, core.excludesFile). Keep watcher leases and freshness
    // markers scoped to the effective rule sources this process evaluates.
    let (global_excludes, active_excludes) = crate::ignore_inputs::global_inputs_with_excludes();
    digest.update(b"\0global-git-excludes:");
    digest.update((global_excludes.len() as u64).to_le_bytes());
    for path in global_excludes {
        let resolved = key(&path);
        let bytes = resolved.as_os_str().as_encoded_bytes();
        digest.update((bytes.len() as u64).to_le_bytes());
        digest.update(bytes);
    }
    // Pinned ignore 0.4.25 anchors active global Git excludes to the process
    // working directory, and skips them when CWD is unavailable. Scope the
    // digest accordingly without failing absolute-path launches on missing CWD.
    if active_excludes.is_some_and(|path| path.is_file()) {
        match std::env::current_dir() {
            Ok(cwd) => {
                let resolved = key(&cwd);
                let bytes = resolved.as_os_str().as_encoded_bytes();
                digest.update(b"\0global-git-excludes-cwd:some:");
                digest.update((bytes.len() as u64).to_le_bytes());
                digest.update(bytes);
            }
            Err(_) => {
                digest.update(b"\0global-git-excludes-cwd:none");
            }
        }
    }
    // Every configured ignore file (`[ignore].extra` or `[[repos]].ignore`),
    // relative or absolute, is matched against the process working directory.
    if runtime.config.has_explicit_ignore_files() {
        let cwd = std::env::current_dir()?;
        let bytes = cwd.as_os_str().as_encoded_bytes();
        digest.update(b"\0explicit-ignore-cwd:");
        digest.update((bytes.len() as u64).to_le_bytes());
        digest.update(bytes);
    }
    Ok(format!("{:x}", digest.finalize()))
}

/// The worker calls this on its already-open read transaction. A newer
/// publication can commit after this check while this connection continues
/// reading its original WAL snapshot.
pub(crate) fn snapshot_publication(conn: &rusqlite::Connection) -> Result<i64> {
    use rusqlite::OptionalExtension;
    let token = conn
        .query_row(
            "SELECT p.token FROM main.refresh_publication p JOIN main.index_state i ON p.id=i.id
         WHERE i.id=1 AND i.ready=1 AND i.refreshing=0 AND i.generation=p.generation",
            [],
            |row| row.get(0),
        )
        .optional();
    match token {
        Ok(Some(token)) => Ok(token),
        Ok(None) => Err(PublicationChanged.into()),
        // An older writer may replace the database from a stage without the
        // additive witness. A fresh reconciliation reinstalls it.
        Err(_) if !crate::overlay::table_exists(conn, "refresh_publication")? => {
            Err(PublicationChanged.into())
        }
        Err(error) => Err(error.into()),
    }
}

fn current_publication(runtime: &Runtime) -> Option<i64> {
    let db = rusqlite::Connection::open_with_flags(
        &runtime.db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .ok()?;
    snapshot_publication(&db).ok()
}

fn compatible_marker(runtime: &Runtime) -> Option<RefreshMarker> {
    let marker: RefreshMarker =
        serde_json::from_slice(&fs::read(refresh_marker_path(&runtime.db_path)).ok()?).ok()?;
    (marker.configuration == configuration(runtime).ok()?).then_some(marker)
}

/// Live queries decide whether their prepared path list is usable inside
/// their actual read transaction, independently of the refresh interval.
pub(crate) fn certified_publication(runtime: &Runtime) -> Option<i64> {
    compatible_marker(runtime)?.publication
}

pub fn refresh_marker_path(db_path: &Path) -> PathBuf {
    // Direct Runtime users need not have generated .tsindex ignore rules.
    // Keep maintenance artifacts outside the source extension allowlist.
    sidecar_path(&key(db_path), "refresh-state")
}

fn marker_reconciliation(runtime: &Runtime, interval: Duration) -> Option<Reconciliation> {
    if interval.is_zero() {
        return None;
    }
    let marker = compatible_marker(runtime)?;
    let publication = marker.publication?;
    let checked_at = Instant::now();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    // A clock moving backwards or another configuration publishing this DB
    // invalidates reuse rather than manufacturing a successful refresh.
    let age = now.as_millis().checked_sub(marker.completed_ms)?;
    if age >= interval.as_millis() || current_publication(runtime)? != publication {
        return None;
    }
    // Preserve the owner's completion age in a follower's monotonic cache.
    // Adding one millisecond accounts conservatively for marker clock rounding.
    let completed_at = checked_at.checked_sub(
        Duration::from_millis(u64::try_from(age).ok()?).saturating_add(Duration::from_millis(1)),
    )?;
    Some(Reconciliation {
        completed_at,
        publication: Some(publication),
    })
}

/// Called after a successful build while the database's writer lease is held.
/// Publishing this marker inside that lease ties it to the last writer's
/// effective configuration, so other processes can coalesce their scans.
pub fn record_refresh(runtime: &Runtime) -> Result<()> {
    // A token inside SQLite survives worker handoff. Unlike the numeric index
    // generation, it cannot accidentally recur when an overlay recovers from
    // a fresh stage. Invalidate on the first in-place write, including older
    // binaries which prune repositories before marking a full build refreshing.
    let mut db = rusqlite::Connection::open(&runtime.db_path)?;
    let tx = db.transaction()?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS refresh_publication (
             id INTEGER PRIMARY KEY CHECK (id=1), generation INTEGER NOT NULL, token INTEGER NOT NULL
         );
         CREATE TRIGGER IF NOT EXISTS refresh_publication_build AFTER UPDATE OF refreshing ON index_state
           WHEN NEW.refreshing != 0 BEGIN DELETE FROM refresh_publication; END;
         CREATE TRIGGER IF NOT EXISTS refresh_publication_repo_insert AFTER INSERT ON repos
           BEGIN DELETE FROM refresh_publication; END;
         CREATE TRIGGER IF NOT EXISTS refresh_publication_repo_delete AFTER DELETE ON repos
           BEGIN DELETE FROM refresh_publication; END;
         CREATE TRIGGER IF NOT EXISTS refresh_publication_repo_move AFTER UPDATE ON repos
           WHEN OLD.root_path IS NOT NEW.root_path OR OLD.name IS NOT NEW.name
           BEGIN DELETE FROM refresh_publication; END;",
    )?;
    let (generation, publication) = tx.query_row(
        "INSERT OR REPLACE INTO refresh_publication(id,generation,token)
         SELECT id,generation,random() FROM index_state WHERE id=1 AND ready=1 AND refreshing=0
         RETURNING generation, token",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    tx.commit()?;
    let marker = RefreshMarker {
        configuration: configuration(runtime)?,
        completed_ms: SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
        generation,
        publication: Some(publication),
    };
    static NEXT_MARKER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = refresh_marker_path(&runtime.db_path);
    let temporary = sidecar_path(
        &path,
        &format!(
            "refresh-{}-{}.tmp",
            std::process::id(),
            NEXT_MARKER.fetch_add(1, Ordering::Relaxed)
        ),
    );
    let result = (|| -> Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        use std::io::Write;
        file.write_all(&serde_json::to_vec(&marker)?)?;
        file.sync_all()?;
        fs::rename(&temporary, &path)?;
        Ok(())
    })();
    let _ = fs::remove_file(temporary);
    result
}

fn primaries() -> &'static Mutex<HashMap<PathBuf, Arc<Primary>>> {
    static PRIMARIES: OnceLock<Mutex<HashMap<PathBuf, Arc<Primary>>>> = OnceLock::new();
    PRIMARIES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Resolve existing targets, symlinked parents, and dangling symlink leaves to
/// one canonical path so direct and managed runtimes coalesce sidecars.
pub(crate) fn canonical_target(path: &Path) -> std::io::Result<PathBuf> {
    resolve_canonical_target(path, 0)
}

fn resolve_canonical_target(path: &Path, depth: u8) -> std::io::Result<PathBuf> {
    match path.canonicalize() {
        Ok(resolved) => Ok(resolved),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if depth < 40
                && let Ok(meta) = fs::symlink_metadata(path)
                && meta.file_type().is_symlink()
            {
                let target = fs::read_link(path)?;
                let next = if target.is_absolute() {
                    target
                } else {
                    path.parent().unwrap_or(Path::new("")).join(target)
                };
                return resolve_canonical_target(&next, depth + 1);
            }
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .ok_or(error)?;
            Ok(resolve_canonical_target(parent, depth)?.join(
                path.file_name()
                    .ok_or_else(|| std::io::Error::other("missing path filename"))?,
            ))
        }
        Err(error) => Err(error),
    }
}

fn key(path: &Path) -> PathBuf {
    canonical_target(path).unwrap_or_else(|_| path.to_path_buf())
}

fn primary(path: &Path) -> Option<Arc<Primary>> {
    primaries()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(&key(path))
        .cloned()
}

/// A live primary query can use published paths without waiting for refresh.
/// Missing certification means it must walk with this caller's ignore policy.
pub(crate) fn prepare_live_query(runtime: &mut Runtime) {
    if primary(&runtime.db_path).is_some() {
        runtime.read_publication = certified_publication(runtime);
        runtime.force_query_walk = runtime.read_publication.is_none();
    }
}

/// Register only automatic server maintenance. Explicit `--no-refresh`
/// servers are deliberately absent from this registry and retain their opt-out.
pub fn register_primary(runtime: &Runtime, watch: bool) {
    let watcher = watch.then(|| Arc::new(|runtime: &Runtime| runtime.watch()) as Arc<WatchFactory>);
    register(runtime, watcher);
}

/// The watcher driver is an explicit seam for deterministic startup/recovery
/// tests; production uses the normal OS watcher through `register_primary`.
pub fn register_primary_with_watcher(
    runtime: &Runtime,
    watcher: impl Fn(&Runtime) -> Result<()> + Send + Sync + 'static,
) {
    register(runtime, Some(Arc::new(watcher)));
}

fn register(runtime: &Runtime, watcher: Option<Arc<WatchFactory>>) {
    let state = Arc::new(Primary {
        watcher,
        watcher_running: AtomicBool::new(false),
        retry_after: Mutex::new(None),
        refresh: Mutex::new(()),
    });
    primaries()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(key(&runtime.db_path), Arc::clone(&state));
    ensure_watcher(runtime, &state);
}

fn ensure_watcher(runtime: &Runtime, state: &Arc<Primary>) {
    let Some(watcher) = state.watcher.as_ref().cloned() else {
        return;
    };
    if state
        .retry_after
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .is_some_and(|time| Instant::now() < time)
        || state.watcher_running.swap(true, Ordering::AcqRel)
    {
        return;
    }
    let worker_state = Arc::clone(state);
    let runtime = runtime.clone();
    let spawned = std::thread::Builder::new().name("tsindex-watch".into()).spawn(move || {
        let state = worker_state;
        struct Finish(Arc<Primary>);
        impl Drop for Finish {
            fn drop(&mut self) {
                *self.0.retry_after.lock().unwrap_or_else(|e| e.into_inner()) =
                    Some(Instant::now() + Duration::from_secs(2));
                self.0.watcher_running.store(false, Ordering::Release);
            }
        }
        let _finish = Finish(Arc::clone(&state));
        let path = match watcher_lease_path(&runtime) {
            Ok(path) => path,
            Err(error) => {
                eprintln!("warning: watcher configuration unavailable: {error:#}");
                return;
            }
        };
        let lease = match FileLease::try_acquire(path) {
            Ok(Some(lease)) => lease,
            // Another server owns notification delivery for this database.
            // Reads still establish freshness through their own coordinator.
            Ok(None) => return,
            Err(error) => {
                eprintln!(
                    "warning: watcher ownership unavailable; using on-demand refresh: {error:#}"
                );
                return;
            }
        };
        let _lease = lease;
        const ATTEMPTS: u32 = 5;
        for attempt in 1..=ATTEMPTS {
            match watcher(&runtime) {
                Ok(()) => return,
                Err(error) => {
                    eprintln!(
                        "warning: background index watch failed (attempt {attempt}/{ATTEMPTS}); using on-demand refresh: {error:#}"
                    );
                    if attempt < ATTEMPTS {
                        std::thread::sleep(Duration::from_secs(2 * u64::from(attempt)));
                    }
                }
            }
        }
    });
    // Resource exhaustion can prevent the supervisor thread itself starting.
    // Leave on-demand maintenance available and allow a later request to retry.
    if let Err(error) = spawned {
        *state.retry_after.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(Instant::now() + Duration::from_secs(2));
        state.watcher_running.store(false, Ordering::Release);
        eprintln!("warning: watcher worker unavailable; using on-demand refresh: {error}");
    }
}

/// Ensure managed primary reads have a successful refresh path even when
/// notification allocation or ownership is unavailable. Its lock is scoped
/// to one database; no registry or other checkout lock is held during I/O.
/// A live watcher also uses this bounded reconciliation: receiving some
/// events does not establish coverage for every configured source directory.
pub fn refresh_if_managed(runtime: &Runtime) -> Result<()> {
    prepare_indexed_primary(runtime).map(|_| ())
}

pub(crate) fn prepare_indexed_primary(runtime: &Runtime) -> Result<Option<i64>> {
    let Some(state) = primary(&runtime.db_path) else {
        return Ok(None);
    };
    ensure_watcher(runtime, &state);
    let _local = state.refresh.lock().unwrap_or_else(|e| e.into_inner());
    let interval = Duration::from_millis(runtime.config.server.worktree_refresh_ms);
    reconcile(runtime, interval)?
        .require_publication()
        .map(Some)
}

/// Reconcile one checkout only when no compatible completed full scan is
/// fresh. The durable marker and cross-process lease let independent servers
/// reuse an owner's result. A zero interval deliberately requires a new scan;
/// explicit CLI builds call Runtime::build directly and remain unconditional.
/// The returned completion time retains the shared marker's age, so caching
/// its reuse cannot give an almost-expired full scan another entire interval.
pub fn reconcile_if_due(runtime: &Runtime) -> Result<Instant> {
    let interval = Duration::from_millis(runtime.config.server.worktree_refresh_ms);
    Ok(reconcile(runtime, interval)?.completed_at)
}

pub(crate) fn reconcile(runtime: &Runtime, interval: Duration) -> Result<Reconciliation> {
    if let Some(completed) = marker_reconciliation(runtime, interval) {
        return Ok(completed);
    }
    // This lease coalesces callers before Runtime::build takes the writer
    // lease. It is a different inode, so parsing does not recursively lock it.
    let _refresh = FileLease::acquire(
        refresh_lease_path(&runtime.db_path),
        Duration::from_secs(30),
    )
    .context("index freshness unavailable: refresh coordinator is busy")?;
    if let Some(completed) = marker_reconciliation(runtime, interval) {
        return Ok(completed);
    }
    let started = Instant::now();
    let stats = runtime
        .build(true, None)
        .context("index freshness unavailable: on-demand refresh failed; retry shortly")?;
    if stats.failed > 0 {
        bail!(
            "index freshness unavailable: {} files failed to refresh; retry shortly",
            stats.failed
        );
    }
    // A zero interval requires a new scan per request. Its caller still needs
    // the witness for this scan; the next request tests its own interval.
    Ok(
        marker_reconciliation(runtime, Duration::MAX).unwrap_or(Reconciliation {
            completed_at: started,
            publication: None,
        }),
    )
}
