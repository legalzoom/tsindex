//! Maintenance contracts at the process and lease interfaces.
use std::fs;
#[cfg(target_os = "linux")]
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use tempfile::TempDir;
use tsindex::config::{RepoConfig, TsIndexConfig, db_path};
use tsindex::index::Runtime;
use tsindex::maintenance::{self, FileLease};
use tsindex::mcp::handle_request_with_runtimes;
use tsindex::worktrees::Runtimes;

#[cfg(target_os = "linux")]
const BIN: &str = env!("CARGO_BIN_EXE_tsindex");

fn fixture() -> Result<(TempDir, PathBuf)> {
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/maintenance-fixtures");
    fs::create_dir_all(&artifacts)?;
    let directory = tempfile::tempdir_in(artifacts)?;
    let root = directory.path().canonicalize()?;
    fs::write(root.join("a.py"), "def before_edit():\n    return 1\n")?;
    let mut config = TsIndexConfig::default();
    config.languages.include = vec!["python".into()];
    config.server.worktree_refresh_ms = 0;
    config.write(&root)?;
    Runtime::new(root.clone(), db_path(&root), config, vec![]).build(false, None)?;
    Ok((directory, root))
}

fn unready_primary(refresh_ms: u64) -> Result<(TempDir, Runtime)> {
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/maintenance-fixtures");
    fs::create_dir_all(&artifacts)?;
    let directory = tempfile::tempdir_in(artifacts)?;
    let root = directory.path().canonicalize()?;
    fs::write(root.join("a.py"), "def live_capture():\n    return 1\n")?;
    let mut config = TsIndexConfig::default();
    config.languages.include = vec!["python".into()];
    config.server.worktree_refresh_ms = refresh_ms;
    config.write(&root)?;
    let runtime = Runtime::new(root.clone(), db_path(&root), config, vec![]);
    runtime.initialize()?;
    maintenance::register_primary(&runtime, false);
    Ok((directory, runtime))
}

fn live_query(runtimes: &Runtimes, repo: Option<&str>) -> Result<Value> {
    let mut arguments = json!({
        "language":"python", "file_glob":"a.py",
        "query":"(function_definition name: (identifier) @name)"
    });
    if let Some(repo) = repo {
        arguments["repo"] = json!(repo);
    }
    handle_request_with_runtimes(
        runtimes,
        json!({"jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":"query", "arguments":arguments}}),
    )?
    .context("missing live query response")
}

#[cfg(unix)]
#[test]
fn primary_live_queries_ignore_unrelated_reconciliation_failures() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        return Ok(());
    }
    struct RestorePermissions(PathBuf, fs::Permissions);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, self.1.clone());
        }
    }
    for refresh_ms in [2000, 0] {
        let (_directory, runtime) = unready_primary(refresh_ms)?;
        let unreadable = runtime.root.join("unrelated.py");
        fs::write(&unreadable, "def unrelated():\n    pass\n")?;
        let _restore =
            RestorePermissions(unreadable.clone(), fs::metadata(&unreadable)?.permissions());
        fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000))?;
        // The live runtime can already read this filtered source without an
        // index. Managed dispatch must preserve that same availability.
        let expected = runtime.query(serde_json::from_value(json!({
            "language":"python", "file_glob":"a.py",
            "query":"(function_definition name: (identifier) @name)"
        }))?)?;
        assert_eq!(expected.captures[0].text, "live_capture");
        let root = runtime.root.clone();
        let runtimes = Runtimes::new(runtime);
        for repo in [
            None,
            root.to_str(),
            root.file_name().and_then(|name| name.to_str()),
        ] {
            let response = live_query(&runtimes, repo)?;
            assert!(
                response.get("error").is_none(),
                "refresh_ms={refresh_ms}: {response}"
            );
            let payload: Value =
                serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())?;
            assert_eq!(payload["captures"][0]["text"], "live_capture");
        }
        for (name, arguments) in [
            ("get_symbol", json!({"name":"live_capture"})),
            ("list_file_outline", json!({"file":"a.py"})),
            ("enclosing_symbol", json!({"file":"a.py", "row":1})),
            ("find_references", json!({"names":["live_capture"]})),
        ] {
            let indexed = handle_request_with_runtimes(
                &runtimes,
                json!({
                    "jsonrpc":"2.0", "id":2, "method":"tools/call",
                    "params":{"name":name, "arguments":arguments}
                }),
            )?
            .context("missing indexed response")?;
            assert_eq!(indexed["error"]["code"], -32603, "{name}: {indexed}");
            assert!(
                indexed["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("freshness unavailable")
            );
        }
        fs::write(
            root.join("a.py"),
            "def after_failed_refresh():\n    return 2\n",
        )?;
        let response = live_query(&runtimes, None)?;
        assert!(response.get("error").is_none(), "{response}");
        let payload: Value =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())?;
        assert_eq!(payload["captures"][0]["text"], "after_failed_refresh");
    }
    Ok(())
}

#[test]
fn ready_primary_queries_use_indexed_candidates_until_reconciliation() -> Result<()> {
    let (_directory, root) = fixture()?;
    let runtime = Runtime::new(
        root.clone(),
        db_path(&root),
        TsIndexConfig::load(&root)?,
        vec![],
    );
    maintenance::register_primary(&runtime, false);
    let runtimes = Runtimes::new(runtime);
    fs::write(root.join("a.py"), "def edited_existing():\n    return 2\n")?;
    fs::write(
        root.join("new.py"),
        "def newly_discovered():\n    return 3\n",
    )?;
    let names =
        || -> Result<Vec<String>> {
            let response = handle_request_with_runtimes(&runtimes, json!({
            "jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":"query", "arguments":{
                "language":"python", "query":"(function_definition name: (identifier) @name)"
            }}
        }))?.context("missing live query response")?;
            ensure!(response.get("error").is_none(), "{response}");
            let payload: Value =
                serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())?;
            let mut names = payload["captures"]
                .as_array()
                .unwrap()
                .iter()
                .map(|capture| capture["text"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            names.sort();
            Ok(names)
        };
    // Existing candidates are parsed from current bytes, but a live query
    // deliberately does not scan for new paths in a ready primary catalog.
    assert_eq!(names()?, ["edited_existing"]);
    assert_eq!(
        symbol(&runtimes, root.to_str().unwrap(), "newly_discovered")?["total"],
        1
    );
    assert_eq!(names()?, ["edited_existing", "newly_discovered"]);
    Ok(())
}

#[test]
fn primary_live_query_does_not_wait_for_the_initial_writer() -> Result<()> {
    let (_directory, runtime) = unready_primary(2000)?;
    let writer = FileLease::acquire(
        maintenance::writer_lease_path(&runtime.db_path),
        Duration::from_secs(1),
    )?;
    let runtimes = Arc::new(Runtimes::new(runtime));
    let (entered, started) = mpsc::channel();
    let (finished, response) = mpsc::channel();
    let caller = thread::spawn(move || {
        let _ = entered.send(());
        let _ = finished.send(live_query(&runtimes, None));
    });
    let early = started
        .recv_timeout(Duration::from_secs(2))
        .map_err(anyhow::Error::from)
        .and_then(|_| {
            response
                .recv_timeout(Duration::from_secs(2))
                .map_err(anyhow::Error::from)
        });
    // Release and join before asserting so a regression cannot strand a
    // blocked refresh worker or leave the fixture's writer lease behind.
    drop(writer);
    caller.join().expect("live query caller panicked");
    let response = early.context("primary live query waited behind the startup writer")??;
    assert!(response.get("error").is_none(), "{response}");
    let payload: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())?;
    assert_eq!(payload["captures"][0]["text"], "live_capture");
    Ok(())
}

#[test]
fn a_linked_live_query_still_waits_for_its_checkout_refresh() -> Result<()> {
    let (_directory, root) = fixture()?;
    let checkout = linked_checkout(&root, "query-branch", "linked_capture")?;
    let runtime = Runtime::new(
        root.clone(),
        db_path(&root),
        TsIndexConfig::load(&root)?,
        vec![],
    );
    maintenance::register_primary(&runtime, false);
    let runtimes = Arc::new(Runtimes::new(runtime));
    let writer = FileLease::acquire(
        maintenance::writer_lease_path(&db_path(&checkout)),
        Duration::from_secs(1),
    )?;
    let (entered, started) = mpsc::channel();
    let (finished, responses) = mpsc::channel();
    let root_for_caller = checkout.clone();
    let caller = thread::spawn(move || {
        let _ = entered.send(());
        let result = live_query(&runtimes, root_for_caller.to_str());
        let _ = finished.send(());
        result
    });
    let waiting = (|| -> Result<()> {
        started.recv_timeout(Duration::from_secs(2))?;
        wait_for_file(&checkout.join(".tsindex/config.toml"))?;
        ensure!(
            matches!(
                responses.recv_timeout(Duration::from_millis(150)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "linked query bypassed its checkout refresh"
        );
        Ok(())
    })();
    drop(writer);
    let result = caller.join().expect("linked query caller panicked");
    waiting?;
    let response = result?;
    assert!(response.get("error").is_none(), "{response}");
    let payload: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())?;
    assert_eq!(payload["captures"][0]["text"], "linked_capture");
    Ok(())
}

fn linked_checkout(main: &Path, name: &str, symbol: &str) -> Result<PathBuf> {
    let checkout = main.join(".worktrees").join(name);
    let metadata = main.join(".git/worktrees").join(name);
    fs::create_dir_all(&checkout)?;
    fs::create_dir_all(&metadata)?;
    fs::write(
        checkout.join(".git"),
        format!("gitdir: {}\n", metadata.display()),
    )?;
    fs::write(metadata.join("commondir"), "../..\n")?;
    fs::write(
        metadata.join("gitdir"),
        format!("{}\n", checkout.join(".git").display()),
    )?;
    fs::write(
        checkout.join("a.py"),
        format!("def {symbol}():\n    return 2\n"),
    )?;
    Ok(checkout)
}

fn symbol(runtimes: &Runtimes, repo: &str, name: &str) -> Result<Value> {
    let response = handle_request_with_runtimes(
        runtimes,
        json!({"jsonrpc":"2.0", "id":1, "method":"tools/call",
            "params":{"name":"get_symbol", "arguments":{"repo":repo, "name":name}}}),
    )?
    .context("missing response")?;
    ensure!(response.get("error").is_none(), "{response}");
    Ok(serde_json::from_str(
        response["result"]["content"][0]["text"]
            .as_str()
            .context("missing tool result")?,
    )?)
}

fn wait_for_file(path: &Path) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !path.is_file() {
        ensure!(
            Instant::now() < deadline,
            "{} was never created",
            path.display()
        );
        thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

fn waiting_requests(
    runtimes: &Arc<Runtimes>,
    checkout: &Path,
    repo: &str,
    name: &str,
) -> Result<Vec<Result<Value>>> {
    let writer = FileLease::acquire(
        maintenance::writer_lease_path(&db_path(checkout)),
        Duration::from_secs(1),
    )?;
    let (entered, started) = mpsc::channel();
    let (finished, responses) = mpsc::channel();
    let mut callers = Vec::new();
    let waiting = (|| -> Result<()> {
        for caller in 0..3 {
            let runtimes = Arc::clone(runtimes);
            let repo = repo.to_owned();
            let name = name.to_owned();
            let entered = entered.clone();
            let finished = finished.clone();
            callers.push(thread::spawn(move || {
                let _ = entered.send(());
                let response = symbol(&runtimes, &repo, &name);
                let _ = finished.send(());
                response
            }));
            if caller == 0 {
                wait_for_file(&checkout.join(".tsindex/config.toml"))?;
            }
        }
        for _ in 0..callers.len() {
            started.recv_timeout(Duration::from_secs(5))?;
        }
        ensure!(
            matches!(
                responses.recv_timeout(Duration::from_millis(150)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "a caller completed before the blocked writer was released"
        );
        Ok(())
    })();
    drop(writer);
    let results = callers
        .into_iter()
        .map(|caller| caller.join().expect("worktree caller panicked"))
        .collect();
    waiting?;
    Ok(results)
}

#[cfg(target_os = "linux")]
struct Client {
    child: Child,
    responses: mpsc::Receiver<std::io::Result<String>>,
    reader: Option<thread::JoinHandle<()>>,
    next_id: u64,
    log: PathBuf,
}

#[cfg(target_os = "linux")]
impl Client {
    fn without_inotify(root: &Path, no_refresh: bool) -> Result<Self> {
        use std::os::unix::process::CommandExt;
        static NEXT_LOG: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let log = root.join(format!(
            "server-{}.log",
            NEXT_LOG.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let mut command = Command::new(BIN);
        command.arg("--root").arg(root);
        if no_refresh {
            command.arg("--no-refresh");
        }
        command
            .args(["serve", "--mcp"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(fs::File::create(&log)?);
        // Restrict only this child. Exhausting the host's inotify budget would
        // interfere with unrelated agents and make the regression nondeterministic.
        unsafe {
            command.pre_exec(|| {
                let mut filter = [
                    libc::sock_filter {
                        code: 0x20,
                        jt: 0,
                        jf: 0,
                        k: 0,
                    },
                    libc::sock_filter {
                        code: 0x15,
                        jt: 1,
                        jf: 0,
                        k: libc::SYS_inotify_init as u32,
                    },
                    libc::sock_filter {
                        code: 0x15,
                        jt: 0,
                        jf: 1,
                        k: libc::SYS_inotify_init1 as u32,
                    },
                    libc::sock_filter {
                        code: 0x06,
                        jt: 0,
                        jf: 0,
                        k: 0x0005_0000 | libc::EMFILE as u32,
                    },
                    libc::sock_filter {
                        code: 0x06,
                        jt: 0,
                        jf: 0,
                        k: 0x7fff_0000,
                    },
                ];
                let program = libc::sock_fprog {
                    len: filter.len() as u16,
                    filter: filter.as_mut_ptr(),
                };
                if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
                    || libc::prctl(libc::PR_SET_SECCOMP, 2, &program) != 0
                {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn()?;
        let stdout = child.stdout.take().expect("piped stdout");
        let (sender, responses) = mpsc::channel();
        let reader = thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        let mut client = Self {
            child,
            responses,
            reader: Some(reader),
            next_id: 0,
            log,
        };
        client.request(
            "initialize",
            json!({"protocolVersion":"2024-11-05",
            "capabilities":{}, "clientInfo":{"name":"maintenance-test", "version":"1"}}),
        )?;
        let input = client.child.stdin.as_mut().context("stdin closed")?;
        writeln!(
            input,
            "{}",
            json!({"jsonrpc":"2.0", "method":"notifications/initialized"})
        )?;
        input.flush()?;
        Ok(client)
    }

    fn request(&mut self, method: &str, params: Value) -> Result<Value> {
        self.next_id += 1;
        let request = json!({"jsonrpc":"2.0", "id":self.next_id,
            "method":method, "params":params});
        let input = self.child.stdin.as_mut().context("stdin closed")?;
        writeln!(input, "{request}")?;
        input.flush()?;
        let response = self.responses.recv_timeout(Duration::from_secs(10))??;
        Ok(serde_json::from_str(&response)?)
    }

    fn symbol(&mut self, name: &str) -> Result<Value> {
        self.symbol_in_repo(None, name)
    }

    fn symbol_in_repo(&mut self, repo: Option<&str>, name: &str) -> Result<Value> {
        let mut arguments = json!({"name":name});
        if let Some(repo) = repo {
            arguments["repo"] = json!(repo);
        }
        let response = self.request(
            "tools/call",
            json!({"name":"get_symbol", "arguments":arguments}),
        )?;
        ensure!(response.get("error").is_none(), "{response}");
        Ok(serde_json::from_str(
            response["result"]["content"][0]["text"]
                .as_str()
                .context("missing tool result")?,
        )?)
    }

    fn wait_for_watch_failure(&self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if fs::read_to_string(&self.log)?.contains("Too many open files") {
                return Ok(());
            }
            ensure!(
                Instant::now() < deadline,
                "watcher failure was not injected"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

#[test]
fn lease_excludes_another_owner_and_releases_when_dropped() -> Result<()> {
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/maintenance-fixtures");
    fs::create_dir_all(&artifacts)?;
    let directory = tempfile::tempdir_in(artifacts)?;
    let path = directory.path().join("owner.lock");
    let first = FileLease::acquire(&path, Duration::from_secs(1))?;
    assert!(FileLease::try_acquire(&path)?.is_none());
    drop(first);
    assert!(FileLease::try_acquire(&path)?.is_some());
    Ok(())
}

#[test]
fn a_blocked_worktree_writer_does_not_block_another_worktree() -> Result<()> {
    let (_directory, root) = fixture()?;
    let one = linked_checkout(&root, "branch-one", "one_edit")?;
    linked_checkout(&root, "branch-two", "two_edit")?;
    let runtimes = Arc::new(Runtimes::new(Runtime::new(
        root.clone(),
        db_path(&root),
        TsIndexConfig::load(&root)?,
        vec![],
    )));
    let writer = FileLease::acquire(
        maintenance::writer_lease_path(&db_path(&one)),
        Duration::from_secs(1),
    )?;
    let first_runtimes = Arc::clone(&runtimes);
    let first = thread::spawn(move || symbol(&first_runtimes, "branch-one", "one_edit"));
    let mut second = None;
    let progress = (|| -> Result<()> {
        // First-use configuration is published before ingestion takes its
        // writer lease. Its presence proves A has entered its blocked job.
        wait_for_file(&one.join(".tsindex/config.toml"))?;
        let second_runtimes = Arc::clone(&runtimes);
        let (finished, response) = mpsc::channel();
        second = Some(thread::spawn(move || {
            let _ = finished.send(symbol(&second_runtimes, "branch-two", "two_edit"));
        }));
        ensure!(
            response.recv_timeout(Duration::from_secs(5))??["total"] == 1,
            "the independent worktree did not return its edited symbol"
        );
        Ok(())
    })();
    // Always release A and reap both callers, including assertion failures
    // represented as errors from the deadline-bound request above.
    drop(writer);
    let first_response = first.join().expect("first worktree caller panicked");
    if let Some(second) = second {
        second.join().expect("second worktree caller panicked");
    }
    progress?;
    assert_eq!(first_response?["total"], 1);
    Ok(())
}

#[test]
fn all_waiters_receive_the_completed_worktree_refresh() -> Result<()> {
    let (_directory, root) = fixture()?;
    let checkout = linked_checkout(&root, "branch-one", "shared_edit")?;
    let runtimes = Arc::new(Runtimes::new(Runtime::new(
        root.clone(),
        db_path(&root),
        TsIndexConfig::load(&root)?,
        vec![],
    )));
    for response in waiting_requests(&runtimes, &checkout, "branch-one", "shared_edit")? {
        assert_eq!(response?["total"], 1);
    }
    Ok(())
}

#[test]
fn a_zero_interval_linked_checkout_reconciles_each_request() -> Result<()> {
    let (_directory, root) = fixture()?;
    let checkout = linked_checkout(&root, "branch-one", "first_edit")?;
    let runtimes = Runtimes::new(Runtime::new(
        root.clone(),
        db_path(&root),
        TsIndexConfig::load(&root)?,
        vec![],
    ));
    assert_eq!(symbol(&runtimes, "branch-one", "first_edit")?["total"], 1);
    fs::write(checkout.join("a.py"), "def next_edit():\n    return 7\n")?;
    assert_eq!(symbol(&runtimes, "branch-one", "next_edit")?["total"], 1);
    assert_eq!(symbol(&runtimes, "branch-one", "first_edit")?["total"], 0);
    Ok(())
}

#[test]
fn all_waiters_receive_a_refresh_failure_and_the_next_request_can_retry() -> Result<()> {
    let (_directory, root) = fixture()?;
    let checkout = linked_checkout(&root, "branch-one", "recovered_edit")?;
    let mut config = TsIndexConfig::load(&root)?;
    config.languages.include = vec!["invalid-maintenance-language".into()];
    let runtimes = Arc::new(Runtimes::new(Runtime::new(
        root.clone(),
        db_path(&root),
        config,
        vec![],
    )));
    for response in waiting_requests(&runtimes, &checkout, "branch-one", "recovered_edit")? {
        let failure = response.expect_err("every waiter must observe the failed refresh");
        assert!(format!("{failure:#}").contains("invalid-maintenance-language"));
    }
    let mut config = TsIndexConfig::load(&checkout)?;
    config.languages.include = vec!["python".into()];
    config.write(&checkout)?;
    assert_eq!(
        symbol(&runtimes, "branch-one", "recovered_edit")?["total"],
        1
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn watcher_allocation_failure_keeps_indexed_reads_fresh() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut client = Client::without_inotify(&root, false)?;
    client.wait_for_watch_failure()?;
    fs::write(root.join("a.py"), "def after_edit():\n    return 2\n")?;
    assert_eq!(client.symbol("after_edit")?["total"], 1);
    assert_eq!(client.symbol("before_edit")?["total"], 0);
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn explicit_no_refresh_retains_the_existing_opt_out() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut client = Client::without_inotify(&root, true)?;
    fs::write(root.join("a.py"), "def after_edit():\n    return 2\n")?;
    assert_eq!(client.symbol("before_edit")?["total"], 1);
    assert_eq!(client.symbol("after_edit")?["total"], 0);
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn concurrent_agents_share_one_successful_reconciliation() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    config.write(&root)?;
    // The fixture's old configuration has a different marker. Both servers
    // must establish freshness, while inotify failure prevents hidden builds.
    let first = Client::without_inotify(&root, false)?;
    first.wait_for_watch_failure()?;
    let second = Client::without_inotify(&root, false)?;
    let logs = [first.log.clone(), second.log.clone()];
    fs::write(
        root.join("a.py"),
        "def shared_agent_edit():\n    return 9\n",
    )?;
    let writer = FileLease::acquire(
        maintenance::writer_lease_path(&db_path(&root)),
        Duration::from_secs(1),
    )?;
    let (entered, started) = mpsc::channel();
    let (finished, responses) = mpsc::channel();
    let callers = [first, second].map(|mut client| {
        let entered = entered.clone();
        let finished = finished.clone();
        thread::spawn(move || {
            let _ = entered.send(());
            let result = client.symbol("shared_agent_edit");
            let _ = finished.send(());
            result
        })
    });
    let waiting = (|| -> Result<()> {
        for _ in 0..callers.len() {
            started.recv_timeout(Duration::from_secs(5))?;
        }
        ensure!(
            matches!(
                responses.recv_timeout(Duration::from_millis(150)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "a server returned before freshness could be established"
        );
        Ok(())
    })();
    drop(writer);
    let results = callers.map(|caller| caller.join().expect("agent caller panicked"));
    waiting?;
    for response in results {
        assert_eq!(response?["total"], 1);
    }
    let builds = logs
        .into_iter()
        .map(|path| Ok(fs::read_to_string(path)?.matches("build complete:").count()))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .sum::<usize>();
    assert_eq!(
        builds, 1,
        "followers must reuse the owner's successful full scan"
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn two_servers_share_one_linked_checkout_reconciliation() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    config.write(&root)?;
    let checkout = linked_checkout(&root, "branch-one", "shared_linked_edit")?;
    // Disable primary watching altogether: this contract concerns two linked
    // checkout workers and must not allocate any of the host's watcher budget.
    let first = Client::without_inotify(&root, true)?;
    let second = Client::without_inotify(&root, true)?;
    let logs = [first.log.clone(), second.log.clone()];
    let writer = FileLease::acquire(
        maintenance::writer_lease_path(&db_path(&checkout)),
        Duration::from_secs(1),
    )?;
    let (entered, started) = mpsc::channel();
    let (finished, responses) = mpsc::channel();
    let callers = [first, second].map(|mut client| {
        let entered = entered.clone();
        let finished = finished.clone();
        thread::spawn(move || {
            let _ = entered.send(());
            let result = client.symbol_in_repo(Some("branch-one"), "shared_linked_edit");
            let _ = finished.send(());
            result
        })
    });
    let waiting = (|| -> Result<()> {
        for _ in 0..callers.len() {
            started.recv_timeout(Duration::from_secs(5))?;
        }
        wait_for_file(&checkout.join(".tsindex/config.toml"))?;
        ensure!(
            matches!(
                responses.recv_timeout(Duration::from_millis(150)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "a server completed while the linked checkout writer was blocked"
        );
        Ok(())
    })();
    drop(writer);
    // Join both callers before inspecting either result so failures also
    // release every test server and its stdout-reader thread.
    let results = callers.map(thread::JoinHandle::join);
    waiting?;
    for response in results {
        assert_eq!(
            response.expect("linked checkout caller panicked")?["total"],
            1
        );
    }
    let builds = logs
        .into_iter()
        .map(|path| Ok(fs::read_to_string(path)?.matches("build complete:").count()))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .sum::<usize>();
    assert_eq!(
        builds, 1,
        "linked checkout followers must reuse the completed full scan"
    );
    Ok(())
}

#[test]
fn same_stem_databases_do_not_share_freshness() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 2000;
    let first = Runtime::new(
        root.clone(),
        root.join(".tsindex/cache.db"),
        config.clone(),
        vec![],
    );
    let second = Runtime::new(
        root.clone(),
        root.join(".tsindex/cache.sqlite"),
        config,
        vec![],
    );
    second.build(false, None)?;
    maintenance::register_primary(&second, false);
    let runtimes = Runtimes::new(second);
    let repo = root.to_str().context("UTF-8 root")?;
    assert_eq!(symbol(&runtimes, repo, "before_edit")?["total"], 1);

    // Expire this server's own cached completion before another database
    // publishes an equally numbered generation for the same configuration.
    thread::sleep(Duration::from_millis(2100));
    fs::write(
        root.join("a.py"),
        "def independently_refreshed():\n    return 2\n",
    )?;
    first.build(false, None)?;
    assert_eq!(
        symbol(&runtimes, repo, "independently_refreshed")?["total"],
        1
    );
    assert_eq!(symbol(&runtimes, repo, "before_edit")?["total"], 0);
    Ok(())
}

#[test]
fn copied_refresh_markers_cannot_prove_another_database_is_fresh() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    let first = Runtime::new(
        root.clone(),
        root.join(".tsindex/cache.db"),
        config.clone(),
        vec![],
    );
    let second = Runtime::new(
        root.clone(),
        root.join(".tsindex/cache.sqlite"),
        config,
        vec![],
    );
    second.build(false, None)?;
    fs::write(
        root.join("a.py"),
        "def independently_refreshed():\n    return 2\n",
    )?;
    first.build(false, None)?;
    // Matching generation numbers only identify progress inside one database.
    // Even a misplaced but well-formed marker must not certify another index.
    fs::copy(
        maintenance::refresh_marker_path(&first.db_path),
        maintenance::refresh_marker_path(&second.db_path),
    )?;
    maintenance::register_primary(&second, false);
    let runtimes = Runtimes::new(second);
    let repo = root.to_str().context("UTF-8 root")?;
    assert_eq!(
        symbol(&runtimes, repo, "independently_refreshed")?["total"],
        1
    );
    assert_eq!(symbol(&runtimes, repo, "before_edit")?["total"], 0);
    Ok(())
}

#[test]
#[cfg(target_os = "linux")]
fn non_utf8_database_paths_support_refresh_and_watcher_ownership() -> Result<()> {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    let database = root
        .join(".tsindex")
        .join(OsString::from_vec(b"index-\xff".to_vec()))
        .join("cache.db");
    let runtime = Runtime::new(root.clone(), database, config, vec![]);
    runtime.build(false, None)?;
    let watcher = FileLease::acquire(
        maintenance::watcher_lease_path(&runtime)?,
        Duration::from_secs(1),
    )?;
    maintenance::register_primary(&runtime, false);
    let runtimes = Runtimes::new(runtime);
    assert_eq!(
        symbol(
            &runtimes,
            root.to_str().context("UTF-8 root")?,
            "before_edit"
        )?["total"],
        1
    );
    drop(watcher);
    Ok(())
}

#[test]
fn same_stem_databases_have_independent_watcher_ownership() -> Result<()> {
    let (_directory, root) = fixture()?;
    let config = TsIndexConfig::load(&root)?;
    let first = Runtime::new(
        root.clone(),
        root.join(".tsindex/cache.db"),
        config.clone(),
        vec![],
    );
    let second = Runtime::new(
        root.clone(),
        root.join(".tsindex/cache.sqlite"),
        config,
        vec![],
    );
    let first_path = maintenance::watcher_lease_path(&first)?;
    let first_owner = FileLease::acquire(&first_path, Duration::from_secs(1))?;
    let second_owner = FileLease::try_acquire(maintenance::watcher_lease_path(&second)?)?;
    assert!(
        second_owner.is_some(),
        "another database's watcher suppressed this one"
    );
    assert!(FileLease::try_acquire(first_path)?.is_none());
    drop((first_owner, second_owner));
    Ok(())
}

#[test]
fn successful_reconciliation_is_shared_only_with_matching_configuration() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    let runtime = Runtime::new(root.clone(), db_path(&root), config.clone(), vec![]);
    runtime.build(true, None)?;
    maintenance::register_primary(&runtime, false);
    // A valid shared freshness marker avoids entering the writer lease at all.
    let writer = FileLease::acquire(
        maintenance::writer_lease_path(&runtime.db_path),
        Duration::from_secs(1),
    )?;
    maintenance::refresh_if_managed(&runtime)?;
    drop(writer);

    config.languages.include = vec!["invalid-maintenance-language".into()];
    let incompatible = Runtime::new(root, runtime.db_path.clone(), config, vec![]);
    let failure = maintenance::refresh_if_managed(&incompatible)
        .expect_err("another configuration's marker must not hide an invalid language");
    assert!(format!("{failure:#}").contains("freshness unavailable"));
    Ok(())
}

#[test]
fn reusing_a_shared_reconciliation_preserves_its_completion_time() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    let runtime = Runtime::new(root.clone(), db_path(&root), config, vec![]);
    maintenance::reconcile_if_due(&runtime)?;
    let completed_by = Instant::now();
    thread::sleep(Duration::from_millis(75));
    let reused = maintenance::reconcile_if_due(&runtime)?;
    assert!(
        reused <= completed_by,
        "reusing a full scan must retain its original completion time"
    );
    Ok(())
}

#[test]
fn targeted_notifications_do_not_hide_changes_missed_by_the_watcher() -> Result<()> {
    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    let runtime = Runtime::new(root.clone(), db_path(&root), config, vec![]);
    runtime.build(true, None)?;
    maintenance::register_primary(&runtime, false);
    fs::write(root.join("a.py"), "def delivered_edit():\n    return 3\n")?;
    fs::write(root.join("missed.py"), "def missed_edit():\n    return 4\n")?;
    runtime.update_paths(&[root.join("a.py")])?;
    let runtimes = Runtimes::new(runtime);
    assert_eq!(
        symbol(
            &runtimes,
            root.to_str().context("UTF-8 root")?,
            "missed_edit"
        )?["total"],
        1
    );
    Ok(())
}

#[test]
fn a_single_repo_refresh_does_not_hide_changes_in_another_repo() -> Result<()> {
    let (_directory, root) = fixture()?;
    let other = root.join("other");
    fs::create_dir_all(&other)?;
    fs::write(other.join("b.py"), "def other_before():\n    return 3\n")?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    config.repos = vec![
        RepoConfig {
            name: "main".into(),
            path: ".".into(),
            ..Default::default()
        },
        RepoConfig {
            name: "other".into(),
            path: "other".into(),
            ..Default::default()
        },
    ];
    let runtime = Runtime::new(root.clone(), db_path(&root), config, vec![]);
    runtime.build(true, None)?;
    maintenance::register_primary(&runtime, false);
    fs::write(root.join("a.py"), "def delivered_edit():\n    return 4\n")?;
    fs::write(other.join("b.py"), "def other_after():\n    return 5\n")?;
    runtime.build(true, Some("main"))?;
    let runtimes = Runtimes::new(runtime);
    assert_eq!(symbol(&runtimes, "other", "other_after")?["total"], 1);
    assert_eq!(symbol(&runtimes, "other", "other_before")?["total"], 0);
    Ok(())
}

#[test]
fn a_failed_watcher_driver_can_recover_without_restarting_the_server() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    let (_directory, root) = fixture()?;
    let runtime = Runtime::new(
        root.clone(),
        db_path(&root),
        TsIndexConfig::load(&root)?,
        vec![],
    );
    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&attempts);
    let (started, recovered) = mpsc::channel();
    let (release, finish) = mpsc::channel();
    let finish = Mutex::new(finish);
    maintenance::register_primary_with_watcher(&runtime, move |_| {
        if counter.fetch_add(1, Ordering::SeqCst) == 0 {
            anyhow::bail!("simulated exhausted notification budget");
        }
        started.send(())?;
        finish
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))?;
        Ok(())
    });
    recovered.recv_timeout(Duration::from_secs(5))?;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(FileLease::try_acquire(maintenance::watcher_lease_path(&runtime)?)?.is_none());
    release.send(())?;
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if FileLease::try_acquire(maintenance::watcher_lease_path(&runtime)?)?.is_some() {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "watcher driver retained its lease after exit"
        );
        thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn another_agent_takes_notification_ownership_after_owner_exit() -> Result<()> {
    let (_directory, root) = fixture()?;
    let runtime = Runtime::new(
        root.clone(),
        db_path(&root),
        TsIndexConfig::load(&root)?,
        vec![],
    );
    let first = Client::without_inotify(&root, false)?;
    first.wait_for_watch_failure()?;
    assert!(FileLease::try_acquire(maintenance::watcher_lease_path(&runtime)?)?.is_none());
    let mut second = Client::without_inotify(&root, false)?;
    assert_eq!(second.symbol("before_edit")?["total"], 1);
    assert!(!fs::read_to_string(&second.log)?.contains("Too many open files"));
    drop(first);
    thread::sleep(Duration::from_millis(2100));
    assert_eq!(second.symbol("before_edit")?["total"], 1);
    second.wait_for_watch_failure()?;
    assert!(FileLease::try_acquire(maintenance::watcher_lease_path(&runtime)?)?.is_none());
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn refresh_failure_is_reported_instead_of_returning_old_results() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        return Ok(());
    }
    let (_directory, root) = fixture()?;
    let mut config = TsIndexConfig::load(&root)?;
    config.server.worktree_refresh_ms = 60_000;
    config.write(&root)?;
    let mut client = Client::without_inotify(&root, false)?;
    client.wait_for_watch_failure()?;
    let path = root.join("a.py");
    struct Restore(PathBuf, fs::Permissions);
    impl Drop for Restore {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, self.1.clone());
        }
    }
    let _restore = Restore(path.clone(), fs::metadata(&path)?.permissions());
    fs::write(&path, "def inaccessible_edit():\n    return 29\n")?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o0))?;
    // The second read must fail again: a partial build cannot stamp a marker
    // that makes later callers accept old rows for the configured full minute.
    for _ in 0..2 {
        let response = client.request(
            "tools/call",
            json!({"name":"get_symbol", "arguments":{"name":"before_edit"}}),
        )?;
        assert!(
            response["error"]["message"]
                .as_str()
                .context("expected a freshness error")?
                .contains("freshness unavailable")
        );
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn symlinked_db_paths_coalesce_maintenance_sidecars_and_keep_legacy_writer_lease() -> Result<()> {
    use std::os::unix::fs::symlink;

    let (_dir, root) = fixture()?;
    let target_dir = tempfile::tempdir_in("/tmp")?;
    let alias_dir = tempfile::tempdir_in("/tmp")?;
    let real_db = target_dir.path().join("index.db");
    let alias_db = alias_dir.path().join("alias.db");
    symlink(&real_db, &alias_db)?;

    // Even before the database file exists (dangling symlink), maintenance
    // sidecars coalesce onto the canonical target while the legacy writer lease
    // stays next to the supplied alias path.
    assert_eq!(
        maintenance::refresh_marker_path(&alias_db),
        maintenance::refresh_marker_path(&real_db)
    );
    assert_eq!(
        maintenance::refresh_lease_path(&alias_db),
        maintenance::refresh_lease_path(&real_db)
    );
    assert_eq!(
        maintenance::writer_lease_path(&alias_db),
        alias_db.with_extension("ingest.lock")
    );
    assert_ne!(
        maintenance::writer_lease_path(&alias_db),
        maintenance::writer_lease_path(&real_db)
    );

    let mut config = TsIndexConfig::default();
    config.languages.include = vec!["python".into()];
    config.server.worktree_refresh_ms = 60_000;
    let direct_alias = Runtime::new(root.clone(), alias_db.clone(), config.clone(), vec![]);
    let managed_real = Runtime::new(root.clone(), real_db.clone(), config, vec![]);

    assert_eq!(
        maintenance::watcher_lease_path(&direct_alias)?,
        maintenance::watcher_lease_path(&managed_real)?
    );

    // A refresh recorded through the alias must be reused by the target runtime.
    maintenance::reconcile_if_due(&direct_alias)?;
    fs::write(
        root.join("a.py"),
        "def after_shared_refresh():\n    return 2\n",
    )?;
    maintenance::reconcile_if_due(&managed_real)?;
    let still_old = managed_real.get_symbol(tsindex::index::GetSymbolArgs {
        name: Some("before_edit".into()),
        names: None,
        kind: None,
        file_glob: None,
        repo: None,
        include_body: false,
        context_lines: 0,
        max_body_lines: None,
        limit: Some(10),
        offset: None,
    })?;
    assert_eq!(
        still_old.total, 1,
        "managed runtime did not reuse alias refresh marker"
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn aliased_database_publications_obey_canonical_and_legacy_writer_leases() -> Result<()> {
    use std::os::unix::fs::symlink;

    let (_dir, root) = fixture()?;
    let db_dir = tempfile::tempdir()?;
    let real_dir = db_dir.path().join("real");
    fs::create_dir(&real_dir)?;
    let db = real_dir.join("index.db");
    let link = db_dir.path().join("alias.db");
    symlink(&db, &link)?; // Initially dangling.
    let dir_link = db_dir.path().join("directory-alias");
    symlink(&real_dir, &dir_link)?;
    let parent_alias = dir_link.join("index.db");
    let target_lock = maintenance::writer_lease_path(&db);
    let legacy_lock = maintenance::writer_lease_path(&link);
    for (path, lock, targeted) in [
        (&link, &target_lock, false),
        (&link, &legacy_lock, false),
        (&link, &target_lock, true),
        (&parent_alias, &target_lock, false),
    ] {
        let runtime = Runtime::new(root.clone(), path.clone(), TsIndexConfig::default(), vec![]);
        let held = maintenance::FileLease::acquire(lock, Duration::from_secs(1))?;
        std::thread::scope(|scope| -> Result<()> {
            let (done, completion) = std::sync::mpsc::channel();
            let change = root.join("a.py");
            let writer = scope.spawn(move || {
                let result = if targeted {
                    runtime.update_paths(&[change])
                } else {
                    runtime.build(true, None)
                };
                let _ = done.send(());
                result
            });
            let bypassed = completion.recv_timeout(Duration::from_millis(100)).is_ok();
            drop(held);
            writer.join().unwrap()?;
            assert!(!bypassed, "writer using {path:?} bypassed {lock:?}");
            Ok(())
        })?;
    }

    // Distinct lock names may already share the same inode. Acquiring both
    // open file descriptions would make a lone writer wait for itself.
    fs::remove_file(&legacy_lock)?;
    fs::hard_link(&target_lock, &legacy_lock)?;
    Runtime::new(root, link, TsIndexConfig::default(), vec![]).build(true, None)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn global_git_excludes_scope_watcher_leases_and_freshness_markers() -> Result<()> {
    let (_dir, root) = fixture()?;
    fs::write(root.join("secret.py"), "def secret_fn():\n    return 9\n")?;
    let mut config = TsIndexConfig::default();
    config.languages.include = vec!["python".into()];
    config.server.worktree_refresh_ms = 60_000;
    config.write(&root)?;

    let home = tempfile::tempdir_in("/tmp")?;
    let xdg_excluding = tempfile::tempdir_in("/tmp")?;
    let xdg_plain = tempfile::tempdir_in("/tmp")?;
    fs::create_dir_all(xdg_excluding.path().join("git"))?;
    fs::write(xdg_excluding.path().join("git/ignore"), "secret.py\n")?;

    let mcp_lookup = |xdg: &Path, name: &str| -> Result<Value> {
        use std::io::Write;
        use std::process::{Command, Stdio};
        let mut child = Command::new(env!("CARGO_BIN_EXE_tsindex"))
            .arg("--root")
            .arg(&root)
            .args(["serve", "--mcp"])
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", xdg)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        {
            let stdin = child.stdin.as_mut().unwrap();
            writeln!(
                stdin,
                "{}",
                json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"1"}}})
            )?;
            writeln!(
                stdin,
                "{}",
                json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_symbol","arguments":{"name":name}}})
            )?;
            stdin.flush()?;
        }
        drop(child.stdin.take());
        let output = child.wait_with_output()?;
        anyhow::ensure!(output.status.success(), "mcp server failed");
        let replies: Vec<Value> = std::str::from_utf8(&output.stdout)?
            .lines()
            .map(serde_json::from_str)
            .collect::<std::result::Result<_, _>>()?;
        let reply = replies
            .into_iter()
            .find(|value| value["id"] == 2)
            .context("missing lookup reply")?;
        let text = reply["result"]["content"][0]["text"]
            .as_str()
            .context("missing tool content")?;
        Ok(serde_json::from_str(text)?)
    };

    // First process excludes secret.py and writes a fresh marker scoped to its
    // global gitignore environment.
    assert_eq!(mcp_lookup(xdg_excluding.path(), "before_edit")?["total"], 1);
    assert_eq!(mcp_lookup(xdg_excluding.path(), "secret_fn")?["total"], 0);

    // Second process has a different XDG_CONFIG_HOME (no global exclude) on the
    // same checkout and DB; it must NOT reuse the first process's marker.
    assert_eq!(mcp_lookup(xdg_plain.path(), "secret_fn")?["total"], 1);

    // Going back to the excluding XDG_CONFIG_HOME must NOT reuse the plain
    // process's marker either.
    assert_eq!(mcp_lookup(xdg_excluding.path(), "secret_fn")?["total"], 0);
    Ok(())
}

#[cfg(unix)]
#[test]
fn pruning_and_non_pruning_symlink_aliases_do_not_share_maintenance_state() -> Result<()> {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir_in("/tmp")?;
    let root = dir.path().join("catalog");
    let repo_a = root.join("a");
    let repo_b = root.join("b");
    fs::create_dir_all(&repo_a)?;
    fs::create_dir_all(&repo_b)?;
    fs::write(repo_a.join("a.py"), "def alpha():\n    return 1\n")?;
    fs::write(repo_b.join("b.py"), "def beta():\n    return 2\n")?;

    let mut two_repos = TsIndexConfig::default();
    two_repos.languages.include = vec!["python".into()];
    two_repos.server.worktree_refresh_ms = 60_000;
    two_repos.repos = vec![
        RepoConfig {
            name: "a".into(),
            path: "a".into(),
            languages: vec![],
            ignore: vec![],
        },
        RepoConfig {
            name: "b".into(),
            path: "b".into(),
            languages: vec![],
            ignore: vec![],
        },
    ];
    two_repos.write(&root)?;

    let default_db = db_path(&root);
    let alias_dir = tempfile::tempdir_in("/tmp")?;
    let alias_db = alias_dir.path().join("alias.db");
    symlink(&default_db, &alias_db)?;

    // Build initial two-repo index.
    let initial = Runtime::new(root.clone(), default_db.clone(), two_repos, vec![]);
    initial.build(false, None)?;

    // Remove repo `b` from the catalog.
    let mut one_repo = TsIndexConfig::default();
    one_repo.languages.include = vec!["python".into()];
    one_repo.server.worktree_refresh_ms = 60_000;
    one_repo.repos = vec![RepoConfig {
        name: "a".into(),
        path: "a".into(),
        languages: vec![],
        ignore: vec![],
    }];
    one_repo.write(&root)?;

    let alias_non_pruning = Runtime::new(root.clone(), alias_db.clone(), one_repo.clone(), vec![])
        .with_repo_pruning(false);
    let real_non_pruning = Runtime::new(root.clone(), default_db.clone(), one_repo.clone(), vec![])
        .with_repo_pruning(false);
    let default_pruning = Runtime::new(root.clone(), default_db.clone(), one_repo, vec![]);

    // Compatible symlinked paths still coalesce when pruning policy matches,
    // while pruning and non-pruning runtimes stay separate.
    assert_eq!(
        maintenance::watcher_lease_path(&alias_non_pruning)?,
        maintenance::watcher_lease_path(&real_non_pruning)?
    );
    assert_ne!(
        maintenance::watcher_lease_path(&alias_non_pruning)?,
        maintenance::watcher_lease_path(&default_pruning)?
    );

    // Refresh via the non-pruning `--db` symlink leaves removed repo `b` intact.
    maintenance::reconcile_if_due(&alias_non_pruning)?;
    let lookup_beta = |runtime: &Runtime| -> Result<usize> {
        Ok(runtime
            .get_symbol(tsindex::index::GetSymbolArgs {
                name: Some("beta".into()),
                names: None,
                kind: None,
                file_glob: None,
                repo: None,
                include_body: false,
                context_lines: 0,
                max_body_lines: None,
                limit: Some(10),
                offset: None,
            })?
            .total)
    };
    assert_eq!(lookup_beta(&alias_non_pruning)?, 1);

    // A default pruning runtime must NOT accept the non-pruning alias marker;
    // it reconciles and prunes repo `b`.
    maintenance::reconcile_if_due(&default_pruning)?;
    assert_eq!(
        lookup_beta(&default_pruning)?,
        0,
        "pruning runtime reused non-pruning alias refresh marker"
    );
    Ok(())
}

#[test]
fn equivalent_language_filters_share_watcher_lease_and_refresh_marker() -> Result<()> {
    let (_dir, root) = fixture()?;
    fs::write(root.join("lib.rs"), "pub fn rust_before() {}\n")?;
    let mut config = TsIndexConfig::default();
    config.server.worktree_refresh_ms = 60_000;
    config.write(&root)?;
    let db = db_path(&root);

    let direct_order = Runtime::new(
        root.clone(),
        db.clone(),
        config.clone(),
        vec!["rust".into(), "python".into()],
    );
    let sorted_order = Runtime::new(
        root.clone(),
        db.clone(),
        config.clone(),
        vec!["python".into(), "rust".into()],
    );
    let duplicate_order = Runtime::new(
        root.clone(),
        db.clone(),
        config.clone(),
        vec!["rust".into(), "python".into(), "rust".into()],
    );
    let python_only = Runtime::new(root.clone(), db.clone(), config, vec!["python".into()]);

    assert_eq!(
        maintenance::watcher_lease_path(&direct_order)?,
        maintenance::watcher_lease_path(&sorted_order)?
    );
    assert_eq!(
        maintenance::watcher_lease_path(&direct_order)?,
        maintenance::watcher_lease_path(&duplicate_order)?
    );
    assert_ne!(
        maintenance::watcher_lease_path(&direct_order)?,
        maintenance::watcher_lease_path(&python_only)?
    );

    maintenance::reconcile_if_due(&direct_order)?;
    fs::write(
        root.join("a.py"),
        "def after_shared_lang_refresh():\n    return 2\n",
    )?;
    maintenance::reconcile_if_due(&sorted_order)?;

    let still_old = sorted_order.get_symbol(tsindex::index::GetSymbolArgs {
        name: Some("before_edit".into()),
        names: None,
        kind: None,
        file_glob: None,
        repo: None,
        include_body: false,
        context_lines: 0,
        max_body_lines: None,
        limit: Some(10),
        offset: None,
    })?;
    assert_eq!(
        still_old.total, 1,
        "equivalent sorted language filter did not reuse refresh marker"
    );

    // A genuinely narrower filter must NOT reuse the broader marker.
    maintenance::reconcile_if_due(&python_only)?;
    let refreshed = python_only.get_symbol(tsindex::index::GetSymbolArgs {
        name: Some("after_shared_lang_refresh".into()),
        names: None,
        kind: None,
        file_glob: None,
        repo: None,
        include_body: false,
        context_lines: 0,
        max_body_lines: None,
        limit: Some(10),
        offset: None,
    })?;
    assert_eq!(refreshed.total, 1);
    Ok(())
}

#[cfg(unix)]
#[test]
fn global_git_excludes_scope_freshness_by_matching_directory_for_symlink_aliases() -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::symlink;
    use std::process::{Command, Stdio};

    let dir = tempfile::tempdir_in("/tmp")?;
    let root = dir.path().join("repo");
    fs::create_dir_all(root.join(".git"))?;
    fs::write(root.join("a.py"), "def keep_fn():\n    return 1\n")?;
    fs::write(root.join("secret.py"), "def secret_fn():\n    return 9\n")?;

    let mut config = TsIndexConfig::default();
    config.languages.include = vec!["python".into()];
    config.server.worktree_refresh_ms = 60_000;
    config.write(&root)?;

    let home = tempfile::tempdir_in("/tmp")?;
    let xdg = tempfile::tempdir_in("/tmp")?;
    fs::create_dir_all(xdg.path().join("git"))?;
    fs::write(xdg.path().join("git/ignore"), "/repo/secret.py\n")?;

    let db_dir = tempfile::tempdir_in("/tmp")?;
    let real_db = db_dir.path().join("shared.db");
    let alias_parent = dir.path().join("alias-parent.db");
    let alias_inside = dir.path().join("alias-inside.db");
    let alias_same_cwd = dir.path().join("alias-same-cwd.db");
    symlink(&real_db, &alias_parent)?;
    symlink(&real_db, &alias_inside)?;
    symlink(&real_db, &alias_same_cwd)?;

    // Compatible aliases still share sidecars while preserving the legacy
    // per-spelling writer lease.
    assert_eq!(
        maintenance::refresh_marker_path(&alias_parent),
        maintenance::refresh_marker_path(&alias_inside)
    );
    assert_eq!(
        maintenance::writer_lease_path(&alias_parent),
        alias_parent.with_extension("ingest.lock")
    );
    assert_ne!(
        maintenance::writer_lease_path(&alias_parent),
        maintenance::writer_lease_path(&alias_inside)
    );

    let run_mcp = |cwd: &Path, db: &Path, symbol: &str| -> Result<Value> {
        let mut child = Command::new(env!("CARGO_BIN_EXE_tsindex"))
            .arg("--root")
            .arg(&root)
            .arg("--db")
            .arg(db)
            .args(["serve", "--mcp"])
            .current_dir(cwd)
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", xdg.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        {
            let stdin = child.stdin.as_mut().unwrap();
            writeln!(
                stdin,
                "{}",
                json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"1"}}})
            )?;
            writeln!(
                stdin,
                "{}",
                json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_symbol","arguments":{"name":symbol}}})
            )?;
            stdin.flush()?;
        }
        drop(child.stdin.take());
        let output = child.wait_with_output()?;
        anyhow::ensure!(
            output.status.success(),
            "mcp server failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let replies: Vec<Value> = std::str::from_utf8(&output.stdout)?
            .lines()
            .map(serde_json::from_str)
            .collect::<std::result::Result<_, _>>()?;
        let reply = replies
            .into_iter()
            .find(|value| value["id"] == 2)
            .context("missing lookup reply")?;
        let text = reply["result"]["content"][0]["text"]
            .as_str()
            .context("missing tool content")?;
        Ok(serde_json::from_str(text)?)
    };

    // 1. Parent-directory client anchors `/repo/secret.py` against `dir.path()`
    // and excludes `secret.py`.
    assert_eq!(run_mcp(dir.path(), &alias_parent, "keep_fn")?["total"], 1);
    assert_eq!(run_mcp(dir.path(), &alias_parent, "secret_fn")?["total"], 0);

    // 2. Compatible alias launched from the SAME working directory reuses the
    // parent-directory refresh marker without re-scanning an out-of-band edit.
    fs::write(root.join("a.py"), "def after_edit():\n    return 2\n")?;
    assert_eq!(
        run_mcp(dir.path(), &alias_same_cwd, "keep_fn")?["total"],
        1,
        "compatible same-cwd symlink alias did not reuse refresh marker"
    );
    fs::write(root.join("a.py"), "def keep_fn():\n    return 1\n")?;

    // 3. Client started inside `repo` with a different `--db` symlink must NOT
    // reuse the parent-directory marker and must index `secret_fn`.
    assert_eq!(run_mcp(&root, &alias_inside, "secret_fn")?["total"], 1);

    // 3b. Two direct clients using the exact same `--db` spelling from
    // different matching directories must likewise keep freshness separate.
    assert_eq!(run_mcp(dir.path(), &real_db, "secret_fn")?["total"], 0);
    assert_eq!(run_mcp(&root, &real_db, "secret_fn")?["total"], 1);

    // 4. Refresh again from parent dir (0 hits), then launch an absolute-path
    // client from a deleted working directory: it must succeed (not error on
    // missing CWD) and must not reuse the parent-directory marker because
    // `ignore` skips global excludes when CWD is unavailable.
    assert_eq!(run_mcp(dir.path(), &alias_parent, "secret_fn")?["total"], 0);
    let gone = dir.path().join("deleted-cwd");
    fs::create_dir(&gone)?;
    let mut deleted_cwd_child = Command::new("/bin/sh")
        .arg("-c")
        .arg("cd \"$1\" && rmdir \"$1\" && exec \"$2\" --root \"$3\" --db \"$4\" serve --mcp")
        .arg("sh")
        .arg(&gone)
        .arg(env!("CARGO_BIN_EXE_tsindex"))
        .arg(&root)
        .arg(&alias_inside)
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", xdg.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    {
        let stdin = deleted_cwd_child.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"test","version":"1"}}})
        )?;
        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_symbol","arguments":{"name":"secret_fn"}}})
        )?;
        stdin.flush()?;
    }
    drop(deleted_cwd_child.stdin.take());
    let deleted_out = deleted_cwd_child.wait_with_output()?;
    anyhow::ensure!(
        deleted_out.status.success(),
        "absolute-path MCP launch from deleted cwd failed: {}",
        String::from_utf8_lossy(&deleted_out.stderr)
    );
    let deleted_replies: Vec<Value> = std::str::from_utf8(&deleted_out.stdout)?
        .lines()
        .map(serde_json::from_str)
        .collect::<std::result::Result<_, _>>()?;
    let deleted_reply = deleted_replies
        .into_iter()
        .find(|value| value["id"] == 2)
        .context("missing deleted-cwd lookup reply")?;
    let deleted_payload: Value = serde_json::from_str(
        deleted_reply["result"]["content"][0]["text"]
            .as_str()
            .context("missing deleted-cwd tool content")?,
    )?;
    assert_eq!(deleted_payload["total"], 1);
    Ok(())
}
