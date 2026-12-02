use std::fs;
use std::path::Path;
use std::sync::{Barrier, mpsc};
use std::time::Duration;

use anyhow::Result;
use tsindex::config::{TsIndexConfig, db_path};
use tsindex::index::{ReplaceSymbolArgs, Runtime};
use tsindex::maintenance::{FileLease, writer_lease_path};

#[test]
fn parallel_replacements_wait_for_the_checkout_writer_and_preserve_both_edits() -> Result<()> {
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/source-write-fixtures");
    fs::create_dir_all(&artifacts)?;
    let directory = tempfile::tempdir_in(artifacts)?;
    let root = directory.path().canonicalize()?;
    let source = root.join("module.py");
    fs::write(
        &source,
        "def first():\n    return 1\n\ndef second():\n    return 2\n",
    )?;
    let runtime = Runtime::new(
        root.clone(),
        db_path(&root),
        TsIndexConfig::default(),
        vec![],
    );
    let held = FileLease::acquire(writer_lease_path(&runtime.db_path), Duration::from_secs(1))?;
    replace_concurrently([(&runtime, "module.py"), (&runtime, "module.py")], || {
        drop(held)
    })?;
    assert_eq!(
        fs::read_to_string(source)?,
        "def first():\n    return 10\n\ndef second():\n    return 20\n"
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn catalogs_with_distinct_databases_or_aliases_edit_the_current_source_inode() -> Result<()> {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir()?;
    let root = directory.path().canonicalize()?;
    let nested = root.join("nested");
    fs::create_dir(&nested)?;
    let source = nested.join("module.py");
    let db = root.join("first.db");
    fs::File::create(&db)?;
    let alias = root.join("alias.db");
    symlink(&db, &alias)?;

    for other_db in [root.join("second.db"), alias] {
        let outer = Runtime::new(root.clone(), db.clone(), TsIndexConfig::default(), vec![]);
        let inner = Runtime::new(nested.clone(), other_db, TsIndexConfig::default(), vec![]);
        let original = "def first():\n    return 1\n\ndef second():\n    return 2\n";
        fs::write(&source, original)?;
        let held = fs::File::open(&source)?;
        held.lock()?;
        replace_concurrently(
            [(&outer, "nested/module.py"), (&inner, "module.py")],
            || {
                // Model the preceding editor publishing while both writers wait on
                // its old inode. Their replies must include the previous publication.
                let staged = nested.join("staged.py");
                fs::write(&staged, format!("# previous edit\n{original}")).unwrap();
                fs::rename(staged, &source).unwrap();
                drop(held);
            },
        )?;
        assert_eq!(
            fs::read_to_string(&source)?,
            "# previous edit\ndef first():\n    return 10\n\ndef second():\n    return 20\n"
        );
    }
    Ok(())
}

fn replace_concurrently(edits: [(&Runtime, &str); 2], release: impl FnOnce()) -> Result<()> {
    let ready = Barrier::new(3);
    let (send, receive) = mpsc::channel();
    let (escaped, outcomes) = std::thread::scope(|scope| {
        let mut workers = Vec::new();
        for ((runtime, file), (name, value)) in
            edits.into_iter().zip([("first", 10), ("second", 20)])
        {
            let send = send.clone();
            let ready = &ready;
            workers.push(scope.spawn(move || {
                ready.wait();
                let result = runtime.replace_symbol(ReplaceSymbolArgs {
                    file: file.into(),
                    name: name.into(),
                    new_body: format!("def {name}():\n    return {value}"),
                    repo: None,
                    kind: None,
                    qualified: None,
                    row: None,
                });
                send.send(()).unwrap();
                result
            }));
        }
        ready.wait();
        let escaped = receive.recv_timeout(Duration::from_millis(200)).is_ok();
        release();
        let outcomes = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>();
        (escaped, outcomes)
    });
    assert!(
        !escaped,
        "a source replacement bypassed the held edit or ingestion lock"
    );
    for outcome in outcomes {
        outcome?;
    }
    Ok(())
}
