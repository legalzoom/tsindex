use std::process::{Child, ChildStdin, Command, Stdio};

use anyhow::Result;

unsafe extern "C" {
    fn tsindex_has_graphical_session() -> bool;
    fn tsindex_show_menu_bar_icon(png: *const u8, len: usize);
}

pub(super) fn start() -> Result<Option<ChildStdin>> {
    // This query does not initialize AppKit in the supervisor.
    if std::env::var("TSINDEX_NO_MENU_BAR_ICON").as_deref() == Ok("1")
        || !unsafe { tsindex_has_graphical_session() }
    {
        return Ok(None);
    }
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["daemon", "menu-bar-icon"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null());
    super::fds::prepare_exec(&mut command, None)?;
    let mut child = command.spawn()?;
    let lifetime = child.stdin.take();
    // Reap the helper even if AppKit exits while the daemon is still running.
    let mut child = KillOnDrop(Some(child));
    std::thread::Builder::new()
        .name("tsindex-menu-bar-reaper".into())
        .spawn(move || {
            if let Some(mut process) = child.0.take() {
                let _ = process.wait();
            }
        })?;
    Ok(lifetime)
}

// If starting the reaper fails, dropping its closure must not leave a child.
struct KillOnDrop(Option<Child>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub(crate) fn show() {
    let png = include_bytes!("../../assets/tsindex-logo.png");
    // Called by the helper's CLI entry point on the main thread. The embedded
    // bytes are valid for the lifetime of the process.
    unsafe { tsindex_show_menu_bar_icon(png.as_ptr(), png.len()) }
}
