use tokio::process::Command;

pub fn configure_process(cmd: &mut Command) {
    // Create a new process group so we can signal the whole group
    use std::os::unix::process::CommandExt;
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
}

pub async fn graceful_shutdown(pid: u32) {
    // Send SIGTERM to the process group
    unsafe {
        libc::kill(-(pid as i32), libc::SIGTERM);
    }
}
