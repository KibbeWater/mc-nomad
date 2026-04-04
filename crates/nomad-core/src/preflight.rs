use std::process::Command;

/// Result of checking a single tool/dependency.
#[derive(Debug, Clone)]
pub struct ToolCheck {
    pub name: String,
    pub available: bool,
    pub version: Option<String>,
    pub path: Option<String>,
    pub error: Option<String>,
}

impl ToolCheck {
    fn ok(name: impl Into<String>, version: String, path: Option<String>) -> Self {
        Self {
            name: name.into(),
            available: true,
            version: Some(version),
            path,
            error: None,
        }
    }

    fn missing(name: impl Into<String>, error: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            available: false,
            version: None,
            path: None,
            error: Some(error.into()),
        }
    }
}

/// Check if `java` is available and return its version.
pub fn check_java() -> ToolCheck {
    match Command::new("java").arg("-version").output() {
        Ok(output) => {
            // java -version writes to stderr
            let text = String::from_utf8_lossy(&output.stderr);
            let version = text
                .lines()
                .next()
                .unwrap_or("")
                .to_string();
            let path = resolve_path("java");
            ToolCheck::ok("java", version, path)
        }
        Err(e) => ToolCheck::missing("java", format!("not found: {e}")),
    }
}

/// Check if `rsync` is available and return its version.
pub fn check_rsync(binary: &str) -> ToolCheck {
    match Command::new(binary).arg("--version").output() {
        Ok(output) => {
            let text = String::from_utf8_lossy(&output.stdout);
            let version = text
                .lines()
                .next()
                .unwrap_or("")
                .to_string();
            let path = resolve_path(binary);
            ToolCheck::ok("rsync", version, path)
        }
        Err(e) => ToolCheck::missing("rsync", format!("{binary} not found: {e}")),
    }
}

/// Check if `protoc` is available (build-time dependency).
pub fn check_protoc() -> ToolCheck {
    match Command::new("protoc").arg("--version").output() {
        Ok(output) => {
            let text = String::from_utf8_lossy(&output.stdout);
            let version = text.trim().to_string();
            let path = resolve_path("protoc");
            ToolCheck::ok("protoc", version, path)
        }
        Err(e) => ToolCheck::missing("protoc", format!("not found: {e}")),
    }
}

/// Check TCP connectivity to a host:port (e.g. Velocity plugin, RCON).
pub fn check_tcp_port(name: &str, addr: &str) -> ToolCheck {
    use std::net::{TcpStream, ToSocketAddrs};
    use std::time::Duration;

    match addr.to_socket_addrs() {
        Ok(mut addrs) => {
            if let Some(sock_addr) = addrs.next() {
                match TcpStream::connect_timeout(&sock_addr, Duration::from_secs(2)) {
                    Ok(_) => ToolCheck::ok(name, format!("reachable at {addr}"), None),
                    Err(e) => ToolCheck::missing(name, format!("{addr}: {e}")),
                }
            } else {
                ToolCheck::missing(name, format!("{addr}: could not resolve"))
            }
        }
        Err(e) => ToolCheck::missing(name, format!("{addr}: {e}")),
    }
}

/// Run all checks relevant to the coordinator node.
pub fn coordinator_checks(
    rsync_binary: &str,
    velocity_addr: &str,
    rcon_addr: &str,
) -> Vec<ToolCheck> {
    vec![
        check_java(),
        check_rsync(rsync_binary),
        check_protoc(),
        check_tcp_port("velocity-plugin", velocity_addr),
        check_tcp_port("rcon", rcon_addr),
    ]
}

/// Run coordinator checks excluding RCON (for when MC is running on the agent).
pub fn coordinator_base_checks(rsync_binary: &str, velocity_addr: &str) -> Vec<ToolCheck> {
    vec![
        check_java(),
        check_rsync(rsync_binary),
        check_protoc(),
        check_tcp_port("velocity-plugin", velocity_addr),
    ]
}

/// Run all checks relevant to the agent node.
pub fn agent_checks(rsync_binary: &str, coordinator_addr: &str) -> Vec<ToolCheck> {
    vec![
        check_java(),
        check_rsync(rsync_binary),
        check_tcp_port("coordinator", coordinator_addr),
    ]
}

/// Resolve the full path of a binary using `which`/`where`.
fn resolve_path(binary: &str) -> Option<String> {
    let cmd = if cfg!(windows) { "where" } else { "which" };
    Command::new(cmd)
        .arg(binary)
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                Some(
                    String::from_utf8_lossy(&o.stdout)
                        .lines()
                        .next()
                        .unwrap_or("")
                        .trim()
                        .to_string(),
                )
            } else {
                None
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_check_ok_constructor() {
        let check = ToolCheck::ok("test-tool", "1.0.0".to_string(), Some("/usr/bin/test".to_string()));
        assert!(check.available);
        assert_eq!(check.name, "test-tool");
        assert_eq!(check.version.as_deref(), Some("1.0.0"));
        assert_eq!(check.path.as_deref(), Some("/usr/bin/test"));
        assert!(check.error.is_none());
    }

    #[test]
    fn tool_check_missing_constructor() {
        let check = ToolCheck::missing("test-tool", "not found");
        assert!(!check.available);
        assert_eq!(check.name, "test-tool");
        assert!(check.version.is_none());
        assert!(check.path.is_none());
        assert_eq!(check.error.as_deref(), Some("not found"));
    }

    #[test]
    fn check_tcp_port_unreachable() {
        let check = check_tcp_port("test", "127.0.0.1:19999");
        assert!(!check.available);
        assert!(check.error.is_some());
    }

    #[test]
    fn check_tcp_port_invalid_addr() {
        let check = check_tcp_port("test", "not-a-valid-addr");
        assert!(!check.available);
        assert!(check.error.is_some());
    }
}
