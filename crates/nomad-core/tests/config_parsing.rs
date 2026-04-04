use nomad_core::config::{AgentNodeConfig, CoordinatorConfig, ResolvedFilter, SyncConfig};

#[test]
fn parse_coordinator_example_toml() {
    let toml_str = std::fs::read_to_string("../../config/coordinator.example.toml")
        .expect("coordinator.example.toml should exist");
    let config: CoordinatorConfig =
        toml::from_str(&toml_str).expect("should parse coordinator config");

    // Verify key fields are populated
    assert!(!config.grpc.agent_listen.is_empty());
    assert!(!config.grpc.control_listen.is_empty());
    assert!(!config.proxy.velocity_command_addr.is_empty());
    assert!(!config.minecraft.start_command.is_empty());
    assert!(config.minecraft.rcon_port > 0);
    assert!(config.agent.heartbeat_timeout_secs > 0);
}

#[test]
fn parse_agent_example_toml() {
    let toml_str = std::fs::read_to_string("../../config/agent.example.toml")
        .expect("agent.example.toml should exist");
    let config: AgentNodeConfig = toml::from_str(&toml_str).expect("should parse agent config");

    assert!(!config.general.coordinator_address.is_empty());
    assert!(!config.minecraft.start_command.is_empty());
    assert!(config.minecraft.rcon_port > 0);
}

#[test]
fn coordinator_config_minimal_toml() {
    let toml_str = r#"
[general]
state_file = "/tmp/state.json"

[proxy]
velocity_command_addr = "127.0.0.1:25577"

[grpc]
agent_listen = "0.0.0.0:9800"
control_listen = "127.0.0.1:9801"

[minecraft]
server_dir = "/opt/mc"
start_command = "java -jar server.jar"
rcon_port = 25575
rcon_password = "test"

[agent]
heartbeat_timeout_secs = 15

[sync]
rsync_binary = "rsync"
remote_server_dir = "/opt/mc"
"#;
    let config: CoordinatorConfig =
        toml::from_str(toml_str).expect("should parse minimal config");
    // Defaults should be applied
    assert_eq!(config.minecraft.server_port, 25565);
    assert_eq!(config.minecraft.save_timeout_secs, 60);
    assert!(!config.snapshots.enabled);
    assert_eq!(config.logging.level, "info");
}

#[test]
fn filter_resolution_from_toml() {
    let toml_str = r#"
rsync_binary = "rsync"
remote_server_dir = "/opt/mc"
remote_host = "user@pc"

[filter]
mode = "include"
patterns = ["world/", "plugins/"]
"#;
    let config: SyncConfig = toml::from_str(toml_str).expect("should parse sync config");
    match config.resolve_filter() {
        ResolvedFilter::Include(patterns) => {
            assert_eq!(patterns, vec!["world/", "plugins/"]);
        }
        ResolvedFilter::Exclude(_) => panic!("expected Include filter"),
    }
}

#[test]
fn filter_resolution_exclude_from_toml() {
    let toml_str = r#"
rsync_binary = "rsync"
remote_server_dir = "/opt/mc"
exclude = ["custom.txt"]

[filter]
mode = "exclude"
patterns = ["extra.yml"]
"#;
    let config: SyncConfig = toml::from_str(toml_str).expect("should parse sync config");
    match config.resolve_filter() {
        ResolvedFilter::Exclude(patterns) => {
            // Should have defaults + legacy + advanced
            assert!(patterns.contains(&"server.properties".to_string()));
            assert!(patterns.contains(&"custom.txt".to_string()));
            assert!(patterns.contains(&"extra.yml".to_string()));
        }
        ResolvedFilter::Include(_) => panic!("expected Exclude filter"),
    }
}
