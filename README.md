# mc-nomad

A two-node failover system that automatically migrates a Minecraft server between a homelab (always-on, limited resources) and a main PC (powerful, intermittently available). Players connect to a single stable address and experience seamless transitions with minimal downtime.

## How it works

```
Players → Velocity Proxy (homelab:25565) → Active MC Server (homelab or PC)
```

1. **Homelab is always on**, running the Minecraft server by default
2. **When a powerful PC comes online**, the agent connects to the coordinator and triggers a migration — the world is synced via rsync, the server starts on the PC, and Velocity routes players to it
3. **When the PC shuts down** (gracefully or not), the system migrates back to the homelab automatically
4. **Players see a brief disconnect** (~10-30s) during migration and auto-reconnect — no DNS changes, no re-joining a different address

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                    HOMELAB (always-on)               │
│                                                      │
│  ┌──────────────┐  ┌───────────────┐  ┌───────────┐ │
│  │   Velocity   │  │  Coordinator  │  │ MC Server │ │
│  │   Proxy      │◄─┤  (Rust)       ├──┤ (fallback)│ │
│  │  :25565      │  │  gRPC :9800   │  │  :25566   │ │
│  └──────────────┘  └───────┬───────┘  └───────────┘ │
└────────────────────────────┼────────────────────────┘
                             │ gRPC (bidirectional stream)
                             │ rsync over SSH
┌────────────────────────────┼────────────────────────┐
│                    MAIN PC (intermittent)             │
│                            │                         │
│                    ┌───────┴───────┐  ┌───────────┐ │
│                    │    Agent      │  │ MC Server │ │
│                    │    (Rust)     ├──┤ (primary) │ │
│                    │              │  │  :25565   │ │
│                    └──────────────┘  └───────────┘ │
└─────────────────────────────────────────────────────┘
```

## State Machine

| State | Description |
|---|---|
| `HOMELAB_ACTIVE` | Steady state — MC running on homelab |
| `MIGRATING_TO_PC` | Handoff in progress to the main PC |
| `PC_ACTIVE` | Steady state — MC running on main PC |
| `MIGRATING_TO_HOMELAB` | Handoff in progress back to homelab |
| `DEGRADED` | Error state — manual intervention needed |

## Project Structure

This is a Rust monorepo with a Java Velocity plugin:

```
mc-nomad/
├── crates/
│   ├── nomad-proto/          # gRPC/protobuf definitions & codegen
│   ├── nomad-core/           # State machine, config, events, errors
│   ├── nomad-rcon/           # Async Minecraft RCON client
│   ├── nomad-proxy/          # Velocity plugin management client
│   ├── nomad-sync/           # rsync orchestration, snapshots, link-speed
│   ├── nomad-process/        # Cross-platform MC process manager
│   ├── nomad-plugin/         # Plugin system (trait-based) + built-ins
│   ├── nomad-notify/         # Webhook & Seq notification clients
│   ├── nomad-coordinator/    # Coordinator binary
│   ├── nomad-agent/          # Agent binary
│   └── nomad-cli/            # CLI tool
├── velocity-plugin/          # Java Velocity proxy plugin
├── proto/                    # Protobuf service definitions
└── config/                   # Example configuration files
```

## Building

### Requirements

- Rust 1.80+ (stable)
- `protoc` (Protocol Buffers compiler)
- Java 17+ and Gradle (for the Velocity plugin)

### Rust workspace

```bash
cargo build            # Build all crates
cargo test             # Run all tests
cargo build --release  # Release build
```

### Velocity plugin

```bash
cd velocity-plugin
./gradlew build
# Output: build/libs/nomad-velocity-plugin-0.1.0.jar
```

## Configuration

### Coordinator (`coordinator.toml`)

```toml
[general]
state_file = "/var/lib/mc-nomad/state.json"

[proxy]
velocity_command_addr = "127.0.0.1:9802"

[grpc]
agent_listen = "0.0.0.0:9800"
control_listen = "127.0.0.1:9801"

[minecraft]
server_dir = "/opt/minecraft/server"
start_command = "java -Xmx12G -jar server.jar --nogui"
rcon_port = 25575
rcon_password = "changeme"

[agent]
heartbeat_timeout_secs = 15

[sync]
rsync_binary = "rsync"
ssh_key = "/home/mc/.ssh/id_ed25519"
periodic_sync_interval_secs = 300
max_retries = 3
exclude = ["*.log", "crash-reports/"]
```

### Agent (`agent.toml`)

```toml
[general]
coordinator_address = "homelab.local:9800"

[minecraft]
server_dir = "C:\\Minecraft\\server"
start_command = "java -Xmx48G -jar server.jar --nogui"
rcon_port = 25575
rcon_password = "changeme"

[sync]
rsync_binary = "C:\\Program Files\\cwRsync\\bin\\rsync.exe"
```

## CLI Usage

```bash
nomad-cli status                 # Show current system state
nomad-cli migrate homelab        # Force migration to homelab
nomad-cli migrate pc             # Force migration to PC
nomad-cli sync                   # Force a sync operation
nomad-cli events --limit 50      # Show recent events
```

## Features

- **Velocity Proxy integration** — players connect to a single address; backend switching is handled by Velocity with seamless player redirection
- **gRPC bidirectional streaming** — agent-coordinator communication over a persistent connection with heartbeat monitoring
- **rsync world sync** — delta-based file transfer over SSH, periodic background sync to minimize data loss
- **Cross-platform** — coordinator targets Linux, agent supports both Linux and Windows
- **RCON integration** — `save-all` before sync, `stop` for graceful shutdown, `say` for player notifications
- **Plugin system** — trait-based compiled plugins for extending behavior at lifecycle hook points
- **Discord webhooks** — built-in plugin for migration/error notifications
- **Seq logging** — structured CLEF-format log ingestion for centralized observability
- **Link-speed measurement** — measure node-to-node throughput to estimate sync times
- **Rolling snapshots** — compressed backups of the last N successful syncs for disaster recovery
- **Crash recovery** — state persisted to disk; coordinator resumes correctly after restart

## License

MIT
