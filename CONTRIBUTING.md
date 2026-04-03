# Contributing to mc-nomad

## Prerequisites

- **Rust** 1.80+ (stable) — `rustup update stable`
- **protoc** — Protocol Buffers compiler ([install](https://grpc.io/docs/protoc-installation/))
- **Java 17+** — for the Velocity plugin and MC servers
- **rsync** — for sync tests (`pacman -S rsync`, `brew install rsync`, or cwRsync on Windows)

## Building

```bash
cargo build              # Debug build
cargo build --release    # Release build
cargo test               # Run all tests
cargo clippy             # Lint
cargo fmt --check        # Format check
```

### Velocity plugin

```bash
cd velocity-plugin
./gradlew build
# Output: build/libs/nomad-velocity-plugin-0.1.0.jar
```

## Project layout

```
crates/
  nomad-proto/        Protobuf/gRPC codegen (build.rs)
  nomad-core/         State machine, config, events, errors
  nomad-rcon/         Async MC RCON client
  nomad-proxy/        Velocity plugin management client
  nomad-sync/         rsync orchestration, snapshots, link-speed
  nomad-process/      Cross-platform MC process manager
  nomad-plugin/       Plugin trait + registry + built-in plugins
  nomad-notify/       Webhook & Seq notification clients
  nomad-coordinator/  Coordinator binary
  nomad-agent/        Agent binary
  nomad-cli/          CLI binary
velocity-plugin/      Java Velocity proxy plugin
proto/                Protobuf service definitions
config/               Example and testing configurations
example/              Pre-configured server files with auto-download scripts
```

## Testing

### Example servers (fastest way to get running)

The `example/` directory has pre-configured Velocity, homelab, and PC server
setups with start scripts that auto-download Paper/Velocity JARs:

```bash
# Terminal 1: Velocity proxy (:25565)
cd example/velocity && bash start.sh       # or start.bat on Windows

# Terminal 2: Homelab MC server (:25566)
cd example/homelab-server && bash start.sh

# Terminal 3: Coordinator
cargo run --bin nomad-coordinator -- -c config/testing/loopback/coordinator.toml

# Terminal 4: Agent (triggers migration)
cargo run --bin nomad-agent -- -c config/testing/loopback/agent.toml

# Terminal 5: Check status
cargo run --bin nomad-cli -- status
```

The start scripts accept env vars: `MC_VERSION=1.21.4`, `MEMORY=2G`,
`VELOCITY_VERSION=3.4.0-SNAPSHOT`. See `example/README.md` for the full port
map and setup details.

### Testing scenarios

Configs in `config/testing/` cover different levels of integration:

| Scenario | What it tests | MC server needed? |
|---|---|---|
| `grpc-only` | Handshake, heartbeats, state transitions, error paths | No |
| `loopback` | Full migration flow on a single machine | Yes (two instances) |
| `lan` | Realistic two-machine setup | Yes |

### Quick start — gRPC only (no MC server)

```bash
mkdir -p test-env

# Terminal 1
cargo run --bin nomad-coordinator -- -c config/testing/grpc-only/coordinator.toml

# Terminal 2
cargo run --bin nomad-agent -- -c config/testing/grpc-only/agent.toml

# Terminal 3
cargo run --bin nomad-cli -- status
```

The coordinator will attempt migration, fail at RCON (no server), and enter
DEGRADED — this is correct and validates the full error handling path.

### What to look for

When the agent connects, the coordinator should log:
```
Agent hello received
Starting migration: Homelab → PC
Sending save-all flush via RCON
Rsync complete
PC MC server is ready
Migration complete: now PC_ACTIVE
```

When the agent disconnects:
```
Agent disconnected
Starting migration: PC → Homelab
Homelab MC server started
Migration complete: now HOMELAB_ACTIVE
```

## Architecture notes

### State machine

All state transitions go through `CoordinatorState::transition()` which
validates against the state machine, persists to disk, and dispatches plugin
hooks in a single call.

### gRPC protocol

Agent <-> Coordinator uses a single bidirectional streaming RPC
(`AgentService::Channel`). Heartbeats flow upstream, commands flow downstream.
Stream breakage = agent loss detection.

CLI -> Coordinator uses unary RPCs on a separate port (`ControlService`).

### Adding a plugin

1. Create a struct implementing `nomad_plugin::hooks::Plugin`
2. Register it in the coordinator's `main.rs` via `registry.register(Box::new(YourPlugin::new()))`
3. Pattern-match on the `HookPoint` variants you care about in `on_event()`

See `crates/nomad-plugin/src/builtin/webhook.rs` for a complete example.

### Protobuf changes

Edit files in `proto/nomad/v1/`, then rebuild — `nomad-proto`'s `build.rs`
runs `tonic-build` automatically.
