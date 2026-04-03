# Testing Configurations

Configs for different testing scenarios. Copy and modify as needed.

## Scenarios

### `loopback/` — Single machine, everything on localhost
Both coordinator and agent on the same machine with two separate MC server
directories. Good for testing the full migration flow without needing two
physical machines. Rsync copies between local directories.

```bash
# Terminal 1
cargo run --bin nomad-coordinator -- -c config/testing/loopback/coordinator.toml

# Terminal 2
cargo run --bin nomad-agent -- -c config/testing/loopback/agent.toml

# Terminal 3
cargo run --bin nomad-cli -- status
```

### `grpc-only/` — No MC server needed
Tests gRPC handshake, heartbeats, and state machine transitions only. The
coordinator will attempt RCON/rsync and fail (entering DEGRADED state) which
is correct behavior — validates the error handling path.

```bash
# Terminal 1
cargo run --bin nomad-coordinator -- -c config/testing/grpc-only/coordinator.toml

# Terminal 2
cargo run --bin nomad-agent -- -c config/testing/grpc-only/agent.toml
```

### `lan/` — Two machines on the same network
Realistic setup with placeholder IPs. Edit the addresses and paths to match
your environment. Requires SSH key auth and rsync on both machines.
