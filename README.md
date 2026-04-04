# mc-nomad

[![CI](https://github.com/KibbeWater/mc-nomad/actions/workflows/ci.yml/badge.svg)](https://github.com/KibbeWater/mc-nomad/actions/workflows/ci.yml)

**Automatic Minecraft server failover between two machines.**

Run your Minecraft server on a powerful PC when it's available, and seamlessly fall back to an always-on homelab when it's not. Players connect to a single address and never need to change anything — migrations happen automatically with ~10-30s of downtime.

## Why?

If you have a beefy gaming PC that isn't always on, and a modest homelab that is, you've probably wished you could get the best of both: the PC's power when you're around, and the homelab's reliability when you're not. mc-nomad does exactly that — it watches for your PC to come online, migrates the world over, and routes players to it. When the PC shuts down, everything moves back automatically.

## How It Works

```
Players --> Velocity Proxy (homelab:25565) --> Active MC Server (homelab or PC)
```

1. **Homelab runs by default** — the Minecraft server is always available here
2. **PC comes online** — the agent connects, the world syncs via rsync, the server starts on the PC, and Velocity reroutes players
3. **PC shuts down** — the system detects the disconnect and migrates back to the homelab
4. **Players auto-reconnect** — no DNS changes, no new server address, just a brief disconnect

## Installation

### Download from Releases (recommended)

Grab the latest binaries from the [Releases page](https://github.com/KibbeWater/mc-nomad/releases):

| File | Contents |
|---|---|
| `mc-nomad-linux-x86_64.tar.gz` | `nomad-coordinator`, `nomad-agent`, `nomad-cli` + example configs |
| `mc-nomad-windows-x86_64.zip` | Same, `.exe` versions |
| `nomad-velocity-plugin-*.jar` | Velocity proxy plugin |

**Linux (homelab):**

```bash
tar -xzf mc-nomad-linux-x86_64.tar.gz
sudo mv nomad-coordinator nomad-cli /usr/local/bin/
```

**Windows (PC):**

Extract the zip and place `nomad-agent.exe` somewhere permanent (e.g. `C:\mc-nomad\`).

### Build from Source

Requires [Rust 1.80+](https://rustup.rs/), [`protoc`](https://grpc.io/docs/protoc-installation/), [Java 17+](https://adoptium.net/), and Gradle.

```bash
# Rust binaries
cargo build --release

# Velocity plugin
cd velocity-plugin && gradle build
# -> build/libs/nomad-velocity-plugin-0.1.0.jar
```

## Quick Start

### Prerequisites

- [Velocity Proxy](https://papermc.io/software/velocity) on the homelab
- `rsync` on both machines (Linux: usually preinstalled; Windows: [cwRsync](https://itefix.net/cwrsync))
- SSH access from the homelab to the PC (for rsync)

### 1. Configure

Copy the example configs and adjust for your setup:

```bash
cp config/coordinator.example.toml coordinator.toml   # Homelab
cp config/agent.example.toml agent.toml               # PC
```

**Homelab** (`coordinator.toml`):

```toml
[general]
state_file = "/var/lib/mc-nomad/state.json"

[proxy]
velocity_command_addr = "127.0.0.1:9802"

[grpc]
agent_listen = "0.0.0.0:9800"       # Agent connects here
control_listen = "127.0.0.1:9801"   # CLI connects here

[minecraft]
server_dir = "/opt/minecraft/server"
start_command = "java -Xmx12G -jar server.jar --nogui"
rcon_port = 25575
rcon_password = "changeme"

[agent]
heartbeat_timeout_secs = 15
migration_warning_secs = 300    # seconds to warn players before migration

[sync]
rsync_binary = "rsync"
remote_server_dir = "/opt/minecraft/server"   # MC dir on the PC
remote_host = "user@192.168.1.50"
ssh_key = "/home/mc/.ssh/id_ed25519"
periodic_sync_interval_secs = 300
max_retries = 3
```

**PC** (`agent.toml`):

```toml
[general]
coordinator_address = "homelab.local:9800"
# shutdown_timeout_secs = 30  # time budget for graceful shutdown

[minecraft]
server_dir = "C:\\Minecraft\\server"
start_command = "java -Xmx48G -jar server.jar --nogui"
rcon_port = 25575
rcon_password = "changeme"

[sync]
rsync_binary = "C:\\Program Files\\cwRsync\\bin\\rsync.exe"
```

### 2. Deploy

1. Install the Velocity plugin JAR into your Velocity proxy's `plugins/` folder
2. Start the coordinator on the homelab: `./nomad-coordinator -c coordinator.toml`
3. Start the agent on the PC: `./nomad-agent -c agent.toml`

The coordinator starts the homelab MC server immediately. When the agent connects, migration happens automatically.

#### Coordinator as a systemd service (Linux)

```bash
sudo mkdir -p /etc/mc-nomad
sudo cp coordinator.toml /etc/mc-nomad/coordinator.toml
```

Create `/etc/systemd/system/mc-nomad-coordinator.service`:

```ini
[Unit]
Description=mc-nomad Coordinator
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=mc
ExecStart=/usr/local/bin/nomad-coordinator -c /etc/mc-nomad/coordinator.toml
Restart=on-failure
RestartSec=5
KillMode=mixed
KillSignal=SIGTERM
TimeoutStopSec=120

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now mc-nomad-coordinator
```

#### Agent autostart on Windows

1. Press `Win+R`, type `shell:startup`, and press Enter
2. Create a shortcut in the folder that opened, pointing to:
   ```
   "C:\path\to\nomad-agent.exe" -c "C:\path\to\agent.toml"
   ```
3. Right-click the shortcut > Properties > set **Run** to **Minimized**

The agent will start automatically when you log in. When your PC shuts down, the coordinator detects the lost heartbeat and migrates back to the homelab.

Alternatively, to run as a Windows service, use [NSSM](https://nssm.cc/):

```powershell
nssm install mc-nomad-agent "C:\path\to\nomad-agent.exe" "-c C:\path\to\agent.toml"
nssm set mc-nomad-agent Start SERVICE_AUTO_START
nssm set mc-nomad-agent AppStopMethodConsole 30000
nssm set mc-nomad-agent AppStopMethodWindow 30000
nssm set mc-nomad-agent AppStopMethodThreads 30000
nssm start mc-nomad-agent
```

NSSM sends a console ctrl event on stop, giving the agent up to 30 seconds to save the world and shut down the MC server before escalating.

### 3. Manage

```bash
nomad-cli status              # Show current state
nomad-cli migrate homelab     # Force migration to homelab
nomad-cli migrate pc          # Force migration to PC
nomad-cli sync                # Trigger a manual sync
nomad-cli events --limit 50   # View recent events
```

## Sync Filtering

By default, server-specific files are excluded from sync so each machine keeps its own config:

`server.properties`, `eula.txt`, `session.lock`, `*.log`, `logs/`, `crash-reports/`

You can customize this with advanced filter options in `coordinator.toml`:

```toml
[sync]
# Add extra excludes on top of defaults
exclude = ["my-custom-file.txt"]

# Or disable defaults and manage the list yourself
# no_default_excludes = true

# Or switch to whitelist mode — ONLY sync these patterns
# [sync.filter]
# mode = "include"
# patterns = ["world/", "world_nether/", "world_the_end/", "plugins/"]
```

## Architecture

```
+---------------------------------------------------------+
|                   HOMELAB (always-on)                    |
|                                                         |
|  +------------+   +---------------+   +---------------+ |
|  |  Velocity  |   | Coordinator   |   |   MC Server   | |
|  |   Proxy    |<--| (Rust)        |-->|  (fallback)   | |
|  |  :25565    |   | gRPC :9800    |   |    :25566     | |
|  +------------+   +-------+-------+   +---------------+ |
+--------------------------+|+----------------------------+
                           ||| gRPC + rsync over SSH
+--------------------------+|+----------------------------+
|                  MAIN PC (intermittent)                  |
|                          |||                             |
|                   +------+v+------+   +---------------+ |
|                   |     Agent     |   |   MC Server   | |
|                   |    (Rust)     |-->|   (primary)   | |
|                   +---------------+   +---------------+ |
+---------------------------------------------------------+
```

| State | Description |
|---|---|
| `HOMELAB_ACTIVE` | Steady state — MC running on homelab |
| `MIGRATING_TO_PC` | Handoff in progress to the PC |
| `PC_ACTIVE` | Steady state — MC running on PC |
| `MIGRATING_TO_HOMELAB` | Handoff in progress back to homelab |
| `DEGRADED` | Error state — needs manual intervention |

## Features

- **Single player-facing address** — Velocity Proxy handles backend switching transparently
- **Automatic migration** — no manual steps; PC on = migrate there, PC off = migrate back
- **rsync delta sync** — only changed blocks transfer over SSH, with periodic background sync
- **Cross-platform** — coordinator runs on Linux, agent supports Linux and Windows
- **Graceful shutdown** — player warnings, `save-all`, world sync before any transition
- **Rolling snapshots** — compressed backups of the last N syncs for disaster recovery
- **Discord notifications** — built-in webhook plugin for migration and error alerts
- **Structured logging** — optional Seq integration for centralized observability
- **CLI control** — force migrations, trigger syncs, inspect state
- **Plugin system** — extend behavior at lifecycle hooks with compiled Rust plugins
- **Crash recovery** — state persisted to disk; coordinator resumes correctly after restart

## Project Structure

```
mc-nomad/
+-- crates/
|   +-- nomad-coordinator/    # Coordinator binary (homelab)
|   +-- nomad-agent/          # Agent binary (PC)
|   +-- nomad-cli/            # CLI tool
|   +-- nomad-core/           # State machine, config, shared types
|   +-- nomad-sync/           # rsync orchestration & snapshots
|   +-- nomad-rcon/           # Async Minecraft RCON client
|   +-- nomad-proxy/          # Velocity plugin client
|   +-- nomad-process/        # Cross-platform process manager
|   +-- nomad-plugin/         # Plugin system & built-in plugins
|   +-- nomad-notify/         # Webhook & Seq notifications
|   +-- nomad-proto/          # Protobuf/gRPC definitions
+-- velocity-plugin/          # Java Velocity proxy plugin
+-- proto/                    # .proto service definitions
+-- config/                   # Example configuration files
```

## Contributing

Contributions are welcome! Please open an issue to discuss larger changes before submitting a PR.

## License

MIT
