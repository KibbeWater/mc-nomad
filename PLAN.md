# Minecraft Server Failover System — Technical Specification

## Overview

A two-node failover system that automatically migrates a Minecraft server between a homelab (always-on, limited resources) and a main PC (powerful, intermittently available). Players connect to a single stable address and experience seamless transitions with minimal downtime.

### Design Goals

- **Zero-config for players** — single connection address, no DNS changes, no re-joining.
- **Data integrity first** — the world is never served by two instances simultaneously; sync completes fully before a new instance starts.
- **Graceful and ungraceful shutdown handling** — covers both intentional handoff and unexpected power loss.
- **LAN-optimized** — assumes gigabit+ local network with sub-millisecond latency.
- **Minimal overhead on homelab** — the coordinator and proxy should consume negligible resources on the i3/16GB node.

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                      PLAYERS                            │
│                  connect to homelab:25565                │
└──────────────────────────┬──────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────┐
│                    COORDINATOR                           │
│                 (runs on homelab)                        │
│                                                         │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────────┐  │
│  │  TCP Proxy   │  │ State Machine│  │ Agent Listener│  │
│  │  :25565 →    │  │              │  │  (gRPC/TCP)   │  │
│  │  backend     │  │              │  │               │  │
│  └──────────────┘  └──────────────┘  └───────────────┘  │
│                                                         │
│  ┌──────────────┐  ┌──────────────┐                     │
│  │ RCON Client  │  │ Sync Manager │                     │
│  │ (MC control) │  │ (rsync)      │                     │
│  └──────────────┘  └──────────────┘                     │
└──────────────────────────────────────────────────────────┘
                           │
                    Agent Protocol
                     (heartbeat,
                      commands)
                           │
                           ▼
┌──────────────────────────────────────────────────────────┐
│                       AGENT                              │
│                  (runs on main PC)                       │
│                                                         │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────────┐  │
│  │ MC Process   │  │ Sync Handler │  │ Shutdown Hook │  │
│  │ Manager      │  │ (rsync)      │  │ (OS-level)    │  │
│  └──────────────┘  └──────────────┘  └───────────────┘  │
└──────────────────────────────────────────────────────────┘
```

---

## Components

### 1. Coordinator (Homelab)

The coordinator is the single source of authority for the system. It runs permanently on the homelab.

**Responsibilities:**

- Maintains the state machine and persists current state to disk (crash recovery).
- Runs a TCP proxy on `:25565` that forwards traffic to whichever backend is currently active.
- Accepts agent connections and manages heartbeats.
- Issues commands to the agent (start server, stop server, report status).
- Manages the local Minecraft server process on the homelab.
- Sends RCON commands (`save-all`, `stop`, `say`) to the active Minecraft instance.
- Orchestrates the rsync-based world data synchronization.

**TCP Proxy behavior during migration:**

- When a migration is in progress, the proxy should either hold new connections in a queue or reject them with a timeout.
- Existing connections will be dropped when the Minecraft server stops — this is unavoidable and expected. Players will auto-reconnect.
- Once the new backend is healthy (listening on its port), the proxy switches its forwarding target.

### 2. Agent (Main PC)

A lightweight service/daemon on the main PC that communicates with the coordinator.

**Responsibilities:**

- On startup, connects to the coordinator and announces availability.
- Sends periodic heartbeats (e.g., every 2–5 seconds).
- Receives and executes commands: start MC server, stop MC server, initiate sync.
- Manages the Minecraft server process locally.
- Registers an **OS-level shutdown hook** (Windows: `SetConsoleCtrlHandler` or service shutdown event) so it can signal the coordinator before the machine powers off.
- If running as a Windows Service, it gets more time for graceful shutdown than a console app.

**Heartbeat protocol:**

- Agent sends heartbeat every N seconds.
- Coordinator considers agent dead after missing M consecutive heartbeats.
- Heartbeat should include: agent state, MC server status (running/stopped/errored), system resource availability (optional).

### 3. Sync Manager

Handles world data transfer between nodes using `rsync` over SSH.

**Design rules:**

- Sync is always **unidirectional**: from the node that just stopped to the node that is about to start.
- The Minecraft server MUST be fully stopped (process exited) before sync begins.
- Issue a `save-all` via RCON and wait for confirmation before stopping the server.
- Sync the entire server directory (world, configs, plugins, etc.) or a defined subset.
- Use `rsync --delete` to ensure the destination is an exact mirror.
- On completion, the sync manager reports success/failure and a checksum or byte count for verification.

**Estimated sync times (gigabit LAN):**

| World Size | Initial Sync | Incremental Sync |
|------------|-------------|------------------|
| 1 GB       | ~10s        | 1–3s             |
| 5 GB       | ~45s        | 3–10s            |
| 10 GB+     | ~90s        | 5–20s            |

---

## State Machine

### States

| State                  | Description                                              |
|------------------------|----------------------------------------------------------|
| `HOMELAB_ACTIVE`       | Steady state. MC running on homelab. Proxy → localhost.  |
| `MIGRATING_TO_PC`      | Handoff in progress from homelab to main PC.             |
| `PC_ACTIVE`            | Steady state. MC running on main PC. Proxy → main PC.   |
| `MIGRATING_TO_HOMELAB` | Handoff in progress from main PC to homelab.             |
| `DEGRADED`             | Error state. Manual intervention may be needed.          |

### Transitions

```
                    agent connects
  HOMELAB_ACTIVE ──────────────────► MIGRATING_TO_PC
       ▲                                    │
       │                              on success
       │                                    │
       │                                    ▼
       │                              PC_ACTIVE
       │                                    │
       │              agent disconnects /   │
       │              shutdown signal       │
       │                                    │
       │                                    ▼
       └──────────────────────────── MIGRATING_TO_HOMELAB
                  on success
```

### Migration Sequence: Homelab → PC

```
1. Coordinator receives agent connection.
2. Coordinator sends RCON `save-all` to homelab MC server.
3. Coordinator waits for save confirmation.
4. Coordinator sends RCON `stop` to homelab MC server.
5. Coordinator waits for MC process to exit completely.
6. Coordinator triggers rsync: homelab → main PC.
7. Coordinator waits for rsync to complete and report success.
8. Coordinator sends "start server" command to agent.
9. Agent starts MC server, waits for it to be accepting connections.
10. Agent reports "server ready" to coordinator.
11. Coordinator updates proxy target to main PC.
12. State → PC_ACTIVE.
```

### Migration Sequence: PC → Homelab

```
1. Coordinator receives shutdown signal or detects lost heartbeat.
2. If agent is still reachable:
   a. Coordinator sends "stop server" command to agent.
   b. Agent sends RCON `save-all`, waits, sends RCON `stop`.
   c. Agent confirms MC server stopped.
3. If agent is unreachable (ungraceful shutdown):
   a. Skip to step 4 — use last available data.
4. Coordinator triggers rsync: main PC → homelab.
   a. If main PC is unreachable, skip rsync — use homelab's
      last known data (from periodic background sync or last migration).
5. Coordinator starts MC server locally on homelab.
6. Coordinator waits for MC to be accepting connections.
7. Coordinator updates proxy target to localhost.
8. State → HOMELAB_ACTIVE.
```

---

## Edge Cases and Failure Modes

### Ungraceful PC shutdown (power loss, BSOD)

- Coordinator detects via missed heartbeats (timeout: ~10–15 seconds).
- Main PC is likely unreachable, so rsync from PC will fail.
- **Fallback:** use the world data on the homelab from the last successful sync.
- **Data loss window:** time since last `save-all` + sync. Default MC auto-save is every 5 minutes.
- **Mitigation:** periodic background sync (see below).

### Periodic background sync (while PC is active)

To minimize data loss from ungraceful shutdowns:

1. Every N minutes (e.g., 5), coordinator sends a `save-all` via RCON to the PC's MC server.
2. Wait for save to flush.
3. Run rsync from PC → homelab **while the server is still running**.
4. This is safe for reads — Minecraft's region files are written atomically per-chunk. There is a small risk of a partially-written region file during an active save, but this is the same risk as any crash scenario. The periodic sync provides a "best effort" recent snapshot.

### Coordinator crash/restart

- Coordinator persists its current state to a file on disk.
- On restart, it reads the persisted state.
- If state was `PC_ACTIVE` and the agent is still connected and healthy, resume normally.
- If state was mid-migration, determine where in the sequence we are and either retry or roll back.

### Agent connects while already in PC_ACTIVE state

- Ignore — already migrated. This can happen if the agent process restarts without the PC rebooting.

### Agent connects during an active MIGRATING_TO_HOMELAB

- Queue the connection. Complete the current migration, reach `HOMELAB_ACTIVE`, then immediately begin `MIGRATING_TO_PC`.

### Network partition (agent reachable but slow)

- Heartbeats should have a reasonable timeout (e.g., 5s send, 10s receive deadline).
- Rsync failures due to network issues should be retried with a maximum retry count before entering `DEGRADED` state.

### World data corruption

- Consider maintaining a rolling set of snapshots (e.g., last 3 successful syncs as timestamped tarballs) on the homelab for disaster recovery.
- This is cheap — a compressed MC world is typically well under 1 GB.

---

## Protocol: Coordinator ↔ Agent

Use a simple TCP or gRPC-based protocol. Messages should be serialized as length-prefixed JSON, Protobuf, or similar.

### Message Types

**Agent → Coordinator:**

| Message         | Fields                          | When                          |
|-----------------|---------------------------------|-------------------------------|
| `HELLO`         | agent_version, hostname, capabilities | On initial connection         |
| `HEARTBEAT`     | mc_server_status, uptime, timestamp | Every N seconds               |
| `SERVER_READY`  | port, pid                       | After MC server starts and is accepting connections |
| `SERVER_STOPPED`| exit_code, was_graceful         | After MC server process exits |
| `SYNC_COMPLETE` | bytes_transferred, duration_ms  | After rsync finishes          |
| `SHUTTING_DOWN` | reason, time_remaining_ms       | OS shutdown hook triggered    |

**Coordinator → Agent:**

| Message         | Fields                          | When                          |
|-----------------|---------------------------------|-------------------------------|
| `START_SERVER`  | config overrides (optional)     | Migration step                |
| `STOP_SERVER`   | timeout_ms                      | Migration or shutdown         |
| `RUN_SYNC`      | direction, target_path          | Migration step                |
| `PING`          | timestamp                       | Connection keepalive          |

---

## RCON Integration

The coordinator needs to send RCON commands to whichever Minecraft server is currently active.

**Required commands:**

| Command        | Purpose                                              |
|----------------|------------------------------------------------------|
| `save-all`     | Flush all chunks to disk before sync/stop.           |
| `stop`         | Graceful server shutdown.                            |
| `say <msg>`    | Notify players of upcoming migration (optional UX).  |
| `list`         | Check if players are online (optional: defer migration if players are mid-activity). |

**Notes:**

- RCON must be enabled in `server.properties` (`enable-rcon=true`, set `rcon.password`, set `rcon.port`).
- The coordinator needs to know the RCON address for both the local server and the remote (PC) server.
- When sending RCON to the PC, it goes over the LAN to the agent's IP and RCON port.

---

## Proxy Layer

A minimal Layer 4 (TCP) proxy running on the coordinator, bound to `:25565`.

**Requirements:**

- Forward raw TCP bytes between client and the active backend — no protocol awareness needed.
- Support dynamic backend switching without restart.
- When the backend is unavailable (during migration), either:
  - Hold the connection briefly and retry (preferred — avoids client-side "connection refused"), or
  - Drop it cleanly so the Minecraft client shows "connection lost" and the player can retry.
- Low overhead — this should not be a bottleneck.

**Implementation options:**

- Custom: a simple async TCP forwarder (Tokio, Go net, asyncio).
- Off-the-shelf: HAProxy or Nginx stream module with a dynamic upstream config reloaded via signal/API. This is the fastest path to production but adds a dependency.

---

## Configuration

Both the coordinator and agent should read from a shared config format (TOML, YAML, or similar).

```toml
# coordinator.toml

[general]
state_file = "/var/lib/mc-failover/state.json"
proxy_listen = "0.0.0.0:25565"
agent_listen = "0.0.0.0:9800"

[homelab]
mc_server_dir = "/opt/minecraft/server"
mc_start_command = "java -Xmx12G -jar server.jar --nogui"
mc_rcon_port = 25575
mc_rcon_password = "changeme"

[sync]
method = "rsync"
rsync_ssh_key = "/home/mc/.ssh/id_ed25519"
periodic_sync_interval_minutes = 5
max_retry_count = 3
snapshot_retention_count = 3

[agent]
heartbeat_interval_seconds = 3
heartbeat_timeout_seconds = 15
```

```toml
# agent.toml

[general]
coordinator_address = "homelab.local:9800"

[pc]
mc_server_dir = "C:\\Minecraft\\server"
mc_start_command = "java -Xmx48G -jar server.jar --nogui"
mc_rcon_port = 25575
mc_rcon_password = "changeme"

[sync]
rsync_path = "C:\\Program Files\\cwRsync\\rsync.exe"
```

---

## Player Experience

| Event                        | Player sees                                    | Downtime        |
|------------------------------|------------------------------------------------|-----------------|
| PC boots, migration starts   | "Server closing" → brief disconnect → reconnect | 10–30 seconds   |
| PC shuts down (graceful)     | "Server closing" → brief disconnect → reconnect | 10–30 seconds   |
| PC crashes (ungraceful)      | Connection lost → reconnect after timeout       | 15–45 seconds   |
| Normal play (no migration)   | Nothing — fully transparent                    | 0               |

Optionally, send a `say` message via RCON 5–10 seconds before stopping the server: "Server migrating, you will be reconnected shortly."

---

## Technology Recommendations

| Component       | Suggested Options                                 | Notes                                      |
|-----------------|---------------------------------------------------|--------------------------------------------|
| Language        | Rust, Go, or Python                               | Rust/Go for low overhead; Python for speed of development |
| IPC Protocol    | gRPC or length-prefixed JSON over TCP              | gRPC gives you codegen and streaming for free |
| Sync            | rsync over SSH                                     | Battle-tested, delta-based, available everywhere |
| Proxy           | Custom async TCP proxy or HAProxy                  | HAProxy if you want zero custom proxy code |
| Agent on Windows| Windows Service (recommended) or console app + scheduled task | Service gets more shutdown grace time from the OS |
| Process control | Direct process spawn + PID tracking                | Avoid wrapping MC in Docker unless already in use |

---

## Open Questions for the Team

1. **Modded or plugin server?** — If using Forge/Fabric/Paper, the sync scope may need to include mod configs, databases (e.g., LuckPerms SQLite), and additional state beyond the world folder.
2. **Player threshold for migration?** — Should we defer migration if players are online, or always migrate immediately? Could add a configurable grace period.
3. **Multiple MC instances?** — Is this for a single server or could it expand to multiple? If multiple, the state machine and proxy need to be per-instance.
4. **Monitoring/alerting?** — Should the coordinator expose metrics (Prometheus) or send notifications (Discord webhook) on migration events and errors?
5. **Manual override?** — Should there be a CLI or small web UI to force migrations, check status, or lock to a specific node?
6. **Java memory allocation difference** — The homelab will run MC with much less heap (e.g., `-Xmx12G`) vs the PC (`-Xmx48G`). This is handled in config but the team should decide on appropriate values for the workload.