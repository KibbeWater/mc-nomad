# Example Server Setup

Pre-configured files to quickly stand up a Velocity proxy and two Minecraft
server instances for testing mc-nomad.

## Directory layout

```
example/
├── velocity/               Velocity proxy (players connect here)
│   ├── velocity.toml       Pre-configured with homelab + pc backends
│   ├── forwarding.secret   Modern forwarding secret (shared with MC servers)
│   └── plugins/            Drop nomad-velocity-plugin.jar here
├── homelab-server/          MC server for the homelab node
│   ├── server.properties   Port 25566, RCON on 25575
│   └── eula.txt            EULA accepted
└── pc-server/               MC server for the PC node
    ├── server.properties   Port 25567, RCON on 25576
    └── eula.txt            EULA accepted
```

## Quick setup

### 1. Download server JARs

Download a Paper server JAR (recommended) from https://papermc.io/downloads/paper
and place it in both server directories:

```bash
# Example with curl (replace URL with latest Paper build)
curl -o example/homelab-server/server.jar "https://api.papermc.io/v2/projects/paper/versions/1.21.4/builds/224/downloads/paper-1.21.4-224.jar"
cp example/homelab-server/server.jar example/pc-server/server.jar
```

### 2. Download Velocity

Download Velocity from https://papermc.io/downloads/velocity and place it in
the velocity directory:

```bash
curl -o example/velocity/velocity.jar "https://api.papermc.io/v2/projects/velocity/versions/3.4.0-SNAPSHOT/builds/490/downloads/velocity-3.4.0-SNAPSHOT-490.jar"
```

### 3. Build and install the Velocity plugin

```bash
cd velocity-plugin
./gradlew build
cp build/libs/nomad-velocity-plugin-0.1.0.jar ../example/velocity/plugins/
```

### 4. Configure Paper for Velocity forwarding

After first run of each MC server, edit `config/paper-global.yml`:

```yaml
proxies:
  velocity:
    enabled: true
    online-mode: true
    secret: "mc-nomad-test"    # Must match forwarding.secret
```

### 5. Start everything

```bash
# Terminal 1: Velocity proxy (players connect to :25565)
cd example/velocity && java -jar velocity.jar

# Terminal 2: Homelab MC server
cd example/homelab-server && java -Xmx1G -jar server.jar --nogui

# Terminal 3: mc-nomad coordinator
cargo run --bin nomad-coordinator -- -c config/testing/loopback/coordinator.toml

# Terminal 4: mc-nomad agent (triggers migration to "PC")
cargo run --bin nomad-agent -- -c config/testing/loopback/agent.toml
```

## Port map

| Service              | Port  | Purpose                        |
|----------------------|-------|--------------------------------|
| Velocity proxy       | 25565 | Players connect here           |
| Homelab MC server    | 25566 | Backend when homelab is active |
| PC MC server         | 25567 | Backend when PC is active      |
| Homelab RCON         | 25575 | Coordinator sends commands     |
| PC RCON              | 25576 | Agent sends commands           |
| Coordinator (agent)  | 9800  | gRPC: agent ↔ coordinator      |
| Coordinator (CLI)    | 9801  | gRPC: CLI → coordinator        |
| Velocity plugin      | 9802  | Coordinator → Velocity plugin  |

## Notes

- The forwarding secret in `velocity.toml` and each server's `paper-global.yml`
  must match. The example uses `mc-nomad-test`.
- `online-mode` is set to `false` in the MC servers because Velocity handles
  authentication. Velocity itself has `online-mode = true`.
- For Vanilla (non-Paper) servers, use `bungeecord: true` in `server.properties`
  and set `player-info-forwarding-mode = "bungeecord"` in `velocity.toml`.
