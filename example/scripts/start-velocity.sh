#!/usr/bin/env bash
set -euo pipefail
cd "${NOMAD_SERVER_DIR:-$(dirname "$0")}"

JAR="velocity.jar"
PROJECT="velocity"
VERSION="${VELOCITY_VERSION:-3.4.0-SNAPSHOT}"
MEMORY="${MEMORY:-512M}"
REBUILD_PLUGIN=false

for arg in "$@"; do
    case "$arg" in
        --rebuild-plugin) REBUILD_PLUGIN=true ;;
    esac
done

if [ ! -f "$JAR" ]; then
    echo "==> velocity.jar not found, downloading Velocity ${VERSION}..."

    BUILDS_JSON=$(curl -sf "https://api.papermc.io/v2/projects/${PROJECT}/versions/${VERSION}/builds")

    if command -v python3 &>/dev/null; then
        BUILD=$(echo "$BUILDS_JSON" | python3 -c "import sys,json; builds=json.load(sys.stdin)['builds']; print(builds[-1]['build'])")
    elif command -v python &>/dev/null; then
        BUILD=$(echo "$BUILDS_JSON" | python -c "import sys,json; builds=json.load(sys.stdin)['builds']; print(builds[-1]['build'])")
    else
        BUILD=$(echo "$BUILDS_JSON" | grep -oP '"build":\s*\K[0-9]+' | tail -1)
    fi

    if [ -z "$BUILD" ]; then
        echo "ERROR: Could not determine latest build number."
        echo "Download manually from https://papermc.io/downloads/velocity"
        exit 1
    fi

    FILENAME="${PROJECT}-${VERSION}-${BUILD}.jar"
    DOWNLOAD_URL="https://api.papermc.io/v2/projects/${PROJECT}/versions/${VERSION}/builds/${BUILD}/downloads/${FILENAME}"

    echo "==> Downloading build #${BUILD}: ${FILENAME}"
    curl -f -o "$JAR" "$DOWNLOAD_URL"
    echo "==> Download complete"
fi

# Build and install nomad plugin if missing or --rebuild-plugin
PLUGIN_JAR="plugins/nomad-velocity-plugin-0.1.0.jar"
if [ ! -f "$PLUGIN_JAR" ] || [ "$REBUILD_PLUGIN" = true ]; then
    PLUGIN_SRC="../../velocity-plugin"
    if [ -f "${PLUGIN_SRC}/build.gradle.kts" ]; then
        echo "==> Building nomad Velocity plugin..."
        (cd "$PLUGIN_SRC" && gradle build -q)
        mkdir -p plugins
        cp "${PLUGIN_SRC}/build/libs/nomad-velocity-plugin-0.1.0.jar" "$PLUGIN_JAR"
        echo "==> Plugin installed"
    else
        echo "WARNING: nomad Velocity plugin source not found"
        echo "         Build it with: cd velocity-plugin && gradle build"
    fi
fi

echo "==> Starting Velocity proxy (${MEMORY} heap)"
exec java -Xms${MEMORY} -Xmx${MEMORY} -jar "$JAR"
