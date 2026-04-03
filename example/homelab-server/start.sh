#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

JAR="server.jar"
PROJECT="paper"
MC_VERSION="${MC_VERSION:-1.21.4}"
MEMORY="${MEMORY:-1G}"

if [ ! -f "$JAR" ]; then
    echo "==> server.jar not found, downloading Paper ${MC_VERSION}..."

    # Get the latest build number from PaperMC API
    BUILDS_JSON=$(curl -sf "https://api.papermc.io/v2/projects/${PROJECT}/versions/${MC_VERSION}/builds")

    # Parse latest build number — try python3, python, then grep fallback
    if command -v python3 &>/dev/null; then
        BUILD=$(echo "$BUILDS_JSON" | python3 -c "import sys,json; builds=json.load(sys.stdin)['builds']; print(builds[-1]['build'])")
    elif command -v python &>/dev/null; then
        BUILD=$(echo "$BUILDS_JSON" | python -c "import sys,json; builds=json.load(sys.stdin)['builds']; print(builds[-1]['build'])")
    else
        BUILD=$(echo "$BUILDS_JSON" | grep -oP '"build":\s*\K[0-9]+' | tail -1)
    fi

    if [ -z "$BUILD" ]; then
        echo "ERROR: Could not determine latest build number."
        echo "Download manually from https://papermc.io/downloads/paper"
        exit 1
    fi

    FILENAME="${PROJECT}-${MC_VERSION}-${BUILD}.jar"
    DOWNLOAD_URL="https://api.papermc.io/v2/projects/${PROJECT}/versions/${MC_VERSION}/builds/${BUILD}/downloads/${FILENAME}"

    echo "==> Downloading build #${BUILD}: ${FILENAME}"
    curl -f -o "$JAR" "$DOWNLOAD_URL"
    echo "==> Download complete"
fi

echo "==> Starting homelab MC server (${MEMORY} heap)"
exec java -Xms${MEMORY} -Xmx${MEMORY} -jar "$JAR" --nogui
