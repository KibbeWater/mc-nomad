#!/usr/bin/env bash
export NOMAD_SERVER_DIR="$(cd "$(dirname "$0")" && pwd)"
exec "$(dirname "$0")/../scripts/start-velocity.sh" "$@"
