#!/usr/bin/env bash
# Read Platform's allocated build number without allocating or incrementing it.
set -euo pipefail
exec node "$(dirname "$0")/release-version.mjs" build "$@"
