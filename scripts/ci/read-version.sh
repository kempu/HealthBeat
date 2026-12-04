#!/usr/bin/env bash
# Read Platform's allocated release version; Xcode is only a local development fallback.
# --release refuses missing, blank, malformed or partially supplied Platform inputs.
set -euo pipefail
exec node "$(dirname "$0")/release-version.mjs" version "$@"
