#!/usr/bin/env bash
set -euo pipefail

# Tool logs and diffs may contain workflow commands from the pull request.
marker=$(openssl rand -hex 24)
printf '::stop-commands::%s\n' "$marker"
trap 'printf "::%s::\\n" "$marker"' EXIT
