#!/usr/bin/env bash
set -euo pipefail

# golangci-lint fmt --diff can print a diff and still exit successfully.
changes=$(golangci-lint fmt --diff ./...)
if [[ -n $changes ]]; then
  printf '%s\n' "$changes"
  echo 'Run golangci-lint fmt ./... and commit the result.' >&2
  exit 1
fi
