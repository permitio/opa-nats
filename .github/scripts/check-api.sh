#!/usr/bin/env bash
set -euo pipefail

base=${1:?Expected a PR base commit}
[[ $base =~ ^[a-f0-9]{40}$ ]] || {
  echo "Expected a full base commit SHA." >&2
  exit 1
}

export GOMAXPROCS=2 GOMEMLIMIT=2GiB GOTOOLCHAIN=local GOWORK=off
work=$(mktemp -d "${RUNNER_TEMP:?}/api.XXXXXXXX")
git archive "$base" go.mod go.sum pkg | tar -x -C "$work"
(
  cd "$work"
  go mod download
  apidiff -w base.api ./pkg/natsstore
)
apidiff -w "$work/head.api" ./pkg/natsstore
apidiff "$work/base.api" "$work/head.api"
apidiff -incompatible "$work/base.api" "$work/head.api" >"$work/breaking.txt"
if [[ -s $work/breaking.txt ]]; then
  echo "::error::Breaking change to the public natsstore API. Review the differences above."
  exit 1
fi
