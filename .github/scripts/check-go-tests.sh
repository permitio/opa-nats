#!/usr/bin/env bash
set -euo pipefail

report=${1:?Expected a go test -json report}
jq -es '
  def complete($name): any(.[]; .Action == "pass" and .Test == $name);
  complete("TestIntegration") and complete("TestMuxedTenantIsolation_Integration")
  and all(.[]; .Action != "skip" and .Action != "fail" and .Action != "build-fail")
  and (group_by(.Package) | all(.[];
    any(.[]; .Action == "pass" and .Test == null) and
    any(.[]; .Action == "pass" and .Test != null)))
' "$report" >/dev/null || {
  echo "::error::Every package and both NATS integration tests must pass without skips."
  exit 1
}
jq -rs '"Passing tests (including subtests): \([.[]|select(.Test and .Action=="pass")]|length)"' \
  "$report"
