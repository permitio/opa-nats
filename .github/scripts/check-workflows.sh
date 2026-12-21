#!/usr/bin/env bash
set -euo pipefail

report=${1:?Usage: check-workflows.sh JUNIT.xml}
if ! yq -p=xml -o=json '.' "$report" | jq -e '
    [.testsuites | .. | objects | .testcase // empty] | flatten
    | length > 0 and all(.[]; has("+@name")
        and ((has("skipped") or has("failure") or has("error")) | not))
' >/dev/null; then
  echo "::error::Expected a complete, nonempty JUnit report with no failures or skips."
  exit 1
fi
