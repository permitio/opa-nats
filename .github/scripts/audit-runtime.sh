#!/usr/bin/env bash
set -euo pipefail

# Exit 0 for clean, 1 for findings that block CI and 2 for an incomplete scan.
scanner=${1:?Expected go or image}
report=${2:?Expected a summary path}
raw="$RUNNER_TEMP/$scanner-raw.json"
case $scanner in
go)
  govulncheck -format json -tags=integration -test ./... >"$raw" || exit 2
  # JSON mode exits successfully on findings. Go advisories carry no uniform severity.
  jq -es '
    if any(.[]; .config.scanner_name == "govulncheck") and any(.[]; .progress.message)
      and any(.[]; .SBOM.roots | length > 0) then
      {scanned: ([.[].SBOM.modules[]?] | length),
       findings: [.[] | select(has("finding")) | .finding
         | {name: .trace[0].module, id: .osv, severity: "UNKNOWN", blocking: true}]
         | unique_by([.name, .id])}
    else error("Incomplete govulncheck report") end
  ' "$raw" >"$report" || exit 2
  ;;
image)
  # The weekly message counts the packages, and refuses a target without any.
  trivy image --image-src docker --scanners vuln --format json --output "$raw" \
    --list-all-pkgs --disable-telemetry --skip-version-check --no-progress opa-nats:ci || exit 2
  # Confirm Trivy inspected the plugin binary, even for a minimal base with no package database.
  jq -e '
    if .ArtifactType == "container_image" and (.Results | type == "array")
      and any(.Results[]; .Type == "gobinary" and (.Target | endswith("/opa"))) then
      {scanned: (.Results | length),
       findings: [.Results[] | (.Vulnerabilities // [])[]
         | {name: .PkgName, id: .VulnerabilityID, severity: .Severity,
            blocking: ((.Severity == "HIGH" or .Severity == "CRITICAL")
              and ((.FixedVersion // "") != ""))}] | unique_by([.name, .id, .blocking])}
    else error("Missing image or Go binary in Trivy report") end
  ' "$raw" >"$report" || exit 2
  ;;
*)
  echo 'Expected go or image.' >&2
  exit 2
  ;;
esac

jq -e '
  .scanned > 0 and all(.findings[];
    (.name | type == "string" and length > 0)
    and (.id | type == "string" and length > 0)
    and (.severity | IN("LOW", "MEDIUM", "HIGH", "CRITICAL", "UNKNOWN")))
' "$report" >/dev/null || exit 2
jq -c '{scanned, findings: (.findings | length)}, .findings[]' "$report"
if jq -e 'any(.findings[]; .blocking)' "$report" >/dev/null; then
  echo "::error::Review the $scanner findings and upgrade affected packages."
  exit 1
fi
