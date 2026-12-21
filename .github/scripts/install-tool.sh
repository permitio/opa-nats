#!/usr/bin/env bash
set -euo pipefail

# Install only on x86_64 Ubuntu runners. Checksums are from each tagged release.
case ${1:-} in
golangci-lint)
  version=2.16.0
  digest=9bb2f6f4a1d527a30f4dbf185efcb6435e86578f3bef62eb0a476467ca15e758
  repo=golangci/golangci-lint
  archive=golangci-lint-$version-linux-amd64
  member=$archive/golangci-lint
  ;;
trivy)
  version=0.77.0
  digest=c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6
  repo=aquasecurity/trivy
  archive=trivy_${version}_Linux-64bit
  member=trivy
  ;;
*)
  echo 'Expected golangci-lint or trivy.' >&2
  exit 2
  ;;
esac
file="$RUNNER_TEMP/$archive.tar.gz"
curl --fail --show-error --silent --location --proto '=https' --retry 3 --max-time 120 \
  "https://github.com/$repo/releases/download/v$version/$archive.tar.gz" -o "$file"
if [[ $(sha256sum "$file" | cut -d ' ' -f 1) != "$digest" ]]; then
  echo "::error::Checksum mismatch for $archive." >&2
  exit 2
fi
mkdir -p "$RUNNER_TEMP/bin"
tar -xOzf "$file" "$member" >"$RUNNER_TEMP/bin/$1"
chmod +x "$RUNNER_TEMP/bin/$1"
echo "$RUNNER_TEMP/bin" >>"$GITHUB_PATH"
