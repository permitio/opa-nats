# Contributing to OPA NATS

Changes target `main`. Start with the [local example](README.md#try-it-locally)
for a working OPA server and a disposable JetStream bucket. Report vulnerabilities
privately through the [security policy](SECURITY.md).

## Development environment

Use Go 1.27.5 as pinned in [go.mod](go.mod), a C compiler for Go's race detector
and Docker with Compose 2.24.4+ or v5 for integration tests. Run commands from
the repository root. The first build downloads modules and container images.

```sh
go mod download
go mod verify
go build -mod=readonly -o opa ./cmd/opa-nats
./opa version
./opa check --strict examples/opa-nats/rego
```

The custom binary registers both NATS built-ins. Use it when checking Rego policies
that call them.

## Test a change

```sh
go test -race ./...
go test -race -tags=integration -run Integration ./...
```

The regular tests include an embedded JetStream server. The integration suite also
builds and runs the example in Docker Compose. It starts an isolated project, discovers
OPA's random loopback port and removes its containers and volume after testing.
Tests use synthetic data and need no externally hosted NATS service.

To reproduce the combined CI run with coverage, use the same build tag and race detector.

```sh
go test -mod=readonly -race -tags=integration -count=1 -timeout=12m \
  -covermode=atomic -coverprofile=coverage.out ./...
go tool cover -func=coverage.out
```

Pull requests need at least 80% [coverage on changed Go lines][coverage] in executable
blocks. The test job uses [`apidiff`][api] to check the public `pkg/natsstore` API
against the pull request base. Review exported types, method signatures and interface
changes before submitting a patch.

When changing the image or its build inputs, check the custom binary in the container.

```sh
docker build -t opa-nats:local .
docker run --rm opa-nats:local version
```

## Format and lint

Install golangci-lint 2.16.0. Use the checked-in [linter configuration](.golangci.yml).
Run the formatter on changed Go code before checking for a clean diff.

```sh
golangci-lint fmt ./...
bash .github/scripts/check-format.sh
golangci-lint run ./...
go mod tidy -diff
```

Install the Node.js and pnpm versions pinned in [package.json](package.json).
The private Node package supplies repository tools and tests for the workflow
scripts. It adds no dependency to the Go binary. You also need Bash and jq.

```sh
pnpm audit --audit-level=low
pnpm install --frozen-lockfile --ignore-scripts
pnpm exec prek install
pnpm exec prek run --all-files
pnpm test
```

Keep lockfiles and checksums with dependency changes. Review workflow actions and
container image digests against the upstream version before updating their pins.
The weekly [security workflow](.github/workflows/security.yml) checks Go vulnerabilities,
the image, pnpm dependencies, Git history and the Dependabot queue.

## Slack messages

The [`slack-notify`][slack-notify] action posts a failed CI run on `main` and each published
GitHub release to the R&D channel, and the security scan to the security channel. A clean scan
posts nothing. To change a message, edit the `config` of its step in `pr_checks.yml`,
`release-notice.yml` or `security.yml`. The action's README lists the keys.

To try a message, set `dry-run: true` on the step. The action then posts nothing, fails if the
configuration is wrong, and sets the message as its output `payload`. The CI and security jobs
run only on `main`, so also change their `if` on a test branch. Run logs are public. Do not
print the message of the security scan.

## Example stack

The [Compose file](examples/opa-nats/docker-compose.yaml) uses an isolated NATS server.
The [test override](cmd/opa-nats/docker-compose.test.override.yaml) used in the README
removes NATS host ports and chooses an available OPA port. The base file alone binds
NATS, monitoring and OPA to loopback ports 4222, 8222 and 8181. The optional `ui`
profile includes NUI on loopback port 31311. Use `nats://nats:4222` inside the stack.

Run `docker compose config` from `examples/opa-nats` to inspect the resolved stack.
The [seed script](examples/opa-nats/seed.sh) runs in the NATS CLI container and skips
an existing bucket. If setup is interrupted, start a fresh project and inspect the
failed project's logs before removing its volume.

## Pull requests and releases

Describe the effect on Rego callers and include tests for changed behavior. For watcher
changes, check cold reads, concurrent requests, tenant isolation, updates, deletes and
eviction. Update configuration examples alongside validation or default changes.

Merging a pull request does not publish a package or create a release. Existing Go module
versions correspond to [Git tags](https://github.com/permitio/opa-nats/tags).
The [release notice](.github/workflows/release-notice.yml) runs after a GitHub release
is published. Keep [CHANGELOG.md](CHANGELOG.md) aligned with published versions and
[MIGRATION.md](MIGRATION.md) current for breaking changes.

[coverage]: .github/scripts/changed-coverage.ts
[api]: .github/scripts/check-api.sh
[slack-notify]: https://github.com/permitio/actions/tree/main/slack-notify
