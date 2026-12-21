# Working on OPA NATS

Use [Contributing](CONTRIBUTING.md) for the Go toolchain, Docker Compose, workflow
dependencies and hooks. Run checks from the repository root.

```sh
go build -mod=readonly -o opa ./cmd/opa-nats
./opa check --strict examples/opa-nats/rego
go mod tidy -diff
bash .github/scripts/check-format.sh
golangci-lint run ./...
go test -race ./...
go test -race -tags=integration -run Integration ./...
pnpm exec prek run --all-files
pnpm test
```

## Conventions

- Keep plugin registration in `cmd/opa-nats` and NATS connections, Rego built-ins
  and watcher lifecycle in `pkg/natsstore`.
- Preserve the tenant boundary. The shared bucket comes from `plugins.nats.bucket`.
  Built-ins accept a tenant ID. Only the configured root tenant mounts at `data`.
- Keep network requests cancellable and test watcher cleanup, concurrent calls and
  error cases. Avoid blocking store writes during policy evaluation.
- Use a disposable JetStream instance for tests. Never run the seed script against a
  shared server. Keep credentials, connection URLs and policy values out of logs.
- Update the [README](README.md) and examples with public behavior changes. Keep
  [Docker build inputs](.dockerignore) in sync with new Go sources or embedded files.
- Keep workflow helpers under `.github/scripts` and the private pnpm package at the
  root. Use synthetic reports and mock webhooks for notification tests.
