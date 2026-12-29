# NATS for Open Policy Agent

Use live [NATS JetStream key-value data][kv] in [Open Policy Agent][opa] policies.
This repository builds a custom `opa` binary with two Rego built-ins. A query can
read one tenant immediately and start a watcher that keeps its data in OPA's
in-memory store as keys change.

[Try it locally](#try-it-locally) · [Configuration](#configure-the-plugin) ·
[Go integration](#embed-the-plugin) · [Migration](MIGRATION.md) · [Contributing](CONTRIBUTING.md)

## Try it locally

Use Docker with Compose 2.24.4+ or Compose v5, Bash, OpenSSL, curl and jq. Run these
commands from the repository root in the same shell. The example creates a fresh
Compose project with its own JetStream volume. Only OPA is exposed, on a random
loopback port. No credentials or existing NATS server are needed.

```bash
demo="opa-nats-demo-$(openssl rand -hex 6)"
opa_demo() {
  docker compose -p "$demo" \
    -f examples/opa-nats/docker-compose.yaml \
    -f cmd/opa-nats/docker-compose.test.override.yaml "$@"
}
opa_demo up --build -d opa
api="http://$(opa_demo port opa 8181)"
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 "$api/health"
```

The [seed script](examples/opa-nats/seed.sh) creates the `POLICY_DATA` bucket and
loads synthetic groups. Query the Administrators group using the
[example policy](examples/opa-nats/rego/test.rego). In this policy `bucket_id`
identifies the tenant.

```bash
tenant=550e8400-e29b-41d4-a716-446655440000
member=123e4567-e89b-12d3-a456-426614174000
lookup_role() {
  curl -fsS -H 'Content-Type: application/json' \
    -d "{\"input\":{\"bucket_id\":\"$tenant\"}}" "$api/v1/data/test" |
    jq --arg id "$member" '.result | {bucket_watched, role: ((.x.members // .x)[$id].role)}'
}
lookup_role
```

On the first call, expect `{"bucket_watched":false,"role":"admin"}`. The first
query gets the members map in `result.x`. Run `lookup_role` again once the watcher
is ready. The flag becomes `true` and the map is now in `result.x.members`.

Update one key in this disposable project. Run the lookup again after the watcher
applies the change. The role becomes `reader` without restarting OPA.

```bash
opa_demo run --rm --no-deps nats-cli kv put POLICY_DATA \
  "$tenant.members.$member" '{"role":"reader"}'
lookup_role
```

Remove the example containers and their data when you finish.

```bash
opa_demo down --volumes --rmi local
```

## How the keys map to Rego

All tenants share one configured bucket. The first part of each key is the tenant
ID. Use a single subject token without dots, whitespace, `*` or `>`. The remaining
dot-separated parts define the path. Store JSON values for structured data.

| Key in JetStream   | OPA path                                    |
| ------------------ | ------------------------------------------- |
| `acme.members.sam` | `data.nats.kv.acme.members.sam`             |
| `acme.metadata`    | `data.nats.kv.acme.metadata`                |
| `defaults.users`   | `data.users` if `root_tenant` is `defaults` |

- `nats.kv.watch_bucket(tenant)` returns `true` for a registered watcher. On a first
  lookup it fetches the tenant snapshot for the query, starts a watcher asynchronously
  and returns `false`. That first `false` is about watcher readiness.
- `nats.kv.get_data(tenant, path)` reads a tenant-relative path such as `"members.sam"`.
  It uses the query's snapshot when available, otherwise it reads from NATS.
  A missing path returns `null`. If a key in the answer could not be read, the call fails
  and its value is undefined, so rules can tell missing data from a failed read. Reads of
  other paths still answer.
- The optional root tenant loads at startup and stays outside the ordinary watcher
  limit. Its keys mount at the root of `data`. Restrict writes to that tenant.

A typical rule returns the same shape on both paths. Derive the tenant from trusted
application state and handle missing data and errors explicitly in authorization rules.

```rego
package groups

import rego.v1

watched := nats.kv.watch_bucket(input.tenant)

members := data.nats.kv[input.tenant].members if {
    watched
} else := nats.kv.get_data(input.tenant, "members") if {
    watched == false
}
```

## Configure the plugin

Create the JetStream bucket before starting OPA. Both `server_url` and `bucket` are
required under `plugins.nats`. For a local server, start with this configuration.

```yaml
plugins:
  nats:
    server_url: nats://127.0.0.1:4222
    bucket: POLICY_DATA
```

| Optional setting         | Default | Purpose                                      |
| ------------------------ | ------- | -------------------------------------------- |
| `root_tenant`            | unset   | Mount a trusted tenant at the root of `data` |
| `max_bucket_watchers`    | `10`    | Limit watched tenants by least recent use    |
| `domain`                 | unset   | Select a JetStream domain across a leaf node |
| `reconnect_wait`         | `2s`    | Wait between attempts, which never stop      |

The parser also accepts `ttl`, `refresh_interval` and `max_reconnect_attempts`. They
have no effect, and the plugin logs a warning that names the ones you set.

OPA needs NATS to start. If NATS goes away later, OPA keeps the last data it received.
The plugin status is then `ERROR`, as it is while a tenant's watch has ended. Only
`GET /health?plugins` shows it. Don't use that in a liveness probe, because OPA can't
restart without NATS. If OPA's `status` service is slow, changes can delay `/health`.

For authentication, choose one method. The plugin checks `credentials` (a file path),
then `user_jwt` with `user_nkey_seed`, then `token`, then `username` with `password`.
Keep secrets out of URLs and committed files. Use `tls_ca_cert` for a private CA and
set `tls_cert` and `tls_key` together for client certificates. Leave `tls_insecure`
at its default of `false`. See the [security policy](SECURITY.md).

## Build and test from source

Use the Go toolchain pinned in [go.mod](go.mod). The unit tests use local fixtures
and embedded JetStream. The integration tests also need Docker Compose.

```sh
go build -mod=readonly -o opa ./cmd/opa-nats
./opa version
go test -race ./...
go test -race -tags=integration -run Integration ./...
```

If you already have an isolated local JetStream instance with the sample keys, run
the host binary using [config.yaml](examples/opa-nats/config.yaml). Compose uses
[config-compose.yaml](examples/opa-nats/config-compose.yaml) for service discovery.

```sh
./opa run --server --addr=127.0.0.1:8181 \
  --config-file=examples/opa-nats/config.yaml examples/opa-nats/rego
```

## Embed the plugin

Register the factory once before starting an OPA runtime in your Go application.
The factory also registers both Rego built-ins.

```go
import (
    "github.com/open-policy-agent/opa/v1/runtime"
    "github.com/permitio/opa-nats/pkg/natsstore"
)

func registerNATS() {
    runtime.RegisterPlugin(natsstore.PluginName, natsstore.NewPluginFactory())
}
```

See the [binary entry point](cmd/opa-nats/main.go) and [plugin implementation](pkg/natsstore).
For changes between tagged versions, see the [changelog](CHANGELOG.md).

[Contributing](CONTRIBUTING.md) · [Code of conduct](CODE_OF_CONDUCT.md) ·
[Security](SECURITY.md) · [Apache 2.0 license](LICENSE)

[kv]: https://docs.nats.io/nats-concepts/jetstream/key-value-store
[opa]: https://www.openpolicyagent.org/docs
