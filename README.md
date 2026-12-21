# NATS Plugin for OPA

[![Go Reference](https://pkg.go.dev/badge/github.com/permitio/opa-nats/pkg/natsstore.svg)](https://pkg.go.dev/github.com/permitio/opa-nats/pkg/natsstore)
[![Go Report Card](https://goreportcard.com/badge/github.com/permitio/opa-nats)](https://goreportcard.com/report/github.com/permitio/opa-nats)
[![CI](https://github.com/permitio/opa-nats/actions/workflows/pr_checks.yml/badge.svg)](https://github.com/permitio/opa-nats/actions/workflows/pr_checks.yml)

This plugin provides an LRU cache backed by NATS Key-Value store for OPA. It's not a full storage implementation - just a smart caching layer that overrides the runtime store for specific paths.

## Project Layout

This project follows the [golang-standards/project-layout](https://github.com/golang-standards/project-layout) convention:

```
├── cmd/                         # Applications
│   └── opa-nats/               # Custom OPA binary with NATS plugin
├── pkg/                        # Public library code
│   └── natsstore/             # Core NATS store plugin package
├── examples/                   # Usage examples
│   └── opa-nats/              # Complete working example with Docker Compose
├── Dockerfile                 # Multi-platform container build
├── go.mod, go.sum            # Go modules
└── .github/                  # CI/CD configuration
```

The main public library code is in [`pkg/natsstore`](pkg/natsstore/). The [`cmd/opa-nats`](cmd/opa-nats/) directory contains a ready-to-use OPA binary with the NATS plugin pre-registered.

## Features

- **Simple LRU Cache**: Just an LRU cache with NATS K/V backing - not a full store implementation
- **Smart Path Routing**: Only caches specific paths (schemas, resource_types, etc.) in NATS
- **Automatic Updates**: Watches NATS K/V for changes and automatically updates the cache
- **Struct Embedding**: Uses Go struct embedding for clean runtime store override
- **Production Ready**: Includes connection management, error handling, and monitoring

## Configuration

The plugin can be configured through OPA's configuration system. Here's an example configuration:

```yaml
plugins:
  nats:
    server_url: "nats://localhost:4222"
    bucket: "POLICY_DATA"   # REQUIRED: the single muxed K/V bucket holding every tenant
                     # as keys "<tenant>.<key...>"
    reconnect_wait: "2s"
    max_bucket_watchers: 10   # LRU cap on concurrent per-tenant watchers
    root_tenant: ""  # Optional - a tenant whose subtree mounts at the OPA data root

    # Authentication (choose one)
    credentials: "/path/to/nats.creds"
    # OR
    token: "your-token"
    # OR
    username: "user"
    password: "pass"

    # TLS (optional)
    tls_cert: "/path/to/cert.pem"
    tls_key: "/path/to/key.pem"
    tls_ca_cert: "/path/to/ca.pem"
    tls_insecure: false

services:
  authz:
    url: http://localhost:8181
```

### Configuration Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `server_url` | string | `"nats://localhost:4222"` | NATS server URL |
| `bucket` | string | **(required)** | The single muxed K/V bucket name (keys `<tenant>.<key>`). Mandatory — no default; must match the producer's bucket. |
| `ttl` | duration | | No effect. Still accepted for existing configs |
| `refresh_interval` | duration | | No effect. Still accepted for existing configs |
| `max_reconnect_attempts` | int | | No effect: the plugin never stops reconnecting. Still accepted for existing configs |
| `reconnect_wait` | duration | `"2s"` | Wait time between reconnection attempts |
| `max_bucket_watchers` | int | `10` | Maximum number of bucket watchers in LRU cache |
| `root_tenant` | string | `""` | A tenant whose subtree mounts at the OPA data root instead of under `data.nats.kv.<tenant>` (optional) |
| `credentials` | string | `""` | Path to NATS credentials file |
| `token` | string | `""` | NATS token for authentication |
| `username` | string | `""` | NATS username |
| `password` | string | `""` | NATS password |
| `tls_cert` | string | `""` | Path to TLS certificate |
| `tls_key` | string | `""` | Path to TLS private key |
| `tls_ca_cert` | string | `""` | Path to TLS CA certificate |
| `tls_insecure` | bool | `false` | Skip TLS certificate verification |
| `domain` | string | `""` | JetStream domain; scopes API calls to `$JS.<domain>.API`. Needed when NATS is reached across a leafnode boundary (optional) |

## Connection loss and plugin status

The first connection has to succeed, or OPA fails to start. After that the plugin
reconnects forever, waiting `reconnect_wait` between attempts. While it is away,
OPA keeps answering from the data it already holds. Tenants that aren't loaded
yet can't be loaded: after 20 seconds of disconnection, new calls for them fail
at once.

After reconnecting, every watched tenant is reloaded. A key is removed only if
NATS holds its delete or purge marker. A key that is missing without one (an
emptied or re-created bucket, a marker that was compacted away, an age limit)
keeps its last value in the store, and the plugin logs how many were kept. It
is dropped when OPA restarts, or the tenant is evicted and loaded again.

The plugin reports its status to OPA as `OK`, or as `ERROR` from the disconnect
until the reload has finished. It shows up in:

- `/health?plugins` (plain `/health` and `/health?bundles` don't include it)
- the `plugin_status_gauge{name="nats"}` metric, with `status: {prometheus: true}`
- OPA's status API (`/v1/status`) and status updates, when OPA's `status`
  plugin is configured

The status describes the connection to `server_url` only. It doesn't see a
broken link between that server and others, such as a leafnode connection.

## Built-in Functions

The plugin provides custom Rego built-in functions for interacting with NATS K/V.

> **Single muxed bucket model.** All tenants live in one K/V bucket (`bucket` in
> config), keyed as `<tenant>.<key...>`. The first argument to both builtins is
> the **tenant id** — the plugin reads only that tenant's slice (a prefix-filtered
> watch), never the whole bucket. The data lands at `data.nats.kv.<tenant>.<...>`,
> the same place as before, so policies are unchanged.

### `nats.kv.watch_bucket(tenant_id)`

Watches a single tenant's slice of the muxed bucket and returns its data. Watchers
are managed with LRU caching (one ordered consumer per watched tenant).

```rego
# Watch one tenant
group_data := nats.kv.watch_bucket("550e8400-e29b-41d4-a716-446655440000")

# Access nested data
members := group_data.members
permissions := group_data.permissions
```

### `nats.kv.get_data(tenant_id, key)`

Retrieves a specific key from a tenant's slice (key is tenant-relative).

```rego
# Get specific data for a tenant
user_data := nats.kv.get_data("550e8400-e29b-41d4-a716-446655440000", "members")
```

## Examples

See [`examples/opa-nats`](examples/opa-nats/) for a complete example with:
- Docker Compose setup with NATS server and UI
- Example Rego policies using the built-in functions
- Test data setup and configuration
- OPA configuration files

The custom OPA binary is located in [`cmd/opa-nats`](cmd/opa-nats/).

## Usage

### 1. Import the Library

```go
import "github.com/permitio/opa-nats/pkg/natsstore"
```

### 2. Using the Custom Binary

The simplest way to use this plugin is with the pre-built custom OPA binary:

```go
package main

import (
	"log"

	"github.com/open-policy-agent/opa/cmd"
	"github.com/open-policy-agent/opa/v1/runtime"
	natsstore "github.com/permitio/opa-nats/pkg/natsstore"
)

func main() {
	// Register the plugin
	pluginFactory := natsstore.NewPluginFactory()
	runtime.RegisterPlugin(natsstore.PluginName, pluginFactory)

	// Run OPA with the registered plugin
	if err := cmd.RootCommand.Execute(); err != nil {
		log.Fatalf("Failed to execute OPA runtime: %v", err)
	}
}
```

### 3. Library Integration

For custom integrations, you can use the plugin as a library. The [`cmd/opa-nats/main.go`](cmd/opa-nats/main.go) shows the simplest integration approach.

### 4. Configure OPA

Create an OPA configuration file that includes the plugin (see above for YAML or JSON example).

### 5. Start OPA

#### Using the pre-built binary:

```bash
./opa run --server --config-file opa-config.yaml
```

#### Using Docker:

```bash
docker run -p 8181:8181 -v ./config.yaml:/config.yaml opa-nats \
  run --server --config-file=/config.yaml --addr=0.0.0.0:8181
```

#### Using Docker Compose (recommended for development):

See [`examples/opa-nats/docker-compose.yaml`](examples/opa-nats/docker-compose.yaml) for a complete setup with NATS server and example data.

## How It Works

1. **Struct Embedding**: Uses Go struct embedding to cleanly override the runtime store
2. **Simple Cache**: Creates an LRU cache backed by NATS K/V (not a full store implementation)
3. **Path-Based Routing**: Only specific paths (schemas, resource_types, etc.) use the NATS cache
4. **Auto-Updates**: Watches for K/V changes and automatically updates the cache
6. **Transparent Operation**: All other OPA functionality (policies, etc.) works normally through the embedded store

## Store Architecture

The plugin uses a **Composite Store** pattern that properly overrides the OPA runtime store:

### Simple Cache Design

```
┌─────────────────────────────────────┐
│        SimpleCompositeStore        │
│        (Struct Embedding)          │
├─────────────────────────────────────┤
│  storage.Store (embedded)           │
│  ├─ All methods inherited           │
│  └─ Only overrides Read/Write       │
│                                     │
│  Custom routing:                    │
│  • Read/Write → path-based routing  │
│  • Everything else → embedded store │
└─────────────────────────────────────┘
          ↙                ↘
┌──────────────────────────────┐  ┌─────────────────┐
│   NATS-backed Cache Layer    │  │  Original OPA   │
│  (LRU Cache + NATS K/V)      │  │     Store       │
│  ┌───────────────┐           │  │  (embedded)     │
│  │   LRU Cache   │           │  │                 │
│  └───────────────┘           │  │  • Policies     │
│         ↓                    │  │  • Transactions │
│   NATS K/V (source of truth) │  │  • Triggers     │
└──────────────────────────────┘  └─────────────────┘
```

**How it works:**
- The LRU cache is a local, in-memory cache to avoid NATS IO for repeated accesses.
- NATS K/V is the single source of truth for the handled paths.
- On a cache miss, data is fetched from NATS and stored in the LRU cache.
- All writes go to NATS and update the cache.
- The rest of OPA's data (policies, etc.) uses the original store.

### Handled Paths

There are no hardcoded default handled paths. The set of paths routed to NATS K/V is determined entirely by the `handled_paths_regex` configuration option. If `handled_paths_regex` is empty or not set, no paths will be routed to NATS K/V.

All other paths (policies, etc.) continue using the original OPA store.

## Path Mapping

The plugin maps OPA storage paths to NATS K/V keys using dot notation:

- OPA path: `["data", "schemas", "user"]`
- NATS K/V key: `data.schemas.user`

## Monitoring

The plugin's status (see [Connection loss and plugin status](#connection-loss-and-plugin-status))
is part of the OPA status API:

```bash
curl http://localhost:8181/v1/status
```

## NATS Setup

### Requirements

- NATS Server 2.3.0+ with JetStream enabled
- K/V store functionality enabled

### Example NATS Configuration

```conf
jetstream: enabled

accounts: {
  APP: {
    jetstream: enabled
    users: [
      {user: "opa", pass: "secret", permissions: {
        # Scope to the single muxed bucket (POLICY_DATA). The plugin is a multi-tenant
        # cloud reader living in the shared account, so it sees all tenants;
        # narrow further per-deployment if desired.
        #
        # Caveats:
        #  - `$JS.API.>` is account-wide JetStream API access (manage/observe every
        #    stream and KV bucket in this account). For genuine least privilege,
        #    scope it to this bucket's API subjects instead of granting `>`.
        #  - The bucket name must stay in lockstep with the plugin's `bucket`
        #    config: if you change `bucket`, change `$KV.<bucket>.>` here too, or
        #    the watch is silently denied.
        subscribe: ["$JS.API.>", "$KV.POLICY_DATA.>"]
        publish: ["$JS.API.>", "$KV.POLICY_DATA.>"]
      }}
    ]
  }
}
```

## Development

This is a standalone Go library, maintained in the [opa-nats](https://github.com/permitio/opa-nats) repository.

### Building

#### Custom OPA Binary

```bash
go build -o opa ./cmd/opa-nats
```

#### Docker Image

```bash
docker build -t opa-nats .
```

#### Multi-platform Docker Build

```bash
docker buildx build --platform linux/amd64,linux/arm64 -t opa-nats .
```

### Testing

```bash
go test ./... -cover
```

### Continuous Integration

This library uses GitHub Actions for CI, including linting, build, security checks, and test coverage reporting. See [.github/workflows/pr_checks.yml](.github/workflows/pr_checks.yml).

## Security Considerations

1. **Authentication**: Always use proper authentication (credentials, tokens, or user/pass)
2. **TLS**: Enable TLS for production deployments
3. **Network Security**: Ensure NATS server is properly secured and accessible only to authorized clients
4. **Bucket Permissions**: Configure appropriate K/V bucket permissions

## Troubleshooting

### Common Issues

1. **Connection Failed**: Check NATS server URL and authentication
2. **Bucket Not Found**: Ensure the K/V bucket exists or the plugin has permissions to create it
3. **Cache Misses**: Check NATS connectivity
4. **Performance Issues**: Adjust `max_bucket_watchers`

### Logs

The plugin uses structured logging. At the default `info` level it reports every
K/V update it applies to the OPA store, so you can confirm that data actually
landed without turning on debug logging:

```
Started bucket watcher for bucket b1
Applied NATS K/V put to OPA store: bucket=b1 key=b1.users.123 path=/nats/kv/b1/users/123 revision=7
Applied NATS K/V delete to OPA store: bucket=b1 key=b1.users.123 path=/nats/kv/b1/users/123 revision=8
```

`bucket` is the leading key token (the `bucket_id` the Rego interface addresses),
and `path` is the OPA path the update was written to — query it (e.g.
`data.nats.kv.b1.users`) to verify the result. Entry values are never logged, at
any level.

Enable debug logging to see detailed operation:

```yaml
plugins:
  nats:
    # ... other config
    log_level: debug
```

## License

This project is licensed under the Apache License, Version 2.0.
See the [LICENSE](LICENSE) file for details.

## Contributing

Contributions are welcome! Please open issues or pull requests on the [opa-nats GitHub repository](https://github.com/permitio/opa-nats) for bug reports, feature requests, or improvements related to the `nats-store` library.

## Development: pre-commit hooks

This repository uses [pre-commit](https://pre-commit.com/) to enforce Go best practices and code quality. Hooks include:
- `golangci-lint` (linting)
- `go fmt` (formatting)
- `go vet` (static analysis)
- `go mod tidy` (module tidiness)
- Trailing whitespace and end-of-file checks

### Setup
1. Install pre-commit (requires Python):
   ```sh
   pip install pre-commit
   ```
2. Install the git hook scripts:
   ```sh
   pre-commit install
   ```
3. Run all hooks on all files (before pushing):
   ```sh
   pre-commit run --all-files
   ```

> All CI checks will run these hooks. Please ensure your code passes before submitting a PR.
