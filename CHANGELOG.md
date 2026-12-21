# Changelog

The entries below cover the existing [GitHub releases][releases], newest first.
See the [migration guide](MIGRATION.md) if you use a separate bucket per tenant.

## [v0.0.7] · 2026-08-20

Log each applied NATS key update at info level with its operation, key, OPA path
and revision. The log omits the value. [#6](https://github.com/permitio/opa-nats/pull/6)

## [v0.0.6] · 2026-06-15

Allow an optional JetStream `domain` for connections across a leaf node.
[#5](https://github.com/permitio/opa-nats/pull/5)

## [v0.0.5] · 2026-06-04

**Breaking change.** Use one shared key-value bucket with tenant-prefixed keys.
Set `bucket` explicitly and replace `root_bucket` with `root_tenant` where needed.
[#4](https://github.com/permitio/opa-nats/pull/4)

## [v0.0.4] · 2026-05-10

Release the watcher manager lock before starting a watcher to prevent a deadlock.
[#3](https://github.com/permitio/opa-nats/pull/3)

## [v0.0.3] · 2025-10-09

Fix configuration handling and a race when stopping a watcher.

## [v0.0.2] · 2025-09-04

Support NATS JWT authentication with `user_jwt` and `user_nkey_seed`.

## [v0.0.1] · 2025-08-07

Introduce the NATS key-value plugin for OPA's in-memory store.
[#1](https://github.com/permitio/opa-nats/pull/1)

[releases]: https://github.com/permitio/opa-nats/releases
[v0.0.7]: https://github.com/permitio/opa-nats/releases/tag/v0.0.7
[v0.0.6]: https://github.com/permitio/opa-nats/releases/tag/v0.0.6
[v0.0.5]: https://github.com/permitio/opa-nats/releases/tag/v0.0.5
[v0.0.4]: https://github.com/permitio/opa-nats/releases/tag/v0.0.4
[v0.0.3]: https://github.com/permitio/opa-nats/releases/tag/v0.0.3
[v0.0.2]: https://github.com/permitio/opa-nats/releases/tag/v0.0.2
[v0.0.1]: https://github.com/permitio/opa-nats/releases/tag/v0.0.1
