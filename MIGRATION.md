# Moving to the shared bucket in v0.0.5

Starting with [v0.0.5][release], every tenant uses the same
JetStream key-value bucket. Plan the data and configuration change together.

## KV-1 · Copy data with tenant prefixes

Create a separate destination bucket such as `POLICY_DATA`. Keep the original
buckets intact while verifying the migration. Each destination key starts with the
old bucket name, a dot and the original key. Use a single NATS subject token for
each tenant ID. Avoid whitespace and the characters `.`, `*` and `>`.

| Previous bucket | Previous key    | Key in `POLICY_DATA` |
| --------------- | --------------- | -------------------- |
| `acme`          | `members.alice` | `acme.members.alice` |
| `defaults`      | `users`         | `defaults.users`     |

Copy current values as-is. Coordinate a pause in writes or replay subsequent updates
and deletes so that the new bucket matches the source at cutover. Check producer
and reader permissions on the new bucket.

## KV-2 · Change the plugin configuration

Set `plugins.nats.bucket` to the destination name. If the old configuration used
`root_bucket: defaults`, replace it with `root_tenant: defaults`. Omit `root_tenant`
when all data is tenant-scoped.

```yaml
plugins:
  nats:
    server_url: nats://127.0.0.1:4222
    bucket: POLICY_DATA
    root_tenant: defaults
```

## KV-3 · Check policies and switch traffic

The Rego built-ins still take the tenant ID. Pass `"acme"`, keeping the shared
bucket name in configuration. Verify that the first lookup and later watched
lookups agree for an existing member, a missing member and a second tenant.
Confirm that `defaults.users` appears at `data.users` and that updating a member
changes the result without restarting OPA.

Switch readers and writers together after verification. To roll back, reconcile any
writes made since cutover, then restore the previous binary, configuration and producers.

[release]: https://github.com/permitio/opa-nats/releases/tag/v0.0.5
