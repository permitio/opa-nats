# Security policy

## Report a vulnerability

Use [Report a vulnerability][private] under this repository's **Security** tab.
If the form is unavailable, contact <support@permit.io>. Keep reports out of public
issues and pull requests.

Share the affected commit or module version, OPA and NATS versions, deployment type,
and a minimal reproduction with synthetic tenant IDs and data. Describe the expected
and actual results. Remove credentials, private keys, tokens, NKey seeds, server
addresses, policy values and customer details from logs or screenshots.

If a credential has been exposed, alert its owner privately and arrange rotation.
Retain the commit and file location for investigation. Never copy the credential
into a report.

## Supported versions and disclosure

Security fixes target the current code on `main`. Include any affected
[released versions](CHANGELOG.md) in your report. Maintainers assess impact privately,
coordinate the fix or mitigation and agree on a disclosure date with the reporter.
Please keep the details private until then.

## Operating the plugin

- Treat the OPA management API and JetStream as privileged services. The sample stack
  uses unauthenticated services on loopback for development only.
- Derive tenant IDs from trusted application state. The plugin's key prefixes organize
  data. They do not grant or enforce tenant access.
- Restrict write access to the bucket. The optional root tenant can set data at OPA's
  root and should have a dedicated, trusted producer.
- Supply credentials from a secret store or a protected file. Verify TLS certificates.
  Restrict access to logs, which can include tenant IDs, key names, paths and revisions.

[private]: https://github.com/permitio/opa-nats/security/advisories/new
