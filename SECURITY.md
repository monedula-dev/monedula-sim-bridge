# Security Policy

monedula-sim-bridge listens on your computer and relays Kafka protocol
requests to the Kafka Simulator tab in your browser. It binds 127.0.0.1 only,
accepts a WebSocket only from the simulator's origins and only with the
pairing code it prints, makes no outbound connections and writes no files.
Its read-only table listeners (the Iceberg REST catalog, the S3 subset and
the Lightning Tables query API, off with `--no-tables`; the last also with
`--no-lightning`) answer only requests whose `Host` is `127.0.0.1` or
`localhost` with their own port and that carry no `Origin` header, send no
CORS headers and refuse every write.
Please report anything that breaks those properties privately.

## Reporting a vulnerability

Please use GitHub's **Private Security Advisory** flow:
<https://github.com/monedula-dev/monedula-sim-bridge/security/advisories/new>.

That routes the report to the maintainers privately. Do **not** open a public
issue or discussion for vulnerabilities.

Include:

- A description of the issue and its impact.
- Steps to reproduce, with the client and command you used.
- The version (`monedula-sim-bridge --version`) or commit you tested.

We aim to acknowledge reports within 3 business days and ship a fix within
30 days for high-severity issues.

## Supported versions

Only the latest released version is supported. Security fixes ship as patch
releases under semver (the current release line is `2.1.x`; `2.0.x` and
`1.0.x` get no further releases).

## Verifying a release

Each release signs `checksums.txt` with cosign (keyless, GitHub OIDC) and ships
an SBOM next to each archive:

```sh
cosign verify-blob \
  --certificate-identity-regexp '^https://github.com/monedula-dev/.*' \
  --certificate-oidc-issuer 'https://token.actions.githubusercontent.com' \
  --signature checksums.txt.sig --certificate checksums.txt.pem \
  checksums.txt
sha256sum --ignore-missing -c checksums.txt
```
