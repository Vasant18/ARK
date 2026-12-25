# Security

ARK is an early release (v0.1) and has not had an independent security audit.

## Reporting a problem

Please report a vulnerability privately through GitHub's "Report a vulnerability"
button on this repository's Security tab (a private advisory), not in a public
issue. Say what you found, the version, and how to reproduce it. You will get an
answer within a week.

## What ARK is built to withstand

The threat model is in [DESIGN.md](DESIGN.md#threat-model): lost disks and nodes,
bit rot, a stolen cluster token, root on one storage node, and root on one
metadata replica.

## What it does not cover

- **Traffic is not encrypted.** Nodes speak plain HTTP with a bearer token.
  Metadata traffic between replicas is signed, not encrypted. Run ARK on a private
  network or inside a tunnel (WireGuard, an IPsec VPN, or a TLS-terminating
  proxy). See [docs/deploy.md](docs/deploy.md).
- Root on a majority of the metadata replicas can rewrite the catalog.
- A stolen cluster token can lock all storage for up to a century: locks protect
  data, not space.
