# Security Policy

## Supported Versions

TokeiFlow is currently in pre-1.0 development (`0.1.x`). Security fixes are applied to the latest `0.1.x` release on `main`.

| Version | Supported |
|---|---|
| `0.1.x` | Yes |
| `< 0.1.0` | No |

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues.**

Instead, report vulnerabilities privately through [GitHub Security Advisories](https://github.com/Eloyye/tokei-flow/security/advisories/new) for this repository.

Please include as much of the following as possible:

- Affected crate, module, or CLI subcommand and version/commit SHA
- A clear description of the issue and its security impact
- Minimal reproduction steps or a proof-of-concept input
- Any suggested mitigation or patch

We aim to acknowledge reports within 5 business days and will coordinate a fix and disclosure timeline with you once confirmed.

## Security Model & Trust Boundaries

When embedding TokeiFlow in an application, keep these documented boundaries in mind:

- **Trusted local storage & codecs:** The optional local file store (`storage` feature) and submission journal (`FileJournal`) reject parent-directory traversal (`..`) and symbolic links, enforce exclusive directory locks, and checksum index snapshots to detect accidental corruption. They are designed for private, local cache directories and cannot authenticate a malicious local writer who modifies both data and metadata. See [Durable Result Storage](docs/guides/persistence.md#ownership-and-validation).
- **Offline inspection privacy:** Graph exports, provenance snapshots, and profiles contain node, port, workspace, selection, scope, and parameter **names**, plus cryptographic hashes of values—never raw values. Avoid placing secrets or sensitive personal data in names or external approval references, and treat snapshots over small-domain sensitive inputs as sensitive (hashes of small domains can be brute-forced). See [Developer Tooling · Privacy](docs/guides/tooling.md#privacy).
- **Host-owned credentials & spending:** TokeiFlow never stores cloud credentials, executes arbitrary remote code, or dispatches external work without explicit single-use host approval. See [Authorized External Execution](docs/guides/external-execution.md).
- **Bounded offline parsing:** `tokeiflow-inspect` validates document schemas and enforces size caps (1 MiB for graph exports; 16 MiB for snapshots and profiles) before processing, and the `--html` viewer sets a strict Content Security Policy blocking all network requests.
