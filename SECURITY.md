# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `0.4.x` | Yes |
| `< 0.4.0` | No (upgrade to `0.4.0` or latest) |

## Threat Model & Boundaries

- **Transport & Peer Identity**: Peer communication runs over Iroh QUIC (`presets::N0`) with TLS/Ed25519 endpoint authentication. Every gossip envelope (`SignedGossipEnvelope`) is signed with the author's Ed25519 key and verified before ingestion.
- **Capability & File Leases**: `CapabilityCert` binds an agent ID and allowed file glob prefix to a delegate public key signed by the room overseer's root key. `DeterministicLeaseArbiter` prevents silent multi-agent overwrites on overlapping file globs.
- **Local Bridge Surface**: The HTTP/SSE UI and hook endpoints bind strictly to `127.0.0.1` (loopback only). Do not expose the local bridge port to untrusted networks via reverse proxies without authentication.
- **Swarm Tickets**: Anyone holding an `amp2p_...` ticket can locate and join the room topic. Share swarm tickets only with intended collaborators.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities privately through [GitHub Security Advisories](https://github.com/muzuksazo/agent-mail-p2p/security/advisories/new). Please include:

- Affected version and OS/architecture
- Steps to reproduce or a minimal proof of concept
- Potential impact (signature bypass, local privilege escalation, data corruption, etc.)

You can expect an initial acknowledgment within 72 hours.
