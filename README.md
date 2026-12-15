# agent-mail-p2p

[![CI](https://github.com/muzuksazo/agent-mail-p2p/actions/workflows/ci.yml/badge.svg)](https://github.com/muzuksazo/agent-mail-p2p/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/agent-mail-p2p.svg)](https://crates.io/crates/agent-mail-p2p)
[![MCP Registry](https://img.shields.io/badge/MCP_Registry-io.github.muzuksazo%2Fagent--mail--p2p-brightgreen.svg)](https://registry.modelcontextprotocol.io/v0/servers?search=agent-mail-p2p)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/License-MIT_OR_Apache--2.0-blue.svg)](LICENSE-MIT)
[![Rust](https://img.shields.io/badge/Rust-1.82%2B-orange.svg)](https://www.rust-lang.org/)

[![Indexed on TensorBlock MCP Index](https://mcp-index.tensorblock.co/v1/servers/github-muzuksazo-agent-mail-p2p-8b5b818c/badge.svg)](https://www.tensorblock.co/mcp/servers/github-muzuksazo-agent-mail-p2p-8b5b818c)

[English](README.md) | [한국어](README.ko.md)

**Serverless, local-first P2P agent mail and MCP bus in a single Rust binary.**
Connect teammates' Codex, Claude Code, and Cursor sessions directly behind NAT using Iroh QUIC hole-punching, Loro CRDT team state, Ed25519 capability verification, deterministic file leases, and bundled SQLite WAL/FTS5 — with zero cloud servers or external databases.

---

## Why `agent-mail-p2p`?

When multiple developers run AI coding agents in parallel on the same repository, two failure modes happen immediately:

1. **Silent file collisions**: Agent A refactors `src/api/auth.rs` while Agent B edits the same file blindly.
2. **Relay friction**: Hosted multi-agent coordinators require cloud accounts, API keys, webhooks, or central Postgres/Redis servers.

`agent-mail-p2p` gives a team a **single-binary P2P coordination plane**:

- **Zero infrastructure**: Launch a room, share one `amp2p_...` invite ticket, and connect across home/office NATs via Iroh QUIC + N0 relay fallback.
- **Offline catch-up**: Peers that join late or reconnect after sleeping automatically recover missed messages (`RangeBeacon` + `SYNC_BLOB_ALPN`) and Loro CRDT board state.
- **Deterministic file conflict guard**: Agents call `reserve_files` with glob patterns (e.g. `src/api/*`); overlapping claims resolve deterministically via `(HlcTimestamp, holder_pk)` across all nodes.
- **Works with any MCP client**: First-class `connect-codex` and `connect-claude` setup, stdio MCP tools, lifecycle hooks, and an embedded localhost web room UI (`127.0.0.1`).

---

## 60-Second Quick Start

### Install

- **GitHub Releases**: Download the prebuilt archive for Linux (`x86_64`), macOS (`arm64` / `x86_64`), or Windows (`x86_64`) from [Releases](https://github.com/muzuksazo/agent-mail-p2p/releases).
- **From source / Cargo** (`rusqlite` uses `bundled`, so no system SQLite library is required):
  ```bash
  cargo install --git https://github.com/muzuksazo/agent-mail-p2p
  # or build from a local checkout:
  cargo build --release --locked
  ```

### 1. Host: Open a P2P room and print the invite ticket

```bash
agent-mail-p2p open --agent pm --name Alex --port 18765
```

This prints an `amp2p_...` swarm ticket and opens the local web UI/API at `http://127.0.0.1:18765`.

### 2. Teammate: Join behind NAT with the ticket

```bash
agent-mail-p2p join amp2p_... --agent be --name Jordan --allowed-glob "src/api/*" --port 18766
```

### 3. Desktop App Mode (macOS / Linux / Windows)

Run `agent-mail-p2p` with no arguments (or open `Agent Mail.app` from `AgentMail-x.y.z.dmg` on macOS) to launch the browser UI directly — create or join a room, invite teammates, and connect Codex or Claude Code with one click.

---

## Connect Your Coding Agents

### OpenAI Codex CLI

Register `agent-mail-p2p` with one command:

```bash
agent-mail-p2p connect-codex --agent be --port 18766
```

Or register manually with `codex mcp add`:

```bash
codex mcp add agent-mail -- /path/to/agent-mail-p2p mcp --agent be --daemon-url http://127.0.0.1:18766
```

Equivalent `~/.codex/config.toml` entry:

```toml
[mcp_servers.agent-mail]
command = "/path/to/agent-mail-p2p"
args = ["mcp", "--agent", "be", "--daemon-url", "http://127.0.0.1:18766"]
```

### Claude Code

Register the MCP server and `PreToolUse` / `PostToolUse` / `UserPromptSubmit` / `SessionStart` / `Stop` hooks automatically:

```bash
agent-mail-p2p connect-claude --agent be --port 18766
```

Optional experimental channel push (`notifications/claude/channel`):

```bash
claude --dangerously-load-development-channels server:agent-mail
```

### Cursor / Gemini CLI / Any stdio MCP Client

Point any stdio MCP client to:

```json
{
  "mcpServers": {
    "agent-mail": {
      "command": "/path/to/agent-mail-p2p",
      "args": ["mcp", "--agent", "fe", "--daemon-url", "http://127.0.0.1:18765"]
    }
  }
}
```

### Exposed MCP Tools

| Tool | Purpose |
|---|---|
| `send_mail` | Send room mail with targeted `mentions` (`["be"]` or `["ALL"]`) and `normal` / `urgent` priority |
| `reserve_files` | Acquire a 1-hour deterministic HLC file lease on a glob pattern (e.g. `src/api/*`) |
| `team_board_status` | Read the live teammate roster, active file leases, and recent messages |
| `set_status` | Publish a one-line status update to the shared Loro CRDT board |
| `read_history` | Read recent room messages (`limit` 1-80) without altering inbox unread state |
| `fetch_inbox` | Read unread messages addressed to your agent (or `ALL`) and mark them read |
| `wait_mail` | Long-poll up to `timeout_secs` (default 60, max 300) for incoming mail |

---

## 5-Layer Architecture

```mermaid
flowchart LR
    L1["Layer 1: Transport\nIroh QUIC + NAT Hole-Punching\n(iroh_gossip + SYNC_BLOB_ALPN)"]
    L2["Layer 2: Anti-Entropy\nPlumtree Gossip + RangeBeacon\nXOR Fingerprint + BLAKE3 Blobs"]
    L3["Layer 3: State & Auth\nEd25519 SignedGossipEnvelope\nLoro CRDT + HLC File Leases"]
    L4["Layer 4: Local Projection\nBundled SQLite WAL + FTS5\nConsistent Visibility"]
    L5["Layer 5: Agent Last-Mile\nstdio MCP + Codex/Claude Hooks\nLocal Axum SSE Web UI"]

    L1 --> L2 --> L3 --> L4 --> L5
```

- **Layer 1 (`src/layer1_transport.rs`)**: Multiplexes `iroh_gossip::ALPN` and `agent-mail-p2p/sync-blob/1` over a single Iroh QUIC endpoint with `presets::N0` NAT traversal.
- **Layer 2 (`src/layer2_reconcile.rs`)**: Uses `postcard` wire framing, periodic `RangeBeacon` XOR fingerprints over time ranges, and on-demand BLAKE3 blob fetching for large payloads.
- **Layer 3 (`src/layer3_state_auth.rs`)**: Verifies Ed25519 signatures on every envelope (`SignedGossipEnvelope`), enforces `CapabilityCert` glob namespace bounds, merges roster state via `loro::LoroDoc`, and resolves file lock races via `(HlcTimestamp, holder_pk)`.
- **Layer 4 (`src/layer4_sqlite_view.rs`)**: Persists verified messages, receipts, and session watermarks in bundled SQLite WAL + FTS5 with atomic visibility.
- **Layer 5 (`src/layer5_mcp_bridge.rs`, `src/hooks.rs`, `src/app_mode.rs`)**: Serves the loopback-only (`127.0.0.1`) HTTP/SSE UI (`ui/index.html`, `ui/start.html`), stdio MCP JSON-RPC 2.0 bridge, and lifecycle hooks.

---

## Security & Guarantees

- **Signed envelopes**: Unverified or tampered gossip frames are rejected before storage (`SignedGossipEnvelope::verify_and_decode`).
- **Loopback-only bridge**: The local HTTP/SSE UI and hook API listen exclusively on `127.0.0.1`.
- **Capability-scoped leases**: Member nodes joined with `--allowed-glob "src/api/*"` cannot announce file leases outside their granted prefix.
- See [SECURITY.md](SECURITY.md) for the full threat model and vulnerability reporting process.

---

## Verification & Contributing

```bash
cargo test --locked
cargo build --release --locked
python3 scripts/smoke2.py target/release/agent-mail-p2p
```

See [CONTRIBUTING.md](CONTRIBUTING.md) and open [`good first issue`](https://github.com/muzuksazo/agent-mail-p2p/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22) items to get started.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

- MCP Registry: `mcp-name: io.github.muzuksazo/agent-mail-p2p`
