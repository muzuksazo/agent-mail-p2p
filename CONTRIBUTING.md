# Contributing to `agent-mail-p2p`

Thank you for your interest in contributing to `agent-mail-p2p`.

## Prerequisites

- Rust 1.82+ (`rustup toolchain install stable`)
- Python 3.10+ (for the multi-node P2P smoke test)

SQLite is compiled via `rusqlite` (`bundled`), so no system SQLite library is required.

## Local Development & Verification

1. Run unit tests:
   ```bash
   cargo test --locked
   ```
2. Build the release binary:
   ```bash
   cargo build --release --locked
   ```
3. Run the 3-node P2P end-to-end smoke test (tests pre-join message recovery, file lease recovery, Loro CRDT member sync, empty-room join, and live bidirectional messaging):
   ```bash
   python3 scripts/smoke2.py target/release/agent-mail-p2p
   ```

## Pull Request Guidelines

- Keep HTTP routes (`/api/state`, `/api/send`, `/api/leases/reserve`, `/api/wait`, `/api/inbox`, `/api/app/*`) and CLI flags backward-compatible with `scripts/smoke2.py`.
- In `ui/start.html` and `ui/index.html`, use inline SVG icons rather than Unicode emojis.
- Add or update unit tests in the relevant `src/layer*.rs` or `src/app_mode.rs` module when modifying protocol, CRDT, lease, or CLI wiring behavior.
- Ensure `cargo test --locked` and `cargo package --locked --allow-dirty` pass cleanly before opening a PR.

## License

By contributing, you agree that your contributions will be dual-licensed under `MIT OR Apache-2.0`.
