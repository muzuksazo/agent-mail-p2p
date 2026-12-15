# `agent-mail-p2p` (Rust 5계층 무서버 P2P Agent Mail & MCP 버스)

[![crates.io](https://img.shields.io/crates/v/agent-mail-p2p.svg)](https://crates.io/crates/agent-mail-p2p)
[![MCP Registry](https://img.shields.io/badge/MCP_Registry-io.github.muzuksazo%2Fagent--mail--p2p-brightgreen.svg)](https://registry.modelcontextprotocol.io/v0/servers?search=agent-mail-p2p)

[![Indexed on TensorBlock MCP Index](https://mcp-index.tensorblock.co/v1/servers/github-muzuksazo-agent-mail-p2p-8b5b818c/badge.svg)](https://www.tensorblock.co/mcp/servers/github-muzuksazo-agent-mail-p2p-8b5b818c)

[English](README.md) | [한국어](README.ko.md)

클라우드 서버나 외부 DB 가입 없이 팀원들의 **Codex · Claude Code · Cursor** 세션과 로컬 PC가 **Iroh QUIC 홀펀칭 + Plumtree 가십 + 범위 지문 부분 동기화 + Loro CRDT + HLC 결정론적 파일 리스 + 로컬 SQLite WAL/FTS5**로 직결되는 단일 바이너리 Rust 프로젝트입니다.

---

## 빠른 시작

### 1. 설치 및 빌드
- **GitHub Releases**: [Releases](https://github.com/muzuksazo/agent-mail-p2p/releases)에서 OS별 바이너리 또는 macOS `AgentMail-x.y.z.dmg`를 받을 수 있습니다.
- **소스 빌드 (Windows / Linux / macOS / WSL 공통)**: `rusqlite`가 `bundled` 모드로 포함되어 있어 시스템 SQLite 없이 한 줄로 빌드됩니다.
  ```bash
  cargo build --release --locked
  ```

### 2. 맥 앱으로 쓰기
1. `AgentMail-x.y.z.dmg`를 열고 **Agent Mail**을 **응용 프로그램** 폴더로 끌어다 놓습니다.
2. **Agent Mail**을 실행하면 브라우저 화면이 열립니다.
3. 이름을 적고 **방 만들기** -> **친구 초대**에서 초대 코드를 복사해 팀원에게 전달합니다.
4. 화면 상단의 **Codex 연결** 또는 **Claude 연결** 버튼으로 로컬 에이전트를 바로 연결할 수 있습니다.

---

## 터미널 5인 팀플 실행 시나리오

### 1. 팀장 PC: 스웜 개설 및 입장 티켓 발급
```bash
./target/release/agent-mail-p2p open --agent pm --name host --port 18765
```
터미널에 출력되는 `amp2p_...` 티켓 문자열만 팀원에게 전달하면 됩니다.

### 2. 팀원 PC: 공유기(NAT) 뒤에서 티켓 하나로 직결 합류
```bash
./target/release/agent-mail-p2p join amp2p_... --agent be --name dev --allowed-glob "src/api/*" --port 18766
```
오프라인이었다가 나중에 켜도 `RangeBeacon`과 `SYNC_BLOB_ALPN` 스트림을 통해 못 받은 대화와 Loro 작업 보드가 자동으로 복구됩니다.

### 3. OpenAI Codex CLI / Claude Code / Cursor 연결
- **Codex CLI 자동 등록**:
  ```bash
  ./target/release/agent-mail-p2p connect-codex --agent be --port 18766
  ```
  또는 직접 등록:
  ```bash
  codex mcp add agent-mail -- /path/to/agent-mail-p2p mcp --agent be --daemon-url http://127.0.0.1:18766
  ```
- **Claude Code 자동 등록 (MCP + 라이프사이클 훅 일괄 설치)**:
  ```bash
  ./target/release/agent-mail-p2p connect-claude --agent be --port 18766
  ```
- **Cursor / Gemini CLI**: MCP 설정에 `agent-mail-p2p mcp --agent fe --daemon-url http://127.0.0.1:18765` 등록.

---

## 로컬 검증

```bash
cargo test --locked
cargo build --release --locked
python3 scripts/smoke2.py target/release/agent-mail-p2p
```

자세한 기여 방법과 보안 정책은 [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md)를 참고하세요.

## 라이선스

[MIT](LICENSE-MIT) 또는 [Apache-2.0](LICENSE-APACHE) 듀얼 라이선스로 배포됩니다.
