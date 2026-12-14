//! App mode: launching with no arguments (e.g., double-clicking the app bundle) opens the browser UI.
//!
//! 1. If already running on the configured port, open the browser and exit.
//! 2. If a saved room config exists, reconnect automatically and open the team room UI.
//! 3. Otherwise serve the start page to create a room or paste an invite code, save it, then continue to (2).
//!
//! Environment overrides: `AMP2P_HOME` (data directory), `AMP2P_PORT` (default 18765),
//! `AMP2P_NO_BROWSER=1` (skip opening browser).

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use axum::extract::State;
use axum::response::Html;
use axum::routing::{get, post};
use axum::{Json, Router as AxumRouter};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::oneshot;

use crate::layer1_transport::SwarmTicket;
use crate::layer5_mcp_bridge::LocalBridgeState;

const START_PAGE_HTML: &str = include_str!("../ui/start.html");

/// Runtime metadata exposed to the local UI.
#[derive(Clone, Default)]
pub struct AppInfo {
    pub app_mode: bool,
    pub role: String,
    pub name: String,
    pub ticket: String,
    pub port: u16,
    pub config_path: Option<PathBuf>,
}

/// Persisted room configuration so app mode rejoins the same room on restart.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AppConfig {
    /// "host" (room creator) or "member" (invited peer)
    pub role: String,
    pub agent: String,
    pub name: String,
    /// Host only: gossip topic hex so restarts keep the same room.
    #[serde(default)]
    pub topic_hex: Option<String>,
    /// Member only: saved invite ticket.
    #[serde(default)]
    pub ticket: Option<String>,
}

fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

pub fn app_home() -> PathBuf {
    if let Ok(h) = std::env::var("AMP2P_HOME") {
        if !h.trim().is_empty() {
            return PathBuf::from(h);
        }
    }
    #[cfg(target_os = "macos")]
    {
        let home = user_home_dir().unwrap_or_else(|| PathBuf::from("."));
        return home.join("Library/Application Support/AgentMail");
    }
    #[cfg(target_os = "windows")]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(local).join("AgentMail");
        }
        let home = user_home_dir().unwrap_or_else(|| PathBuf::from("."));
        return home.join(".agent-mail-p2p");
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        if let Some(xdg) = std::env::var_os("XDG_DATA_HOME") {
            if !xdg.is_empty() {
                return PathBuf::from(xdg).join("agent-mail-p2p");
            }
        }
        let home = user_home_dir().unwrap_or_else(|| PathBuf::from("."));
        home.join(".local/share/agent-mail-p2p")
    }
}

pub fn app_port() -> u16 {
    std::env::var("AMP2P_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(18765)
}

fn config_path(home: &Path) -> PathBuf {
    home.join("config.json")
}

fn load_config(home: &Path) -> Option<AppConfig> {
    let raw = std::fs::read_to_string(config_path(home)).ok()?;
    serde_json::from_str(&raw).ok()
}

fn save_config(home: &Path, cfg: &AppConfig) -> Result<()> {
    std::fs::create_dir_all(home)?;
    std::fs::write(config_path(home), serde_json::to_vec_pretty(cfg)?)?;
    Ok(())
}

fn port_in_use(port: u16) -> bool {
    std::net::TcpStream::connect_timeout(
        &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
        Duration::from_millis(300),
    )
    .is_ok()
}

fn open_browser(port: u16) {
    if std::env::var("AMP2P_NO_BROWSER").as_deref() == Ok("1") {
        return;
    }
    let url = format!("http://127.0.0.1:{port}/");
    #[cfg(target_os = "macos")]
    let _ = std::process::Command::new("open").arg(&url).spawn();
    #[cfg(target_os = "windows")]
    let _ = std::process::Command::new("cmd").args(["/C", "start", "", &url]).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let _ = std::process::Command::new("xdg-open").arg(&url).spawn();
}

/// Open the browser once the local HTTP server starts accepting connections.
fn open_browser_when_ready(port: u16) {
    tokio::spawn(async move {
        for _ in 0..100 {
            if port_in_use(port) {
                open_browser(port);
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
}

fn random_member_id() -> String {
    const ALPHA: &[u8] = b"abcdefghjkmnpqrstuvwxyz23456789";
    let bytes: [u8; 4] = rand::random();
    let tail: String = bytes.iter().map(|b| ALPHA[*b as usize % ALPHA.len()] as char).collect();
    format!("m{tail}")
}

/// App mode entrypoint.
pub async fn run() -> Result<()> {
    let port = app_port();
    let home = app_home();

    if std::env::var("AMP2P_WAIT_PORT").as_deref() == Ok("1") {
        // Relaunched right after "Switch Room": wait for the previous process to release the port.
        for _ in 0..80 {
            if !port_in_use(port) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    } else if port_in_use(port) {
        open_browser(port);
        return Ok(());
    }

    std::fs::create_dir_all(&home).with_context(|| format!("cannot create {}", home.display()))?;
    open_browser_when_ready(port);

    let cfg = match load_config(&home) {
        Some(cfg) => cfg,
        None => {
            let cfg = run_start_page(port).await?;
            save_config(&home, &cfg)?;
            cfg
        }
    };

    let info = AppInfo {
        app_mode: true,
        role: cfg.role.clone(),
        name: cfg.name.clone(),
        ticket: String::new(),
        port,
        config_path: Some(config_path(&home)),
    };
    // Keep per-room history isolated under data/<topic_prefix>.
    if cfg.role == "host" {
        let topic_hex = cfg.topic_hex.clone().context("host config without topic")?;
        let decoded = data_encoding::HEXLOWER
            .decode(topic_hex.as_bytes())
            .context("bad topic in config")?;
        let mut topic = [0u8; 32];
        topic.copy_from_slice(&decoded[..32]);
        let data_dir = home.join("data").join(&topic_hex[..12]);
        crate::start_host(cfg.agent, cfg.name, topic, port, data_dir, info).await
    } else {
        let ticket = cfg.ticket.clone().context("member config without ticket")?;
        let parsed = SwarmTicket::from_str(&ticket)?;
        let room = data_encoding::HEXLOWER.encode(&parsed.topic.as_bytes()[..6]);
        let data_dir = home.join("data").join(room);
        crate::start_member(ticket, cfg.agent, cfg.name, "*".into(), port, data_dir, info).await
    }
}

// ---------------------------------------------------------------------------
// Start page (shown only when no room config exists yet)
// ---------------------------------------------------------------------------

struct StartState {
    done: Mutex<Option<oneshot::Sender<AppConfig>>>,
}

#[derive(Deserialize)]
struct CreateBody {
    name: String,
}

#[derive(Deserialize)]
struct JoinBody {
    name: String,
    code: String,
}

fn clean_name(raw: &str) -> Option<String> {
    let n: String = raw.trim().chars().take(20).collect();
    if n.is_empty() {
        None
    } else {
        Some(n)
    }
}

async fn run_start_page(port: u16) -> Result<AppConfig> {
    let (tx, rx) = oneshot::channel::<AppConfig>();
    let state = Arc::new(StartState { done: Mutex::new(Some(tx)) });
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let (cfg_tx, cfg_rx) = oneshot::channel::<AppConfig>();

    tokio::spawn(async move {
        if let Ok(cfg) = rx.await {
            // Give the browser time to receive the JSON response before shutting down the start server.
            tokio::time::sleep(Duration::from_millis(300)).await;
            let _ = cfg_tx.send(cfg);
            let _ = stop_tx.send(());
        }
    });

    let app = AxumRouter::new()
        .route("/", get(|| async { Html(START_PAGE_HTML) }))
        .route("/api/app/info", get(|| async { Json(json!({ "stage": "start" })) }))
        .route("/api/app/create", post(start_create))
        .route("/api/app/join", post(start_join))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = stop_rx.await;
        })
        .await?;
    cfg_rx.await.context("start page closed without a choice")
}

fn finish(st: &StartState, cfg: AppConfig) -> Json<Value> {
    if let Some(tx) = st.done.lock().unwrap().take() {
        let _ = tx.send(cfg);
        Json(json!({ "ok": true }))
    } else {
        Json(json!({ "ok": false, "error": "Already starting your room. Please wait a moment." }))
    }
}

async fn start_create(State(st): State<Arc<StartState>>, Json(b): Json<CreateBody>) -> Json<Value> {
    let Some(name) = clean_name(&b.name) else {
        return Json(json!({ "ok": false, "error": "Please enter your display name." }));
    };
    let topic: [u8; 32] = rand::random();
    finish(
        &st,
        AppConfig {
            role: "host".into(),
            agent: "pm".into(),
            name,
            topic_hex: Some(data_encoding::HEXLOWER.encode(&topic)),
            ticket: None,
        },
    )
}

async fn start_join(State(st): State<Arc<StartState>>, Json(b): Json<JoinBody>) -> Json<Value> {
    let Some(name) = clean_name(&b.name) else {
        return Json(json!({ "ok": false, "error": "Please enter your display name." }));
    };
    let code: String = b.code.split_whitespace().collect();
    if SwarmTicket::from_str(&code).is_err() {
        return Json(json!({
            "ok": false,
            "error": "Invalid invite code. Paste the full amp2p_... ticket from start to finish."
        }));
    }
    finish(
        &st,
        AppConfig {
            role: "member".into(),
            agent: random_member_id(),
            name,
            topic_hex: None,
            ticket: Some(code),
        },
    )
}

// ---------------------------------------------------------------------------
// Running node app API (room UI controls)
// ---------------------------------------------------------------------------

fn mcp_args_for(agent: &str, port: u16) -> Vec<String> {
    let mut args = vec!["mcp".to_string(), "--agent".to_string(), agent.to_string()];
    if port != 18765 {
        args.push("--daemon-url".into());
        args.push(format!("http://127.0.0.1:{port}"));
    }
    args
}

fn current_exe_string() -> String {
    std::env::current_exe()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "agent-mail-p2p".into())
}

pub(crate) fn shell_quote(s: &str) -> String {
    if !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || "-_./:".contains(c)) {
        s.to_string()
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

fn claude_command_line(agent: &str, port: u16) -> String {
    let mut parts = vec![
        "claude".to_string(),
        "mcp".into(),
        "add".into(),
        "-s".into(),
        "user".into(),
        "agent-mail".into(),
        "--".into(),
        shell_quote(&current_exe_string()),
    ];
    parts.extend(mcp_args_for(agent, port));
    parts.join(" ")
}

pub(crate) fn codex_command_line_with_exe(exe: &str, agent: &str, port: u16) -> String {
    let mut parts = vec![
        "codex".to_string(),
        "mcp".into(),
        "add".into(),
        "agent-mail".into(),
        "--".into(),
        shell_quote(exe),
    ];
    parts.extend(mcp_args_for(agent, port));
    parts.join(" ")
}

fn codex_command_line(agent: &str, port: u16) -> String {
    codex_command_line_with_exe(&current_exe_string(), agent, port)
}

pub async fn api_app_info(State(st): State<Arc<LocalBridgeState>>) -> Json<Value> {
    Json(json!({
        "stage": "running",
        "app_mode": st.app.app_mode,
        "version": env!("CARGO_PKG_VERSION"),
        "agent": st.agent_id,
        "name": st.app.name,
        "role": st.app.role,
        "is_host": st.is_overseer,
        "invite_code": st.app.ticket,
        "claude_command": claude_command_line(&st.agent_id, st.app.port),
        "codex_command": codex_command_line(&st.agent_id, st.app.port),
    }))
}

/// Cross-platform lookup for CLI tools (`claude`, `codex`, etc.) even when launched from GUI/Finder.
pub fn find_cli_binary(name: &str) -> Option<PathBuf> {
    let candidates_for_dir = |dir: &Path| -> Option<PathBuf> {
        #[cfg(windows)]
        let exts = ["", ".exe", ".cmd", ".bat"];
        #[cfg(not(windows))]
        let exts = [""];
        for ext in exts {
            let p = dir.join(format!("{name}{ext}"));
            if p.is_file() {
                return Some(p);
            }
        }
        None
    };

    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            if let Some(found) = candidates_for_dir(&dir) {
                return Some(found);
            }
        }
    }

    let mut search_dirs: Vec<PathBuf> = Vec::new();
    if let Some(home) = user_home_dir() {
        search_dirs.push(home.join(".local/bin"));
        search_dirs.push(home.join(".cargo/bin"));
        if name == "claude" {
            search_dirs.push(home.join(".claude/local"));
        }
    }
    #[cfg(unix)]
    {
        search_dirs.push(PathBuf::from("/opt/homebrew/bin"));
        search_dirs.push(PathBuf::from("/usr/local/bin"));
    }

    for dir in search_dirs {
        if let Some(found) = candidates_for_dir(&dir) {
            return Some(found);
        }
    }

    #[cfg(unix)]
    {
        let shell = if cfg!(target_os = "macos") { "/bin/zsh" } else { "/bin/sh" };
        if let Ok(out) = std::process::Command::new(shell)
            .args(["-lc", &format!("command -v {name}")])
            .output()
        {
            let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !p.is_empty() && Path::new(&p).is_file() {
                return Some(PathBuf::from(p));
            }
        }
    }

    None
}

/// Install Claude Code receive/wake hooks into `~/.claude/settings.json` after creating a backup.
pub fn install_claude_hooks(agent: &str, port: u16) -> Result<String> {
    let home = user_home_dir().context("HOME/USERPROFILE is not set")?;
    let path = home.join(".claude/settings.json");
    let mut root: Value = match std::fs::read_to_string(&path) {
        Ok(raw) => serde_json::from_str(&raw).context("~/.claude/settings.json is not valid JSON")?,
        Err(_) => json!({}),
    };
    if path.exists() {
        std::fs::copy(&path, path.with_extension("json.agent-mail-backup"))?;
    }
    let exe = shell_quote(&current_exe_string());
    let url = format!("http://127.0.0.1:{port}");
    let cmd = |mode: &str| format!("{exe} hook {mode} --agent {agent} --daemon-url {url}");
    let ours = |h: &Value| {
        h.get("command").and_then(|c| c.as_str()).map(|c| c.contains(" hook post-tool ") || c.contains(" hook prompt ") || c.contains(" hook stop-wait ") || c.contains(" hook session-start ") || c.contains(" hook listen ") || c.contains(" hook pre-tool ")).unwrap_or(false)
            && h.get("command").and_then(|c| c.as_str()).map(|c| c.contains("agent-mail")).unwrap_or(false)
    };
    let hooks = root.as_object_mut().context("settings.json root must be a JSON object")?
        .entry("hooks").or_insert_with(|| json!({}));
    let wanted = [
        ("PreToolUse", json!({ "type": "command", "command": cmd("pre-tool"), "timeout": 10 })),
        ("PostToolUse", json!({ "type": "command", "command": cmd("post-tool"), "timeout": 10 })),
        ("UserPromptSubmit", json!({ "type": "command", "command": cmd("prompt"), "timeout": 10 })),
        ("SessionStart", json!({ "type": "command", "command": cmd("session-start"), "asyncRewake": true, "timeout": 60 })),
        ("SessionStart", json!({ "type": "command", "command": cmd("listen"), "asyncRewake": true, "timeout": 86400 })),
        ("UserPromptSubmit", json!({ "type": "command", "command": cmd("listen"), "asyncRewake": true, "timeout": 86400 })),
        ("Stop", json!({ "type": "command", "command": cmd("listen"), "asyncRewake": true, "timeout": 86400 })),
    ];
    let hooks_obj = hooks.as_object_mut().context("hooks must be a JSON object")?;
    for (_event, groups) in hooks_obj.iter_mut() {
        if let Some(arr) = groups.as_array_mut() {
            for g in arr.iter_mut() {
                if let Some(list) = g.get_mut("hooks").and_then(|l| l.as_array_mut()) {
                    list.retain(|h| !ours(h));
                }
            }
            arr.retain(|g| g.get("hooks").and_then(|l| l.as_array()).map(|l| !l.is_empty()).unwrap_or(true));
        }
    }
    for (event, handler) in wanted {
        let groups = hooks_obj.entry(event).or_insert_with(|| json!([]));
        let arr = groups.as_array_mut().context("hook event entry must be a JSON array")?;
        arr.push(json!({ "hooks": [handler] }));
    }
    let exe_raw = current_exe_string();
    let wanted_allow = vec![
        "mcp__agent-mail".to_string(),
        format!("Bash({exe_raw} wait:*)"),
    ];
    let perms = root.as_object_mut().context("settings.json root must be a JSON object")?
        .entry("permissions").or_insert_with(|| json!({}));
    let allow = perms.as_object_mut().context("permissions must be a JSON object")?
        .entry("allow").or_insert_with(|| json!([]));
    let arr = allow.as_array_mut().context("permissions.allow must be a JSON array")?;
    arr.retain(|v| {
        let s = v.as_str().unwrap_or("");
        !(s == "mcp__agent-mail" || s.starts_with("mcp__agent-mail__") || (s.starts_with("Bash(") && s.contains("agent-mail-p2p wait")))
    });
    for a in wanted_allow {
        arr.push(json!(a));
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&path, serde_json::to_vec_pretty(&root)?)?;
    Ok(path.display().to_string())
}

/// Register the MCP server and lifecycle hooks in Claude Code (shared by UI and CLI `connect-claude`).
pub fn connect_claude(agent: &str, port: u16) -> Value {
    let args = mcp_args_for(agent, port);
    let command = claude_command_line(agent, port);

    let hooks = install_claude_hooks(agent, port);
    let Some(claude) = find_cli_binary("claude") else {
        return json!({
            "ok": false, "reason": "no_claude",
            "message": "Claude Code CLI was not found on this machine. Run the command below in your terminal if it is installed elsewhere.",
            "command": command,
            "hooks_installed": hooks.is_ok(),
        });
    };
    let _ = std::process::Command::new(&claude).args(["mcp", "remove", "agent-mail", "-s", "user"]).output();
    let mut add_args: Vec<String> = ["mcp", "add", "-s", "user", "agent-mail", "--"].iter().map(|s| s.to_string()).collect();
    add_args.push(current_exe_string());
    add_args.extend(args);
    let added = std::process::Command::new(&claude).args(&add_args).output();
    match (added, hooks) {
        (Ok(out), Ok(settings)) if out.status.success() => json!({
            "ok": true,
            "message": "Connected to Claude Code. Open a new Claude Code session to receive team mail and file lease protection.",
            "settings": settings,
        }),
        (Ok(out), Ok(_)) => json!({
            "ok": false, "reason": "add_failed",
            "message": "Hooks were installed, but registering the MCP server failed. Paste the command below into your terminal.",
            "detail": String::from_utf8_lossy(&out.stderr).trim().to_string(), "command": command,
        }),
        (_, Err(e)) => json!({
            "ok": false, "reason": "hooks_failed",
            "message": "Failed to update Claude settings.json.", "detail": e.to_string(), "command": command,
        }),
        (Err(e), _) => json!({
            "ok": false, "reason": "spawn_failed",
            "message": "Failed to run Claude Code CLI. Paste the command below into your terminal.", "detail": e.to_string(), "command": command,
        }),
    }
}

/// Register the MCP server in OpenAI Codex CLI (shared by UI and CLI `connect-codex`).
pub fn connect_codex(agent: &str, port: u16) -> Value {
    let args = mcp_args_for(agent, port);
    let command = codex_command_line(agent, port);

    let Some(codex) = find_cli_binary("codex") else {
        return json!({
            "ok": false, "reason": "no_codex",
            "message": "Codex CLI was not found on this machine. Run the command below in your terminal if it is installed elsewhere.",
            "command": command,
        });
    };
    let _ = std::process::Command::new(&codex).args(["mcp", "remove", "agent-mail"]).output();
    let mut add_args: Vec<String> = ["mcp", "add", "agent-mail", "--"].iter().map(|s| s.to_string()).collect();
    add_args.push(current_exe_string());
    add_args.extend(args);
    match std::process::Command::new(&codex).args(&add_args).output() {
        Ok(out) if out.status.success() => json!({
            "ok": true,
            "message": "Connected to Codex CLI (`codex mcp add agent-mail`). Start a new Codex session to use agent-mail tools.",
            "command": command,
        }),
        Ok(out) => json!({
            "ok": false, "reason": "add_failed",
            "message": "Failed to register the MCP server with Codex CLI. Paste the command below into your terminal.",
            "detail": String::from_utf8_lossy(&out.stderr).trim().to_string(),
            "stdout": String::from_utf8_lossy(&out.stdout).trim().to_string(),
            "command": command,
        }),
        Err(e) => json!({
            "ok": false, "reason": "spawn_failed",
            "message": "Failed to run Codex CLI. Paste the command below into your terminal.",
            "detail": e.to_string(),
            "command": command,
        }),
    }
}

pub async fn api_connect_claude(State(st): State<Arc<LocalBridgeState>>) -> Json<Value> {
    Json(connect_claude(&st.agent_id, st.app.port))
}

pub async fn api_connect_codex(State(st): State<Arc<LocalBridgeState>>) -> Json<Value> {
    Json(connect_codex(&st.agent_id, st.app.port))
}

fn exit_soon() {
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        std::process::exit(0);
    });
}

pub async fn api_quit(State(st): State<Arc<LocalBridgeState>>) -> Json<Value> {
    if !st.app.app_mode {
        return Json(json!({ "ok": false, "error": "Quit is only available in app mode." }));
    }
    exit_soon();
    Json(json!({ "ok": true }))
}

/// Clear the saved room config and relaunch to the start screen (room history remains under data/).
pub async fn api_leave(State(st): State<Arc<LocalBridgeState>>) -> Json<Value> {
    if !st.app.app_mode {
        return Json(json!({ "ok": false, "error": "Switch Room is only available in app mode." }));
    }
    if let Some(p) = &st.app.config_path {
        let _ = std::fs::remove_file(p);
    }
    if let Ok(exe) = std::env::current_exe() {
        let _ = std::process::Command::new(exe)
            .env("AMP2P_WAIT_PORT", "1")
            .env("AMP2P_NO_BROWSER", "1")
            .spawn();
    }
    exit_soon();
    Json(json!({ "ok": true }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn test_shell_quote_and_codex_command_line() {
        assert_eq!(shell_quote("/usr/local/bin/agent-mail-p2p"), "/usr/local/bin/agent-mail-p2p");
        assert_eq!(shell_quote("/Applications/Agent Mail.app/Contents/MacOS/agent-mail-p2p"), "'/Applications/Agent Mail.app/Contents/MacOS/agent-mail-p2p'");
        assert_eq!(
            codex_command_line_with_exe("/opt/bin/agent-mail-p2p", "be", 18765),
            "codex mcp add agent-mail -- /opt/bin/agent-mail-p2p mcp --agent be"
        );
        assert_eq!(
            codex_command_line_with_exe("/Applications/Agent Mail/agent-mail-p2p", "fe", 18766),
            "codex mcp add agent-mail -- '/Applications/Agent Mail/agent-mail-p2p' mcp --agent fe --daemon-url http://127.0.0.1:18766"
        );
    }

    #[test]
    fn test_app_home_env_override() {
        let _guard = ENV_LOCK.lock().unwrap();
        let prev = std::env::var_os("AMP2P_HOME");
        std::env::set_var("AMP2P_HOME", "/tmp/amp2p-custom-home");
        assert_eq!(app_home(), PathBuf::from("/tmp/amp2p-custom-home"));
        match prev {
            Some(v) => std::env::set_var("AMP2P_HOME", v),
            None => std::env::remove_var("AMP2P_HOME"),
        }
    }
}
