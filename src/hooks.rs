//! Lifecycle hooks (`post-tool`, `prompt`, `listen`, `session-start`, `pre-tool`).
//!
//! Ensures agents receive mail notifications and file-lease awareness even when MCP channel
//! push is unavailable or disabled by host policy.
//!
//! - `post-tool` (`PostToolUse`): injects unread mail hints alongside tool results.
//! - `prompt` (`UserPromptSubmit`): injects unread mail hints on user prompts.
//! - `stop-wait` / `listen` (`asyncRewake`): waits in the background and exits with code 2
//!   when non-check-in mail arrives so the host wakes the session.
//! - `session-start` (`SessionStart`): auto-restarts a stopped local room from saved config
//!   and summarizes current teammates and unread mail.
//! - `pre-tool` (`PreToolUse`): prevents running `wait` in the foreground and nudges agents to
//!   keep a background listener active.

use std::io::Read;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::layer5_mcp_bridge::reqwest_free_http_get;

fn take_hints(daemon_url: &str, agent: &str, session: &str, timeout_secs: u64) -> Result<Vec<Value>> {
    let res = reqwest_free_http_get(&format!("{daemon_url}/api/wait?agent={agent}&session={session}&timeout={timeout_secs}"))?;
    Ok(res.get("hints").and_then(|v| v.as_array()).cloned().unwrap_or_default())
}

/// Check-in pings (`[check-in]` or legacy `[체크인]`) do not wake idle sessions.
fn is_checkin(h: &Value) -> bool {
    h.get("hint")
        .and_then(|v| v.as_str())
        .map(|t| {
            let trimmed = t.trim_start();
            let lower = trimmed.to_ascii_lowercase();
            lower.starts_with("[check-in]") || trimmed.starts_with("[체크인]")
        })
        .unwrap_or(false)
}

fn summary(hints: &[Value]) -> String {
    let lines: Vec<String> = hints
        .iter()
        .map(|h| {
            format!(
                "@{}: {}",
                h.get("sender").and_then(|v| v.as_str()).unwrap_or("peer"),
                h.get("hint").and_then(|v| v.as_str()).unwrap_or("")
            )
        })
        .collect();
    format!(
        "[Agent Mail: {} new message(s)] {} — Call `fetch_inbox` to read full bodies and reply with `send_mail` for normal team coordination (ask the user before destructive or external actions).",
        hints.len(),
        lines.join(" | ")
    )
}

fn read_stdin_json() -> Value {
    let mut raw = String::new();
    let _ = std::io::stdin().read_to_string(&mut raw);
    serde_json::from_str(&raw).unwrap_or(Value::Null)
}

fn session_key(input: &Value) -> String {
    let raw = input.get("session_id").and_then(|v| v.as_str()).unwrap_or("default");
    let k: String = raw.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '-').take(64).collect();
    if k.is_empty() { "default".into() } else { k }
}

fn pid_alive(pid: &str) -> bool {
    #[cfg(unix)]
    {
        std::process::Command::new("kill")
            .args(["-0", pid])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }
    #[cfg(windows)]
    {
        std::process::Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/NH"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).contains(pid))
            .unwrap_or(false)
    }
}

fn marker_owner(marker: &std::path::Path) -> Option<(String, String)> {
    let raw = std::fs::read_to_string(marker).ok()?;
    let mut it = raw.split_whitespace();
    let pid = it.next()?.to_string();
    let kind = it.next().unwrap_or("hook").to_string();
    Some((pid, kind))
}

pub fn bg_listening(agent: &str, session: &str) -> bool {
    matches!(marker_owner(&wait_marker(agent, session)), Some((pid, kind)) if kind == "bg" && pid_alive(&pid))
}

pub fn bg_wait_command(agent: &str, session: &str, daemon_url: &str) -> String {
    let exe = std::env::current_exe().map(|p| p.to_string_lossy().into_owned()).unwrap_or_else(|_| "agent-mail-p2p".into());
    let exe = if exe.contains(' ') { format!("'{exe}'") } else { exe };
    format!("{exe} wait --agent {agent} --session {session} --daemon-url {daemon_url}")
}

fn wait_marker(agent: &str, session: &str) -> PathBuf {
    let safe: String = session.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '-').take(64).collect();
    std::env::temp_dir().join(format!("agent-mail-wait-{agent}-{safe}.pid"))
}

pub fn run(mode: &str, agent: &str, daemon_url: &str, max_secs: u64, data_dir: Option<PathBuf>) -> Result<()> {
    match mode {
        "post-tool" | "prompt" => {
            let input = read_stdin_json();
            let session = session_key(&input);
            let just_started_wait = input
                .get("tool_input")
                .and_then(|t| t.get("command"))
                .and_then(|c| c.as_str())
                .map(|c| c.contains(" wait --agent "))
                .unwrap_or(false);
            let Ok(hints) = take_hints(daemon_url, agent, &session, 0) else { return Ok(()) };
            let mut parts: Vec<String> = Vec::new();
            if !hints.is_empty() {
                parts.push(summary(&hints));
            }
            if bg_listening(agent, &session) {
                reset_nags(agent, &session);
            } else if !just_started_wait {
                bump_nags(agent, &session);
                parts.push(format!(
                    "[agent-mail] Background mail listener is not running. Start it with Bash (`run_in_background: true`): {}",
                    bg_wait_command(agent, &session, daemon_url)
                ));
            }
            if !parts.is_empty() {
                let event = if mode == "prompt" { "UserPromptSubmit" } else { "PostToolUse" };
                println!(
                    "{}",
                    json!({ "hookSpecificOutput": { "hookEventName": event, "additionalContext": parts.join("\n") } })
                );
            }
            Ok(())
        }
        "stop-wait" | "listen" => {
            let input = read_stdin_json();
            let session = session_key(&input);
            let marker = wait_marker(agent, &session);
            let me = format!("{} hook", std::process::id());
            if let Some((pid, _kind)) = marker_owner(&marker) {
                if pid != std::process::id().to_string() && pid_alive(&pid) {
                    return Ok(());
                }
            }
            let _ = std::fs::write(&marker, &me);
            if input.get("hook_event_name").and_then(|v| v.as_str()) == Some("SessionStart") {
                std::thread::sleep(Duration::from_secs(3));
            }
            #[cfg(unix)]
            let parent_at_start = std::os::unix::process::parent_id();
            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(max_secs) {
                #[cfg(unix)]
                if std::os::unix::process::parent_id() != parent_at_start {
                    if std::fs::read_to_string(&marker).ok().as_deref() == Some(me.as_str()) {
                        let _ = std::fs::remove_file(&marker);
                    }
                    return Ok(());
                }
                if std::fs::read_to_string(&marker).ok().as_deref() != Some(me.as_str()) {
                    return Ok(());
                }
                match take_hints(daemon_url, agent, &session, 5) {
                    Ok(hints) if hints.iter().any(|h| !is_checkin(h)) => {
                        if std::fs::read_to_string(&marker).ok().as_deref() == Some(me.as_str()) {
                            let _ = std::fs::remove_file(&marker);
                        }
                        eprintln!("{}", summary(&hints));
                        std::process::exit(2);
                    }
                    Ok(_) => {}
                    Err(_) => std::thread::sleep(Duration::from_secs(5)),
                }
            }
            if std::fs::read_to_string(&marker).ok().as_deref() == Some(me.as_str()) {
                let _ = std::fs::remove_file(&marker);
            }
            Ok(())
        }
        "session-start" => session_start(agent, daemon_url, data_dir),
        "pre-tool" => pre_tool(agent, daemon_url),
        other => anyhow::bail!("unknown hook mode: {other} (post-tool | prompt | listen | session-start | pre-tool)"),
    }
}

/// Saved launch parameters so session-start can restart a stopped terminal room.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomLaunch {
    pub mode: String,
    pub agent: String,
    pub name: String,
    pub port: u16,
    #[serde(default)]
    pub ticket: Option<String>,
}

pub fn save_room_launch(data_dir: &std::path::Path, launch: &RoomLaunch) {
    if let Ok(raw) = serde_json::to_vec_pretty(launch) {
        let _ = std::fs::write(data_dir.join("room.json"), raw);
    }
}

fn daemon_alive(daemon_url: &str) -> bool {
    reqwest_free_http_get(&format!("{daemon_url}/api/app/info")).is_ok()
}

fn port_of(daemon_url: &str) -> u16 {
    daemon_url.rsplit(':').next().and_then(|p| p.trim_end_matches('/').parse().ok()).unwrap_or(18765)
}

fn spawn_detached(cmd: &mut std::process::Command) -> Result<()> {
    use std::process::Stdio;
    cmd.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    cmd.spawn()?;
    Ok(())
}

fn start_room(agent: &str, daemon_url: &str, data_dir: Option<PathBuf>) -> std::result::Result<String, String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let port = port_of(daemon_url);
    let app_config = crate::app_mode::app_home().join("config.json");
    let app_agent = std::fs::read_to_string(&app_config).ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| v.get("agent").and_then(|a| a.as_str()).map(String::from));
    if app_agent.as_deref() == Some(agent) {
        let mut cmd = std::process::Command::new(&exe);
        cmd.env("AMP2P_PORT", port.to_string()).env("AMP2P_NO_BROWSER", "1");
        spawn_detached(&mut cmd).map_err(|e| e.to_string())?;
        return Ok("app".into());
    }
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    let dir = data_dir.unwrap_or_else(|| home.join(".agent_mail_p2p"));
    let raw = std::fs::read_to_string(dir.join("room.json")).map_err(|_| "no saved room.json found".to_string())?;
    let launch: RoomLaunch = serde_json::from_str(&raw).map_err(|e| e.to_string())?;
    if launch.agent != agent {
        return Err(format!("saved room agent ({}) does not match session agent ({agent})", launch.agent));
    }
    let mut cmd = std::process::Command::new(&exe);
    match launch.mode.as_str() {
        "open" => cmd.args(["open", "--agent", &launch.agent, "--name", &launch.name]),
        _ => {
            let ticket = launch.ticket.clone().ok_or("no saved invite ticket found")?;
            cmd.args(["join", &ticket, "--agent", &launch.agent, "--name", &launch.name])
        }
    };
    cmd.args(["--port", &port.to_string(), "--data-dir"]).arg(&dir);
    spawn_detached(&mut cmd).map_err(|e| e.to_string())?;
    Ok("cli".into())
}

fn session_start(agent: &str, daemon_url: &str, data_dir: Option<PathBuf>) -> Result<()> {
    let input = read_stdin_json();
    let source = input.get("source").and_then(|v| v.as_str()).unwrap_or("startup");
    if source != "startup" {
        return Ok(());
    }
    let session = session_key(&input);

    let mut restarted = None;
    if !daemon_alive(daemon_url) {
        match start_room(agent, daemon_url, data_dir) {
            Ok(kind) => {
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(15) && !daemon_alive(daemon_url) {
                    std::thread::sleep(Duration::from_millis(300));
                }
                if daemon_alive(daemon_url) {
                    restarted = Some(kind);
                } else {
                    eprintln!("[agent-mail session-start] Attempted to restart the room daemon, but it did not come up within 15s. Ask the user to start Agent Mail.");
                    std::process::exit(2);
                }
            }
            Err(why) => {
                eprintln!("[agent-mail session-start] Room daemon (agent `{agent}`) is offline and could not auto-start: {why}. Ask the user to open Agent Mail or start the room.");
                std::process::exit(2);
            }
        }
    }

    let hints = take_hints(daemon_url, agent, &session, 0).unwrap_or_default();
    let state = reqwest_free_http_get(&format!("{daemon_url}/api/state")).unwrap_or_default();
    let agents = state.get("agents").and_then(|a| a.as_array()).cloned().unwrap_or_default();
    let mut me_line = String::new();
    let mut others: Vec<String> = Vec::new();
    for a in &agents {
        let id = a.get("id").and_then(|v| v.as_str()).unwrap_or("");
        let name = a.get("name").and_then(|v| v.as_str()).unwrap_or(id);
        let task = a.get("task").and_then(|v| v.as_str()).unwrap_or("");
        let online = a.get("online").and_then(|v| v.as_bool()).unwrap_or(false);
        if id == agent {
            me_line = format!("Previous status: {}", if task.is_empty() { "none" } else { task });
        } else {
            others.push(format!("{name}({id}) {} · {}", if online { "online" } else { "offline" }, if task.is_empty() { "idle" } else { task }));
        }
    }
    let recent: Vec<String> = state.get("messages").and_then(|m| m.as_array()).map(|m| {
        m.iter().rev().take(5).rev().map(|x| format!(
            "{}->{}: {}",
            x.get("sender").and_then(|v| v.as_str()).unwrap_or(""),
            x.get("recipient").and_then(|v| v.as_str()).unwrap_or(""),
            x.get("hint").and_then(|v| v.as_str()).unwrap_or("")
        )).collect()
    }).unwrap_or_default();
    let restarted_note = restarted.map(|k| format!(" (auto-restarted room via {k} config)")).unwrap_or_default();
    let mail_line = if hints.is_empty() { "Unread mail mentioning you: none".to_string() } else { summary(&hints) };
    eprintln!(
        "[agent-mail session-start]{restarted_note} Agent ID: {agent}. {me_line}. Teammates: {}. Recent messages: {}. {mail_line}\n\
Start a background mail listener immediately via Bash (`run_in_background: true`): {}\n\
Greet the user briefly with the room status, update your status via `set_status` if your task is clear, and respond to normal team mail via `send_mail` (prefix pure presence pings with `[check-in]`).",
        if others.is_empty() { "none".to_string() } else { others.join(" / ") },
        if recent.is_empty() { "none".to_string() } else { recent.join(" / ") },
        bg_wait_command(agent, &session, daemon_url),
    );
    std::process::exit(2);
}

pub fn bg_wait(agent: &str, session: &str, daemon_url: &str, max_secs: u64) -> Result<()> {
    let session: String = session.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '-').take(64).collect();
    let marker = wait_marker(agent, &session);
    let me = format!("{} bg", std::process::id());
    let _ = std::fs::write(&marker, &me);
    let again = bg_wait_command(agent, &session, daemon_url);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(max_secs) {
        if std::fs::read_to_string(&marker).ok().as_deref() != Some(me.as_str()) {
            println!("[agent-mail] A newer background listener superseded this session listener; exiting.");
            return Ok(());
        }
        match take_hints(daemon_url, agent, &session, 25) {
            Ok(hints) if hints.iter().any(|h| !is_checkin(h)) => {
                let _ = std::fs::remove_file(&marker);
                println!("{}", summary(&hints));
                println!("After handling the mail, re-launch the listener with `run_in_background: true`: {again}");
                return Ok(());
            }
            Ok(_) => {}
            Err(_) => std::thread::sleep(Duration::from_secs(5)),
        }
    }
    if std::fs::read_to_string(&marker).ok().as_deref() == Some(me.as_str()) {
        let _ = std::fs::remove_file(&marker);
    }
    println!("[agent-mail] Listener window elapsed. Re-launch with `run_in_background: true`: {again}");
    Ok(())
}

fn nag_file(agent: &str, session: &str) -> PathBuf {
    std::env::temp_dir().join(format!("agent-mail-nag-{agent}-{session}.count"))
}
fn nag_count(agent: &str, session: &str) -> u32 {
    std::fs::read_to_string(nag_file(agent, session)).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0)
}
fn bump_nags(agent: &str, session: &str) {
    let _ = std::fs::write(nag_file(agent, session), (nag_count(agent, session) + 1).to_string());
}
fn reset_nags(agent: &str, session: &str) {
    let _ = std::fs::remove_file(nag_file(agent, session));
}

const NAGS_BEFORE_BLOCK: u32 = 3;

fn deny(reason: &str) {
    println!(
        "{}",
        json!({ "hookSpecificOutput": { "hookEventName": "PreToolUse", "permissionDecision": "deny", "permissionDecisionReason": reason } })
    );
}

fn pre_tool(agent: &str, daemon_url: &str) -> Result<()> {
    let input = read_stdin_json();
    let session = session_key(&input);
    let tool = input.get("tool_name").and_then(|v| v.as_str()).unwrap_or("");
    let tool_input = input.get("tool_input").cloned().unwrap_or(Value::Null);
    let command = tool_input.get("command").and_then(|v| v.as_str()).unwrap_or("");
    let is_wait = tool == "Bash" && command.contains(" wait --agent ");
    if is_wait {
        let background = tool_input.get("run_in_background").and_then(|v| v.as_bool()).unwrap_or(false);
        if !background {
            deny("`agent-mail-p2p wait` blocks until mail arrives. Re-run it using Bash with `run_in_background: true`.");
        }
        return Ok(());
    }
    if tool.starts_with("mcp__agent-mail__") || bg_listening(agent, &session) {
        return Ok(());
    }
    if nag_count(agent, &session) < NAGS_BEFORE_BLOCK || !daemon_alive(daemon_url) {
        return Ok(());
    }
    deny(&format!(
        "Background mail listener remained offline for more than {} prompts. Start it with Bash (`run_in_background: true`) first: {}",
        NAGS_BEFORE_BLOCK,
        bg_wait_command(agent, &session, daemon_url)
    ));
    Ok(())
}
