//! `agent-mail-p2p` single-binary entrypoint.
//!
//! Examples:
//!   1) Host (open a P2P room and issue an Overseer root key + invite ticket):
//!      `agent-mail-p2p open --agent pm --name host --port 18765`
//!   2) Teammates (NAT traversal hole-punching join via invite ticket):
//!      `agent-mail-p2p join <TICKET> --agent be --name dev --port 18766`
//!   3) Local MCP stdio bridge for Codex, Claude Code, or Cursor:
//!      `agent-mail-p2p mcp --agent be --daemon-url http://127.0.0.1:18766`

mod app_mode;
mod hooks;
mod layer1_transport;
mod layer2_reconcile;
mod layer3_state_auth;
mod layer4_sqlite_view;
mod layer5_mcp_bridge;

use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::{Parser, Subcommand};
use ed25519_dalek::SigningKey;
use futures_lite::StreamExt;
use iroh_gossip::api::Event as GossipEvent;
use iroh_gossip::proto::TopicId;
use tokio::sync::mpsc;

use crate::layer1_transport::{load_or_create_secret_key, P2pTransportNode, SwarmTicket};
use crate::layer2_reconcile::{GossipKind, ReconcileRequest, ReconcileResponse, SignedGossipEnvelope, TimeRange};
use crate::layer3_state_auth::{now_unix_ms, CapabilityCert, HybridClock, RoleScope};
use crate::layer4_sqlite_view::SqliteProjection;
use crate::layer5_mcp_bridge::{
    build_local_http_router, run_stdio_mcp_bridge, LocalBridgeState,
};

#[derive(Parser)]
#[command(name = "agent-mail-p2p", version, about = "5-Layer Serverless P2P Agent Mail & MCP Bus")]
struct Cli {
    /// Launch interactive browser app mode when invoked without a subcommand.
    #[command(subcommand)]
    cmd: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Open a new P2P room (generates Overseer root key and prints an invite ticket)
    Open {
        #[arg(long, default_value = "pm")]
        agent: String,
        #[arg(long, default_value = "host")]
        name: String,
        #[arg(long, default_value_t = 18765)]
        port: u16,
        #[arg(long, default_value = ".agent_mail_p2p")]
        data_dir: PathBuf,
        /// Reopen an existing room from a previous invite ticket (reuses data_dir/room.topic if omitted)
        #[arg(long)]
        reopen: Option<String>,
    },
    /// Join an existing P2P swarm with an invite ticket and recover missed history
    Join {
        ticket: String,
        #[arg(long)]
        agent: String,
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "*")]
        allowed_glob: String,
        #[arg(long, default_value_t = 18765)]
        port: u16,
        #[arg(long, default_value = ".agent_mail_p2p")]
        data_dir: PathBuf,
    },
    /// Run a local stdio MCP server (plus optional Claude channel push notifications)
    Mcp {
        #[arg(long)]
        agent: String,
        #[arg(long, default_value = "http://127.0.0.1:18765")]
        daemon_url: String,
        #[arg(long)]
        no_channel_push: bool,
    },
    /// Launch browser app mode (start screen -> create/join room -> team room UI)
    App,
    /// Block until new unread mail arrives, print a summary, and exit (ideal for background agent listeners)
    Wait {
        #[arg(long)]
        agent: String,
        #[arg(long, default_value = "default")]
        session: String,
        #[arg(long, default_value = "http://127.0.0.1:18765")]
        daemon_url: String,
        #[arg(long, default_value_t = 28800)]
        max_secs: u64,
    },
    /// Register MCP server and lifecycle hooks in Claude Code (~/.claude/settings.json)
    ConnectClaude {
        #[arg(long)]
        agent: String,
        #[arg(long, default_value_t = 18765)]
        port: u16,
    },
    /// Register the agent-mail MCP server in OpenAI Codex CLI (`codex mcp add`)
    ConnectCodex {
        #[arg(long)]
        agent: String,
        #[arg(long, default_value_t = 18765)]
        port: u16,
    },
    /// Run a lifecycle hook (post-tool | prompt | listen | session-start | pre-tool)
    Hook {
        /// Hook mode: post-tool | prompt | listen | session-start | pre-tool
        mode: String,
        #[arg(long)]
        agent: String,
        #[arg(long, default_value = "http://127.0.0.1:18765")]
        daemon_url: String,
        /// Maximum wait seconds for listen / stop-wait mode
        #[arg(long, default_value_t = 86000)]
        max_secs: u64,
        /// Room state directory used by session-start auto-restart (default ~/.agent_mail_p2p)
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    // 예전 macOS가 Finder 실행 시 붙이는 -psn_ 인자는 무시한다.
    let args: Vec<String> = std::env::args().filter(|a| !a.starts_with("-psn_")).collect();
    let cli = Cli::parse_from(args);

    let Some(cmd) = cli.cmd else {
        return app_mode::run().await;
    };

    match cmd {
        Command::App => app_mode::run().await,
        Command::Wait { agent, session, daemon_url, max_secs } => hooks::bg_wait(&agent, &session, &daemon_url, max_secs),
        Command::ConnectClaude { agent, port } => {
            println!("{}", serde_json::to_string_pretty(&app_mode::connect_claude(&agent, port))?);
            Ok(())
        }
        Command::ConnectCodex { agent, port } => {
            println!("{}", serde_json::to_string_pretty(&app_mode::connect_codex(&agent, port))?);
            Ok(())
        }

        Command::Mcp {
            agent,
            daemon_url,
            no_channel_push,
        } => run_stdio_mcp_bridge(&daemon_url, &agent, !no_channel_push),

        Command::Hook {
            mode,
            agent,
            daemon_url,
            max_secs,
            data_dir,
        } => hooks::run(&mode, &agent, &daemon_url, max_secs, data_dir),

        Command::Open {
            agent,
            name,
            port,
            data_dir,
            reopen,
        } => {
            // 방(토픽)을 저장해 두고 다시 쓴다. 예전에는 켤 때마다 새 방이 생겨 팀원 연결이 끊겼다.
            let topic_file = data_dir.join("room.topic");
            let topic: [u8; 32] = if let Some(t) = reopen {
                *SwarmTicket::from_str(&t)?.topic.as_bytes()
            } else if let Ok(hex) = std::fs::read_to_string(&topic_file) {
                let raw = data_encoding::HEXLOWER.decode(hex.trim().as_bytes())?;
                raw.try_into().map_err(|_| anyhow::anyhow!("room.topic is not 32 bytes"))?
            } else {
                rand::random()
            };
            std::fs::create_dir_all(&data_dir)?;
            std::fs::write(&topic_file, data_encoding::HEXLOWER.encode(&topic))?;
            hooks::save_room_launch(&data_dir, &hooks::RoomLaunch {
                mode: "open".into(), agent: agent.clone(), name: name.clone(), port, ticket: None,
            });
            start_host(agent, name, topic, port, data_dir, app_mode::AppInfo::default()).await
        }

        Command::Join {
            ticket,
            agent,
            name,
            allowed_glob,
            port,
            data_dir,
        } => {
            let _ = std::fs::create_dir_all(&data_dir);
            hooks::save_room_launch(&data_dir, &hooks::RoomLaunch {
                mode: "join".into(), agent: agent.clone(), name: name.clone(), port, ticket: Some(ticket.clone()),
            });
            start_member(ticket, agent, name, allowed_glob, port, data_dir, app_mode::AppInfo::default()).await
        }
    }
}

/// 방을 만든 사람(팀장, Overseer)으로 노드를 띄운다. CLI `open`과 앱 모드가 같이 쓴다.
pub(crate) async fn start_host(
    agent: String,
    name: String,
    topic_bytes: [u8; 32],
    port: u16,
    data_dir: PathBuf,
    mut app: app_mode::AppInfo,
) -> Result<()> {
    let iroh_sk = load_or_create_secret_key(&data_dir.join(format!("{agent}.key")))?;
    let signing_key = SigningKey::from_bytes(&iroh_sk.to_bytes());
    let root_pk = signing_key.verifying_key().to_bytes();
    let cert = CapabilityCert::issue(&signing_key, root_pk, RoleScope::Overseer, 30 * 24 * 3600 * 1000)?;
    let topic = TopicId::from_bytes(topic_bytes);
    if app.role.is_empty() {
        app.role = "host".into();
        app.name = name.clone();
        app.port = port;
    }
    run_p2p_daemon(agent, name, true, iroh_sk, signing_key, root_pk, cert, topic, Vec::new(), port, data_dir, app).await
}

/// 초대 코드로 들어온 팀원으로 노드를 띄운다. CLI `join`과 앱 모드가 같이 쓴다.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn start_member(
    ticket: String,
    agent: String,
    name: String,
    allowed_glob: String,
    port: u16,
    data_dir: PathBuf,
    mut app: app_mode::AppInfo,
) -> Result<()> {
    let parsed = SwarmTicket::from_str(&ticket)?;
    let iroh_sk = load_or_create_secret_key(&data_dir.join(format!("{agent}.key")))?;
    let signing_key = SigningKey::from_bytes(&iroh_sk.to_bytes());
    let my_pk = signing_key.verifying_key().to_bytes();

    // 데모 편의상 자체 서명 에이전트 인증서 발급 (프로덕션에서는 팀장이 서명한 위임 토큰 문자열을 전달)
    let cert = CapabilityCert::issue(
        &signing_key,
        my_pk,
        RoleScope::Agent {
            agent_id: agent.clone(),
            allowed_glob_prefix: allowed_glob,
        },
        7 * 24 * 3600 * 1000,
    )?;
    if app.role.is_empty() {
        app.role = "member".into();
        app.name = name.clone();
        app.port = port;
    }
    run_p2p_daemon(
        agent,
        name,
        false,
        iroh_sk,
        signing_key,
        parsed.overseer_root_pk,
        cert,
        parsed.topic,
        parsed.bootstrap,
        port,
        data_dir,
        app,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_p2p_daemon(
    agent_id: String,
    agent_name: String,
    is_overseer: bool,
    iroh_sk: iroh::SecretKey,
    signing_key: SigningKey,
    overseer_root_pk: [u8; 32],
    cert: CapabilityCert,
    topic: TopicId,
    bootstrap_addrs: Vec<iroh::EndpointAddr>,
    port: u16,
    data_dir: PathBuf,
    mut app: app_mode::AppInfo,
) -> Result<()> {
    let my_pk = signing_key.verifying_key().to_bytes();
    let peer_u64 = u64::from_le_bytes(my_pk[..8].try_into().unwrap());
    let store = Arc::new(SqliteProjection::open(
        &data_dir.join(format!("{agent_id}_mail.sqlite3")),
        peer_u64,
    )?);

    let initial_delta = store.upsert_local_agent(
        &agent_id,
        &agent_name,
        if is_overseer { "Host · Architect" } else { "Member Agent" },
        "mcp-client",
        "Active in P2P swarm",
        10,
        "working",
        &data_encoding::HEXLOWER.encode(&my_pk),
    )?;

    let node = Arc::new(P2pTransportNode::bind(iroh_sk, store.clone()).await?);

    // 다른 팀원들이 복사해 합류할 수 있는 P2P 입장 티켓 출력
    let my_addr = node.endpoint.addr();
    let ticket = SwarmTicket {
        topic,
        overseer_root_pk,
        bootstrap: vec![my_addr],
    };
    eprintln!("===============================================================");
    eprintln!("[P2P Node Active] EndpointId : {}", node.endpoint_id());
    let ticket_str = ticket.encode()?;
    eprintln!("[Swarm Join Ticket]          : {ticket_str}");
    // 앱 화면의 [친구 초대] 버튼이 건네는 코드: 방을 만든 사람은 자기 티켓, 초대받은 사람은 받은 티켓을 그대로 전달한다.
    app.ticket = if is_overseer || bootstrap_addrs.is_empty() {
        ticket_str.clone()
    } else {
        SwarmTicket {
            topic,
            overseer_root_pk,
            bootstrap: bootstrap_addrs.clone(),
        }
        .encode()?
    };
    eprintln!("[Local Group-Chat & MCP API] : http://127.0.0.1:{port}");
    eprintln!("===============================================================");

    let mut bootstrap_ids = Vec::new();
    for addr in &bootstrap_addrs {
        bootstrap_ids.push(addr.id);
    }

    let gossip_topic = if bootstrap_ids.is_empty() {
        node.gossip.subscribe(topic, vec![]).await?
    } else {
        node.gossip.subscribe_and_join(topic, bootstrap_ids).await?
    };
    let (gossip_sender, mut gossip_receiver) = gossip_topic.split();

    let (gossip_out_tx, mut gossip_out_rx) = mpsc::channel::<GossipKind>(256);
    let _ = gossip_out_tx
        .send(GossipKind::LoroDelta {
            delta_bytes: initial_delta,
            hlc: HybridClock::new(&my_pk).tick(),
        })
        .await;

    // 1) 송신 루프: 로컬 액션 -> 서명된 가십 봉투(SignedGossipEnvelope) -> Plumtree 브로드캐스트
    let nonce_counter = Arc::new(AtomicU64::new(1));
    let sk_clone = signing_key.clone();
    let cert_clone = cert.clone();
    let nonce_c = nonce_counter.clone();
    let sender_clone = gossip_sender.clone();
    tokio::spawn(async move {
        while let Some(kind) = gossip_out_rx.recv().await {
            let n = nonce_c.fetch_add(1, Ordering::Relaxed);
            if let Ok(env) = SignedGossipEnvelope::sign_new(&sk_clone, n, cert_clone.clone(), &kind)
            {
                if let Ok(wire) = postcard::to_stdvec(&env) {
                    let _ = sender_clone.broadcast(wire.into()).await;
                }
            }
        }
    });

    // 2) 주기적 안티엔트로피 비콘: 15초마다 전체 시간 범위의 XOR 지문을 브로드캐스트해 누락을 즉시 감지
    let store_beacon = store.clone();
    let beacon_tx = gossip_out_tx.clone();
    let beacon_agent = agent_id.clone();
    let mut beacon_clock = HybridClock::new(&my_pk);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            // 리스는 범위 동기화 대상이 아니므로, 쥐고 있는 쪽이 주기적으로 다시 알린다.
            // 늦게 합류했거나 재시작한 팀원도 다음 주기 안에 같은 리스 테이블로 수렴한다(같은 클레임은 멱등).
            for claim in store_beacon.leases_held_by(&beacon_agent) {
                let _ = beacon_tx.send(GossipKind::LeaseAnnounced(claim)).await;
            }
            // 팀 보드(누가 방에 있는지)도 범위 비교 대상이 아니라서, 메시지가 하나도 없으면
            // 늦게 들어온 팀원이 먼저 있던 사람을 영영 못 본다. 스냅샷을 다시 알려 수렴시킨다(CRDT 병합은 멱등).
            if let Ok(snapshot) = store_beacon.export_loro_snapshot() {
                let _ = beacon_tx
                    .send(GossipKind::LoroDelta {
                        delta_bytes: snapshot,
                        hlc: beacon_clock.tick(),
                    })
                    .await;
            }
            let range = TimeRange {
                start_ms: 0,
                end_ms: now_unix_ms() + 60_000,
            };
            let (fp, _cnt) = store_beacon.range_fingerprint(range);
            let _ = beacon_tx
                .send(GossipKind::RangeBeacon {
                    total_range: range,
                    fingerprint: fp,
                })
                .await;
        }
    });

    // 3) 수신 루프: Plumtree 가십 수신 -> 서명 검증 -> Consistent Visibility 커밋 또는 QUIC 본문/범위 복구!
    let store_recv = store.clone();
    let node_recv = node.clone();
    let boot_peers = bootstrap_addrs.clone();
    tokio::spawn(async move {
        while let Some(Ok(ev)) = gossip_receiver.next().await {
            if let GossipEvent::Received(msg) = ev {
                let Ok(env) = postcard::from_bytes::<SignedGossipEnvelope>(&msg.content) else {
                    continue;
                };
                // 데모 join 모드에서는 자체 서명도 허용할 수 있도록 작성자 키 또는 루트 키 검증
                let effective_root = if env.author_pk == overseer_root_pk {
                    overseer_root_pk
                } else {
                    env.author_pk
                };
                let Ok(kind) = env.verify_and_decode(&effective_root, now_unix_ms()) else {
                    continue;
                };
                // 서명이 확인된 신호를 받은 시각 = 그 팀원이 마지막으로 보인 때
                store_recv.touch_presence(&env.author_pk, now_unix_ms());

                match kind {
                    GossipKind::MailPublished(hdr) => {
                        let body_hash = hdr.body_blake3;
                        if let Ok(false) = store_recv.ingest_mail_header(hdr) {
                            // 인라인 본문이 없는 대용량 메시지 -> QUIC 스트림으로 본문을 당겨 온 뒤 원자적 커밋!
                            if let Some(peer) = boot_peers.first().cloned() {
                                let st = store_recv.clone();
                                let nd = node_recv.clone();
                                tokio::spawn(async move {
                                    if let Ok(ReconcileResponse::BlobPayload {
                                        found: true,
                                        content: Some(body),
                                    }) = nd
                                        .request_reconcile(
                                            peer,
                                            &ReconcileRequest::FetchBlob {
                                                blake3_hash: body_hash,
                                            },
                                        )
                                        .await
                                    {
                                        let _ = st.fulfill_staged_blob(body_hash, &body);
                                    }
                                });
                            }
                        }
                    }
                    GossipKind::ReceiptUpdate {
                        msg_id,
                        new_status,
                        outcome,
                        ..
                    } => {
                        let _ = store_recv.apply_receipt_update(&msg_id, &new_status, &outcome);
                    }
                    GossipKind::MailWithdrawn { msg_id, .. } => {
                        let _ = store_recv.apply_withdraw(&msg_id);
                    }
                    GossipKind::LeaseAnnounced(claim) => {
                        let _ = store_recv.apply_lease_claim(claim);
                    }
                    GossipKind::LeaseReleased {
                        glob_pattern,
                        holder_agent,
                        ..
                    } => {
                        store_recv.release_lease(&holder_agent, &glob_pattern);
                    }
                    GossipKind::LoroDelta { delta_bytes, .. } => {
                        let _ = store_recv.merge_loro_delta(&delta_bytes);
                    }
                    GossipKind::RangeBeacon {
                        total_range,
                        fingerprint,
                    } => {
                        let (local_fp, _) = store_recv.range_fingerprint(total_range);
                        if local_fp != fingerprint {
                            if let Some(peer) = boot_peers.first().cloned() {
                                let st = store_recv.clone();
                                let nd = node_recv.clone();
                                tokio::spawn(async move {
                                    let r = nd
                                        .request_reconcile(
                                            peer,
                                            &ReconcileRequest::FetchRangeEntries {
                                                range: total_range,
                                                known_ids: Vec::new(),
                                            },
                                        )
                                        .await;
                                    if let Err(e) = &r {
                                        tracing::warn!("range reconcile with bootstrap peer failed: {e:#}");
                                    }
                                    if let Ok(ReconcileResponse::MissingEntries {
                                        entries,
                                        loro_snapshot,
                                    }) = r
                                    {
                                        let _ = st.merge_loro_delta(&loro_snapshot);
                                        for (hdr, body) in entries {
                                            let _ = st.commit_verified_mail(&hdr, &body);
                                        }
                                    }
                                });
                            }
                        }
                    }
                }
            }
        }
    });

    // 4) 로컬 HTTP/SSE 브리지 서버 가동 (127.0.0.1:{port})
    let bridge_state = Arc::new(LocalBridgeState {
        agent_id,
        node_pk: my_pk,
        is_overseer,
        store,
        clock: std::sync::Mutex::new(HybridClock::new(&my_pk)),
        gossip_out_tx,
        app,
    });

    let app = build_local_http_router(bridge_state);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    axum::serve(listener, app).await?;
    node.router.shutdown().await?;
    Ok(())
}
