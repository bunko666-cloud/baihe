use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use heichiyuan_core::ratchet::{
    prekey_keygen, ratchet_decrypt, ratchet_encrypt, session_accept, session_init, HandshakeMessage,
    PrekeyBundlePair, PrekeyPublicBundle, RatchetFrame, RatchetState,
};
use iroh::endpoint::{Connection, ConnectionType};
use iroh::{Endpoint, NodeId, RelayMap, RelayMode, RelayUrl, SecretKey};
use iroh_base::ticket::NodeTicket;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

pub const ALPN: &[u8] = b"/baihe/v1";
pub const CIPHER_SUITE: &str = "X25519+ML-KEM-768 / XChaCha20-Poly1305";
const MAX_FRAME_BYTES: usize = 2 * 1024 * 1024;
const LIVE_DELIVERY_TIMEOUT_SECS: u64 = 6;
const REGISTER_TIMEOUT_SECS: u64 = 10;

static ENV_SEQ: AtomicU64 = AtomicU64::new(1);

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn next_envelope_id() -> String {
    let ts = now_ms();
    let seq = ENV_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("bh-{}-{}", ts, seq)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BaiheEnvelope {
    pub id: String,
    pub topic: String,
    pub level: String,
    pub title: String,
    pub body: String,
    #[serde(default)]
    pub actions: Vec<String>,
    #[serde(default, alias = "reply_to")]
    pub reply_to: Option<String>,
    #[serde(default, alias = "action_picked")]
    pub action_picked: Option<String>,
    #[serde(alias = "sender_name")]
    pub sender_name: String,
    pub ts: u64,
}

impl BaiheEnvelope {
    pub fn new(
        topic: impl Into<String>,
        level: impl Into<String>,
        title: impl Into<String>,
        body: impl Into<String>,
        actions: Vec<String>,
        reply_to: Option<String>,
        action_picked: Option<String>,
        sender_name: impl Into<String>,
    ) -> Self {
        let lvl = match level.into().to_lowercase().as_str() {
            "critical" | "crit" | "error" => "critical".to_string(),
            "warn" | "warning" => "warn".to_string(),
            _ => "info".to_string(),
        };
        let t = topic.into();
        let topic_clean = if t.trim().is_empty() {
            "chat".to_string()
        } else {
            t.trim().to_string()
        };
        Self {
            id: next_envelope_id(),
            topic: topic_clean,
            level: lvl,
            title: title.into(),
            body: body.into(),
            actions: actions
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            reply_to: reply_to.filter(|s| !s.trim().is_empty()),
            action_picked: action_picked.filter(|s| !s.trim().is_empty()),
            sender_name: sender_name.into(),
            ts: now_ms(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisteredClient {
    pub peer_id: String,
    pub client_name: String,
    pub ticket: String,
    pub last_seen_ts: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboxEntry {
    pub id: String,
    pub target_peer_id: String,
    pub target_name: Option<String>,
    pub target_ticket: String,
    pub envelope: BaiheEnvelope,
    pub status: String, // "pending" | "delivered"
    pub created_ts: u64,
    pub delivered_ts: Option<u64>,
    pub mode: Option<String>,
    pub dh_step: Option<u64>,
    pub session_id: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BaiheEvent {
    EnvelopeReceived {
        from: String,
        mode: String,
        cipher: String,
        dh_step: u64,
        session_id: String,
        envelope: BaiheEnvelope,
    },
    EnvelopeSent {
        to: String,
        mode: String,
        cipher: String,
        dh_step: u64,
        session_id: String,
        envelope: BaiheEnvelope,
    },
    EnvelopeQueued {
        to: String,
        target_name: Option<String>,
        envelope: BaiheEnvelope,
        reason: String,
    },
    ClientRegistered {
        peer_id: String,
        client_name: String,
        pending_count: usize,
        ts: u64,
    },
    Error {
        msg: String,
        ts: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeStatus {
    pub node_id: String,
    pub ticket: String,
    pub direct_addrs: Vec<String>,
    pub relay_url: Option<String>,
    pub custom_relay_url: Option<String>,
    pub cipher: String,
    pub client_count: usize,
    pub pending_outbox_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliverResult {
    pub ok: bool,
    pub peer_id: String,
    pub mode: String,
    pub cipher: String,
    pub dh_step: u64,
    pub session_id: String,
    pub envelope_id: String,
    pub ts: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushResult {
    pub ok: bool,
    pub status: String, // "delivered" | "queued_offline"
    pub id: String,
    pub target_peer_id: String,
    pub target_name: Option<String>,
    pub mode: Option<String>,
    pub cipher: String,
    pub dh_step: Option<u64>,
    pub session_id: Option<String>,
    pub reason: Option<String>,
    pub ts: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterResult {
    pub ok: bool,
    pub server_peer_id: String,
    pub mode: String,
    pub pending_count: usize,
    pub ts: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WireReq {
    Register {
        client_name: String,
        client_ticket: String,
    },
    GetPrekey,
    RatchetMsg {
        session_id: String,
        ts: u64,
        frame: RatchetFrame,
    },
    PqInitMsg {
        ts: u64,
        handshake_msg: HandshakeMessage,
        frame: RatchetFrame,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WireResp {
    Registered {
        ok: bool,
        pending_count: usize,
    },
    NeedHandshake {
        pk_bundle: PrekeyPublicBundle,
    },
    Ack {
        session_id: String,
        dh_step: u64,
    },
    Err {
        msg: String,
    },
}

#[derive(Clone)]
struct PeerSession {
    session_id: String,
    state: RatchetState,
}

struct InnerState {
    data_dir: PathBuf,
    custom_relay_url: Option<String>,
    prekey: PrekeyBundlePair,
    sessions_by_peer: HashMap<String, PeerSession>,
    sessions_by_id: HashMap<String, (String, RatchetState)>,
    clients: HashMap<String, RegisteredClient>,
    outbox: Vec<OutboxEntry>,
    all_events: Vec<BaiheEvent>,
    unread_events: Vec<BaiheEvent>,
}

impl InnerState {
    fn push_event(&mut self, ev: BaiheEvent) {
        self.all_events.push(ev.clone());
        if self.all_events.len() > 500 {
            let drain_n = self.all_events.len() - 500;
            self.all_events.drain(0..drain_n);
        }
        self.unread_events.push(ev.clone());
        let log_path = self.data_dir.join("events.jsonl");
        if let Ok(line) = serde_json::to_string(&ev) {
            if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(log_path) {
                let _ = writeln!(f, "{}", line);
            }
        }
    }

    fn save_clients(&self) {
        let list: Vec<&RegisteredClient> = self.clients.values().collect();
        if let Ok(json) = serde_json::to_string_pretty(&list) {
            let _ = fs::write(self.data_dir.join("clients.json"), json);
        }
    }

    fn save_outbox(&self) {
        if let Ok(json) = serde_json::to_string_pretty(&self.outbox) {
            let _ = fs::write(self.data_dir.join("outbox.json"), json);
        }
    }
}

pub struct BaiheNode {
    endpoint: Endpoint,
    inner: Arc<Mutex<InnerState>>,
    shutdown: Arc<Notify>,
}

impl BaiheNode {
    pub async fn start(
        data_dir: impl AsRef<Path>,
        relay_url: Option<String>,
    ) -> Result<Arc<Self>> {
        let data_dir = data_dir.as_ref().to_path_buf();
        fs::create_dir_all(&data_dir)
            .with_context(|| format!("failed to create data_dir {:?}", data_dir))?;

        let custom_relay_clean = relay_url
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let secret_key = load_or_create_secret_key(&data_dir)?;
        let mut builder = Endpoint::builder()
            .secret_key(secret_key)
            .alpns(vec![ALPN.to_vec()])
            .discovery_n0()
            .discovery_local_network();

        if let Some(ref url_str) = custom_relay_clean {
            let parsed: RelayUrl = url_str
                .parse()
                .map_err(|e| anyhow!("invalid custom relay_url '{}': {}", url_str, e))?;
            builder = builder.relay_mode(RelayMode::Custom(RelayMap::from(parsed)));
        }

        let endpoint = builder
            .bind()
            .await
            .context("failed to bind iroh QUIC endpoint")?;

        let node_id_str = endpoint.node_id().to_string();
        let prekey = load_or_create_prekey(&data_dir, &node_id_str)?;
        let clients = load_clients(&data_dir);
        let outbox = load_outbox(&data_dir);
        let all_events = load_events(&data_dir);

        let inner = Arc::new(Mutex::new(InnerState {
            data_dir,
            custom_relay_url: custom_relay_clean,
            prekey,
            sessions_by_peer: HashMap::new(),
            sessions_by_id: HashMap::new(),
            clients,
            outbox,
            all_events,
            unread_events: Vec::new(),
        }));

        let shutdown = Arc::new(Notify::new());
        let node = Arc::new(Self {
            endpoint,
            inner,
            shutdown,
        });

        let accept_node = Arc::clone(&node);
        tokio::spawn(async move {
            accept_node.accept_loop().await;
        });

        Ok(node)
    }

    pub fn node_id(&self) -> String {
        self.endpoint.node_id().to_string()
    }

    pub async fn status(&self) -> Result<NodeStatus> {
        let addr = self
            .endpoint
            .node_addr()
            .await
            .context("failed to obtain local NodeAddr")?;
        let direct_addrs = addr
            .direct_addresses
            .iter()
            .map(|a| a.to_string())
            .collect::<Vec<_>>();
        let relay_url = addr.relay_url.as_ref().map(|u| u.to_string());
        let ticket = NodeTicket::new(addr).to_string();
        let (custom_relay_url, client_count, pending_outbox_count) = {
            let guard = self.inner.lock().unwrap();
            let pending = guard
                .outbox
                .iter()
                .filter(|e| e.status == "pending")
                .count();
            (
                guard.custom_relay_url.clone(),
                guard.clients.len(),
                pending,
            )
        };
        Ok(NodeStatus {
            node_id: self.endpoint.node_id().to_string(),
            ticket,
            direct_addrs,
            relay_url,
            custom_relay_url,
            cipher: CIPHER_SUITE.to_string(),
            client_count,
            pending_outbox_count,
        })
    }

    pub fn clients(&self) -> Vec<RegisteredClient> {
        let guard = self.inner.lock().unwrap();
        let mut list: Vec<RegisteredClient> = guard.clients.values().cloned().collect();
        list.sort_by(|a, b| b.last_seen_ts.cmp(&a.last_seen_ts));
        list
    }

    pub fn outbox(&self) -> Vec<OutboxEntry> {
        let guard = self.inner.lock().unwrap();
        let mut list = guard.outbox.clone();
        list.reverse();
        list
    }

    pub fn all_events(&self) -> Vec<BaiheEvent> {
        self.inner.lock().unwrap().all_events.clone()
    }

    pub fn drain_events(&self) -> Vec<BaiheEvent> {
        let mut guard = self.inner.lock().unwrap();
        std::mem::take(&mut guard.unread_events)
    }

    pub async fn stop(&self) {
        self.shutdown.notify_waiters();
        self.endpoint.close().await;
    }

    fn conn_mode_string(&self, peer_id: NodeId) -> String {
        match self.endpoint.conn_type(peer_id) {
            Ok(watcher) => match watcher.get() {
                Ok(ConnectionType::Direct(_)) => "direct".to_string(),
                Ok(ConnectionType::Mixed(_, _)) => "direct".to_string(),
                Ok(ConnectionType::Relay(_)) => "relay".to_string(),
                _ => "relay".to_string(),
            },
            Err(_) => "direct".to_string(),
        }
    }

    fn resolve_target(&self, target: &str) -> Result<(String, Option<String>, String)> {
        let t = target.trim();
        if t.is_empty() {
            return Err(anyhow!("target is empty"));
        }
        {
            let guard = self.inner.lock().unwrap();
            // 1. Exact peer_id match
            if let Some(c) = guard.clients.get(t) {
                return Ok((
                    c.peer_id.clone(),
                    Some(c.client_name.clone()),
                    c.ticket.clone(),
                ));
            }
            // 2. Exact client_name match
            if let Some(c) = guard.clients.values().find(|c| c.client_name == t) {
                return Ok((
                    c.peer_id.clone(),
                    Some(c.client_name.clone()),
                    c.ticket.clone(),
                ));
            }
            // 3. Case-insensitive client_name match
            let tl = t.to_lowercase();
            if let Some(c) = guard
                .clients
                .values()
                .find(|c| c.client_name.to_lowercase() == tl)
            {
                return Ok((
                    c.peer_id.clone(),
                    Some(c.client_name.clone()),
                    c.ticket.clone(),
                ));
            }
        }
        // 4. Parse as raw NodeTicket
        let parsed: NodeTicket = t
            .parse()
            .map_err(|e| anyhow!("target '{}' is neither a registered client nor a valid NodeTicket: {}", t, e))?;
        let peer_id = parsed.node_addr().node_id.to_string();
        let known_name = {
            let guard = self.inner.lock().unwrap();
            guard.clients.get(&peer_id).map(|c| c.client_name.clone())
        };
        Ok((peer_id, known_name, t.to_string()))
    }

    pub async fn register_and_sync(
        &self,
        server_ticket: &str,
        client_name: &str,
    ) -> Result<RegisterResult> {
        let ticket: NodeTicket = server_ticket
            .trim()
            .parse()
            .map_err(|e| anyhow!("invalid server ticket: {}", e))?;
        let server_addr = ticket.node_addr().clone();
        let server_peer_id = server_addr.node_id;
        let my_status = self.status().await?;
        let my_ticket = my_status.ticket;

        let res = tokio::time::timeout(Duration::from_secs(REGISTER_TIMEOUT_SECS), async {
            let conn = self
                .endpoint
                .connect(server_addr, ALPN)
                .await
                .context("QUIC connect to server failed")?;
            let mode = self.conn_mode_string(server_peer_id);
            let (mut send, mut recv) = conn.open_bi().await.context("open_bi failed")?;
            write_json(
                &mut send,
                &WireReq::Register {
                    client_name: client_name.trim().to_string(),
                    client_ticket: my_ticket,
                },
            )
            .await?;
            let resp: WireResp = read_json(&mut recv).await?;
            match resp {
                WireResp::Registered { ok, pending_count } => Ok(RegisterResult {
                    ok,
                    server_peer_id: server_peer_id.to_string(),
                    mode,
                    pending_count,
                    ts: now_ms(),
                }),
                WireResp::Err { msg } => Err(anyhow!("server rejected registration: {}", msg)),
                other => Err(anyhow!("unexpected register response: {:?}", other)),
            }
        })
        .await
        .map_err(|_| anyhow!("register_and_sync timed out after {}s", REGISTER_TIMEOUT_SECS))??;

        Ok(res)
    }

    pub async fn push_envelope(
        &self,
        target: &str,
        envelope: BaiheEnvelope,
    ) -> Result<PushResult> {
        let (target_peer_id, target_name, target_ticket) = self.resolve_target(target)?;
        let entry_id = envelope.id.clone();
        let created_ts = now_ms();

        {
            let mut guard = self.inner.lock().unwrap();
            guard.outbox.push(OutboxEntry {
                id: entry_id.clone(),
                target_peer_id: target_peer_id.clone(),
                target_name: target_name.clone(),
                target_ticket: target_ticket.clone(),
                envelope: envelope.clone(),
                status: "pending".to_string(),
                created_ts,
                delivered_ts: None,
                mode: None,
                dh_step: None,
                session_id: None,
                last_error: None,
            });
            if guard.outbox.len() > 500 {
                let drain_n = guard.outbox.len() - 500;
                guard.outbox.drain(0..drain_n);
            }
            guard.save_outbox();
        }

        let attempt = tokio::time::timeout(
            Duration::from_secs(LIVE_DELIVERY_TIMEOUT_SECS),
            self.send_envelope_direct(&target_ticket, envelope.clone()),
        )
        .await;

        match attempt {
            Ok(Ok(delivered)) => {
                let done_ts = now_ms();
                {
                    let mut guard = self.inner.lock().unwrap();
                    if let Some(item) = guard.outbox.iter_mut().find(|e| e.id == entry_id) {
                        item.status = "delivered".to_string();
                        item.delivered_ts = Some(done_ts);
                        item.mode = Some(delivered.mode.clone());
                        item.dh_step = Some(delivered.dh_step);
                        item.session_id = Some(delivered.session_id.clone());
                        item.last_error = None;
                    }
                    guard.save_outbox();
                }
                Ok(PushResult {
                    ok: true,
                    status: "delivered".to_string(),
                    id: entry_id,
                    target_peer_id,
                    target_name,
                    mode: Some(delivered.mode),
                    cipher: CIPHER_SUITE.to_string(),
                    dh_step: Some(delivered.dh_step),
                    session_id: Some(delivered.session_id),
                    reason: None,
                    ts: done_ts,
                })
            }
            other => {
                let reason = match other {
                    Ok(Err(e)) => e.to_string(),
                    Err(_) => format!(
                        "peer unreachable within {}s, queued in offline outbox",
                        LIVE_DELIVERY_TIMEOUT_SECS
                    ),
                    Ok(Ok(_)) => unreachable!(),
                };
                {
                    let mut guard = self.inner.lock().unwrap();
                    if let Some(item) = guard.outbox.iter_mut().find(|e| e.id == entry_id) {
                        item.last_error = Some(reason.clone());
                    }
                    guard.save_outbox();
                    guard.push_event(BaiheEvent::EnvelopeQueued {
                        to: target_peer_id.clone(),
                        target_name: target_name.clone(),
                        envelope,
                        reason: reason.clone(),
                    });
                }
                Ok(PushResult {
                    ok: true,
                    status: "queued_offline".to_string(),
                    id: entry_id,
                    target_peer_id,
                    target_name,
                    mode: None,
                    cipher: CIPHER_SUITE.to_string(),
                    dh_step: None,
                    session_id: None,
                    reason: Some(reason),
                    ts: now_ms(),
                })
            }
        }
    }

    pub async fn send_envelope(
        &self,
        target: &str,
        envelope: BaiheEnvelope,
    ) -> Result<DeliverResult> {
        let (_peer_id, _name, ticket) = self.resolve_target(target)?;
        self.send_envelope_direct(&ticket, envelope).await
    }

    async fn send_envelope_direct(
        &self,
        peer_ticket: &str,
        envelope: BaiheEnvelope,
    ) -> Result<DeliverResult> {
        let ticket: NodeTicket = peer_ticket
            .trim()
            .parse()
            .map_err(|e| anyhow!("invalid peer ticket: {}", e))?;
        let peer_addr = ticket.node_addr().clone();
        let peer_id = peer_addr.node_id;
        let peer_id_str = peer_id.to_string();
        let my_id_str = self.node_id();
        let ts = envelope.ts;
        let payload_json = serde_json::to_string(&envelope)?;

        let conn = self
            .endpoint
            .connect(peer_addr, ALPN)
            .await
            .context("QUIC connect failed")?;
        let mode = self.conn_mode_string(peer_id);

        let (mut send, mut recv) = conn.open_bi().await.context("open_bi failed")?;

        let existing_req = {
            let guard = self.inner.lock().unwrap();
            if let Some(sess) = guard.sessions_by_peer.get(&peer_id_str) {
                let aad = format!("baihe:{}->{}", my_id_str, peer_id_str);
                let enc = ratchet_encrypt(&sess.state, &payload_json, &aad)
                    .map_err(|e| anyhow!("ratchet_encrypt failed: {}", e))?;
                Some((sess.session_id.clone(), enc.state, enc.frame))
            } else {
                None
            }
        };

        let (final_session_id, final_dh_step, next_state) =
            if let Some((sess_id, candidate_state, frame)) = existing_req {
                write_json(
                    &mut send,
                    &WireReq::RatchetMsg {
                        session_id: sess_id,
                        ts,
                        frame,
                    },
                )
                .await?;

                let resp: WireResp = read_json(&mut recv).await?;
                match resp {
                    WireResp::Ack {
                        session_id,
                        dh_step,
                    } => (session_id, dh_step, candidate_state),
                    WireResp::NeedHandshake { pk_bundle } => {
                        self.do_pq_init_exchange(
                            &mut send,
                            &mut recv,
                            &my_id_str,
                            &peer_id_str,
                            &payload_json,
                            ts,
                            &pk_bundle,
                        )
                        .await?
                    }
                    WireResp::Err { msg } => return Err(anyhow!("peer rejected envelope: {}", msg)),
                    other => return Err(anyhow!("unexpected response: {:?}", other)),
                }
            } else {
                write_json(&mut send, &WireReq::GetPrekey).await?;
                let resp: WireResp = read_json(&mut recv).await?;
                match resp {
                    WireResp::NeedHandshake { pk_bundle } => {
                        self.do_pq_init_exchange(
                            &mut send,
                            &mut recv,
                            &my_id_str,
                            &peer_id_str,
                            &payload_json,
                            ts,
                            &pk_bundle,
                        )
                        .await?
                    }
                    WireResp::Err { msg } => return Err(anyhow!("peer prekey error: {}", msg)),
                    other => return Err(anyhow!("unexpected prekey response: {:?}", other)),
                }
            };

        let _ = send.finish();

        {
            let mut guard = self.inner.lock().unwrap();
            guard.sessions_by_peer.insert(
                peer_id_str.clone(),
                PeerSession {
                    session_id: final_session_id.clone(),
                    state: next_state.clone(),
                },
            );
            guard
                .sessions_by_id
                .insert(final_session_id.clone(), (peer_id_str.clone(), next_state));
            guard.push_event(BaiheEvent::EnvelopeSent {
                to: peer_id_str.clone(),
                mode: mode.clone(),
                cipher: CIPHER_SUITE.to_string(),
                dh_step: final_dh_step,
                session_id: final_session_id.clone(),
                envelope: envelope.clone(),
            });
        }

        Ok(DeliverResult {
            ok: true,
            peer_id: peer_id_str,
            mode,
            cipher: CIPHER_SUITE.to_string(),
            dh_step: final_dh_step,
            session_id: final_session_id,
            envelope_id: envelope.id,
            ts,
        })
    }

    async fn do_pq_init_exchange(
        &self,
        send: &mut iroh::endpoint::SendStream,
        recv: &mut iroh::endpoint::RecvStream,
        my_id_str: &str,
        peer_id_str: &str,
        payload_json: &str,
        ts: u64,
        pk_bundle: &PrekeyPublicBundle,
    ) -> Result<(String, u64, RatchetState)> {
        let init = session_init(my_id_str, pk_bundle)
            .map_err(|e| anyhow!("PQ session_init failed: {}", e))?;
        let aad = format!("baihe:{}->{}", my_id_str, peer_id_str);
        let enc = ratchet_encrypt(&init.state, payload_json, &aad)
            .map_err(|e| anyhow!("PQ ratchet_encrypt failed: {}", e))?;

        write_json(
            send,
            &WireReq::PqInitMsg {
                ts,
                handshake_msg: init.handshake_msg,
                frame: enc.frame,
            },
        )
        .await?;

        let resp: WireResp = read_json(recv).await?;
        match resp {
            WireResp::Ack {
                session_id,
                dh_step,
            } => Ok((session_id, dh_step, enc.state)),
            WireResp::Err { msg } => Err(anyhow!("peer rejected PQ init: {}", msg)),
            other => Err(anyhow!("unexpected PQ init response: {:?}", other)),
        }
    }

    async fn flush_outbox_for_peer(&self, peer_id: String, fresh_ticket: String) {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let pending_items: Vec<(String, BaiheEnvelope)> = {
            let mut guard = self.inner.lock().unwrap();
            let mut items = Vec::new();
            for entry in guard.outbox.iter_mut() {
                if entry.target_peer_id == peer_id && entry.status == "pending" {
                    entry.target_ticket = fresh_ticket.clone();
                    items.push((entry.id.clone(), entry.envelope.clone()));
                }
            }
            if !items.is_empty() {
                guard.save_outbox();
            }
            items
        };

        for (entry_id, envelope) in pending_items {
            let attempt = tokio::time::timeout(
                Duration::from_secs(LIVE_DELIVERY_TIMEOUT_SECS),
                self.send_envelope_direct(&fresh_ticket, envelope),
            )
            .await;

            match attempt {
                Ok(Ok(delivered)) => {
                    let done_ts = now_ms();
                    let mut guard = self.inner.lock().unwrap();
                    if let Some(item) = guard.outbox.iter_mut().find(|e| e.id == entry_id) {
                        item.status = "delivered".to_string();
                        item.delivered_ts = Some(done_ts);
                        item.mode = Some(delivered.mode);
                        item.dh_step = Some(delivered.dh_step);
                        item.session_id = Some(delivered.session_id);
                        item.last_error = None;
                    }
                    guard.save_outbox();
                }
                other => {
                    let err_msg = match other {
                        Ok(Err(e)) => e.to_string(),
                        Err(_) => "flush delivery timed out".to_string(),
                        Ok(Ok(_)) => unreachable!(),
                    };
                    let mut guard = self.inner.lock().unwrap();
                    if let Some(item) = guard.outbox.iter_mut().find(|e| e.id == entry_id) {
                        item.last_error = Some(err_msg);
                    }
                    guard.save_outbox();
                    break;
                }
            }
        }
    }

    async fn accept_loop(self: Arc<Self>) {
        loop {
            tokio::select! {
                _ = self.shutdown.notified() => break,
                incoming = self.endpoint.accept() => {
                    let Some(inc) = incoming else { break; };
                    let node = Arc::clone(&self);
                    tokio::spawn(async move {
                        match inc.await {
                            Ok(conn) => {
                                if let Err(e) = node.handle_connection(conn).await {
                                    tracing::warn!("connection error: {}", e);
                                }
                            }
                            Err(e) => {
                                tracing::warn!("incoming accept error: {}", e);
                            }
                        }
                    });
                }
            }
        }
    }

    async fn handle_connection(self: Arc<Self>, conn: Connection) -> Result<()> {
        let peer_id = conn
            .remote_node_id()
            .map_err(|e| anyhow!("missing remote node id: {}", e))?;
        let peer_id_str = peer_id.to_string();
        let my_id_str = self.node_id();
        let mode = self.conn_mode_string(peer_id);

        loop {
            let (mut send, mut recv) = match conn.accept_bi().await {
                Ok(pair) => pair,
                Err(_) => break,
            };

            let req: WireReq = match read_json(&mut recv).await {
                Ok(r) => r,
                Err(_) => break,
            };

            match req {
                WireReq::Register {
                    client_name,
                    client_ticket,
                } => {
                    let ts = now_ms();
                    let name_clean = if client_name.trim().is_empty() {
                        format!("Client-{}", &peer_id_str[..8.min(peer_id_str.len())])
                    } else {
                        client_name.trim().to_string()
                    };

                    let pending_count = {
                        let mut guard = self.inner.lock().unwrap();
                        guard.clients.insert(
                            peer_id_str.clone(),
                            RegisteredClient {
                                peer_id: peer_id_str.clone(),
                                client_name: name_clean.clone(),
                                ticket: client_ticket.clone(),
                                last_seen_ts: ts,
                            },
                        );
                        guard.save_clients();

                        let mut count = 0usize;
                        for entry in guard.outbox.iter_mut() {
                            if entry.target_peer_id == peer_id_str && entry.status == "pending" {
                                entry.target_ticket = client_ticket.clone();
                                entry.target_name = Some(name_clean.clone());
                                count += 1;
                            }
                        }
                        if count > 0 {
                            guard.save_outbox();
                        }
                        guard.push_event(BaiheEvent::ClientRegistered {
                            peer_id: peer_id_str.clone(),
                            client_name: name_clean,
                            pending_count: count,
                            ts,
                        });
                        count
                    };

                    write_json(
                        &mut send,
                        &WireResp::Registered {
                            ok: true,
                            pending_count,
                        },
                    )
                    .await?;
                    let _ = send.finish();

                    if pending_count > 0 {
                        let flush_node = Arc::clone(&self);
                        let pid = peer_id_str.clone();
                        let tkt = client_ticket;
                        tokio::spawn(async move {
                            flush_node.flush_outbox_for_peer(pid, tkt).await;
                        });
                    }
                }
                WireReq::GetPrekey => {
                    let pk_bundle = {
                        let guard = self.inner.lock().unwrap();
                        guard.prekey.pk_bundle.clone()
                    };
                    write_json(&mut send, &WireResp::NeedHandshake { pk_bundle }).await?;
                    if let Ok(WireReq::PqInitMsg {
                        ts: _init_ts,
                        handshake_msg,
                        frame: init_frame,
                    }) = read_json::<WireReq>(&mut recv).await
                    {
                        self.handle_pq_init(
                            &mut send,
                            &peer_id_str,
                            &my_id_str,
                            &mode,
                            &handshake_msg,
                            &init_frame,
                        )
                        .await?;
                    }
                    let _ = send.finish();
                }
                WireReq::RatchetMsg {
                    session_id,
                    ts: _ts,
                    frame,
                } => {
                    let existing = {
                        let guard = self.inner.lock().unwrap();
                        if session_id.is_empty() {
                            None
                        } else {
                            guard.sessions_by_id.get(&session_id).cloned()
                        }
                    };

                    if let Some((_stored_peer, state)) = existing {
                        let aad = format!("baihe:{}->{}", peer_id_str, my_id_str);
                        match ratchet_decrypt(&state, &frame, &aad) {
                            Ok(dec) => {
                                let envelope: BaiheEnvelope =
                                    match serde_json::from_str(&dec.plaintext) {
                                        Ok(env) => env,
                                        Err(e) => {
                                            write_json(
                                                &mut send,
                                                &WireResp::Err {
                                                    msg: format!("invalid envelope json: {}", e),
                                                },
                                            )
                                            .await?;
                                            let _ = send.finish();
                                            continue;
                                        }
                                    };
                                let dh_step = dec.state.dh_step;
                                {
                                    let mut guard = self.inner.lock().unwrap();
                                    guard.sessions_by_peer.insert(
                                        peer_id_str.clone(),
                                        PeerSession {
                                            session_id: session_id.clone(),
                                            state: dec.state.clone(),
                                        },
                                    );
                                    guard.sessions_by_id.insert(
                                        session_id.clone(),
                                        (peer_id_str.clone(), dec.state),
                                    );
                                    guard.push_event(BaiheEvent::EnvelopeReceived {
                                        from: peer_id_str.clone(),
                                        mode: mode.clone(),
                                        cipher: CIPHER_SUITE.to_string(),
                                        dh_step,
                                        session_id: session_id.clone(),
                                        envelope,
                                    });
                                }
                                write_json(
                                    &mut send,
                                    &WireResp::Ack {
                                        session_id,
                                        dh_step,
                                    },
                                )
                                .await?;
                                let _ = send.finish();
                            }
                            Err(_) => {
                                let pk_bundle = {
                                    let guard = self.inner.lock().unwrap();
                                    guard.prekey.pk_bundle.clone()
                                };
                                write_json(&mut send, &WireResp::NeedHandshake { pk_bundle })
                                    .await?;
                                if let Ok(WireReq::PqInitMsg {
                                    ts: _init_ts,
                                    handshake_msg,
                                    frame: init_frame,
                                }) = read_json::<WireReq>(&mut recv).await
                                {
                                    self.handle_pq_init(
                                        &mut send,
                                        &peer_id_str,
                                        &my_id_str,
                                        &mode,
                                        &handshake_msg,
                                        &init_frame,
                                    )
                                    .await?;
                                }
                                let _ = send.finish();
                            }
                        }
                    } else {
                        let pk_bundle = {
                            let guard = self.inner.lock().unwrap();
                            guard.prekey.pk_bundle.clone()
                        };
                        write_json(&mut send, &WireResp::NeedHandshake { pk_bundle }).await?;
                        if let Ok(WireReq::PqInitMsg {
                            ts: _init_ts,
                            handshake_msg,
                            frame: init_frame,
                        }) = read_json::<WireReq>(&mut recv).await
                        {
                            self.handle_pq_init(
                                &mut send,
                                &peer_id_str,
                                &my_id_str,
                                &mode,
                                &handshake_msg,
                                &init_frame,
                            )
                            .await?;
                        }
                        let _ = send.finish();
                    }
                }
                WireReq::PqInitMsg {
                    ts: _ts,
                    handshake_msg,
                    frame,
                } => {
                    self.handle_pq_init(
                        &mut send,
                        &peer_id_str,
                        &my_id_str,
                        &mode,
                        &handshake_msg,
                        &frame,
                    )
                    .await?;
                    let _ = send.finish();
                }
            }
        }
        Ok(())
    }

    async fn handle_pq_init(
        &self,
        send: &mut iroh::endpoint::SendStream,
        peer_id_str: &str,
        my_id_str: &str,
        mode: &str,
        handshake_msg: &HandshakeMessage,
        frame: &RatchetFrame,
    ) -> Result<()> {
        let prekey = {
            let guard = self.inner.lock().unwrap();
            guard.prekey.clone()
        };
        let accepted = match session_accept(my_id_str, &prekey.sk_bundle, handshake_msg) {
            Ok(a) => a,
            Err(e) => {
                write_json(
                    send,
                    &WireResp::Err {
                        msg: format!("PQ session_accept failed: {}", e),
                    },
                )
                .await?;
                return Ok(());
            }
        };
        let aad = format!("baihe:{}->{}", peer_id_str, my_id_str);
        let dec = match ratchet_decrypt(&accepted.state, frame, &aad) {
            Ok(d) => d,
            Err(e) => {
                write_json(
                    send,
                    &WireResp::Err {
                        msg: format!("PQ ratchet_decrypt failed: {}", e),
                    },
                )
                .await?;
                return Ok(());
            }
        };
        let envelope: BaiheEnvelope = match serde_json::from_str(&dec.plaintext) {
            Ok(env) => env,
            Err(e) => {
                write_json(
                    send,
                    &WireResp::Err {
                        msg: format!("invalid envelope json: {}", e),
                    },
                )
                .await?;
                return Ok(());
            }
        };
        let session_id = accepted.session_id.clone();
        let dh_step = dec.state.dh_step;
        {
            let mut guard = self.inner.lock().unwrap();
            guard.sessions_by_peer.insert(
                peer_id_str.to_string(),
                PeerSession {
                    session_id: session_id.clone(),
                    state: dec.state.clone(),
                },
            );
            guard.sessions_by_id.insert(
                session_id.clone(),
                (peer_id_str.to_string(), dec.state),
            );
            guard.push_event(BaiheEvent::EnvelopeReceived {
                from: peer_id_str.to_string(),
                mode: mode.to_string(),
                cipher: CIPHER_SUITE.to_string(),
                dh_step,
                session_id: session_id.clone(),
                envelope,
            });
        }
        write_json(
            send,
            &WireResp::Ack {
                session_id,
                dh_step,
            },
        )
        .await?;
        Ok(())
    }
}

async fn write_json<T: Serialize>(send: &mut iroh::endpoint::SendStream, val: &T) -> Result<()> {
    let bytes = serde_json::to_vec(val)?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(anyhow!("frame too large"));
    }
    let len = (bytes.len() as u32).to_be_bytes();
    send.write_all(&len).await?;
    send.write_all(&bytes).await?;
    Ok(())
}

async fn read_json<T: for<'de> Deserialize<'de>>(
    recv: &mut iroh::endpoint::RecvStream,
) -> Result<T> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_BYTES {
        return Err(anyhow!("invalid frame length: {}", len));
    }
    let mut buf = vec![0u8; len];
    recv.read_exact(&mut buf).await?;
    let val = serde_json::from_slice(&buf)?;
    Ok(val)
}

fn load_or_create_secret_key(data_dir: &Path) -> Result<SecretKey> {
    let key_path = data_dir.join("node.key");
    if key_path.exists() {
        let raw = fs::read(&key_path)?;
        if raw.len() == 32 {
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&raw);
            return Ok(SecretKey::from_bytes(&arr));
        }
    }
    let bytes: [u8; 32] = rand::random();
    fs::write(&key_path, bytes)?;
    Ok(SecretKey::from_bytes(&bytes))
}

fn load_or_create_prekey(data_dir: &Path, owner: &str) -> Result<PrekeyBundlePair> {
    let pk_path = data_dir.join("pq_prekey.json");
    if pk_path.exists() {
        if let Ok(raw) = fs::read_to_string(&pk_path) {
            if let Ok(kp) = serde_json::from_str::<PrekeyBundlePair>(&raw) {
                return Ok(kp);
            }
        }
    }
    let kp = prekey_keygen(owner, "baihe-pk-v1")
        .map_err(|e| anyhow!("failed to generate PQ prekey: {}", e))?;
    let json = serde_json::to_string_pretty(&kp)?;
    fs::write(&pk_path, json)?;
    Ok(kp)
}

fn load_clients(data_dir: &Path) -> HashMap<String, RegisteredClient> {
    let mut map = HashMap::new();
    let path = data_dir.join("clients.json");
    if let Ok(raw) = fs::read_to_string(path) {
        if let Ok(list) = serde_json::from_str::<Vec<RegisteredClient>>(&raw) {
            for c in list {
                map.insert(c.peer_id.clone(), c);
            }
        }
    }
    map
}

fn load_outbox(data_dir: &Path) -> Vec<OutboxEntry> {
    let path = data_dir.join("outbox.json");
    if let Ok(raw) = fs::read_to_string(path) {
        if let Ok(list) = serde_json::from_str::<Vec<OutboxEntry>>(&raw) {
            return list;
        }
    }
    Vec::new()
}

fn load_events(data_dir: &Path) -> Vec<BaiheEvent> {
    let mut events = Vec::new();
    let path = data_dir.join("events.jsonl");
    if let Ok(raw) = fs::read_to_string(path) {
        for line in raw.lines().rev().take(500).collect::<Vec<_>>().into_iter().rev() {
            if let Ok(ev) = serde_json::from_str::<BaiheEvent>(line) {
                events.push(ev);
            }
        }
    }
    events
}
