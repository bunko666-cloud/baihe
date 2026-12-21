use std::net::UdpSocket;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use baihe_core::{BaiheEnvelope, BaiheEvent, BaiheNode, CIPHER_SUITE};
use qrcode::render::svg;
use qrcode::QrCode;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PushReq {
    target: String,
    #[serde(default)]
    topic: String,
    #[serde(default)]
    level: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    body: String,
    #[serde(default)]
    actions: Vec<String>,
    #[serde(default, alias = "reply_to")]
    reply_to: Option<String>,
    #[serde(default, alias = "action_picked")]
    action_picked: Option<String>,
    #[serde(default, alias = "sender_name")]
    sender_name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RegisterReq {
    #[serde(alias = "server_ticket")]
    server_ticket: String,
    #[serde(default, alias = "client_name")]
    client_name: Option<String>,
}

fn detect_lan_ip() -> String {
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("8.8.8.8:80").is_ok() {
            if let Ok(local) = sock.local_addr() {
                return local.ip().to_string();
            }
        }
    }
    "127.0.0.1".to_string()
}

fn render_qr_svg(data: &str) -> String {
    match QrCode::new(data.as_bytes()) {
        Ok(code) => code
            .render::<svg::Color>()
            .min_dimensions(220, 220)
            .dark_color(svg::Color("#0f172a"))
            .light_color(svg::Color("#ffffff"))
            .quiet_zone(true)
            .build(),
        Err(_) => {
            "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"220\" height=\"220\"></svg>"
                .to_string()
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let mut web_addr = "0.0.0.0:8788".to_string();
    let mut data_dir = PathBuf::from("./baihe-data");
    let mut default_name = "Rocky2-Baihe".to_string();
    let mut relay_url: Option<String> = None;
    let mut self_test = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--web" if i + 1 < args.len() => {
                web_addr = args[i + 1].clone();
                i += 2;
            }
            "--data-dir" if i + 1 < args.len() => {
                data_dir = PathBuf::from(&args[i + 1]);
                i += 2;
            }
            "--name" if i + 1 < args.len() => {
                default_name = args[i + 1].clone();
                i += 2;
            }
            "--relay-url" if i + 1 < args.len() => {
                relay_url = Some(args[i + 1].clone());
                i += 2;
            }
            "--self-test" => {
                self_test = true;
                i += 1;
            }
            _ => i += 1,
        }
    }

    if self_test {
        return run_self_test().await;
    }

    let node = BaiheNode::start(&data_dir, relay_url).await?;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let status = node.status().await?;
    let lan_ip = detect_lan_ip();
    let port = web_addr.split(':').last().unwrap_or("8788");

    println!("============================================================");
    println!("  台灣百合 Baihe v0.1.0 — 後量子雙向訊息與監控告警總線");
    println!("============================================================");
    println!("Server    : {}", default_name);
    println!("Peer ID   : {}", status.node_id);
    println!("LAN IP    : {}", lan_ip);
    println!(
        "Relay URL : {}",
        status.relay_url.as_deref().unwrap_or("(none)")
    );
    println!("Cipher    : {}", CIPHER_SUITE);
    println!(
        "Web UI    : http://{}:{}  (或 http://127.0.0.1:{})",
        lan_ip, port, port
    );
    println!("------------------------------------------------------------");
    println!("Node Ticket (提供給 Android 客戶端綁定):");
    println!("{}", status.ticket);
    println!("============================================================");

    let listener = TcpListener::bind(&web_addr).await?;
    let default_name = Arc::new(default_name);
    let lan_ip = Arc::new(lan_ip);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("\n正在關閉台灣百合 Baihe 節點...");
                node.stop().await;
                break;
            }
            res = listener.accept() => {
                let Ok((stream, _)) = res else { continue; };
                let n = Arc::clone(&node);
                let name = Arc::clone(&default_name);
                let ip = Arc::clone(&lan_ip);
                tokio::spawn(async move {
                    let _ = handle_http(stream, n, name, ip).await;
                });
            }
        }
    }
    Ok(())
}

async fn run_self_test() -> Result<()> {
    let pid = std::process::id();
    let dir_srv = std::env::temp_dir().join(format!("baihe-selftest-srv-{}", pid));
    let dir_cli = std::env::temp_dir().join(format!("baihe-selftest-cli-{}", pid));
    let _ = std::fs::remove_dir_all(&dir_srv);
    let _ = std::fs::remove_dir_all(&dir_cli);

    let srv = BaiheNode::start(&dir_srv, None).await?;
    let cli = BaiheNode::start(&dir_cli, None).await?;
    tokio::time::sleep(Duration::from_millis(800)).await;

    let st_srv = srv.status().await?;

    // 1. Register client
    let reg1 = cli.register_and_sync(&st_srv.ticket, "Android-A56").await?;
    if !reg1.ok {
        return Err(anyhow!("initial register failed"));
    }
    println!(
        "STEP1_REGISTER_OK mode={} pending={}",
        reg1.mode, reg1.pending_count
    );

    // 2. Online critical push with actions
    let alert1 = BaiheEnvelope::new(
        "monitor.pg",
        "critical",
        "PG 連線池水位過高",
        "主庫連線數已達 92%，請確認是否擴容或清理閒置連線。",
        vec![
            "確認收到".to_string(),
            "批准".to_string(),
            "駁回".to_string(),
        ],
        None,
        None,
        "Rocky2-Baihe",
    );
    let alert1_id = alert1.id.clone();
    let p1 = srv.push_envelope("Android-A56", alert1).await?;
    if p1.status != "delivered" {
        return Err(anyhow!("expected delivered, got {}", p1.status));
    }
    println!(
        "STEP2_ONLINE_PUSH_OK id={} status={} mode={} dh_step={}",
        p1.id,
        p1.status,
        p1.mode.as_deref().unwrap_or("?"),
        p1.dh_step.unwrap_or(0)
    );

    // 3. Client action-button reply (dh_step advances 1 -> 2)
    let reply_env = BaiheEnvelope::new(
        "monitor.pg",
        "info",
        "按鈕回覆：確認收到",
        "已確認 PG 連線池告警，正在檢查。",
        Vec::new(),
        Some(alert1_id.clone()),
        Some("確認收到".to_string()),
        "Android-A56",
    );
    let r1 = cli.send_envelope(&st_srv.ticket, reply_env).await?;
    if r1.dh_step < 2 {
        return Err(anyhow!("expected dh_step >= 2, got {}", r1.dh_step));
    }
    println!(
        "STEP3_ACTION_REPLY_OK mode={} dh_step={} session={}",
        r1.mode, r1.dh_step, r1.session_id
    );

    // 4. Stop client -> offline queued outbox push
    cli.stop().await;
    tokio::time::sleep(Duration::from_millis(400)).await;

    let alert2 = BaiheEnvelope::new(
        "approval.pay",
        "warn",
        "離線補發測試：供應商請款核准",
        "單號 AP-20261221-01 待核准，裝置上線後自動補發。",
        vec!["批准".to_string(), "駁回".to_string()],
        None,
        None,
        "Rocky2-Baihe",
    );
    let alert2_id = alert2.id.clone();
    let p2 = srv.push_envelope("Android-A56", alert2).await?;
    if p2.status != "queued_offline" {
        return Err(anyhow!("expected queued_offline, got {}", p2.status));
    }
    println!(
        "STEP4_OFFLINE_QUEUE_OK id={} status={}",
        p2.id, p2.status
    );

    // 5. Restart client with same data_dir -> register_and_sync -> auto-flush!
    let cli2 = BaiheNode::start(&dir_cli, None).await?;
    tokio::time::sleep(Duration::from_millis(800)).await;

    let reg2 = cli2.register_and_sync(&st_srv.ticket, "Android-A56").await?;
    if reg2.pending_count < 1 {
        return Err(anyhow!(
            "expected pending_count >= 1 on reconnect, got {}",
            reg2.pending_count
        ));
    }

    // Wait up to 8s for outbox auto-flush to complete
    let mut flushed = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let outbox = srv.outbox();
        if let Some(entry) = outbox.iter().find(|e| e.id == alert2_id) {
            if entry.status == "delivered" {
                flushed = true;
                println!(
                    "STEP5_RECONNECT_FLUSH_OK id={} status={} mode={} dh_step={}",
                    entry.id,
                    entry.status,
                    entry.mode.as_deref().unwrap_or("?"),
                    entry.dh_step.unwrap_or(0)
                );
                break;
            }
        }
    }
    if !flushed {
        return Err(anyhow!("offline outbox entry was not flushed on reconnect"));
    }

    // Verify client received alert2 in all_events()
    let cli_events = cli2.all_events();
    let got_alert2 = cli_events.iter().any(|ev| match ev {
        BaiheEvent::EnvelopeReceived { envelope, .. } => envelope.id == alert2_id,
        _ => false,
    });
    if !got_alert2 {
        return Err(anyhow!("client did not receive flushed offline envelope"));
    }
    println!("SELF_TEST_OK all 5 stages passed");

    cli2.stop().await;
    srv.stop().await;
    let _ = std::fs::remove_dir_all(&dir_srv);
    let _ = std::fs::remove_dir_all(&dir_cli);
    Ok(())
}

async fn handle_http(
    mut stream: TcpStream,
    node: Arc<BaiheNode>,
    default_name: Arc<String>,
    lan_ip: Arc<String>,
) -> Result<()> {
    let mut buf = vec![0u8; 65536];
    let n = stream.read(&mut buf).await?;
    if n == 0 {
        return Ok(());
    }
    let raw = String::from_utf8_lossy(&buf[..n]).to_string();
    let header_end = raw.find("\r\n\r\n").unwrap_or(raw.len());
    let header_part = &raw[..header_end];
    let mut body_bytes = if header_end + 4 <= n {
        buf[header_end + 4..n].to_vec()
    } else {
        Vec::new()
    };

    let mut content_length = 0usize;
    for line in header_part.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().unwrap_or(0);
            }
        }
    }
    while body_bytes.len() < content_length && body_bytes.len() < 1024 * 1024 {
        let mut chunk = vec![0u8; 8192];
        let m = stream.read(&mut chunk).await?;
        if m == 0 {
            break;
        }
        body_bytes.extend_from_slice(&chunk[..m]);
    }

    let first_line = header_part.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("GET");
    let path_full = parts.next().unwrap_or("/");
    let path = path_full.split('?').next().unwrap_or("/");

    match (method, path) {
        ("GET", "/") => {
            write_http(&mut stream, "200 OK", "text/html; charset=utf-8", WEB_HTML.as_bytes()).await?;
        }
        ("GET", "/api/status") => match node.status().await {
            Ok(st) => {
                let json = serde_json::json!({
                    "nodeId": st.node_id,
                    "ticket": st.ticket,
                    "directAddrs": st.direct_addrs,
                    "relayUrl": st.relay_url,
                    "customRelayUrl": st.custom_relay_url,
                    "cipher": st.cipher,
                    "clientCount": st.client_count,
                    "pendingOutboxCount": st.pending_outbox_count,
                    "serverName": default_name.as_str(),
                    "lanIp": lan_ip.as_str(),
                })
                .to_string();
                write_http(&mut stream, "200 OK", "application/json; charset=utf-8", json.as_bytes()).await?;
            }
            Err(e) => {
                let json = serde_json::json!({ "ok": false, "error": e.to_string() }).to_string();
                write_http(&mut stream, "500 Internal Server Error", "application/json; charset=utf-8", json.as_bytes()).await?;
            }
        },
        ("GET", "/api/qr.svg") => match node.status().await {
            Ok(st) => {
                let svg = render_qr_svg(&st.ticket);
                write_http(&mut stream, "200 OK", "image/svg+xml; charset=utf-8", svg.as_bytes()).await?;
            }
            Err(_) => {
                write_http(&mut stream, "500 Internal Server Error", "text/plain", b"qr error").await?;
            }
        },
        ("GET", "/api/clients") => {
            let json = serde_json::to_string(&node.clients())?;
            write_http(&mut stream, "200 OK", "application/json; charset=utf-8", json.as_bytes()).await?;
        }
        ("GET", "/api/outbox") => {
            let json = serde_json::to_string(&node.outbox())?;
            write_http(&mut stream, "200 OK", "application/json; charset=utf-8", json.as_bytes()).await?;
        }
        ("GET", "/api/events") => {
            let json = serde_json::to_string(&node.all_events())?;
            write_http(&mut stream, "200 OK", "application/json; charset=utf-8", json.as_bytes()).await?;
        }
        ("POST", "/api/push") => {
            let req: Result<PushReq, _> = serde_json::from_slice(&body_bytes);
            match req {
                Ok(p) => {
                    let sender = p
                        .sender_name
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| default_name.as_str().to_string());
                    let env = BaiheEnvelope::new(
                        p.topic,
                        p.level,
                        p.title,
                        p.body,
                        p.actions,
                        p.reply_to,
                        p.action_picked,
                        sender,
                    );
                    match node.push_envelope(&p.target, env).await {
                        Ok(res) => {
                            let json = serde_json::to_string(&res)?;
                            write_http(&mut stream, "200 OK", "application/json; charset=utf-8", json.as_bytes()).await?;
                        }
                        Err(e) => {
                            let json = serde_json::json!({ "ok": false, "error": e.to_string() }).to_string();
                            write_http(&mut stream, "400 Bad Request", "application/json; charset=utf-8", json.as_bytes()).await?;
                        }
                    }
                }
                Err(e) => {
                    let json = serde_json::json!({ "ok": false, "error": format!("invalid json: {}", e) }).to_string();
                    write_http(&mut stream, "400 Bad Request", "application/json; charset=utf-8", json.as_bytes()).await?;
                }
            }
        }
        ("POST", "/api/send") => {
            let req: Result<PushReq, _> = serde_json::from_slice(&body_bytes);
            match req {
                Ok(p) => {
                    let sender = p
                        .sender_name
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| default_name.as_str().to_string());
                    let env = BaiheEnvelope::new(
                        p.topic,
                        p.level,
                        p.title,
                        p.body,
                        p.actions,
                        p.reply_to,
                        p.action_picked,
                        sender,
                    );
                    match node.send_envelope(&p.target, env).await {
                        Ok(res) => {
                            let json = serde_json::to_string(&res)?;
                            write_http(&mut stream, "200 OK", "application/json; charset=utf-8", json.as_bytes()).await?;
                        }
                        Err(e) => {
                            let json = serde_json::json!({ "ok": false, "error": e.to_string() }).to_string();
                            write_http(&mut stream, "500 Internal Server Error", "application/json; charset=utf-8", json.as_bytes()).await?;
                        }
                    }
                }
                Err(e) => {
                    let json = serde_json::json!({ "ok": false, "error": format!("invalid json: {}", e) }).to_string();
                    write_http(&mut stream, "400 Bad Request", "application/json; charset=utf-8", json.as_bytes()).await?;
                }
            }
        }
        ("POST", "/api/register") => {
            let req: Result<RegisterReq, _> = serde_json::from_slice(&body_bytes);
            match req {
                Ok(r) => {
                    let cname = r
                        .client_name
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or_else(|| default_name.as_str().to_string());
                    match node.register_and_sync(&r.server_ticket, &cname).await {
                        Ok(res) => {
                            let json = serde_json::to_string(&res)?;
                            write_http(&mut stream, "200 OK", "application/json; charset=utf-8", json.as_bytes()).await?;
                        }
                        Err(e) => {
                            let json = serde_json::json!({ "ok": false, "error": e.to_string() }).to_string();
                            write_http(&mut stream, "500 Internal Server Error", "application/json; charset=utf-8", json.as_bytes()).await?;
                        }
                    }
                }
                Err(e) => {
                    let json = serde_json::json!({ "ok": false, "error": format!("invalid json: {}", e) }).to_string();
                    write_http(&mut stream, "400 Bad Request", "application/json; charset=utf-8", json.as_bytes()).await?;
                }
            }
        }
        _ => {
            write_http(&mut stream, "404 Not Found", "text/plain", b"not found").await?;
        }
    }
    Ok(())
}

async fn write_http(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    let header = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        status,
        content_type,
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await?;
    Ok(())
}

const WEB_HTML: &str = r##"<!DOCTYPE html>
<html lang="zh-Hant">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>台灣百合 Baihe — 後量子雙向告警與簽核控制台</title>
<style>
  :root {
    --bg: #0b1120;
    --panel: #111827;
    --panel2: #1e293b;
    --border: #334155;
    --text: #e2e8f0;
    --muted: #94a3b8;
    --accent: #38bdf8;
    --ok: #22c55e;
    --warn: #f59e0b;
    --crit: #ef4444;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Noto Sans TC", "Segoe UI", sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.5;
  }
  .wrap { max-width: 1180px; margin: 0 auto; padding: 20px; }
  .header {
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
    gap: 12px; margin-bottom: 18px; padding-bottom: 14px; border-bottom: 1px solid var(--border);
  }
  .title { font-size: 22px; font-weight: 700; color: #f8fafc; }
  .sub { font-size: 13px; color: var(--muted); }
  .badges { display: flex; gap: 8px; flex-wrap: wrap; }
  .pill {
    display: inline-block; padding: 3px 10px; border-radius: 999px; font-size: 12px; font-weight: 600;
    background: #1e293b; border: 1px solid var(--border); color: var(--accent);
  }
  .pill-ok { color: #86efac; border-color: #166534; background: #052e16; }
  .pill-warn { color: #fde68a; border-color: #92400e; background: #451a03; }
  .pill-crit { color: #fecaca; border-color: #991b1b; background: #450a0a; }
  .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
  @media (max-width: 900px) { .grid { grid-template-columns: 1fr; } }
  .card {
    background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
    padding: 16px; margin-bottom: 16px;
  }
  .card h2 { margin: 0 0 12px 0; font-size: 15px; color: #f1f5f9; letter-spacing: 0.3px; }
  .row { display: flex; gap: 12px; align-items: flex-start; flex-wrap: wrap; }
  .qr-box {
    background: #ffffff; padding: 8px; border-radius: 10px; width: 170px; height: 170px;
    display: flex; align-items: center; justify-content: center; flex-shrink: 0;
  }
  .qr-box img { width: 154px; height: 154px; }
  .mono {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 12px; word-break: break-all; background: #0f172a;
    border: 1px solid var(--border); border-radius: 8px; padding: 8px 10px; color: #cbd5e1;
  }
  label { display: block; font-size: 12px; color: var(--muted); margin: 8px 0 4px; }
  input, select, textarea {
    width: 100%; background: #0f172a; color: var(--text); border: 1px solid var(--border);
    border-radius: 8px; padding: 8px 10px; font-size: 13px; font-family: inherit;
  }
  textarea { min-height: 76px; resize: vertical; }
  button {
    background: #0284c7; color: #ffffff; border: none; border-radius: 8px;
    padding: 8px 14px; font-size: 13px; font-weight: 600; cursor: pointer;
  }
  button:hover { background: #0369a1; }
  button.sec { background: #334155; }
  button.sec:hover { background: #475569; }
  .client-chip {
    display: inline-flex; align-items: center; gap: 6px; padding: 6px 10px;
    margin: 0 8px 8px 0; border-radius: 8px; background: var(--panel2);
    border: 1px solid var(--border); cursor: pointer; font-size: 12px;
  }
  .client-chip:hover { border-color: var(--accent); }
  .list { max-height: 360px; overflow-y: auto; }
  .item {
    background: #0f172a; border: 1px solid var(--border); border-radius: 10px;
    padding: 10px 12px; margin-bottom: 10px;
  }
  .item-head { display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; }
  .item-title { font-weight: 700; font-size: 14px; margin: 4px 0; }
  .item-body { font-size: 13px; color: #cbd5e1; white-space: pre-wrap; }
  .item-meta { font-size: 11px; color: var(--muted); margin-top: 6px; }
  .status-msg { font-size: 12px; margin-top: 8px; color: #86efac; min-height: 18px; }
</style>
</head>
<body>
<div class="wrap">
  <div class="header">
    <div>
      <div class="title">台灣百合 Baihe v0.1.0</div>
      <div class="sub">零中心伺服器・後量子混合雙棘輪雙向訊息與監控告警總線</div>
    </div>
    <div class="badges">
      <span class="pill" id="cipherBadge">X25519+ML-KEM-768</span>
      <span class="pill pill-ok" id="clientCountBadge">已註冊裝置：0</span>
      <span class="pill pill-warn" id="pendingBadge">待補發佇列：0</span>
    </div>
  </div>

  <div class="card">
    <h2>伺服器連線碼（Android 客戶端綁定用）</h2>
    <div class="row">
      <div class="qr-box"><img src="/api/qr.svg" alt="QR Code" /></div>
      <div style="flex:1; min-width: 260px;">
        <div style="font-size:12px; color:#94a3b8; margin-bottom:4px;">Peer ID：<span id="nodeId">-</span></div>
        <div style="font-size:12px; color:#94a3b8; margin-bottom:8px;">牽線節點：<span id="relayUrl">-</span></div>
        <div class="mono" id="ticketBox">載入中...</div>
        <div style="margin-top:10px; display:flex; gap:8px; flex-wrap:wrap;">
          <button onclick="copyTicket()">複製伺服器連線碼</button>
          <button class="sec" onclick="refreshAll()">立即重新整理</button>
          <span id="copyHint" style="font-size:12px; color:#86efac; align-self:center;"></span>
        </div>
      </div>
    </div>
  </div>

  <div class="grid">
    <div>
      <div class="card">
        <h2>已註冊客戶端（點選即可填入推播目標）</h2>
        <div id="clientsBox"><span class="sub">尚未有裝置註冊，請在 Android 貼上上方連線碼並按「綁定並同步」。</span></div>
      </div>

      <div class="card">
        <h2>快速推播告警／簽核（POST /api/push）</h2>
        <label>目標（裝置名稱、Peer ID 或 Node Ticket）</label>
        <input id="fTarget" placeholder="例如 Android-A56" />

        <div class="grid" style="gap:10px;">
          <div>
            <label>主題 Topic</label>
            <select id="fTopic">
              <option value="monitor.pg">monitor.pg（資料庫監控）</option>
              <option value="monitor.disk">monitor.disk（磁碟監控）</option>
              <option value="monitor.sys">monitor.sys（系統監控）</option>
              <option value="approval.pay">approval.pay（簽核通知）</option>
              <option value="chat">chat（雙向對話）</option>
            </select>
          </div>
          <div>
            <label>等級 Level</label>
            <select id="fLevel">
              <option value="critical">critical（嚴重告警）</option>
              <option value="warn">warn（警告）</option>
              <option value="info">info（一般資訊）</option>
            </select>
          </div>
        </div>

        <label>標題 Title</label>
        <input id="fTitle" value="PG 主庫連線池水位偏高" />

        <label>內文 Body</label>
        <textarea id="fBody">偵測到主庫連線數已達 90%，請透過下方按鈕回報處理決策。</textarea>

        <label>手機一鍵回覆按鈕（以逗號分隔，可留空）</label>
        <input id="fActions" value="確認收到, 批准, 駁回" />

        <div style="margin-top:12px;">
          <button onclick="sendPush()">發送後量子加密推播</button>
        </div>
        <div class="status-msg" id="pushStatus"></div>
      </div>
    </div>

    <div>
      <div class="card">
        <h2>離線待發與送達佇列（Outbox）</h2>
        <div class="list" id="outboxBox"><span class="sub">目前沒有推播紀錄。</span></div>
      </div>

      <div class="card">
        <h2>即時雙向事件時間軸（含手機按鈕回覆）</h2>
        <div class="list" id="eventsBox"><span class="sub">尚無事件。</span></div>
      </div>
    </div>
  </div>
</div>

<script>
let currentTicket = "";

function esc(s) {
  return String(s == null ? "" : s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function fmtTime(ts) {
  if (!ts) return "-";
  const d = new Date(ts);
  return d.toLocaleTimeString("zh-TW", { hour12: false });
}

function levelPill(lvl) {
  if (lvl === "critical") return '<span class="pill pill-crit">CRITICAL</span>';
  if (lvl === "warn") return '<span class="pill pill-warn">WARN</span>';
  return '<span class="pill">INFO</span>';
}

function copyTicket() {
  if (!currentTicket) return;
  navigator.clipboard.writeText(currentTicket).then(function() {
    document.getElementById("copyHint").textContent = "已複製連線碼";
    setTimeout(function() { document.getElementById("copyHint").textContent = ""; }, 2000);
  });
}

function pickClient(name) {
  document.getElementById("fTarget").value = name;
}

async function sendPush() {
  const target = document.getElementById("fTarget").value.trim();
  const topic = document.getElementById("fTopic").value;
  const level = document.getElementById("fLevel").value;
  const title = document.getElementById("fTitle").value.trim();
  const body = document.getElementById("fBody").value.trim();
  const actionsRaw = document.getElementById("fActions").value.trim();
  const actions = actionsRaw ? actionsRaw.split(",").map(function(s) { return s.trim(); }).filter(Boolean) : [];
  const st = document.getElementById("pushStatus");

  if (!target) {
    st.style.color = "#fca5a5";
    st.textContent = "請先點選已註冊裝置或貼上目標連線碼。";
    return;
  }
  st.style.color = "#38bdf8";
  st.textContent = "加密推播中...";

  try {
    const res = await fetch("/api/push", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ target: target, topic: topic, level: level, title: title, body: body, actions: actions })
    });
    const data = await res.json();
    if (data.ok && data.status === "delivered") {
      st.style.color = "#86efac";
      st.textContent = "已即時送達 (" + (data.mode || "direct").toUpperCase() + " · step " + (data.dhStep || 1) + ")";
    } else if (data.ok && data.status === "queued_offline") {
      st.style.color = "#fde68a";
      st.textContent = "對方暫時離線，已寫入 Outbox 佇列，上線後將自動補發。";
    } else {
      st.style.color = "#fca5a5";
      st.textContent = "推播失敗：" + (data.error || "未知錯誤");
    }
    refreshAll();
  } catch (e) {
    st.style.color = "#fca5a5";
    st.textContent = "請求錯誤：" + e;
  }
}

async function refreshAll() {
  try {
    const [stRes, cliRes, obRes, evRes] = await Promise.all([
      fetch("/api/status"),
      fetch("/api/clients"),
      fetch("/api/outbox"),
      fetch("/api/events")
    ]);
    const st = await stRes.json();
    const clients = await cliRes.json();
    const outbox = await obRes.json();
    const events = await evRes.json();

    currentTicket = st.ticket || "";
    document.getElementById("nodeId").textContent = st.nodeId || "-";
    document.getElementById("relayUrl").textContent = st.customRelayUrl || st.relayUrl || "(local mDNS)";
    document.getElementById("ticketBox").textContent = currentTicket || "-";
    document.getElementById("cipherBadge").textContent = st.cipher || "X25519+ML-KEM-768";
    document.getElementById("clientCountBadge").textContent = "已註冊裝置：" + (st.clientCount || 0);
    document.getElementById("pendingBadge").textContent = "待補發佇列：" + (st.pendingOutboxCount || 0);

    const cliBox = document.getElementById("clientsBox");
    if (!clients.length) {
      cliBox.innerHTML = '<span class="sub">尚未有裝置註冊，請在 Android 貼上上方連線碼並按「綁定並同步」。</span>';
    } else {
      cliBox.innerHTML = clients.map(function(c) {
        return '<div class="client-chip" data-name="' + esc(c.clientName) + '" onclick="pickClient(this.dataset.name)">'
          + '<strong>' + esc(c.clientName) + '</strong>'
          + '<span style="color:#94a3b8">' + esc(c.peerId.slice(0, 10)) + '...</span>'
          + '<span style="color:#64748b">' + fmtTime(c.lastSeenTs) + '</span>'
          + '</div>';
      }).join("");
    }

    const obBox = document.getElementById("outboxBox");
    if (!outbox.length) {
      obBox.innerHTML = '<span class="sub">目前沒有推播紀錄。</span>';
    } else {
      obBox.innerHTML = outbox.slice(0, 30).map(function(o) {
        const badge = o.status === "delivered"
          ? '<span class="pill pill-ok">DELIVERED</span>'
          : '<span class="pill pill-warn">PENDING</span>';
        const env = o.envelope || {};
        return '<div class="item">'
          + '<div class="item-head">' + levelPill(env.level) + ' <span class="sub">' + esc(env.topic) + '</span> ' + badge + '</div>'
          + '<div class="item-title">' + esc(env.title) + '</div>'
          + '<div class="item-body">' + esc(env.body) + '</div>'
          + '<div class="item-meta">目標：' + esc(o.targetName || o.targetPeerId.slice(0, 12))
          + ' · 建立 ' + fmtTime(o.createdTs)
          + (o.deliveredTs ? (' · 送達 ' + fmtTime(o.deliveredTs) + ' · ' + esc((o.mode || '').toUpperCase()) + ' · step ' + o.dhStep) : '')
          + '</div></div>';
      }).join("");
    }

    const evBox = document.getElementById("eventsBox");
    const rev = events.slice().reverse().slice(0, 40);
    if (!rev.length) {
      evBox.innerHTML = '<span class="sub">尚無事件。</span>';
    } else {
      evBox.innerHTML = rev.map(function(ev) {
        if (ev.type === "envelope_received" || ev.type === "envelope_sent") {
          const env = ev.envelope || {};
          const dir = ev.type === "envelope_received"
            ? '<span class="pill pill-ok">收到</span>'
            : '<span class="pill">已送出</span>';
          const actBadge = env.actionPicked
            ? ' <span class="pill pill-ok">[按鈕回覆: ' + esc(env.actionPicked) + ']</span>'
            : '';
          return '<div class="item">'
            + '<div class="item-head">' + dir + ' ' + levelPill(env.level) + actBadge
            + '<span class="sub">' + esc(env.topic) + '</span></div>'
            + '<div class="item-title">' + esc(env.title) + '</div>'
            + '<div class="item-body">' + esc(env.body) + '</div>'
            + '<div class="item-meta">' + esc(env.senderName) + ' · ' + fmtTime(env.ts)
            + ' · ' + esc((ev.mode || '').toUpperCase()) + ' · step ' + (ev.dh_step || 0)
            + '</div></div>';
        }
        if (ev.type === "envelope_queued") {
          const env = ev.envelope || {};
          return '<div class="item">'
            + '<div class="item-head"><span class="pill pill-warn">離線暫存</span> ' + levelPill(env.level) + '</div>'
            + '<div class="item-title">' + esc(env.title) + '</div>'
            + '<div class="item-meta">目標：' + esc(ev.target_name || ev.to.slice(0, 12)) + ' · ' + fmtTime(env.ts) + '</div>'
            + '</div>';
        }
        if (ev.type === "client_registered") {
          return '<div class="item">'
            + '<div class="item-head"><span class="pill pill-ok">裝置報到</span><span class="sub">' + fmtTime(ev.ts) + '</span></div>'
            + '<div class="item-body">' + esc(ev.client_name) + ' (' + esc(ev.peer_id.slice(0, 12)) + '...) 已連線同步，待補發 ' + ev.pending_count + ' 則</div>'
            + '</div>';
        }
        return '';
      }).join("");
    }
  } catch (e) {
    console.error(e);
  }
}

refreshAll();
setInterval(refreshAll, 2500);
</script>
</body>
</html>
"##;
