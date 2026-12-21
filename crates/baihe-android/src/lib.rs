use std::sync::{Arc, Mutex, OnceLock};

use baihe_core::{BaiheEnvelope, BaiheNode};
use jni::objects::{JClass, JString};
use jni::sys::jstring;
use jni::JNIEnv;
use tokio::runtime::Runtime;

static RT: OnceLock<Runtime> = OnceLock::new();
static NODE: OnceLock<Mutex<Option<Arc<BaiheNode>>>> = OnceLock::new();

fn rt() -> &'static Runtime {
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("failed to build tokio runtime")
    })
}

fn node_slot() -> &'static Mutex<Option<Arc<BaiheNode>>> {
    NODE.get_or_init(|| Mutex::new(None))
}

fn to_jstring(env: &mut JNIEnv, s: &str) -> jstring {
    env.new_string(s)
        .map(|js| js.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

fn get_str(env: &mut JNIEnv, s: JString) -> String {
    if s.is_null() {
        return String::new();
    }
    env.get_string(&s)
        .map(|js| js.to_string_lossy().into_owned())
        .unwrap_or_default()
}

#[no_mangle]
pub extern "system" fn Java_tw_rustboy_baihe_NativeBridge_startNode(
    mut env: JNIEnv,
    _class: JClass,
    data_dir: JString,
    relay_url: JString,
) -> jstring {
    let dir = get_str(&mut env, data_dir);
    let relay = get_str(&mut env, relay_url);
    let relay_opt = if relay.trim().is_empty() {
        None
    } else {
        Some(relay.trim().to_string())
    };

    let existing = node_slot().lock().unwrap().clone();
    if let Some(node) = existing {
        let out = rt().block_on(async {
            match node.status().await {
                Ok(st) => serde_json::json!({ "ok": true, "status": st }).to_string(),
                Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
            }
        });
        return to_jstring(&mut env, &out);
    }

    let res = rt().block_on(async {
        let node = BaiheNode::start(&dir, relay_opt).await?;
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        let st = node.status().await?;
        Ok::<(Arc<BaiheNode>, baihe_core::NodeStatus), anyhow::Error>((node, st))
    });

    match res {
        Ok((node, st)) => {
            *node_slot().lock().unwrap() = Some(node);
            let out = serde_json::json!({ "ok": true, "status": st }).to_string();
            to_jstring(&mut env, &out)
        }
        Err(e) => {
            let out = serde_json::json!({ "ok": false, "error": e.to_string() }).to_string();
            to_jstring(&mut env, &out)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_tw_rustboy_baihe_NativeBridge_getStatus(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    let node_opt = node_slot().lock().unwrap().clone();
    let Some(node) = node_opt else {
        return to_jstring(
            &mut env,
            &serde_json::json!({ "ok": false, "error": "node not started" }).to_string(),
        );
    };
    let out = rt().block_on(async {
        match node.status().await {
            Ok(st) => serde_json::json!({ "ok": true, "status": st }).to_string(),
            Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
        }
    });
    to_jstring(&mut env, &out)
}

#[no_mangle]
pub extern "system" fn Java_tw_rustboy_baihe_NativeBridge_registerAndSync(
    mut env: JNIEnv,
    _class: JClass,
    server_ticket: JString,
    device_name: JString,
) -> jstring {
    let ticket = get_str(&mut env, server_ticket);
    let name = get_str(&mut env, device_name);
    let node_opt = node_slot().lock().unwrap().clone();
    let Some(node) = node_opt else {
        return to_jstring(
            &mut env,
            &serde_json::json!({ "ok": false, "error": "node not started" }).to_string(),
        );
    };
    let out = rt().block_on(async {
        match node.register_and_sync(&ticket, &name).await {
            Ok(r) => serde_json::to_string(&r).unwrap_or_else(|_| "{}".to_string()),
            Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
        }
    });
    to_jstring(&mut env, &out)
}

#[no_mangle]
pub extern "system" fn Java_tw_rustboy_baihe_NativeBridge_sendEnvelope(
    mut env: JNIEnv,
    _class: JClass,
    peer_ticket: JString,
    topic: JString,
    level: JString,
    title: JString,
    body: JString,
    reply_to: JString,
    action_picked: JString,
    sender_name: JString,
) -> jstring {
    let peer = get_str(&mut env, peer_ticket);
    let topic_s = get_str(&mut env, topic);
    let level_s = get_str(&mut env, level);
    let title_s = get_str(&mut env, title);
    let body_s = get_str(&mut env, body);
    let reply_to_s = get_str(&mut env, reply_to);
    let action_s = get_str(&mut env, action_picked);
    let sender_s = get_str(&mut env, sender_name);

    let node_opt = node_slot().lock().unwrap().clone();
    let Some(node) = node_opt else {
        return to_jstring(
            &mut env,
            &serde_json::json!({ "ok": false, "error": "node not started" }).to_string(),
        );
    };

    let envelope = BaiheEnvelope::new(
        topic_s,
        level_s,
        title_s,
        body_s,
        Vec::new(),
        if reply_to_s.trim().is_empty() {
            None
        } else {
            Some(reply_to_s)
        },
        if action_s.trim().is_empty() {
            None
        } else {
            Some(action_s)
        },
        sender_s,
    );

    let out = rt().block_on(async {
        match node.send_envelope(&peer, envelope).await {
            Ok(r) => serde_json::to_string(&r).unwrap_or_else(|_| "{}".to_string()),
            Err(e) => serde_json::json!({ "ok": false, "error": e.to_string() }).to_string(),
        }
    });
    to_jstring(&mut env, &out)
}

#[no_mangle]
pub extern "system" fn Java_tw_rustboy_baihe_NativeBridge_getAllEvents(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    let node_opt = node_slot().lock().unwrap().clone();
    let events = match node_opt {
        Some(node) => node.all_events(),
        None => Vec::new(),
    };
    let json = serde_json::to_string(&events).unwrap_or_else(|_| "[]".to_string());
    to_jstring(&mut env, &json)
}

#[no_mangle]
pub extern "system" fn Java_tw_rustboy_baihe_NativeBridge_pollNewEvents(
    mut env: JNIEnv,
    _class: JClass,
) -> jstring {
    let node_opt = node_slot().lock().unwrap().clone();
    let events = match node_opt {
        Some(node) => node.drain_events(),
        None => Vec::new(),
    };
    let json = serde_json::to_string(&events).unwrap_or_else(|_| "[]".to_string());
    to_jstring(&mut env, &json)
}

#[no_mangle]
pub extern "system" fn Java_tw_rustboy_baihe_NativeBridge_stopNode(
    _env: JNIEnv,
    _class: JClass,
) {
    let node_opt = node_slot().lock().unwrap().take();
    if let Some(node) = node_opt {
        rt().block_on(async { node.stop().await });
    }
}
