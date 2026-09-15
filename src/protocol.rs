use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use snow::{Builder, HandshakeState, TransportState, params::NoiseParams};
use tokio::{
    net::TcpStream,
    sync::{broadcast, watch},
};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};
use tracing::{debug, info, warn};

use crate::{
    admission::{AdmissionDecision, AdmissionManager},
    identity::Identity,
    mpris::{ControllerCommand, MprisState},
    pulse::{self, AudioCommand, Sink, VolumeState},
    state::{ManagementResult, MatchedPsk, PskKind, StateStore},
    time_filter::TimeFilter,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
const PAIRING_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_FRAME_PAYLOAD: usize = 65_518;

pub struct SessionConfig {
    pub name: String,
    pub identity: Arc<Identity>,
    pub sink: Sink,
    pub audio_tx: pulse::AudioHandle,
    pub static_delay_ms: Arc<AtomicU32>,
    pub required_lead_time_ms: u32,
    pub min_buffer_ms: u32,
    pub controller_rx: broadcast::Receiver<ControllerCommand>,
    pub shutdown_rx: watch::Receiver<bool>,
    pub mpris: MprisState,
    pub state: StateStore,
    pub admission: AdmissionManager,
}

#[derive(Default, Debug)]
struct GroupState {
    playback_state: Option<String>,
    group_id: Option<String>,
    group_name: Option<String>,
}

impl GroupState {
    fn merge(&mut self, payload: &Value) {
        merge_string(payload, "playback_state", &mut self.playback_state);
        merge_string(payload, "group_id", &mut self.group_id);
        merge_string(payload, "group_name", &mut self.group_name);
    }
}

struct PendingPairing {
    key: [u8; 32],
    started: tokio::time::Instant,
}

struct HandshakeResult {
    noise: TransportState,
    handshake_hash: Vec<u8>,
    matched: MatchedPsk,
    server_id: String,
    remote_static: [u8; 32],
}

pub async fn run_session(mut ws: WebSocketStream<TcpStream>, cfg: SessionConfig) -> Result<()> {
    let HandshakeResult {
        mut noise,
        mut handshake_hash,
        mut matched,
        server_id,
        remote_static,
    } = initial_handshake(&mut ws, &cfg).await?;
    cfg.state.mark_authenticated(&matched)?;

    let server_hello = handshake_timeout(recv_encrypted_json_ws(&mut ws, &mut noise)).await?;
    ensure_type(&server_hello, "server/hello")?;
    log_server_hello(&server_hello);
    let hello = client_hello(&cfg, &matched);
    send_encrypted_json(&mut ws, &mut noise, &hello).await?;

    let activate = handshake_timeout(recv_encrypted_json_ws(&mut ws, &mut noise)).await?;
    ensure_type(&activate, "server/activate")?;
    let mut active_roles = parse_active_roles(&activate, true);
    let mut activities = parse_activities(&activate)?;
    if let Err(error) =
        validate_activation(&activities, &active_roles, &activate, &matched, &cfg.state)
    {
        let reason = activation_failure_reason(&activities, &active_roles, &matched, &cfg.state);
        warn!(%error, reason, "rejecting unauthorized initial Sendspin activation");
        let goodbye = json!({"type":"client/goodbye","payload":{"reason":reason}});
        let _ = send_encrypted_json(&mut ws, &mut noise, &goodbye).await;
        return Ok(());
    }

    let lease = match cfg.admission.admit(&server_id, &activities)? {
        AdmissionDecision::Admitted(lease) => lease,
        AdmissionDecision::Rejected => {
            let goodbye =
                json!({"type":"client/goodbye","payload":{"reason":"concurrent_attempt"}});
            let _ = send_encrypted_json(&mut ws, &mut noise, &goodbye).await;
            return Ok(());
        }
    };
    info!(roles = ?active_roles, activities = ?activities, trust = matched.trust_level(), "Sendspin session admitted");

    let (mut ws_tx, mut ws_rx) = ws.split();
    let mut controller_commands = HashSet::<String>::new();
    let mut filter = TimeFilter::default();
    let mut controller_rx = cfg.controller_rx.resubscribe();
    let mut shutdown_rx = cfg.shutdown_rx.clone();
    let mut displaced_rx = lease.displaced_rx.clone();
    let mut current_volume = pulse::get_volume(&cfg.sink).await.unwrap_or(VolumeState {
        volume: 100,
        muted: false,
    });
    let mut state_sent = false;
    let mut stream_active = false;
    let mut output_paused = false;
    let mut group_state = GroupState::default();
    let mut fragments: Option<(u8, Vec<u8>)> = None;
    let mut pending_pairing: Option<PendingPairing> = None;
    let mut awaiting_rehello = false;
    let mut awaiting_reactivate = false;

    let mut time_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(10),
        Duration::from_secs(10),
    );
    time_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut volume_tick = tokio::time::interval(Duration::from_secs(2));
    cfg.mpris.update_volume(current_volume);

    let mut time_burst = TimeBurst::default();
    let mut startup_bursts_remaining = 1u8;

    let result: Result<()> = async {
        if activities.iter().any(|a| a == "pairing") {
            handle_pairing_activation(
                &activate,
                &server_id,
                &matched,
                &cfg,
                &mut ws_tx,
                &mut noise,
                &mut pending_pairing,
            )
            .await?;
        }
        start_time_burst(&mut time_burst, &mut ws_tx, &mut noise).await?;

        loop {
            tokio::select! {
            _ = time_tick.tick() => {
                if !awaiting_rehello && !awaiting_reactivate && !time_burst.active() {
                    start_time_burst(&mut time_burst, &mut ws_tx, &mut noise).await?;
                }
            }
            _ = volume_tick.tick() => {
                if pending_pairing.as_ref().is_some_and(|p| p.started.elapsed() >= PAIRING_TIMEOUT) {
                    let abort = json!({"type":"pair/abort","payload":{"reason":"attempt_timeout"}});
                    send_encrypted_json(&mut ws_tx, &mut noise, &abort).await?;
                    pending_pairing = None;
                }
                if let Ok(v) = pulse::get_volume(&cfg.sink).await {
                    if v != current_volume {
                        current_volume = v;
                        cfg.mpris.update_volume(current_volume);
                        if state_sent && active_roles.contains("player@v1") {
                            send_state(&mut ws_tx, &mut noise, current_volume, &cfg, true, true).await?;
                        }
                    }
                }
            }
            command = controller_rx.recv() => {
                if let Ok(command) = command {
                    if !active_roles.contains("controller@v1") {
                        warn!(?command, "ignoring local media command because controller@v1 is not active");
                        continue;
                    }
                    let (name, controller) = controller_command_payload(&command);
                    if !controller_commands.contains(name) {
                        warn!(command = name, supported = ?controller_commands, "server does not advertise this controller command");
                        continue;
                    }
                    if matches!(name, "pause" | "stop" | "next" | "previous") {
                        if matches!(name, "pause" | "stop") {
                            output_paused = true;
                        }
                        cfg.audio_tx.send(AudioCommand::PauseOutput).await.ok();
                    }
                    let msg = json!({"type":"client/command","payload":{"controller":controller}});
                    debug!(command = name, "sending Sendspin controller command");
                    send_encrypted_json(&mut ws_tx, &mut noise, &msg).await?;
                }
            }
            changed = displaced_rx.changed() => {
                if changed.is_ok() && *displaced_rx.borrow() {
                    let _ = cfg.audio_tx.send(AudioCommand::PauseOutput).await;
                    let goodbye = json!({"type":"client/goodbye","payload":{"reason":"another_server"}});
                    let _ = send_encrypted_json(&mut ws_tx, &mut noise, &goodbye).await;
                    break Ok(());
                }
            }
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && *shutdown_rx.borrow() {
                    let _ = cfg.audio_tx.send(AudioCommand::Shutdown).await;
                    let goodbye = json!({"type":"client/goodbye","payload":{"reason":"shutdown"}});
                    let _ = send_encrypted_json(&mut ws_tx, &mut noise, &goodbye).await;
                    break Ok(());
                }
            }
            incoming = ws_rx.next() => {
                let Some(incoming) = incoming else { break Ok(()); };
                let msg = incoming?;
                match msg {
                    Message::Binary(ciphertext) => {
                        let arrival = pulse::monotonic_us();
                        let mut plain = vec![0u8; ciphertext.len() + 1024];
                        let n = noise.read_message(&ciphertext, &mut plain)?;
                        if n == 0 { continue; }
                        let (kind, payload) = reassemble(&plain[..n], &mut fragments)?;
                        let Some((kind, payload)) = kind.zip(payload) else { continue; };
                        match kind {
                            0 => {
                                let body: Value = serde_json::from_slice(&payload)?;
                                let typ = body.get("type").and_then(Value::as_str).unwrap_or("");

                                if awaiting_rehello {
                                    if typ != "server/hello" {
                                        bail!("expected server/hello after Noise re-handshake, got {typ}");
                                    }
                                    log_server_hello(&body);
                                    send_encrypted_json(&mut ws_tx, &mut noise, &client_hello(&cfg, &matched)).await?;
                                    awaiting_rehello = false;
                                    awaiting_reactivate = true;
                                    continue;
                                }
                                if awaiting_reactivate && typ != "server/activate" {
                                    bail!("expected server/activate after re-handshake hello, got {typ}");
                                }

                                match typ {
                                    "noise/handshake" => {
                                        let (new_noise, new_hash, new_matched) = handle_rehandshake(
                                            &body,
                                            &mut ws_tx,
                                            &mut noise,
                                            &handshake_hash,
                                            &remote_static,
                                            &server_id,
                                            &cfg,
                                        ).await?;
                                        noise = new_noise;
                                        handshake_hash = new_hash;
                                        matched = new_matched;
                                        cfg.state.mark_authenticated(&matched)?;
                                        active_roles.clear();
                                        controller_commands.clear();
                                        cfg.audio_tx.send(AudioCommand::PauseOutput).await.ok();
                                        cfg.mpris.update_controller(None);
                                        state_sent = false;
                                        stream_active = false;
                                        fragments = None;
                                        time_burst = TimeBurst::default();
                                        startup_bursts_remaining = 1;
                                        awaiting_rehello = true;
                                    }
                                    "server/time" => {
                                        if let Some((measurement, max_error)) = calculate_time_sample(&body, arrival) {
                                            time_burst.observe(measurement, max_error, arrival);
                                            if time_burst.remaining > 0 {
                                                send_time_request(&mut ws_tx, &mut noise).await?;
                                            } else if let Some((measurement, max_error, time_added)) = time_burst.take_best() {
                                                filter.update(measurement, max_error, time_added);
                                                debug!(max_error_us = max_error, "updated Sendspin time filter from best burst sample");
                                                if startup_bursts_remaining > 0 {
                                                    startup_bursts_remaining -= 1;
                                                    start_time_burst(&mut time_burst, &mut ws_tx, &mut noise).await?;
                                                } else if filter.synchronized() && !state_sent {
                                                    send_state(
                                                        &mut ws_tx,
                                                        &mut noise,
                                                        current_volume,
                                                        &cfg,
                                                        true,
                                                        active_roles.contains("player@v1"),
                                                    )
                                                    .await?;
                                                    state_sent = true;
                                                    debug!(player_active = active_roles.contains("player@v1"), "reported Sendspin client availability");
                                                }
                                            }
                                        }
                                    }
                                    "server/activate" => {
                                        awaiting_reactivate = false;
                                        debug!(message = %body, "activation update");
                                        let next_activities = parse_activities(&body)?;
                                        let roles_explicit = body.pointer("/payload/active_roles").is_some();
                                        let mut next_roles = if roles_explicit {
                                            parse_active_roles(&body, false)
                                        } else {
                                            active_roles.clone()
                                        };
                                        if !roles_explicit
                                            && !is_playback_capable(&next_activities, &matched, &cfg.state)
                                        {
                                            next_roles.clear();
                                        }
                                        if let Err(error) = validate_activation(&next_activities, &next_roles, &body, &matched, &cfg.state) {
                                            let reason = activation_failure_reason(&next_activities, &next_roles, &matched, &cfg.state);
                                            warn!(%error, reason, "rejecting unauthorized Sendspin activation");
                                            let goodbye = json!({"type":"client/goodbye","payload":{"reason":reason}});
                                            let _ = send_encrypted_json(&mut ws_tx, &mut noise, &goodbye).await;
                                            break Ok(());
                                        }
                                        pending_pairing = None;
                                        activities = next_activities;
                                        active_roles = next_roles;
                                        cfg.admission.update(&lease, &server_id, &activities)?;

                                        if !active_roles.contains("controller@v1") {
                                            controller_commands.clear();
                                            cfg.mpris.update_controller(None);
                                        }
                                        if !active_roles.contains("player@v1") {
                                            stream_active = false;
                                            cfg.audio_tx.send(AudioCommand::Clear).await.ok();
                                            cfg.mpris.update_group_playback("stopped");
                                        }

                                        if activities.iter().any(|a| a == "pairing") {
                                            handle_pairing_activation(
                                                &body,
                                                &server_id,
                                                &matched,
                                                &cfg,
                                                &mut ws_tx,
                                                &mut noise,
                                                &mut pending_pairing,
                                            ).await?;
                                        }

                                        if filter.synchronized() {
                                            send_state(
                                                &mut ws_tx,
                                                &mut noise,
                                                current_volume,
                                                &cfg,
                                                true,
                                                active_roles.contains("player@v1"),
                                            )
                                            .await?;
                                            state_sent = true;
                                        } else if !filter.synchronized() && !time_burst.active() {
                                            start_time_burst(&mut time_burst, &mut ws_tx, &mut noise).await?;
                                        }
                                    }
                                    "server/command" => {
                                        if let Some(player) = body.pointer("/payload/player") {
                                            match player.get("command").and_then(Value::as_str) {
                                                Some("volume") => {
                                                    if let Some(v) = player.get("volume").and_then(Value::as_u64) {
                                                        pulse::set_volume(&cfg.sink, v.min(100) as u8).await?;
                                                        current_volume = pulse::get_volume(&cfg.sink).await?;
                                                        cfg.mpris.update_volume(current_volume);
                                                        if active_roles.contains("player@v1") {
                                                            send_state(&mut ws_tx, &mut noise, current_volume, &cfg, true, true).await?;
                                                        }
                                                    }
                                                }
                                                Some("mute") => {
                                                    if let Some(m) = player.get("mute").and_then(Value::as_bool) {
                                                        pulse::set_mute(&cfg.sink, m).await?;
                                                        current_volume = pulse::get_volume(&cfg.sink).await?;
                                                        cfg.mpris.update_volume(current_volume);
                                                        if active_roles.contains("player@v1") {
                                                            send_state(&mut ws_tx, &mut noise, current_volume, &cfg, true, true).await?;
                                                        }
                                                    }
                                                }
                                                Some("set_static_delay") => {
                                                    if let Some(delay) = player.get("static_delay_ms").and_then(Value::as_u64) {
                                                        let delay = delay.min(5000) as u32;
                                                        cfg.static_delay_ms.store(delay, Ordering::Release);
                                                        cfg.state.set_static_delay_ms(&cfg.sink.pulse_name, delay)?;
                                                        info!(static_delay_ms = delay, "updated Sendspin static output delay");
                                                        if active_roles.contains("player@v1") {
                                                            send_state(&mut ws_tx, &mut noise, current_volume, &cfg, true, true).await?;
                                                        }
                                                    }
                                                },
                                                _ => {}
                                            }
                                        }
                                    }
                                    "server/state" => {
                                        if let Some(controller) = body.pointer("/payload/controller") {
                                            if controller.is_null() {
                                                controller_commands.clear();
                                                cfg.mpris.update_controller(None);
                                            } else {
                                                if let Some(commands) = controller.get("supported_commands").and_then(Value::as_array) {
                                                    controller_commands = commands
                                                        .iter()
                                                        .filter_map(Value::as_str)
                                                        .map(str::to_owned)
                                                        .collect();
                                                    debug!(supported = ?controller_commands, "updated Sendspin controller capabilities");
                                                }
                                                cfg.mpris.update_controller(Some(controller));
                                            }
                                        }
                                        if let Some(metadata) = body.pointer("/payload/metadata") {
                                            if metadata.is_null() {
                                                cfg.mpris.update_metadata(None, None);
                                            } else {
                                                let effective_local_us = if filter.has_estimate() {
                                                    metadata
                                                        .get("timestamp")
                                                        .and_then(Value::as_i64)
                                                        .map(|timestamp| filter.compute_client_time(timestamp))
                                                } else {
                                                    None
                                                };
                                                cfg.mpris.update_metadata(Some(metadata), effective_local_us);
                                                if let Some(speed) = metadata
                                                    .pointer("/progress/playback_speed")
                                                    .and_then(Value::as_i64)
                                                {
                                                    if speed == 0 {
                                                        output_paused = true;
                                                        cfg.audio_tx.send(AudioCommand::PauseOutput).await.ok();
                                                    } else if output_paused {
                                                        output_paused = false;
                                                        if stream_active {
                                                            cfg.audio_tx.send(AudioCommand::Start).await.ok();
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    "group/update" => {
                                        let payload = body.get("payload").context("group/update missing payload")?;
                                        group_state.merge(payload);
                                        if let Some(playback) = payload.get("playback_state").and_then(Value::as_str) {
                                            cfg.mpris.update_group_playback(playback);
                                            match playback {
                                                "stopped" => {
                                                    output_paused = true;
                                                    cfg.audio_tx.send(AudioCommand::PauseOutput).await.ok();
                                                }
                                                "playing" if output_paused => {
                                                    output_paused = false;
                                                    if stream_active {
                                                        cfg.audio_tx.send(AudioCommand::Start).await.ok();
                                                    }
                                                }
                                                _ => {}
                                            }
                                        }
                                        debug!(group = ?group_state, "merged Sendspin group state");
                                    }
                                    "stream/start" => {
                                        let p = body.pointer("/payload/player").context("stream/start missing player")?;
                                        let ok = p.get("codec").and_then(Value::as_str) == Some("pcm")
                                            && p.get("sample_rate").and_then(Value::as_u64) == Some(48000)
                                            && p.get("channels").and_then(Value::as_u64) == Some(2)
                                            && p.get("bit_depth").and_then(Value::as_u64) == Some(16);
                                        if !ok { bail!("server selected unsupported player format: {p}"); }
                                        stream_active = true;
                                        if !output_paused {
                                            cfg.audio_tx.send(AudioCommand::Start).await.ok();
                                        }
                                    }
                                    "stream/clear" => {
                                        if role_applies(&body, "player") {
                                            debug!("clearing player stream and re-anchoring playback timeline");
                                            cfg.audio_tx.send(AudioCommand::Clear).await.ok();
                                            if stream_active && !output_paused {
                                                cfg.audio_tx.send(AudioCommand::Start).await.ok();
                                            }
                                        }
                                    }
                                    "stream/end" => {
                                        if role_applies(&body, "player") {
                                            stream_active = false;
                                            cfg.audio_tx.send(AudioCommand::End).await.ok();
                                            cfg.mpris.update_group_playback("stopped");
                                        }
                                    }
                                    "server/pair-finalize" => {
                                        if let Some(pending) = pending_pairing.take() {
                                            cfg.state.persist_pairing_record(&server_id, pending.key)?;
                                            info!(%server_id, "persisted Sendspin pairing record; awaiting re-handshake");
                                        }
                                    }
                                    "pair/abort" => {
                                        pending_pairing = None;
                                        debug!(message = %body, "Sendspin pairing aborted");
                                    }
                                    "server/unpair" => {
                                        if matched.trust_level() == "user" {
                                            cfg.state.remove_matched_record(&matched)?;
                                            let goodbye = json!({"type":"client/goodbye","payload":{"reason":"unpaired"}});
                                            let _ = send_encrypted_json(&mut ws_tx, &mut noise, &goodbye).await;
                                            break Ok(());
                                        }
                                    }
                                    typ if typ.starts_with("management/") => {
                                        let allowed = activities.iter().any(|a| a == "management") && matched.kind == PskKind::LongTerm;
                                        let own_record = body.pointer("/payload/psk_id").and_then(Value::as_str) == Some(matched.psk_id.as_str());
                                        let result = if allowed {
                                            handle_management(typ, body.get("payload").unwrap_or(&Value::Null), &cfg.state)?
                                        } else {
                                            ManagementResult::error("permission_denied")
                                        };
                                        let removed_own = allowed
                                            && typ == "management/remove-record"
                                            && own_record
                                            && result.result == "ok";
                                        send_management_result(&mut ws_tx, &mut noise, result).await?;
                                        if removed_own {
                                            let goodbye = json!({"type":"client/goodbye","payload":{"reason":"unauthorized"}});
                                            let _ = send_encrypted_json(&mut ws_tx, &mut noise, &goodbye).await;
                                            break Ok(());
                                        }
                                    }
                                    _ => debug!(typ, "ignoring Sendspin JSON message"),
                                }
                            }
                            4 => {
                                if !stream_active || !state_sent || payload.len() < 8 { continue; }
                                let timestamp = i64::from_be_bytes(payload[0..8].try_into().unwrap());
                                let pcm = payload[8..].to_vec();
                                let static_delay_ms = cfg.static_delay_ms.load(Ordering::Acquire);
                                let server_output_time = timestamp - static_delay_ms as i64 * 1000;
                                let target_local_us = filter.compute_client_time(server_output_time);
                                cfg.audio_tx.send(AudioCommand::Chunk { target_local_us, pcm }).await.ok();
                            }
                            _ => debug!(kind, "ignoring binary role message"),
                        }
                    }
                    Message::Ping(v) => ws_tx.send(Message::Pong(v)).await?,
                    Message::Close(_) => break Ok(()),
                    _ => {}
                }
            }
        }
    }
    }
    .await;

    cfg.admission.release(&lease);
    cfg.audio_tx.send(AudioCommand::End).await.ok();
    result
}

async fn initial_handshake(
    ws: &mut WebSocketStream<TcpStream>,
    cfg: &SessionConfig,
) -> Result<HandshakeResult> {
    let client_init = json!({
        "type": "client/init",
        "payload": {
            "client_id": cfg.identity.client_id(),
            "version": 1,
            "suite": "25519_ChaChaPoly_SHA256"
        }
    })
    .to_string();
    ws.send(Message::text(client_init.clone())).await?;

    let server_init_raw = handshake_timeout(recv_text(ws)).await?;
    let server_init: Value = serde_json::from_str(&server_init_raw)?;
    ensure_type(&server_init, "server/init")?;
    if server_init
        .pointer("/payload/version")
        .and_then(Value::as_u64)
        != Some(1)
    {
        bail!("server/init has unsupported core version");
    }
    let server_id = server_init
        .pointer("/payload/server_id")
        .and_then(Value::as_str)
        .context("server/init missing server_id")?
        .to_owned();
    let remote_static_vec = URL_SAFE_NO_PAD.decode(&server_id)?;
    let remote_static: [u8; 32] = remote_static_vec
        .try_into()
        .map_err(|v: Vec<u8>| anyhow::anyhow!("server_id is {} bytes, expected 32", v.len()))?;

    let noise1_raw = handshake_timeout(recv_text(ws)).await?;
    let noise1_json: Value = serde_json::from_str(&noise1_raw)?;
    ensure_type(&noise1_json, "noise/handshake")?;
    let noise1 = decode_noise_data(&noise1_json)?;

    let mut prologue = client_init.into_bytes();
    prologue.extend_from_slice(server_init_raw.as_bytes());
    let mut hs = build_responder(&cfg.identity, &remote_static, &prologue)?;
    let matched = read_noise_message_1(&mut hs, &noise1, &cfg.state, &server_id)?;

    let mut noise2 = vec![0u8; 1024];
    let n = hs.write_message(b"{}", &mut noise2)?;
    let response =
        json!({"type":"noise/handshake","payload":{"data":URL_SAFE_NO_PAD.encode(&noise2[..n])}})
            .to_string();
    ws.send(Message::text(response)).await?;
    let handshake_hash = hs.get_handshake_hash().to_vec();
    let noise = hs.into_transport_mode()?;

    Ok(HandshakeResult {
        noise,
        handshake_hash,
        matched,
        server_id,
        remote_static,
    })
}

fn build_responder(
    identity: &Identity,
    remote_static: &[u8; 32],
    prologue: &[u8],
) -> Result<HandshakeState> {
    let params: NoiseParams = "Noise_KKpsk2_25519_ChaChaPoly_SHA256".parse()?;
    Ok(Builder::new(params)
        .local_private_key(&identity.private)?
        .remote_public_key(remote_static)?
        .prologue(prologue)?
        .build_responder()?)
}

fn read_noise_message_1(
    hs: &mut HandshakeState,
    message: &[u8],
    state: &StateStore,
    server_id: &str,
) -> Result<MatchedPsk> {
    let mut payload = vec![0u8; 1024];
    let n = hs.read_message(message, &mut payload)?;
    let value: Value = serde_json::from_slice(&payload[..n])?;
    let requested = value
        .get("psk_id")
        .and_then(Value::as_str)
        .context("Noise message 1 missing psk_id")?;
    let matched = state
        .select_psk(requested, server_id)?
        .with_context(|| format!("unknown or unauthorized Sendspin psk_id {requested}"))?;
    hs.set_psk(2, &matched.key)?;
    Ok(matched)
}

async fn handle_rehandshake<S>(
    body: &Value,
    tx: &mut S,
    old_noise: &mut TransportState,
    old_handshake_hash: &[u8],
    remote_static: &[u8; 32],
    server_id: &str,
    cfg: &SessionConfig,
) -> Result<(TransportState, Vec<u8>, MatchedPsk)>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let noise1 = decode_noise_data(body)?;
    let mut hs = build_responder(&cfg.identity, remote_static, old_handshake_hash)?;
    let matched = read_noise_message_1(&mut hs, &noise1, &cfg.state, server_id)?;
    let mut noise2 = vec![0u8; 1024];
    let n = hs.write_message(b"{}", &mut noise2)?;
    let response =
        json!({"type":"noise/handshake","payload":{"data":URL_SAFE_NO_PAD.encode(&noise2[..n])}});
    send_encrypted_json(tx, old_noise, &response).await?;
    let hash = hs.get_handshake_hash().to_vec();
    let noise = hs.into_transport_mode()?;
    info!(trust = matched.trust_level(), psk = ?matched.kind, "completed Sendspin in-band Noise re-handshake");
    Ok((noise, hash, matched))
}

fn decode_noise_data(body: &Value) -> Result<Vec<u8>> {
    Ok(URL_SAFE_NO_PAD.decode(
        body.pointer("/payload/data")
            .and_then(Value::as_str)
            .context("missing noise data")?,
    )?)
}

fn client_hello(cfg: &SessionConfig, matched: &MatchedPsk) -> Value {
    let supported_pair_methods = if cfg.state.pairing_psk_enabled() {
        json!([{"method":"pairing_psk"}])
    } else {
        json!([])
    };
    json!({
        "type": "client/hello",
        "payload": {
            "name": cfg.name.clone(),
            "device_info": {
                "product_name": "sendspind",
                "manufacturer": "local",
                "software_version": env!("CARGO_PKG_VERSION")
            },
            "trust_level": matched.trust_level(),
            "supported_roles": ["player@v1", "controller@v1", "metadata@v1"],
            "player@v1_support": {
                "supported_formats": [
                    {"codec":"pcm","channels":2,"sample_rate":48000,"bit_depth":16}
                ],
                "buffer_capacity": 2097152,
                "supported_commands": ["volume", "mute"]
            },
            "supported_pair_methods": supported_pair_methods,
            "unpaired_access": {"enabled": cfg.state.unpaired_access()}
        }
    })
}

fn parse_activities(body: &Value) -> Result<Vec<String>> {
    let array = body
        .pointer("/payload/activities")
        .and_then(Value::as_array)
        .context("server/activate missing activities")?;
    let mut out = Vec::with_capacity(array.len());
    for value in array {
        let activity = value
            .as_str()
            .context("server/activate activity is not a string")?;
        if !matches!(activity, "playback" | "pairing" | "management")
            || out.iter().any(|v| v == activity)
        {
            bail!("invalid server/activate activity {activity}");
        }
        out.push(activity.to_owned());
    }
    Ok(out)
}

fn parse_active_roles(body: &Value, first: bool) -> HashSet<String> {
    match body
        .pointer("/payload/active_roles")
        .and_then(Value::as_array)
    {
        Some(roles) => roles
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        None if first => HashSet::new(),
        None => HashSet::new(),
    }
}

fn activation_failure_reason(
    activities: &[String],
    active_roles: &HashSet<String>,
    matched: &MatchedPsk,
    state: &StateStore,
) -> &'static str {
    if matched.kind == PskKind::Sentinel && !state.unpaired_access() {
        let roles_supported = active_roles
            .iter()
            .all(|role| matches!(role.as_str(), "player@v1" | "controller@v1" | "metadata@v1"));
        if roles_supported
            && (activities == ["playback".to_owned()]
                || (activities.is_empty() && !active_roles.is_empty()))
        {
            return "pairing_required";
        }
    }
    "unauthorized"
}

fn is_playback_capable(activities: &[String], matched: &MatchedPsk, state: &StateStore) -> bool {
    let has_playback = activities.iter().any(|a| a == "playback");
    match matched.kind {
        PskKind::LongTerm => {
            !activities.iter().any(|a| a == "pairing")
                && activities
                    .iter()
                    .all(|a| matches!(a.as_str(), "playback" | "management"))
        }
        PskKind::Pairing => false,
        PskKind::Sentinel => {
            state.unpaired_access()
                && !activities
                    .iter()
                    .any(|a| matches!(a.as_str(), "pairing" | "management"))
                && (has_playback || activities.is_empty())
        }
    }
}

fn validate_activation(
    activities: &[String],
    active_roles: &HashSet<String>,
    body: &Value,
    matched: &MatchedPsk,
    state: &StateStore,
) -> Result<()> {
    let playback = activities.iter().any(|a| a == "playback");
    let pairing = activities.iter().any(|a| a == "pairing");
    let management = activities.iter().any(|a| a == "management");

    if !active_roles.is_empty() && !is_playback_capable(activities, matched, state) {
        bail!("server activated roles on a connection that is not playback-capable");
    }
    if active_roles
        .iter()
        .any(|role| !matches!(role.as_str(), "player@v1" | "controller@v1" | "metadata@v1"))
    {
        bail!("server activated an unsupported role");
    }

    match matched.kind {
        PskKind::LongTerm => {
            if pairing && (playback || management) {
                bail!("pairing cannot be combined with playback/management on a paired PSK");
            }
        }
        PskKind::Pairing => {
            if activities != ["pairing".to_owned()] {
                bail!("Pairing PSK only permits pairing activity");
            }
        }
        PskKind::Sentinel => {
            let allowed = activities.is_empty()
                || activities == ["pairing".to_owned()]
                || (activities == ["playback".to_owned()] && state.unpaired_access());
            if !allowed {
                bail!("Sentinel PSK does not authorize requested activities");
            }
        }
    }

    if pairing
        && body
            .pointer("/payload/pairing/method")
            .and_then(Value::as_str)
            .is_none()
    {
        bail!("pairing activity missing pairing parameters");
    }
    Ok(())
}

async fn handle_pairing_activation<S>(
    body: &Value,
    server_id: &str,
    matched: &MatchedPsk,
    cfg: &SessionConfig,
    tx: &mut S,
    noise: &mut TransportState,
    pending: &mut Option<PendingPairing>,
) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let method = body
        .pointer("/payload/pairing/method")
        .and_then(Value::as_str)
        .unwrap_or("");
    if method != "pairing_psk"
        || matched.kind != PskKind::Pairing
        || !cfg.state.pairing_psk_enabled()
    {
        let abort = json!({"type":"pair/abort","payload":{"reason":"method_not_supported"}});
        send_encrypted_json(tx, noise, &abort).await?;
        return Ok(());
    }
    if pending.is_some() {
        let abort = json!({"type":"pair/abort","payload":{"reason":"concurrent_attempt"}});
        send_encrypted_json(tx, noise, &abort).await?;
        return Ok(());
    }

    let key = cfg.state.create_long_term_psk()?;
    let finalize = json!({
        "type":"client/pair-finalize",
        "payload":{"long_term_psk": URL_SAFE_NO_PAD.encode(key)}
    });
    send_encrypted_json(tx, noise, &finalize).await?;
    *pending = Some(PendingPairing {
        key,
        started: tokio::time::Instant::now(),
    });
    info!(%server_id, "started Sendspin Pairing PSK finalize");
    Ok(())
}

fn handle_management(typ: &str, payload: &Value, state: &StateStore) -> Result<ManagementResult> {
    match typ {
        "management/list-records" => state.management_list_records(),
        "management/add-record" => state.management_add_record(payload),
        "management/remove-record" => state.management_remove_record(payload),
        "management/get-pairing-config" => state.management_get_pairing_config(),
        "management/set-pairing-config" => state.management_set_pairing_config(payload),
        "management/open-pairing-window" => Ok(ManagementResult::error("invalid")),
        _ => Ok(ManagementResult::error("invalid")),
    }
}

async fn send_management_result<S>(
    tx: &mut S,
    noise: &mut TransportState,
    result: ManagementResult,
) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let mut payload = json!({"result": result.result});
    if let Some(data) = result.data {
        payload["data"] = data;
    }
    let body = json!({"type":"management/result","payload":payload});
    send_encrypted_json(tx, noise, &body).await
}

fn controller_command_payload(command: &ControllerCommand) -> (&'static str, Value) {
    match command {
        ControllerCommand::Simple(command) => (*command, json!({"command":*command})),
        ControllerCommand::SeekRelative(offset_ms) => (
            "seek_relative",
            json!({"command":"seek_relative","offset_ms":offset_ms}),
        ),
        ControllerCommand::SeekAbsolute(position_ms) => {
            ("seek", json!({"command":"seek","position_ms":position_ms}))
        }
        ControllerCommand::Repeat(command) => (*command, json!({"command":*command})),
        ControllerCommand::Shuffle(shuffle) => {
            let command = if *shuffle { "shuffle" } else { "unshuffle" };
            (command, json!({"command":command}))
        }
    }
}

fn log_server_hello(body: &Value) {
    let server_name = body
        .pointer("/payload/name")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    info!(server = %server_name, "Sendspin server connected");
}

fn calculate_time_sample(body: &Value, t4: i64) -> Option<(i64, i64)> {
    let p = body.get("payload")?;
    let t1 = p.get("client_transmitted")?.as_i64()?;
    let t2 = p.get("server_received")?.as_i64()?;
    let t3 = p.get("server_transmitted")?.as_i64()?;
    let measurement = ((t2 - t1) + (t3 - t4)) / 2;
    let max_error = (((t4 - t1) - (t3 - t2)) / 2).max(1);
    Some((measurement, max_error))
}

#[derive(Debug, Default)]
struct TimeBurst {
    remaining: u8,
    best: Option<(i64, i64, i64)>,
}

impl TimeBurst {
    fn active(&self) -> bool {
        self.remaining > 0
    }

    fn observe(&mut self, measurement: i64, max_error: i64, time_added: i64) {
        if self.remaining == 0 {
            return;
        }
        self.remaining -= 1;
        if self
            .best
            .is_none_or(|(_, best_error, _)| max_error < best_error)
        {
            self.best = Some((measurement, max_error, time_added));
        }
    }

    fn take_best(&mut self) -> Option<(i64, i64, i64)> {
        self.best.take()
    }
}

async fn start_time_burst<S>(
    burst: &mut TimeBurst,
    tx: &mut S,
    noise: &mut TransportState,
) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    burst.remaining = 8;
    burst.best = None;
    send_time_request(tx, noise).await
}

async fn send_time_request<S>(tx: &mut S, noise: &mut TransportState) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let t1 = pulse::monotonic_us();
    let msg = json!({"type":"client/time","payload":{"client_transmitted":t1}});
    send_encrypted_json(tx, noise, &msg).await
}

async fn send_state<S>(
    tx: &mut S,
    noise: &mut TransportState,
    volume: VolumeState,
    cfg: &SessionConfig,
    available: bool,
    include_player: bool,
) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let mut payload = json!({"available": available});
    if include_player {
        payload["player"] = json!({
            "volume": volume.volume,
            "muted": volume.muted,
            "static_delay_ms": cfg.static_delay_ms.load(Ordering::Acquire),
            "required_lead_time_ms": cfg.required_lead_time_ms,
            "min_buffer_ms": cfg.min_buffer_ms,
            "supported_commands": ["set_static_delay"]
        });
    }
    let msg = json!({"type":"client/state","payload":payload});
    send_encrypted_json(tx, noise, &msg).await
}

fn role_applies(body: &Value, role: &str) -> bool {
    match body.pointer("/payload/roles").and_then(Value::as_array) {
        None => true,
        Some(roles) => roles.iter().any(|v| v.as_str() == Some(role)),
    }
}

fn reassemble(
    frame: &[u8],
    fragments: &mut Option<(u8, Vec<u8>)>,
) -> Result<(Option<u8>, Option<Vec<u8>>)> {
    if frame.is_empty() {
        bail!("empty encrypted Sendspin frame");
    }
    match frame[0] {
        2 => {
            if let Some((_, data)) = fragments.as_mut() {
                data.extend_from_slice(&frame[1..]);
            } else {
                if frame.len() < 2 || matches!(frame[1], 2 | 3) {
                    bail!("invalid opening fragment");
                }
                *fragments = Some((frame[1], frame[2..].to_vec()));
            }
            Ok((None, None))
        }
        3 => {
            let (kind, mut data) = fragments
                .take()
                .context("fragment-end with no message in flight")?;
            data.extend_from_slice(&frame[1..]);
            Ok((Some(kind), Some(data)))
        }
        kind => {
            if fragments.is_some() {
                bail!("non-fragment frame while fragment is in flight");
            }
            Ok((Some(kind), Some(frame[1..].to_vec())))
        }
    }
}

async fn send_encrypted_json<S>(tx: &mut S, noise: &mut TransportState, body: &Value) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let data = serde_json::to_vec(body)?;
    send_encrypted_payload(tx, noise, 0, &data).await
}

async fn send_encrypted_payload<S>(
    tx: &mut S,
    noise: &mut TransportState,
    kind: u8,
    data: &[u8],
) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    if data.len() <= MAX_FRAME_PAYLOAD {
        let mut plain = Vec::with_capacity(data.len() + 1);
        plain.push(kind);
        plain.extend_from_slice(data);
        return send_noise_plain(tx, noise, &plain).await;
    }
    if matches!(kind, 2 | 3) {
        bail!("fragment message types cannot themselves be fragmented");
    }

    let first_len = data.len().min(MAX_FRAME_PAYLOAD - 1);
    let mut first = Vec::with_capacity(first_len + 2);
    first.push(2);
    first.push(kind);
    first.extend_from_slice(&data[..first_len]);
    send_noise_plain(tx, noise, &first).await?;

    let mut offset = first_len;
    while data.len() - offset > MAX_FRAME_PAYLOAD {
        let end = offset + MAX_FRAME_PAYLOAD;
        let mut part = Vec::with_capacity(MAX_FRAME_PAYLOAD + 1);
        part.push(2);
        part.extend_from_slice(&data[offset..end]);
        send_noise_plain(tx, noise, &part).await?;
        offset = end;
    }

    let mut last = Vec::with_capacity(data.len() - offset + 1);
    last.push(3);
    last.extend_from_slice(&data[offset..]);
    send_noise_plain(tx, noise, &last).await
}

async fn send_noise_plain<S>(tx: &mut S, noise: &mut TransportState, plain: &[u8]) -> Result<()>
where
    S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let mut cipher = vec![0u8; plain.len() + 32];
    let n = noise.write_message(plain, &mut cipher)?;
    tx.send(Message::binary(cipher[..n].to_vec())).await?;
    Ok(())
}

async fn recv_encrypted_json_ws(
    ws: &mut WebSocketStream<TcpStream>,
    noise: &mut TransportState,
) -> Result<Value> {
    let mut fragments = None;
    loop {
        let msg = ws.next().await.context("websocket closed")??;
        match msg {
            Message::Binary(cipher) => {
                let mut plain = vec![0u8; cipher.len() + 1024];
                let n = noise.read_message(&cipher, &mut plain)?;
                let (kind, payload) = reassemble(&plain[..n], &mut fragments)?;
                let Some((kind, payload)) = kind.zip(payload) else {
                    continue;
                };
                if kind != 0 {
                    bail!("expected encrypted JSON message, got type {kind}");
                }
                return Ok(serde_json::from_slice(&payload)?);
            }
            Message::Ping(v) => ws.send(Message::Pong(v)).await?,
            Message::Close(_) => bail!("websocket closed"),
            _ => {}
        }
    }
}

async fn recv_text(ws: &mut WebSocketStream<TcpStream>) -> Result<String> {
    loop {
        let msg = ws
            .next()
            .await
            .context("websocket closed during handshake")??;
        match msg {
            Message::Text(text) => return Ok(text.to_string()),
            Message::Ping(v) => ws.send(Message::Pong(v)).await?,
            Message::Close(_) => bail!("websocket closed during handshake"),
            _ => {}
        }
    }
}

async fn handshake_timeout<F, T>(future: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    tokio::time::timeout(HANDSHAKE_TIMEOUT, future)
        .await
        .context("Sendspin handshake timed out")?
}

fn merge_string(payload: &Value, key: &str, target: &mut Option<String>) {
    let Some(value) = payload.get(key) else {
        return;
    };
    *target = if value.is_null() {
        None
    } else {
        value.as_str().map(str::to_owned)
    };
}

fn ensure_type(value: &Value, expected: &str) -> Result<()> {
    let actual = value.get("type").and_then(Value::as_str).unwrap_or("");
    if actual != expected {
        bail!("expected {expected}, got {actual}");
    }
    Ok(())
}
