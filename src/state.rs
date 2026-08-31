use std::{
    collections::HashMap,
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, bail};
use atomic_write_file::AtomicWriteFile;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use data_encoding::BASE32_NOPAD;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::identity::Identity;

pub const SENTINEL_PSK: [u8; 32] = [
    0x1b, 0x5e, 0x24, 0xdb, 0xc1, 0xae, 0xd9, 0x5f, 0xc2, 0xa5, 0xa3, 0x38, 0xa9, 0x0c, 0x05, 0xdf,
    0x44, 0xbd, 0x10, 0xf5, 0xec, 0x1f, 0x4c, 0xd6, 0x6c, 0xbf, 0x86, 0x27, 0x27, 0x67, 0xb9, 0xd3,
];
pub const SENTINEL_PSK_ID: &str = "GFsV9tLaSQm9HcFWpKsgYQOr7wFTvNUtkmFwuVz3zoo";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PskKind {
    Sentinel,
    Pairing,
    LongTerm,
}

#[derive(Debug, Clone)]
pub struct MatchedPsk {
    pub key: [u8; 32],
    pub psk_id: String,
    pub kind: PskKind,
    pub bound_server_id: Option<String>,
}

impl MatchedPsk {
    pub fn trust_level(&self) -> &'static str {
        if self.kind == PskKind::LongTerm {
            "user"
        } else {
            "none"
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PairingRecord {
    psk: String,
    #[serde(default)]
    server_id: Option<String>,
    #[serde(default)]
    used: bool,
}

impl PairingRecord {
    fn key(&self) -> Result<[u8; 32]> {
        decode_32(&self.psk)
    }

    fn psk_id(&self) -> Result<String> {
        Ok(psk_id(&self.key()?))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredState {
    pairing_psk: String,
    #[serde(default = "default_true")]
    pairing_psk_enabled: bool,
    #[serde(default = "default_true")]
    unpaired_access: bool,
    #[serde(default)]
    records: Vec<PairingRecord>,
    record_mode_psk_id: String,
    #[serde(default)]
    last_playback_server: Option<String>,
    #[serde(default)]
    static_delays_ms: HashMap<String, u32>,
}

fn default_true() -> bool {
    true
}

#[derive(Clone)]
pub struct StateStore {
    path: Arc<PathBuf>,
    inner: Arc<Mutex<StoredState>>,
}

#[derive(Debug)]
pub struct ManagementResult {
    pub result: &'static str,
    pub data: Option<Value>,
}

impl ManagementResult {
    pub fn ok() -> Self {
        Self {
            result: "ok",
            data: None,
        }
    }

    pub fn with_data(data: Value) -> Self {
        Self {
            result: "ok",
            data: Some(data),
        }
    }

    pub fn error(result: &'static str) -> Self {
        Self { result, data: None }
    }
}

impl StateStore {
    pub fn load_or_create(path: &Path) -> Result<Self> {
        if path.exists() {
            let raw =
                fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
            let state: StoredState = serde_json::from_str(&raw)
                .with_context(|| format!("parsing {}", path.display()))?;
            let store = Self {
                path: Arc::new(path.to_path_buf()),
                inner: Arc::new(Mutex::new(state)),
            };
            store.validate()?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))
                .with_context(|| format!("securing {}", path.display()))?;
            return Ok(store);
        }

        let pairing_psk = random_32()?;
        let shared_psk = random_32()?;
        let shared_psk_id = psk_id(&shared_psk);
        let state = StoredState {
            pairing_psk: URL_SAFE_NO_PAD.encode(pairing_psk),
            pairing_psk_enabled: true,
            unpaired_access: true,
            records: vec![PairingRecord {
                psk: URL_SAFE_NO_PAD.encode(shared_psk),
                server_id: None,
                used: false,
            }],
            record_mode_psk_id: shared_psk_id,
            last_playback_server: None,
            static_delays_ms: HashMap::new(),
        };
        let store = Self {
            path: Arc::new(path.to_path_buf()),
            inner: Arc::new(Mutex::new(state)),
        };
        store.persist()?;
        Ok(store)
    }

    fn validate(&self) -> Result<()> {
        let state = self.inner.lock().unwrap();
        let pairing = decode_32(&state.pairing_psk)?;
        let pairing_id = psk_id(&pairing);
        if pairing_id == SENTINEL_PSK_ID {
            bail!("pairing PSK collides with Sentinel PSK");
        }
        let mut ids = std::collections::HashSet::new();
        ids.insert(SENTINEL_PSK_ID.to_owned());
        ids.insert(pairing_id);
        let mut fallback_valid = false;
        for record in &state.records {
            if let Some(server_id) = record.server_id.as_deref() {
                validate_server_id(server_id)?;
            }
            let id = record.psk_id()?;
            if !ids.insert(id.clone()) {
                bail!("duplicate PSK id in state: {id}");
            }
            if record.server_id.is_none() && id == state.record_mode_psk_id {
                fallback_valid = true;
            }
        }
        if !fallback_valid {
            bail!("record_mode_psk_id does not reference a shared record");
        }
        Ok(())
    }

    fn persist_locked(&self, state: &StoredState) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let data = serde_json::to_vec_pretty(state)?;
        let mut file = AtomicWriteFile::open(self.path.as_ref())
            .with_context(|| format!("opening {} for atomic write", self.path.display()))?;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("securing temporary state for {}", self.path.display()))?;
        file.write_all(&data)
            .with_context(|| format!("writing {}", self.path.display()))?;
        file.commit()
            .with_context(|| format!("committing {}", self.path.display()))?;
        Ok(())
    }

    fn persist(&self) -> Result<()> {
        let state = self.inner.lock().unwrap();
        self.persist_locked(&state)
    }

    pub fn pairing_token(&self, identity: &Identity) -> Result<String> {
        let state = self.inner.lock().unwrap();
        let pairing_psk = decode_32(&state.pairing_psk)?;
        let mut payload = [0u8; 64];
        payload[..32].copy_from_slice(&identity.public);
        payload[32..].copy_from_slice(&pairing_psk);
        let body = BASE32_NOPAD.encode(&payload).replace('2', "9");
        Ok(format!("SP:0{body}"))
    }

    pub fn unpaired_access(&self) -> bool {
        self.inner.lock().unwrap().unpaired_access
    }

    pub fn pairing_psk_enabled(&self) -> bool {
        self.inner.lock().unwrap().pairing_psk_enabled
    }

    pub fn select_psk(
        &self,
        requested_psk_id: &str,
        server_id: &str,
    ) -> Result<Option<MatchedPsk>> {
        if requested_psk_id == SENTINEL_PSK_ID {
            return Ok(Some(MatchedPsk {
                key: SENTINEL_PSK,
                psk_id: SENTINEL_PSK_ID.to_owned(),
                kind: PskKind::Sentinel,
                bound_server_id: None,
            }));
        }

        let state = self.inner.lock().unwrap();
        let pairing = decode_32(&state.pairing_psk)?;
        let pairing_id = psk_id(&pairing);
        if state.pairing_psk_enabled && requested_psk_id == pairing_id {
            return Ok(Some(MatchedPsk {
                key: pairing,
                psk_id: pairing_id,
                kind: PskKind::Pairing,
                bound_server_id: None,
            }));
        }

        for record in &state.records {
            let id = record.psk_id()?;
            if id != requested_psk_id {
                continue;
            }
            if let Some(bound) = record.server_id.as_deref() {
                if bound != server_id {
                    return Ok(None);
                }
            }
            return Ok(Some(MatchedPsk {
                key: record.key()?,
                psk_id: id,
                kind: PskKind::LongTerm,
                bound_server_id: record.server_id.clone(),
            }));
        }
        Ok(None)
    }

    pub fn mark_authenticated(&self, matched: &MatchedPsk) -> Result<()> {
        if matched.kind != PskKind::LongTerm {
            return Ok(());
        }
        let mut state = self.inner.lock().unwrap();
        let mut changed = false;
        for record in &mut state.records {
            if record.psk_id()? == matched.psk_id && !record.used {
                record.used = true;
                changed = true;
            }
        }
        if changed {
            self.persist_locked(&state)?;
        }
        Ok(())
    }

    pub fn create_long_term_psk(&self) -> Result<[u8; 32]> {
        loop {
            let key = random_32()?;
            let id = psk_id(&key);
            if !self.psk_id_exists(&id)? {
                return Ok(key);
            }
        }
    }

    pub fn persist_pairing_record(&self, server_id: &str, key: [u8; 32]) -> Result<()> {
        validate_server_id(server_id)?;
        let id = psk_id(&key);
        if id == SENTINEL_PSK_ID {
            bail!("generated long-term PSK collides with Sentinel");
        }
        let mut state = self.inner.lock().unwrap();
        let pairing_id = psk_id(&decode_32(&state.pairing_psk)?);
        if id == pairing_id {
            bail!("generated long-term PSK collides with Pairing PSK");
        }
        state
            .records
            .retain(|record| record.server_id.as_deref() != Some(server_id));
        if state
            .records
            .iter()
            .any(|record| record.psk_id().ok().as_deref() == Some(id.as_str()))
        {
            bail!("generated long-term PSK id already exists");
        }
        state.records.push(PairingRecord {
            psk: URL_SAFE_NO_PAD.encode(key),
            server_id: Some(server_id.to_owned()),
            used: false,
        });
        self.persist_locked(&state)
    }

    pub fn remove_matched_record(&self, matched: &MatchedPsk) -> Result<()> {
        if matched.kind != PskKind::LongTerm || matched.bound_server_id.is_none() {
            return Ok(());
        }
        let mut state = self.inner.lock().unwrap();
        state
            .records
            .retain(|record| record.psk_id().ok().as_deref() != Some(matched.psk_id.as_str()));
        self.persist_locked(&state)
    }

    pub fn static_delay_ms(&self, sink_name: &str) -> u32 {
        self.inner
            .lock()
            .unwrap()
            .static_delays_ms
            .get(sink_name)
            .copied()
            .unwrap_or(0)
            .min(5000)
    }

    pub fn set_static_delay_ms(&self, sink_name: &str, delay_ms: u32) -> Result<()> {
        let mut state = self.inner.lock().unwrap();
        state
            .static_delays_ms
            .insert(sink_name.to_owned(), delay_ms.min(5000));
        self.persist_locked(&state)
    }

    pub fn set_last_playback_server(&self, server_id: &str) -> Result<()> {
        let mut state = self.inner.lock().unwrap();
        if state.last_playback_server.as_deref() != Some(server_id) {
            state.last_playback_server = Some(server_id.to_owned());
            self.persist_locked(&state)?;
        }
        Ok(())
    }

    pub fn last_playback_server(&self) -> Option<String> {
        self.inner.lock().unwrap().last_playback_server.clone()
    }

    pub fn management_list_records(&self) -> Result<ManagementResult> {
        let state = self.inner.lock().unwrap();
        let mut records = Vec::with_capacity(state.records.len());
        for record in &state.records {
            let mut value = json!({
                "psk_id": record.psk_id()?,
                "used": record.used,
            });
            if let Some(server_id) = &record.server_id {
                value["server_id"] = Value::String(server_id.clone());
            }
            records.push(value);
        }
        Ok(ManagementResult::with_data(json!({"records": records})))
    }

    pub fn management_get_pairing_config(&self) -> Result<ManagementResult> {
        let state = self.inner.lock().unwrap();
        Ok(ManagementResult::with_data(json!({
            "pairing_psk": {"enabled": state.pairing_psk_enabled},
            "record_mode": {"psk_id": state.record_mode_psk_id},
            "unpaired_access": {"enabled": state.unpaired_access}
        })))
    }

    pub fn management_add_record(&self, payload: &Value) -> Result<ManagementResult> {
        let Some(psk_text) = payload.get("psk").and_then(Value::as_str) else {
            return Ok(ManagementResult::error("invalid"));
        };
        let key = match decode_32(psk_text) {
            Ok(key) => key,
            Err(_) => return Ok(ManagementResult::error("invalid")),
        };
        let server_id = match payload.get("server_id") {
            None => None,
            Some(Value::String(id)) if validate_server_id(id).is_ok() => Some(id.clone()),
            _ => return Ok(ManagementResult::error("invalid")),
        };
        let id = psk_id(&key);
        if self.psk_id_exists(&id)? {
            return Ok(ManagementResult::error("already_exists"));
        }
        let mut state = self.inner.lock().unwrap();
        state.records.push(PairingRecord {
            psk: URL_SAFE_NO_PAD.encode(key),
            server_id,
            used: false,
        });
        self.persist_locked(&state)?;
        Ok(ManagementResult::ok())
    }

    pub fn management_remove_record(&self, payload: &Value) -> Result<ManagementResult> {
        let Some(id) = payload.get("psk_id").and_then(Value::as_str) else {
            return Ok(ManagementResult::error("invalid"));
        };
        let mut state = self.inner.lock().unwrap();
        if state.record_mode_psk_id == id {
            return Ok(ManagementResult::error("invalid"));
        }
        let before = state.records.len();
        state
            .records
            .retain(|record| record.psk_id().ok().as_deref() != Some(id));
        if state.records.len() == before {
            return Ok(ManagementResult::error("not_found"));
        }
        self.persist_locked(&state)?;
        Ok(ManagementResult::ok())
    }

    pub fn management_set_pairing_config(&self, payload: &Value) -> Result<ManagementResult> {
        if payload.get("static_pin").is_some() || payload.get("dynamic_pin").is_some() {
            return Ok(ManagementResult::error("invalid"));
        }

        let mut state = self.inner.lock().unwrap();
        let mut next = state.clone();

        if let Some(pairing) = payload.get("pairing_psk") {
            let Some(pairing) = pairing.as_object() else {
                return Ok(ManagementResult::error("invalid"));
            };
            if let Some(enabled) = pairing.get("enabled") {
                let Some(enabled) = enabled.as_bool() else {
                    return Ok(ManagementResult::error("invalid"));
                };
                next.pairing_psk_enabled = enabled;
            }
            if let Some(psk) = pairing.get("psk") {
                let Some(psk) = psk.as_str() else {
                    return Ok(ManagementResult::error("invalid"));
                };
                let key = match decode_32(psk) {
                    Ok(key) => key,
                    Err(_) => return Ok(ManagementResult::error("invalid")),
                };
                let id = psk_id(&key);
                if id == SENTINEL_PSK_ID
                    || next
                        .records
                        .iter()
                        .any(|record| record.psk_id().ok().as_deref() == Some(id.as_str()))
                {
                    return Ok(ManagementResult::error("already_exists"));
                }
                next.pairing_psk = URL_SAFE_NO_PAD.encode(key);
            }
        }

        if let Some(unpaired) = payload.get("unpaired_access") {
            let Some(enabled) = unpaired.get("enabled").and_then(Value::as_bool) else {
                return Ok(ManagementResult::error("invalid"));
            };
            next.unpaired_access = enabled;
        }

        if let Some(record_mode) = payload.get("record_mode") {
            let Some(id) = record_mode.get("psk_id").and_then(Value::as_str) else {
                return Ok(ManagementResult::error("invalid"));
            };
            let valid = next.records.iter().any(|record| {
                record.server_id.is_none() && record.psk_id().ok().as_deref() == Some(id)
            });
            if !valid {
                return Ok(ManagementResult::error("invalid"));
            }
            next.record_mode_psk_id = id.to_owned();
        }

        *state = next;
        self.persist_locked(&state)?;
        Ok(ManagementResult::ok())
    }

    fn psk_id_exists(&self, id: &str) -> Result<bool> {
        if id == SENTINEL_PSK_ID {
            return Ok(true);
        }
        let state = self.inner.lock().unwrap();
        if psk_id(&decode_32(&state.pairing_psk)?) == id {
            return Ok(true);
        }
        for record in &state.records {
            if record.psk_id()? == id {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

pub fn psk_id(psk: &[u8; 32]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"sendspin-psk-id-v1");
    hash.update(psk);
    URL_SAFE_NO_PAD.encode(hash.finalize())
}

fn random_32() -> Result<[u8; 32]> {
    let mut out = [0u8; 32];
    getrandom::fill(&mut out).map_err(|e| anyhow::anyhow!("system RNG failed: {e}"))?;
    Ok(out)
}

fn decode_32(value: &str) -> Result<[u8; 32]> {
    let bytes = URL_SAFE_NO_PAD.decode(value)?;
    if bytes.len() != 32 {
        bail!("PSK is {} bytes, expected 32", bytes.len());
    }
    Ok(bytes.try_into().expect("length checked"))
}

fn validate_server_id(value: &str) -> Result<()> {
    let bytes = URL_SAFE_NO_PAD.decode(value)?;
    if bytes.len() != 32 {
        bail!("server_id is {} bytes, expected 32", bytes.len());
    }
    Ok(())
}
