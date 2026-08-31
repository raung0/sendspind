use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use anyhow::Result;
use tokio::sync::watch;

use crate::state::StateStore;

#[derive(Clone)]
pub struct AdmissionManager {
    inner: Arc<Mutex<AdmissionState>>,
    next_id: Arc<AtomicU64>,
    state: StateStore,
}

#[derive(Default)]
struct AdmissionState {
    current: Option<CurrentSession>,
}

struct CurrentSession {
    id: u64,
    server_id: String,
    priority: u8,
    pairing: bool,
    cancel_tx: watch::Sender<bool>,
}

pub struct AdmissionLease {
    id: u64,
    pub displaced_rx: watch::Receiver<bool>,
}

pub enum AdmissionDecision {
    Admitted(AdmissionLease),
    Rejected,
}

impl AdmissionManager {
    pub fn new(state: StateStore) -> Self {
        Self {
            inner: Arc::new(Mutex::new(AdmissionState::default())),
            next_id: Arc::new(AtomicU64::new(1)),
            state,
        }
    }

    pub fn admit(&self, server_id: &str, activities: &[String]) -> Result<AdmissionDecision> {
        let incoming_priority = priority(activities);
        let incoming_pairing = activities.iter().any(|a| a == "pairing");
        let incoming_playback = activities.iter().any(|a| a == "playback");
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (cancel_tx, cancel_rx) = watch::channel(false);

        let mut inner = self.inner.lock().unwrap();
        let accept = match inner.current.as_ref() {
            None => true,
            Some(current) => {
                if current.pairing && (incoming_pairing || incoming_playback) {
                    false
                } else if current.priority == 0 && incoming_priority == 0 {
                    let last = self.state.last_playback_server();
                    last.as_deref() == Some(server_id)
                        && last.as_deref() != Some(current.server_id.as_str())
                } else {
                    incoming_priority >= current.priority
                }
            }
        };

        if !accept {
            return Ok(AdmissionDecision::Rejected);
        }

        if let Some(current) = inner.current.take() {
            let _ = current.cancel_tx.send(true);
        }
        inner.current = Some(CurrentSession {
            id,
            server_id: server_id.to_owned(),
            priority: incoming_priority,
            pairing: incoming_pairing,
            cancel_tx,
        });
        drop(inner);

        if incoming_playback {
            self.state.set_last_playback_server(server_id)?;
        }

        Ok(AdmissionDecision::Admitted(AdmissionLease {
            id,
            displaced_rx: cancel_rx,
        }))
    }

    pub fn update(
        &self,
        lease: &AdmissionLease,
        server_id: &str,
        activities: &[String],
    ) -> Result<()> {
        let incoming_playback = activities.iter().any(|a| a == "playback");
        let mut inner = self.inner.lock().unwrap();
        if let Some(current) = inner
            .current
            .as_mut()
            .filter(|current| current.id == lease.id)
        {
            current.priority = priority(activities);
            current.pairing = activities.iter().any(|a| a == "pairing");
        }
        drop(inner);
        if incoming_playback {
            self.state.set_last_playback_server(server_id)?;
        }
        Ok(())
    }

    pub fn release(&self, lease: &AdmissionLease) {
        let mut inner = self.inner.lock().unwrap();
        if inner
            .current
            .as_ref()
            .is_some_and(|current| current.id == lease.id)
        {
            inner.current = None;
        }
    }
}

fn priority(activities: &[String]) -> u8 {
    if activities.iter().any(|a| a == "management") {
        3
    } else if activities.iter().any(|a| a == "playback") {
        2
    } else if activities.iter().any(|a| a == "pairing") {
        1
    } else {
        0
    }
}
