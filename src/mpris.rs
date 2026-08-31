use std::{
    collections::HashSet,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use mpris_server::{
    LoopStatus, Metadata, PlaybackStatus, PlayerInterface, Property, RootInterface, Server, Signal,
    Time, TrackId,
    zbus::{Result as ZbusResult, fdo},
};
use tokio::sync::{broadcast, watch};

use crate::pipewire::{self, AudioCommand, AudioHandle, Sink, VolumeState};

#[derive(Debug, Clone)]
pub enum ControllerCommand {
    Simple(&'static str),
    SeekRelative(i64),
    SeekAbsolute(i64),
    Repeat(&'static str),
    Shuffle(bool),
}

#[derive(Debug, Clone)]
enum MprisChange {
    Playback,
    Metadata,
    Volume,
    Controller,
    Seeked(i64),
}

#[derive(Debug, Clone)]
struct Snapshot {
    playback_status: String,
    title: Option<String>,
    artist: Option<String>,
    album_artist: Option<String>,
    album: Option<String>,
    artwork_url: Option<String>,
    year: Option<i64>,
    track_number: Option<i32>,
    duration_us: i64,
    position_anchor_us: i64,
    position_anchor_local_us: i64,
    playback_speed_milli: i64,
    resume_speed_milli: i64,
    track_serial: u64,
    volume: VolumeState,
    loop_status: String,
    shuffle: bool,
    supported_commands: HashSet<String>,
    seek_max_us: i64,
}

impl Default for Snapshot {
    fn default() -> Self {
        Self {
            playback_status: "Stopped".into(),
            title: None,
            artist: None,
            album_artist: None,
            album: None,
            artwork_url: None,
            year: None,
            track_number: None,
            duration_us: 0,
            position_anchor_us: 0,
            position_anchor_local_us: pipewire::monotonic_us(),
            playback_speed_milli: 0,
            resume_speed_milli: 1000,
            track_serial: 1,
            volume: VolumeState {
                volume: 100,
                muted: false,
            },
            loop_status: "None".into(),
            shuffle: false,
            supported_commands: HashSet::new(),
            seek_max_us: 0,
        }
    }
}

impl Snapshot {
    fn position_us(&self, now_local_us: i64) -> i64 {
        let elapsed = now_local_us.saturating_sub(self.position_anchor_local_us);
        let advanced = (elapsed as i128 * self.playback_speed_milli as i128 / 1000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        let position = self.position_anchor_us.saturating_add(advanced).max(0);
        if self.duration_us > 0 {
            position.min(self.duration_us)
        } else {
            position
        }
    }
}

#[derive(Debug, Clone)]
struct MetadataUpdate {
    patch: serde_json::Value,
    effective_local_us: i64,
}

#[derive(Clone)]
pub struct MprisState {
    name: Arc<String>,
    sink: Sink,
    audio_tx: AudioHandle,
    controller_tx: broadcast::Sender<ControllerCommand>,
    shutdown_tx: watch::Sender<bool>,
    snapshot: Arc<RwLock<Snapshot>>,
    metadata_generation: Arc<AtomicU64>,
    change_tx: broadcast::Sender<MprisChange>,
}

impl MprisState {
    pub fn new(
        name: String,
        sink: Sink,
        audio_tx: AudioHandle,
        controller_tx: broadcast::Sender<ControllerCommand>,
        shutdown_tx: watch::Sender<bool>,
    ) -> Self {
        let (change_tx, _) = broadcast::channel(32);
        Self {
            name: Arc::new(name),
            sink,
            audio_tx,
            controller_tx,
            shutdown_tx,
            snapshot: Arc::new(RwLock::new(Snapshot::default())),
            metadata_generation: Arc::new(AtomicU64::new(0)),
            change_tx,
        }
    }

    fn notify(&self, change: MprisChange) {
        let _ = self.change_tx.send(change);
    }

    pub fn update_volume(&self, volume: VolumeState) {
        let changed = {
            let mut snapshot = self.snapshot.write().unwrap();
            if snapshot.volume == volume {
                false
            } else {
                snapshot.volume = volume;
                true
            }
        };
        if changed {
            self.notify(MprisChange::Volume);
        }
    }

    pub fn update_group_playback(&self, state: &str) {
        let status = match state {
            "playing" => "Playing",
            "paused" => "Paused",
            _ => "Stopped",
        };
        let now = pipewire::monotonic_us();
        let changed = {
            let mut snapshot = self.snapshot.write().unwrap();
            let current_position = snapshot.position_us(now);
            snapshot.position_anchor_us = current_position;
            snapshot.position_anchor_local_us = now;

            match status {
                "Playing" => {
                    if snapshot.playback_speed_milli == 0 {
                        snapshot.playback_speed_milli = snapshot.resume_speed_milli.max(1);
                    }
                }
                "Paused" => {
                    if snapshot.playback_speed_milli > 0 {
                        snapshot.resume_speed_milli = snapshot.playback_speed_milli;
                    }
                    snapshot.playback_speed_milli = 0;
                }
                _ => {
                    if snapshot.playback_speed_milli > 0 {
                        snapshot.resume_speed_milli = snapshot.playback_speed_milli;
                    }
                    snapshot.playback_speed_milli = 0;
                    snapshot.position_anchor_us = 0;
                }
            }

            if snapshot.playback_status == status {
                false
            } else {
                snapshot.playback_status = status.into();
                true
            }
        };
        if changed {
            self.notify(MprisChange::Playback);
        }
    }

    pub fn update_metadata(
        &self,
        metadata: Option<&serde_json::Value>,
        effective_local_us: Option<i64>,
    ) {
        let generation = self.metadata_generation.fetch_add(1, Ordering::AcqRel) + 1;
        let Some(metadata) = metadata else {
            self.clear_metadata();
            return;
        };

        let update = MetadataUpdate {
            patch: metadata.clone(),
            effective_local_us: effective_local_us.unwrap_or_else(pipewire::monotonic_us),
        };

        let now = pipewire::monotonic_us();
        if update.effective_local_us <= now {
            self.apply_metadata(update);
            return;
        }

        let state = self.clone();
        tokio::spawn(async move {
            let wait_us = update
                .effective_local_us
                .saturating_sub(pipewire::monotonic_us());
            if wait_us > 0 {
                tokio::time::sleep(Duration::from_micros(wait_us as u64)).await;
            }
            if state.metadata_generation.load(Ordering::Acquire) == generation {
                state.apply_metadata(update);
            }
        });
    }

    fn clear_metadata(&self) {
        let position = {
            let mut snapshot = self.snapshot.write().unwrap();
            snapshot.title = None;
            snapshot.artist = None;
            snapshot.album_artist = None;
            snapshot.album = None;
            snapshot.artwork_url = None;
            snapshot.year = None;
            snapshot.track_number = None;
            snapshot.duration_us = 0;
            snapshot.position_anchor_us = 0;
            snapshot.position_anchor_local_us = pipewire::monotonic_us();
            snapshot.playback_speed_milli = 0;
            snapshot.resume_speed_milli = 1000;
            snapshot.track_serial = snapshot.track_serial.wrapping_add(1).max(1);
            0
        };
        self.notify(MprisChange::Metadata);
        self.notify(MprisChange::Seeked(position));
    }

    fn apply_metadata(&self, update: MetadataUpdate) {
        let (playback_changed, position_changed, position) = {
            let mut snapshot = self.snapshot.write().unwrap();
            let old_identity = (
                snapshot.title.clone(),
                snapshot.artist.clone(),
                snapshot.album.clone(),
                snapshot.duration_us,
            );
            let old_status = snapshot.playback_status.clone();
            let mut position_changed = false;

            apply_nullable_string(&update.patch, "title", &mut snapshot.title);
            apply_nullable_string(&update.patch, "artist", &mut snapshot.artist);
            apply_nullable_string(&update.patch, "album_artist", &mut snapshot.album_artist);
            apply_nullable_string(&update.patch, "album", &mut snapshot.album);
            apply_nullable_string(&update.patch, "artwork_url", &mut snapshot.artwork_url);
            apply_nullable_i64(&update.patch, "year", &mut snapshot.year);
            apply_nullable_i32(&update.patch, "track", &mut snapshot.track_number);

            if let Some(progress) = update.patch.get("progress") {
                position_changed = true;
                if progress.is_null() {
                    snapshot.duration_us = 0;
                    snapshot.position_anchor_us = 0;
                    snapshot.position_anchor_local_us = update.effective_local_us;
                    snapshot.playback_speed_milli = 0;
                } else if let Some(progress) = progress.as_object() {
                    if let Some(value) = progress.get("track_duration").and_then(|v| v.as_i64()) {
                        snapshot.duration_us = value.max(0).saturating_mul(1000);
                    }
                    if let Some(value) = progress.get("track_progress").and_then(|v| v.as_i64()) {
                        snapshot.position_anchor_us = value.max(0).saturating_mul(1000);
                        snapshot.position_anchor_local_us = update.effective_local_us;
                    }
                    if let Some(speed) = progress.get("playback_speed").and_then(|v| v.as_i64()) {
                        if speed > 0 {
                            snapshot.resume_speed_milli = speed;
                        }
                        snapshot.playback_speed_milli = speed.max(0);
                        snapshot.playback_status = if speed == 0 {
                            "Paused".into()
                        } else {
                            "Playing".into()
                        };
                    }
                }
            }

            let new_identity = (
                snapshot.title.clone(),
                snapshot.artist.clone(),
                snapshot.album.clone(),
                snapshot.duration_us,
            );
            if old_identity != new_identity {
                snapshot.track_serial = snapshot.track_serial.wrapping_add(1).max(1);
            }

            let position = snapshot.position_us(pipewire::monotonic_us());
            (
                old_status != snapshot.playback_status,
                position_changed,
                position,
            )
        };

        self.notify(MprisChange::Metadata);
        if position_changed {
            self.notify(MprisChange::Seeked(position));
        }
        if playback_changed {
            self.notify(MprisChange::Playback);
        }
    }

    pub fn update_controller(&self, controller: Option<&serde_json::Value>) {
        let changed = {
            let mut snapshot = self.snapshot.write().unwrap();
            let old = (
                snapshot.loop_status.clone(),
                snapshot.shuffle,
                snapshot.supported_commands.clone(),
                snapshot.seek_max_us,
            );
            match controller {
                None => {
                    snapshot.loop_status = "None".into();
                    snapshot.shuffle = false;
                    snapshot.supported_commands.clear();
                    snapshot.seek_max_us = 0;
                }
                Some(controller) => {
                    if let Some(commands) = controller
                        .get("supported_commands")
                        .and_then(|v| v.as_array())
                    {
                        snapshot.supported_commands = commands
                            .iter()
                            .filter_map(|v| v.as_str())
                            .map(str::to_owned)
                            .collect();
                    }
                    if let Some(repeat) = controller.get("repeat").and_then(|v| v.as_str()) {
                        snapshot.loop_status = match repeat {
                            "one" => "Track",
                            "all" => "Playlist",
                            _ => "None",
                        }
                        .into();
                    }
                    if let Some(shuffle) = controller.get("shuffle").and_then(|v| v.as_bool()) {
                        snapshot.shuffle = shuffle;
                    }
                    if let Some(max) = controller.get("seek_max_ms").and_then(|v| v.as_i64()) {
                        snapshot.seek_max_us = max.max(0).saturating_mul(1000);
                    }
                }
            }
            old != (
                snapshot.loop_status.clone(),
                snapshot.shuffle,
                snapshot.supported_commands.clone(),
                snapshot.seek_max_us,
            )
        };
        if changed {
            self.notify(MprisChange::Controller);
        }
    }

    fn supports(&self, command: &str) -> bool {
        self.snapshot
            .read()
            .unwrap()
            .supported_commands
            .contains(command)
    }

    fn command(&self, command: &'static str) {
        let _ = self.controller_tx.send(ControllerCommand::Simple(command));
    }

    async fn hard_stop(&self) {
        let _ = self.audio_tx.send(AudioCommand::Clear).await;
        self.command("stop");
    }
}

fn apply_nullable_string(patch: &serde_json::Value, key: &str, target: &mut Option<String>) {
    let Some(value) = patch.get(key) else {
        return;
    };
    *target = if value.is_null() {
        None
    } else {
        value.as_str().map(str::to_owned)
    };
}

fn apply_nullable_i64(patch: &serde_json::Value, key: &str, target: &mut Option<i64>) {
    let Some(value) = patch.get(key) else {
        return;
    };
    *target = if value.is_null() {
        None
    } else {
        value.as_i64()
    };
}

fn apply_nullable_i32(patch: &serde_json::Value, key: &str, target: &mut Option<i32>) {
    let Some(value) = patch.get(key) else {
        return;
    };
    *target = if value.is_null() {
        None
    } else {
        value.as_i64().and_then(|v| i32::try_from(v).ok())
    };
}

pub async fn spawn(state: MprisState) -> anyhow::Result<()> {
    let server = Server::new("sendspind", state.clone()).await?;
    let mut changes = state.change_tx.subscribe();

    loop {
        let change = match changes.recv().await {
            Ok(change) => change,
            Err(broadcast::error::RecvError::Lagged(_)) => MprisChange::Metadata,
            Err(broadcast::error::RecvError::Closed) => break,
        };

        match change {
            MprisChange::Playback => {
                server
                    .properties_changed([Property::PlaybackStatus(state.playback_status())])
                    .await?;
            }
            MprisChange::Metadata => {
                server
                    .properties_changed([Property::Metadata(state.metadata())])
                    .await?;
            }
            MprisChange::Volume => {
                server
                    .properties_changed([Property::Volume(state.volume())])
                    .await?;
            }
            MprisChange::Controller => {
                let snapshot = state.snapshot.read().unwrap().clone();
                server
                    .properties_changed([
                        Property::LoopStatus(loop_status(&snapshot.loop_status)),
                        Property::Shuffle(snapshot.shuffle),
                        Property::CanGoNext(snapshot.supported_commands.contains("next")),
                        Property::CanGoPrevious(snapshot.supported_commands.contains("previous")),
                        Property::CanPlay(snapshot.supported_commands.contains("play")),
                        Property::CanPause(snapshot.supported_commands.contains("pause")),
                        Property::CanSeek(
                            snapshot.supported_commands.contains("seek")
                                || snapshot.supported_commands.contains("seek_relative"),
                        ),
                    ])
                    .await?;
            }
            MprisChange::Seeked(position) => {
                server
                    .emit(Signal::Seeked {
                        position: Time::from_micros(position),
                    })
                    .await?;
            }
        }
    }
    Ok(())
}

impl MprisState {
    fn playback_status(&self) -> PlaybackStatus {
        match self.snapshot.read().unwrap().playback_status.as_str() {
            "Playing" => PlaybackStatus::Playing,
            "Paused" => PlaybackStatus::Paused,
            _ => PlaybackStatus::Stopped,
        }
    }

    fn volume(&self) -> f64 {
        self.snapshot.read().unwrap().volume.volume as f64 / 100.0
    }

    fn metadata(&self) -> Metadata {
        let snapshot = self.snapshot.read().unwrap().clone();
        let mut metadata = Metadata::new();
        let track_id = TrackId::try_from(format!(
            "/org/mpris/MediaPlayer2/Track/{}",
            snapshot.track_serial
        ))
        .expect("generated MPRIS track ID is valid");
        metadata.set_trackid(Some(track_id));
        metadata.set_title(snapshot.title);
        metadata.set_artist(snapshot.artist.map(|artist| vec![artist]));
        metadata.set_album_artist(snapshot.album_artist.map(|artist| vec![artist]));
        metadata.set_album(snapshot.album);
        metadata.set_art_url(snapshot.artwork_url);
        metadata.set_track_number(snapshot.track_number);
        metadata.set_content_created(snapshot.year.map(|year| format!("{year:04}")));
        if snapshot.duration_us > 0 {
            metadata.set_length(Some(Time::from_micros(snapshot.duration_us)));
        }
        metadata
    }
}

fn loop_status(status: &str) -> LoopStatus {
    match status {
        "Track" => LoopStatus::Track,
        "Playlist" => LoopStatus::Playlist,
        _ => LoopStatus::None,
    }
}

impl RootInterface for MprisState {
    async fn raise(&self) -> fdo::Result<()> {
        Ok(())
    }

    async fn quit(&self) -> fdo::Result<()> {
        let _ = self.shutdown_tx.send(true);
        Ok(())
    }

    async fn can_quit(&self) -> fdo::Result<bool> {
        Ok(true)
    }

    async fn fullscreen(&self) -> fdo::Result<bool> {
        Ok(false)
    }

    async fn set_fullscreen(&self, _fullscreen: bool) -> ZbusResult<()> {
        Ok(())
    }

    async fn can_set_fullscreen(&self) -> fdo::Result<bool> {
        Ok(false)
    }

    async fn can_raise(&self) -> fdo::Result<bool> {
        Ok(false)
    }

    async fn has_track_list(&self) -> fdo::Result<bool> {
        Ok(false)
    }

    async fn identity(&self) -> fdo::Result<String> {
        Ok(self.name.as_ref().clone())
    }

    async fn desktop_entry(&self) -> fdo::Result<String> {
        Ok("sendspind".into())
    }

    async fn supported_uri_schemes(&self) -> fdo::Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn supported_mime_types(&self) -> fdo::Result<Vec<String>> {
        Ok(Vec::new())
    }
}

impl PlayerInterface for MprisState {
    async fn next(&self) -> fdo::Result<()> {
        self.command("next");
        Ok(())
    }

    async fn previous(&self) -> fdo::Result<()> {
        self.command("previous");
        Ok(())
    }

    async fn pause(&self) -> fdo::Result<()> {
        self.command("pause");
        Ok(())
    }

    async fn play_pause(&self) -> fdo::Result<()> {
        let playing = self.snapshot.read().unwrap().playback_status == "Playing";
        self.command(if playing { "pause" } else { "play" });
        Ok(())
    }

    async fn stop(&self) -> fdo::Result<()> {
        self.hard_stop().await;
        Ok(())
    }

    async fn play(&self) -> fdo::Result<()> {
        self.command("play");
        Ok(())
    }

    async fn seek(&self, offset: Time) -> fdo::Result<()> {
        if self.supports("seek_relative") {
            let _ = self
                .controller_tx
                .send(ControllerCommand::SeekRelative(offset.as_millis()));
        } else if self.supports("seek") {
            let snapshot = self.snapshot.read().unwrap().clone();
            let current = snapshot.position_us(pipewire::monotonic_us());
            let target = current.saturating_add(offset.as_micros());
            let target = if snapshot.seek_max_us > 0 {
                target.clamp(0, snapshot.seek_max_us)
            } else {
                target.max(0)
            };
            let _ = self
                .controller_tx
                .send(ControllerCommand::SeekAbsolute(target / 1000));
        }
        Ok(())
    }

    async fn set_position(&self, track_id: TrackId, position: Time) -> fdo::Result<()> {
        let snapshot = self.snapshot.read().unwrap().clone();
        let current_track = format!("/org/mpris/MediaPlayer2/Track/{}", snapshot.track_serial);
        if track_id.as_str() != current_track {
            return Ok(());
        }

        let position = if snapshot.seek_max_us > 0 {
            position.as_micros().clamp(0, snapshot.seek_max_us)
        } else {
            position.as_micros().max(0)
        };
        if self.supports("seek") {
            let _ = self
                .controller_tx
                .send(ControllerCommand::SeekAbsolute(position / 1000));
        } else if self.supports("seek_relative") {
            let current = snapshot.position_us(pipewire::monotonic_us());
            let _ = self.controller_tx.send(ControllerCommand::SeekRelative(
                position.saturating_sub(current) / 1000,
            ));
        }
        Ok(())
    }

    async fn open_uri(&self, _uri: String) -> fdo::Result<()> {
        Ok(())
    }

    async fn playback_status(&self) -> fdo::Result<PlaybackStatus> {
        Ok(self.playback_status())
    }

    async fn loop_status(&self) -> fdo::Result<LoopStatus> {
        Ok(loop_status(&self.snapshot.read().unwrap().loop_status))
    }

    async fn set_loop_status(&self, status: LoopStatus) -> ZbusResult<()> {
        let command = match status {
            LoopStatus::Track => "repeat_one",
            LoopStatus::Playlist => "repeat_all",
            LoopStatus::None => "repeat_off",
        };
        if self.supports(command) {
            let _ = self.controller_tx.send(ControllerCommand::Repeat(command));
        }
        Ok(())
    }

    async fn rate(&self) -> fdo::Result<f64> {
        Ok(1.0)
    }

    async fn set_rate(&self, _rate: f64) -> ZbusResult<()> {
        Ok(())
    }

    async fn shuffle(&self) -> fdo::Result<bool> {
        Ok(self.snapshot.read().unwrap().shuffle)
    }

    async fn set_shuffle(&self, shuffle: bool) -> ZbusResult<()> {
        let command = if shuffle { "shuffle" } else { "unshuffle" };
        if self.supports(command) {
            let _ = self.controller_tx.send(ControllerCommand::Shuffle(shuffle));
        }
        Ok(())
    }

    async fn metadata(&self) -> fdo::Result<Metadata> {
        Ok(self.metadata())
    }

    async fn volume(&self) -> fdo::Result<f64> {
        Ok(pipewire::get_volume(&self.sink)
            .await
            .map(|volume| volume.volume as f64 / 100.0)
            .unwrap_or_else(|_| self.volume()))
    }

    async fn set_volume(&self, volume: f64) -> ZbusResult<()> {
        let value = (volume.clamp(0.0, 1.0) * 100.0).round() as u8;
        if pipewire::set_volume(&self.sink, value).await.is_ok()
            && let Ok(volume) = pipewire::get_volume(&self.sink).await
        {
            self.update_volume(volume);
        }
        Ok(())
    }

    async fn position(&self) -> fdo::Result<Time> {
        Ok(Time::from_micros(
            self.snapshot
                .read()
                .unwrap()
                .position_us(pipewire::monotonic_us()),
        ))
    }

    async fn minimum_rate(&self) -> fdo::Result<f64> {
        Ok(1.0)
    }

    async fn maximum_rate(&self) -> fdo::Result<f64> {
        Ok(1.0)
    }

    async fn can_go_next(&self) -> fdo::Result<bool> {
        Ok(self.supports("next"))
    }

    async fn can_go_previous(&self) -> fdo::Result<bool> {
        Ok(self.supports("previous"))
    }

    async fn can_play(&self) -> fdo::Result<bool> {
        Ok(self.supports("play"))
    }

    async fn can_pause(&self) -> fdo::Result<bool> {
        Ok(self.supports("pause"))
    }

    async fn can_seek(&self) -> fdo::Result<bool> {
        Ok(self.supports("seek") || self.supports("seek_relative"))
    }

    async fn can_control(&self) -> fdo::Result<bool> {
        Ok(!self.snapshot.read().unwrap().supported_commands.is_empty())
    }
}
