use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use anyhow::{Context, Result, bail};
use libpulse_binding::{
    def::BufferAttr,
    sample::{Format, Spec},
    stream::Direction,
    volume::Volume,
};
use libpulse_simple_binding::Simple;
use pulsectl::controllers::{DeviceControl, SinkController};
use rubato::{
    Adjustable, FixedAsync, Resampler, Resizable, Slip,
    audioadapter_buffers::direct::InterleavedSlice,
};
use tokio::sync::mpsc;
use tracing::{debug, error, trace, warn};

#[derive(Debug, Clone)]
pub struct Sink {
    pub pulse_name: String,
    pub display_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VolumeState {
    pub volume: u8,
    pub muted: bool,
}

#[derive(Debug)]
pub enum AudioCommand {
    Start,
    Chunk { target_local_us: i64, pcm: Vec<u8> },
    Clear,
    PauseOutput,
    End,
    Shutdown,
}

#[derive(Debug)]
enum QueuedAudioCommand {
    Start {
        generation: u64,
    },
    Chunk {
        generation: u64,
        target_local_us: i64,
        pcm: Vec<u8>,
    },
    Clear {
        generation: u64,
    },
    PauseOutput {
        generation: u64,
    },
    End {
        generation: u64,
    },
    Shutdown,
}

#[derive(Clone)]
pub struct AudioHandle {
    tx: mpsc::Sender<QueuedAudioCommand>,
    generation: Arc<AtomicU64>,
}

impl AudioHandle {
    pub async fn send(&self, command: AudioCommand) -> Result<(), ()> {
        let queued = match command {
            AudioCommand::Start => QueuedAudioCommand::Start {
                generation: self.generation.load(Ordering::Acquire),
            },
            AudioCommand::Chunk {
                target_local_us,
                pcm,
            } => QueuedAudioCommand::Chunk {
                generation: self.generation.load(Ordering::Acquire),
                target_local_us,
                pcm,
            },
            AudioCommand::Clear => {
                let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                QueuedAudioCommand::Clear { generation }
            }
            AudioCommand::PauseOutput => {
                let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                QueuedAudioCommand::PauseOutput { generation }
            }
            AudioCommand::End => {
                let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                QueuedAudioCommand::End { generation }
            }
            AudioCommand::Shutdown => {
                self.generation.fetch_add(1, Ordering::AcqRel);
                QueuedAudioCommand::Shutdown
            }
        };

        self.tx.send(queued).await.map_err(|_| ())
    }
}

pub async fn resolve_sink(selector: &str) -> Result<Sink> {
    let selector = selector.to_owned();
    tokio::task::spawn_blocking(move || resolve_sink_blocking(&selector))
        .await
        .context("joining PulseAudio sink resolver")?
}

fn resolve_sink_blocking(selector: &str) -> Result<Sink> {
    let mut ctl = SinkController::create().context("connecting to PulseAudio")?;
    let dev = if matches!(
        selector,
        "default" | "@DEFAULT_SINK@" | "@DEFAULT_AUDIO_SINK@"
    ) {
        ctl.get_default_device()
            .context("getting default PulseAudio sink")?
    } else if let Ok(index) = selector.parse::<u32>() {
        ctl.get_device_by_index(index)
            .with_context(|| format!("getting PulseAudio sink index {index}"))?
    } else if let Ok(dev) = ctl.get_device_by_name(selector) {
        dev
    } else {
        ctl.list_devices()
            .context("listing PulseAudio sinks")?
            .into_iter()
            .find(|dev| {
                dev.description.as_deref() == Some(selector)
                    || dev
                        .name
                        .as_deref()
                        .is_some_and(|name| name.contains(selector))
                    || dev
                        .description
                        .as_deref()
                        .is_some_and(|name| name.contains(selector))
            })
            .ok_or_else(|| anyhow::anyhow!("PulseAudio sink {selector:?} not found"))?
    };

    let pulse_name = dev.name.context("selected PulseAudio sink has no name")?;
    let display_name = dev.description.unwrap_or_else(|| pulse_name.clone());
    Ok(Sink {
        pulse_name,
        display_name,
    })
}

pub async fn get_volume(sink: &Sink) -> Result<VolumeState> {
    let sink = sink.clone();
    tokio::task::spawn_blocking(move || {
        let mut ctl = SinkController::create().context("connecting to PulseAudio")?;
        let dev = ctl
            .get_device_by_name(&sink.pulse_name)
            .with_context(|| format!("getting sink {}", sink.pulse_name))?;
        let channels = dev.volume.get();
        let avg = if channels.is_empty() {
            Volume::NORMAL.0
        } else {
            (channels.iter().map(|v| v.0 as u64).sum::<u64>() / channels.len() as u64) as u32
        };
        Ok(VolumeState {
            volume: ((avg as f64 / Volume::NORMAL.0 as f64) * 100.0)
                .round()
                .clamp(0.0, 100.0) as u8,
            muted: dev.mute,
        })
    })
    .await
    .context("joining PulseAudio volume query")?
}

pub async fn set_volume(sink: &Sink, volume: u8) -> Result<()> {
    let sink = sink.clone();
    tokio::task::spawn_blocking(move || {
        let mut ctl = SinkController::create().context("connecting to PulseAudio")?;
        let dev = ctl
            .get_device_by_name(&sink.pulse_name)
            .with_context(|| format!("getting sink {}", sink.pulse_name))?;
        let raw = ((volume.min(100) as u64 * Volume::NORMAL.0 as u64) / 100) as u32;
        let mut volumes = dev.volume;
        for channel in volumes.get_mut() {
            *channel = Volume(raw);
        }
        ctl.set_device_volume_by_name(&sink.pulse_name, &volumes);
        Ok(())
    })
    .await
    .context("joining PulseAudio volume update")?
}

pub async fn set_mute(sink: &Sink, muted: bool) -> Result<()> {
    let sink = sink.clone();
    tokio::task::spawn_blocking(move || {
        let mut ctl = SinkController::create().context("connecting to PulseAudio")?;
        ctl.set_device_mute_by_name(&sink.pulse_name, muted);
        Ok(())
    })
    .await
    .context("joining PulseAudio mute update")?
}

pub fn spawn_audio_worker(sink: Sink, latency_ms: u32) -> AudioHandle {
    const FRAME_BYTES: usize = 4;
    const SAMPLE_RATE: i64 = 48_000;
    const HARD_RESYNC_US: i64 = 50_000;

    let (tx, mut rx) = mpsc::channel::<QueuedAudioCommand>(512);
    let generation = Arc::new(AtomicU64::new(0));
    let worker_generation = generation.clone();

    tokio::task::spawn_blocking(move || {
        let mut player: Option<Simple> = None;
        let mut aligned = false;
        let mut started = false;
        let mut corrector = match SyncCorrector::new() {
            Ok(corrector) => Some(corrector),
            Err(e) => {
                warn!(error = %e, "failed to initialize smooth sync corrector; using uncorrected PCM");
                None
            }
        };

        while let Some(cmd) = rx.blocking_recv() {
            match cmd {
                QueuedAudioCommand::Start { generation } => {
                    if generation != worker_generation.load(Ordering::Acquire) {
                        continue;
                    }
                    started = true;
                    if player.is_none() {
                        match open_playback(&sink) {
                            Ok(p) => player = Some(p),
                            Err(e) => {
                                error!(error = %e, sink = %sink.display_name, "opening native audio stream failed; will retry on the next chunk");
                            }
                        }
                    }
                    aligned = false;
                    if let Some(corrector) = corrector.as_mut() {
                        corrector.reset();
                    }
                }
                QueuedAudioCommand::Chunk {
                    generation,
                    target_local_us,
                    mut pcm,
                } => {
                    if generation != worker_generation.load(Ordering::Acquire) || !started {
                        continue;
                    }
                    if player.is_none() {
                        match open_playback(&sink) {
                            Ok(p) => player = Some(p),
                            Err(e) => {
                                error!(error = %e, "reopening native audio stream failed");
                                continue;
                            }
                        }
                    }

                    pcm.truncate(pcm.len() / FRAME_BYTES * FRAME_BYTES);
                    if pcm.is_empty() {
                        continue;
                    }

                    let p = player.as_ref().expect("player opened above");
                    let measured_latency_us = p
                        .get_latency()
                        .map(|latency| latency.0.min(i64::MAX as u64) as i64)
                        .unwrap_or_else(|_| latency_ms as i64 * 1000);
                    let renderer_local_us = monotonic_us().saturating_add(measured_latency_us);
                    let error_us = renderer_local_us.saturating_sub(target_local_us);

                    if !aligned || error_us.abs() >= HARD_RESYNC_US {
                        pcm = hard_align_pcm(pcm, error_us, SAMPLE_RATE, FRAME_BYTES);
                        aligned = true;
                        if let Some(corrector) = corrector.as_mut() {
                            corrector.reset();
                        }
                        debug!(
                            error_us,
                            latency_us = measured_latency_us,
                            "one-shot Sendspin audio alignment"
                        );
                    } else if let Some(corrector) = corrector.as_mut() {
                        match corrector.process(&pcm, error_us) {
                            Ok(corrected) => pcm = corrected,
                            Err(e) => {
                                warn!(error = %e, "smooth Sendspin sync correction failed; passing PCM unchanged");
                                corrector.reset();
                            }
                        }
                    }

                    if !pcm.is_empty() {
                        if let Err(e) = p.write(&pcm) {
                            warn!(error = %e, "PulseAudio write failed; reopening on next chunk");
                            player = None;
                            aligned = false;
                            if let Some(corrector) = corrector.as_mut() {
                                corrector.reset();
                            }
                        }
                    }
                }
                QueuedAudioCommand::Clear { generation } => {
                    if generation != worker_generation.load(Ordering::Acquire) {
                        continue;
                    }
                    if let Some(p) = player.as_ref() {
                        if let Err(e) = p.flush() {
                            warn!(error = %e, "failed to flush native audio stream");
                        }
                    }
                    aligned = false;
                    if let Some(corrector) = corrector.as_mut() {
                        corrector.reset();
                    }
                }
                QueuedAudioCommand::PauseOutput { generation } => {
                    if generation != worker_generation.load(Ordering::Acquire) {
                        continue;
                    }
                    if let Some(p) = player.as_ref() {
                        if let Err(e) = p.flush() {
                            warn!(error = %e, "failed to flush suspended audio stream");
                        }
                    }
                    started = false;
                    aligned = false;
                    if let Some(corrector) = corrector.as_mut() {
                        corrector.reset();
                    }
                }
                QueuedAudioCommand::End { generation } => {
                    if generation != worker_generation.load(Ordering::Acquire) {
                        continue;
                    }
                    if let Some(p) = player.take() {
                        if let Err(e) = p.flush() {
                            warn!(error = %e, "failed to flush ended audio stream");
                        }
                    }
                    started = false;
                    aligned = false;
                    if let Some(corrector) = corrector.as_mut() {
                        corrector.reset();
                    }
                }
                QueuedAudioCommand::Shutdown => {
                    if let Some(p) = player.take() {
                        let _ = p.flush();
                    }
                    break;
                }
            }
        }
    });

    AudioHandle { tx, generation }
}

struct SyncCorrector {
    slip: Slip<f32>,
    filtered_error_us: Option<f64>,
}

impl SyncCorrector {
    const CHANNELS: usize = 2;
    const MAX_CHUNK_FRAMES: usize = 7_200;
    const ERROR_FILTER_ALPHA: f64 = 0.08;
    const FEEDBACK_GAIN: f64 = 2.5e-7;
    const MAX_RATE_CORRECTION: f64 = 0.004;

    fn new() -> Result<Self> {
        Ok(Self {
            slip: Slip::<f32>::new(Self::MAX_CHUNK_FRAMES, Self::CHANNELS, FixedAsync::Input)
                .context("creating Rubato Slip clock-drift corrector")?,
            filtered_error_us: None,
        })
    }

    fn reset(&mut self) {
        self.slip.reset();
        let _ = self.slip.set_resample_ratio(1.0, false);
        self.filtered_error_us = None;
    }

    fn process(&mut self, pcm: &[u8], error_us: i64) -> Result<Vec<u8>> {
        let frames = pcm.len() / 4;
        if frames < 4 || frames > Self::MAX_CHUNK_FRAMES {
            return Ok(pcm.to_vec());
        }

        let filtered_error = match self.filtered_error_us {
            Some(previous) => previous + Self::ERROR_FILTER_ALPHA * (error_us as f64 - previous),
            None => error_us as f64,
        };
        self.filtered_error_us = Some(filtered_error);

        let correction = (filtered_error * Self::FEEDBACK_GAIN)
            .clamp(-Self::MAX_RATE_CORRECTION, Self::MAX_RATE_CORRECTION);
        let ratio = 1.0 - correction;

        self.slip
            .set_chunk_size(frames)
            .context("resizing Rubato Slip input chunk")?;
        self.slip
            .set_resample_ratio(ratio, true)
            .context("adjusting Rubato Slip ratio")?;

        let input_samples = pcm_i16le_to_f32(pcm);
        let input = InterleavedSlice::new(&input_samples, Self::CHANNELS, frames)
            .context("wrapping Sendspin PCM for Rubato")?;
        let mut output_samples = vec![0.0f32; Self::CHANNELS * self.slip.output_frames_max()];
        let output_capacity = output_samples.len() / Self::CHANNELS;
        let mut output =
            InterleavedSlice::new_mut(&mut output_samples, Self::CHANNELS, output_capacity)
                .context("wrapping Rubato output buffer")?;
        let (_, frames_written) = self
            .slip
            .process_into_buffer(&input, &mut output, None)
            .context("processing Rubato Slip correction")?;
        output_samples.truncate(frames_written * Self::CHANNELS);

        trace!(
            error_us,
            filtered_error_us = filtered_error.round() as i64,
            ratio,
            frames_in = frames,
            frames_out = frames_written,
            "smooth Sendspin clock correction"
        );

        Ok(f32_to_pcm_i16le(&output_samples))
    }
}

fn hard_align_pcm(
    mut pcm: Vec<u8>,
    error_us: i64,
    sample_rate: i64,
    frame_bytes: usize,
) -> Vec<u8> {
    let frames = pcm.len() / frame_bytes;
    if error_us > 0 {
        let drop_frames = us_to_frames(error_us, sample_rate).min(frames);
        if drop_frames >= frames {
            return Vec::new();
        }
        pcm.drain(..drop_frames * frame_bytes);
    } else if error_us < 0 {
        let silence_frames = us_to_frames(-error_us, sample_rate).min((sample_rate * 5) as usize);
        if silence_frames > 0 {
            let mut corrected = Vec::with_capacity(silence_frames * frame_bytes + pcm.len());
            corrected.resize(silence_frames * frame_bytes, 0);
            corrected.extend_from_slice(&pcm);
            pcm = corrected;
        }
    }
    pcm
}

fn pcm_i16le_to_f32(pcm: &[u8]) -> Vec<f32> {
    pcm.chunks_exact(2)
        .map(|sample| i16::from_le_bytes([sample[0], sample[1]]) as f32 / 32768.0)
        .collect()
}

fn f32_to_pcm_i16le(samples: &[f32]) -> Vec<u8> {
    let mut pcm = Vec::with_capacity(samples.len() * 2);
    for &sample in samples {
        let value = (sample.clamp(-1.0, 1.0) * 32767.0).round() as i16;
        pcm.extend_from_slice(&value.to_le_bytes());
    }
    pcm
}

fn us_to_frames(us: i64, sample_rate: i64) -> usize {
    if us <= 0 {
        return 0;
    }
    (((us as i128 * sample_rate as i128) + 500_000) / 1_000_000).clamp(0, usize::MAX as i128)
        as usize
}

fn open_playback(sink: &Sink) -> Result<Simple> {
    let spec = Spec {
        format: Format::S16le,
        channels: 2,
        rate: 48_000,
    };
    if !spec.is_valid() {
        bail!("invalid fixed Sendspin PCM sample spec");
    }

    let attr = BufferAttr {
        maxlength: u32::MAX,
        tlength: u32::MAX,
        prebuf: 0,
        minreq: u32::MAX,
        fragsize: u32::MAX,
    };

    Simple::new(
        None,
        "sendspind",
        Direction::Playback,
        Some(&sink.pulse_name),
        "Sendspin",
        &spec,
        None,
        Some(&attr),
    )
    .with_context(|| format!("opening PulseAudio sink {}", sink.pulse_name))
}

pub fn monotonic_us() -> i64 {
    use std::sync::OnceLock;
    use std::time::Instant;
    static START: OnceLock<Instant> = OnceLock::new();
    let start = START.get_or_init(Instant::now);
    start.elapsed().as_micros() as i64
}
