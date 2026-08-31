mod admission;
mod identity;
mod mpris;
mod protocol;
mod pulse;
mod state;
mod time_filter;

use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicU32},
};

use anyhow::{Context, Result};
use clap::Parser;
use tokio::{
    net::TcpListener,
    sync::{broadcast, watch},
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::handshake::server::{ErrorResponse, Request, Response},
};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use crate::{
    admission::AdmissionManager, identity::Identity, protocol::SessionConfig, state::StateStore,
};

#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    #[arg(long, env = "SENDSPIN_NAME")]
    name: Option<String>,

    #[arg(long, env = "SENDSPIN_SINK", default_value = "default")]
    sink: String,

    #[arg(long, env = "SENDSPIN_PORT", default_value_t = 8928)]
    port: u16,

    #[arg(long, env = "SENDSPIN_AUDIO_LATENCY_MS", default_value_t = 30)]
    audio_latency_ms: u32,

    #[arg(long, alias = "output-delay-ms", env = "SENDSPIN_STATIC_DELAY_MS")]
    static_delay_ms: Option<u32>,

    #[arg(long, env = "SENDSPIN_MIN_BUFFER_MS", default_value_t = 100)]
    min_buffer_ms: u32,

    #[arg(long, env = "SENDSPIN_REQUIRED_LEAD_TIME_MS", default_value_t = 150)]
    required_lead_time_ms: u32,

    #[arg(long, env = "SENDSPIN_STATE_DIR")]
    state_dir: Option<PathBuf>,

    #[arg(long)]
    print_pairing_token: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("sendspind=info")),
        )
        .init();

    let args = Args::parse();
    let name = args.name.clone().unwrap_or_else(default_name);
    let state_dir = args.state_dir.unwrap_or_else(default_state_dir);
    let identity = Arc::new(Identity::load_or_create(&state_dir.join("identity.json"))?);
    let state = StateStore::load_or_create(&state_dir.join("sendspin.json"))?;
    if args.print_pairing_token {
        println!("{}", state.pairing_token(&identity)?);
        return Ok(());
    }
    let admission = AdmissionManager::new(state.clone());
    let sink = pulse::resolve_sink(&args.sink).await?;
    let initial_static_delay_ms = match args.static_delay_ms {
        Some(delay) => {
            let delay = delay.min(5000);
            state.set_static_delay_ms(&sink.pulse_name, delay)?;
            delay
        }
        None => state.static_delay_ms(&sink.pulse_name),
    };
    let static_delay_ms = Arc::new(AtomicU32::new(initial_static_delay_ms));
    let listener = TcpListener::bind(("0.0.0.0", args.port))
        .await
        .with_context(|| format!("binding port {}", args.port))?;
    info!(client_id = %identity.client_id(), sink = %sink.display_name, "starting Sendspin daemon");

    let audio_tx = pulse::spawn_audio_worker(sink.clone(), args.audio_latency_ms);
    let (controller_tx, _) = broadcast::channel(32);
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mpris_state = mpris::MprisState::new(
        name.clone(),
        sink.clone(),
        audio_tx.clone(),
        controller_tx.clone(),
        shutdown_tx.clone(),
    );
    {
        let state = mpris_state.clone();
        tokio::spawn(async move {
            if let Err(e) = mpris::spawn(state).await {
                error!(error = %e, "MPRIS service failed");
            }
        });
    }

    let mdns = advertise(&name, args.port)?;
    info!(port = args.port, name = %name, "advertising _sendspin._tcp.local. over mDNS");

    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .context("installing SIGTERM handler")?;

    loop {
        let accepted = tokio::select! {
            result = listener.accept() => Some(result?),
            _ = tokio::signal::ctrl_c() => {
                let _ = shutdown_tx.send(true);
                None
            }
            _ = sigterm.recv() => {
                let _ = shutdown_tx.send(true);
                None
            }
            changed = shutdown_rx.changed() => {
                changed.ok();
                None
            }
        };
        let Some((stream, peer)) = accepted else {
            break;
        };
        let name = name.clone();
        let identity = identity.clone();
        let sink = sink.clone();
        let audio_tx = audio_tx.clone();
        let static_delay_ms = static_delay_ms.clone();
        let required_lead_time_ms = args.required_lead_time_ms;
        let min_buffer_ms = args.min_buffer_ms;
        let controller_rx = controller_tx.subscribe();
        let shutdown_rx = shutdown_tx.subscribe();
        let mpris_state = mpris_state.clone();
        let state = state.clone();
        let admission = admission.clone();

        tokio::spawn(async move {
            let ws = accept_hdr_async(
                stream,
                |req: &Request, response: Response| -> Result<Response, ErrorResponse> {
                    if req.uri().path() != "/sendspin" {
                        let mut err = ErrorResponse::new(Some("not found".into()));
                        *err.status_mut() =
                            tokio_tungstenite::tungstenite::http::StatusCode::NOT_FOUND;
                        return Err(err);
                    }
                    Ok(response)
                },
            )
            .await;

            match ws {
                Ok(ws) => {
                    info!(%peer, "server connected");
                    if let Err(e) = protocol::run_session(
                        ws,
                        SessionConfig {
                            name,
                            identity,
                            sink,
                            audio_tx,
                            static_delay_ms,
                            required_lead_time_ms,
                            min_buffer_ms,
                            controller_rx,
                            shutdown_rx,
                            mpris: mpris_state,
                            state,
                            admission,
                        },
                    )
                    .await
                    {
                        error!(%peer, error = %e, "Sendspin session failed");
                    }
                }
                Err(e) => error!(%peer, error = %e, "websocket handshake failed"),
            }
        });
    }

    let _ = audio_tx.send(pulse::AudioCommand::Shutdown).await;
    mdns.shutdown()
        .context("shutting down mDNS responder")?
        .recv()
        .context("waiting for mDNS responder shutdown")?;
    Ok(())
}

fn advertise(name: &str, port: u16) -> Result<mdns_sd::ServiceDaemon> {
    use mdns_sd::{ServiceDaemon, ServiceInfo};

    let mdns = ServiceDaemon::new().context("starting mDNS responder")?;
    let hostname = format!("{}.local.", hostname_label());
    let properties = [("path", "/sendspin"), ("name", name)];
    let service = ServiceInfo::new(
        "_sendspin._tcp.local.",
        name,
        &hostname,
        "",
        port,
        &properties[..],
    )
    .context("creating Sendspin mDNS service")?
    .enable_addr_auto();

    mdns.register(service)
        .context("registering Sendspin mDNS service")?;
    Ok(mdns)
}

fn default_state_dir() -> PathBuf {
    xdg::BaseDirectories::with_prefix("sendspind")
        .get_state_home()
        .unwrap_or_else(|| PathBuf::from("./.sendspind"))
}

fn default_name() -> String {
    format!("{} Sendspin", local_hostname())
}

fn local_hostname() -> String {
    hostname::get()
        .ok()
        .and_then(|name| name.into_string().ok())
        .filter(|name| !name.trim().is_empty())
        .map(|name| name.trim().to_owned())
        .unwrap_or_else(|| "Unknown".to_owned())
}

fn hostname_label() -> String {
    let hostname = local_hostname();
    let label = hostname.split('.').next().unwrap_or_default();
    let label: String = label
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .take(63)
        .collect();
    let label = label.trim_matches('-');
    if label.is_empty() {
        "sendspind".to_owned()
    } else {
        label.to_owned()
    }
}
