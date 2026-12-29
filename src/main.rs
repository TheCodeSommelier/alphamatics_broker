use socket2::{SockRef, TcpKeepalive};
use std::{
    io::{self, IsTerminal},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time::sleep,
};
use tracing::{Instrument, debug, error, field, info, info_span, warn};
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

use crate::{
    commands::{CommandQueue, supervise_command_listener},
    config::aws::secrets_manager::{self, var as config_var},
    db::{UnitCache, build_pool},
    nats::nats_connect,
    rfid::RfidEnrollmentPublisher,
    units::{Protocol, Services},
};

mod commands;
mod config;
mod db;
mod nats;
mod redis;
mod rfid;
mod units;

/// Backoff after a failed accept (e.g. EMFILE) instead of spinning or exiting.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// Detects dead peers (devices dropping off GSM without a FIN) and keeps NLB
/// flows alive past its 350s idle timeout.
fn enable_keepalive(socket: &TcpStream) -> io::Result<()> {
    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(15))
        .with_retries(4);

    SockRef::from(socket).set_tcp_keepalive(&keepalive)
}

async fn process_socket(
    socket: TcpStream,
    protocol: Protocol,
    services: &Services,
) -> io::Result<()> {
    enable_keepalive(&socket)?;
    protocol.serve(socket, services).await
}

/// Ordinary ways for a device connection to end (GSM drops, NLB health
/// checks) stay at debug so they don't drown out real problems.
fn log_connection_error(err: &io::Error) {
    match err.kind() {
        io::ErrorKind::UnexpectedEof
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::BrokenPipe => debug!(error = %err, "connection closed"),
        _ => warn!(error = %err, "connection failed"),
    }
}

/// Accepts connections for one protocol forever. Only a failed bind returns.
async fn listen(addr: String, protocol: Protocol, services: Services) -> io::Result<()> {
    let listener = TcpListener::bind(&addr).await?;
    info!(%addr, %protocol, "broker listening");

    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(err) => {
                // Usually fd exhaustion; existing connections are still fine,
                // so back off and keep serving rather than taking them down.
                error!(error = %err, %protocol, "accept failed");
                sleep(ACCEPT_ERROR_BACKOFF).await;
                continue;
            }
        };
        let services = services.clone();
        let span = info_span!("connection", %protocol, %peer, imei = field::Empty);

        tokio::spawn(
            async move {
                if let Err(err) = process_socket(socket, protocol, &services).await {
                    log_connection_error(&err);
                }
            }
            .instrument(span),
        );
    }
}

async fn tokio_main() -> io::Result<()> {
    // One listener per protocol; add a line here when a new one is added.
    let listeners = [
        (
            Protocol::Teltonika,
            config_var("TELTONIKA_ADDR").unwrap_or("0.0.0.0:4001".to_string()),
        ),
        (
            Protocol::AssistantTelematics,
            config_var("ASSISTANT_TELEMATICS_ADDR").unwrap_or("0.0.0.0:4002".to_string()),
        ),
    ];

    let units = UnitCache::load(build_pool()?).await?;
    tokio::spawn(units.clone().run_refresh());

    info!("connecting to NATS");
    let jetstream = nats_connect().await?;

    let command_queue = CommandQueue::connect()?;
    let rfid_publisher = RfidEnrollmentPublisher::connect(jetstream.client())?;

    tokio::spawn(supervise_command_listener(
        jetstream.clone(),
        command_queue.clone(),
    ));

    let services = Services {
        units,
        jetstream,
        command_queue,
        rfid_publisher,
    };

    let mut tasks = JoinSet::new();
    for (protocol, addr) in listeners {
        tasks.spawn(listen(addr, protocol, services.clone()));
    }

    // Listeners only return on a bind failure; stop the broker if any does.
    match tasks.join_next().await {
        Some(Ok(result)) => result,
        Some(Err(err)) => Err(io::Error::other(err)),
        None => Ok(()),
    }
}

/// Logs to stdout (level from RUST_LOG, default info). Errors also become
/// Sentry events; warnings and info become breadcrumbs on them.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer().with_ansi(io::stdout().is_terminal()))
        .with(sentry::integrations::tracing::layer())
        .init();
}

fn main() -> io::Result<()> {
    // Both ring (async-nats) and aws-lc-rs (AWS SDK) are compiled in, so rustls
    // can't pick a default provider itself; redis TLS needs one.
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("install rustls crypto provider");

    dotenvy::dotenv().ok();
    init_tracing();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(io::Error::other)?;
    let secret_id = dotenvy::var("AWS_SECRET_ID").unwrap_or_else(|_| "alphamatics/dev".to_string());
    runtime
        .block_on(secrets_manager::init(&secret_id))
        .map_err(|err| io::Error::other(format!("{err:#}")))?;

    let environment = config_var("ENV").unwrap_or("production".to_string());
    let sentry_dns = config_var("SENTRY_DSN").expect("SENTRY_DSN must be set");
    let _guard = sentry::init((
        sentry_dns,
        sentry::ClientOptions {
            environment: Some(environment.into()),
            release: sentry::release_name!(),
            send_default_pii: true,
            traces_sample_rate: 0.0,
            ..Default::default()
        },
    ));

    if let Err(err) = runtime.block_on(tokio_main()) {
        error!(error = %err, "broker stopped");
        return Err(err);
    }

    Ok(())
}
