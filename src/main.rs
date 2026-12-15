use async_nats::jetstream::Context;
use socket2::{SockRef, TcpKeepalive};
use std::{
    io::{self, IsTerminal},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tracing::{Instrument, Span, debug, error, field, info, info_span, warn};
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

use crate::{
    commands::{CommandQueue, supervise_command_listener},
    db::{UnitCache, build_pool},
    config::aws::secrets_manager::{self, var as config_var},
    nats::nats_connect,
    rfid::RfidEnrollmentPublisher,
    units::teltonika::{
        teltonika_listen,
        utils::{teltonika_read_imei, teltonika_write_imei_handshake},
    },
};

mod commands;
mod db;
mod nats;
mod redis;
mod rfid;
mod units;
mod config;

/// A device must send its IMEI this soon after connecting. Also bounds NLB
/// health checks and port scanners that connect and never speak.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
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
    mut socket: TcpStream,
    units: &UnitCache,
    jetstream: &Context,
    command_queue: CommandQueue,
    rfid_publisher: RfidEnrollmentPublisher,
) -> io::Result<()> {
    enable_keepalive(&socket)?;

    let imei = timeout(HANDSHAKE_TIMEOUT, teltonika_read_imei(&mut socket))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "timed out waiting for IMEI"))??;

    Span::current().record("imei", imei.as_str());

    // A lookup error closes the connection without accepting or rejecting the
    // device; it will reconnect and be checked again.
    let make = match units.get_unit_make(&imei).await {
        Ok(Some(make)) => make,
        Err(err) => {
            // Error, not warn: this blocks new units from connecting.
            error!(error = %err, "unit lookup failed, closing connection");
            return Ok(());
        }
        Ok(None) => {
            // Explicit protocol rejection; the device still retries later, so
            // a unit registered afterwards gets in on its next attempt.
            info!("unknown IMEI, rejecting");
            teltonika_write_imei_handshake(&mut socket, false).await?;
            return Ok(());
        }
    };

    debug!(?make, "device connected");

    teltonika_listen(
        socket,
        imei.to_string(),
        jetstream,
        make,
        units,
        command_queue,
        rfid_publisher,
    )
    .await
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

async fn tokio_main() -> io::Result<()> {
    let addr = config_var("ADDR").unwrap_or("127.0.0.1:4001".to_string());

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

    let listener = TcpListener::bind(&addr).await?;
    info!(%addr, "broker listening");

    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(err) => {
                // Usually fd exhaustion; existing connections are still fine,
                // so back off and keep serving rather than taking them down.
                error!(error = %err, "accept failed");
                sleep(ACCEPT_ERROR_BACKOFF).await;
                continue;
            }
        };
        let units = units.clone();
        let jetstream = jetstream.clone();
        let command_queue = command_queue.clone();
        let rfid_publisher = rfid_publisher.clone();
        let span = info_span!("connection", %peer, imei = field::Empty);

        tokio::spawn(
            async move {
                if let Err(err) = process_socket(
                    socket,
                    &units,
                    &jetstream,
                    command_queue,
                    rfid_publisher,
                )
                .await
                {
                    log_connection_error(&err);
                }
            }
            .instrument(span),
        );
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
