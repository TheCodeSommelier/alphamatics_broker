mod types;

use std::{
    collections::HashMap,
    io,
    sync::{Arc, RwLock},
    time::Duration,
};

use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use openssl::ssl::{SslConnector, SslMethod};
use postgres_openssl::MakeTlsConnector;
use tokio::time::{sleep, timeout};
use tokio_postgres::{Config, Error as PgError};

use crate::config::aws::secrets_manager::var as config_var;

pub use self::types::UnitMake;

fn pg_to_io(context: &'static str, e: PgError) -> io::Error {
    io::Error::other(format!("{context}: {e}"))
}

fn other<E: std::fmt::Display>(e: E) -> io::Error {
    io::Error::new(io::ErrorKind::Other, e.to_string())
}

pub type DbPool = Pool;

pub fn build_pool() -> io::Result<DbPool> {
    let db_url = config_var("DATABASE_URL").map_err(other)?;

    let mut pg_cfg: Config = db_url.parse().map_err(other)?;
    // The pool idles between cache misses; keepalives detect connections a
    // middlebox dropped silently so they aren't handed out again.
    pg_cfg
        .keepalives(true)
        .keepalives_idle(Duration::from_secs(60));

    let builder = SslConnector::builder(SslMethod::tls()).map_err(other)?;
    let connector = MakeTlsConnector::new(builder.build());

    let mgr_config = ManagerConfig {
        recycling_method: RecyclingMethod::Verified,
    };

    let mgr = Manager::from_config(pg_cfg, connector, mgr_config);

    Pool::builder(mgr).max_size(8).build().map_err(other)
}

/// Bounds a cache-miss lookup so a slow or unreachable database can't hold a
/// device connection open indefinitely.
const UNIT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// How often the whole unit list is reloaded, so deleted units and changed
/// makes take effect without a restart.
const UNIT_REFRESH_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// Retry delay after a failed refresh; the previous list stays in use.
const UNIT_REFRESH_RETRY: Duration = Duration::from_secs(60);
/// Bounds a full reload, like `UNIT_LOOKUP_TIMEOUT` bounds a single lookup.
const UNIT_REFRESH_TIMEOUT: Duration = Duration::from_secs(30);

/// Known units. Loaded at startup and reloaded every `UNIT_REFRESH_INTERVAL`
/// by `run_refresh`. On a miss the database is queried for that IMEI, so
/// units added between reloads are accepted straight away.
// AVL data has no unit foreign key; this cache determines which devices are
// accepted.
#[derive(Clone)]
pub struct UnitCache {
    pool: DbPool,
    units: Arc<RwLock<HashMap<String, UnitMake>>>,
}

impl UnitCache {
    pub async fn load(pool: DbPool) -> io::Result<Self> {
        let units = fetch_all(&pool).await?;
        tracing::info!(count = units.len(), "loaded units from database");
        Ok(Self {
            pool,
            units: Arc::new(RwLock::new(units)),
        })
    }

    /// Reloads the unit list forever. A failed reload keeps the current list,
    /// so a database outage never empties the cache.
    pub async fn run_refresh(self) {
        let mut delay = UNIT_REFRESH_INTERVAL;
        loop {
            sleep(delay).await;
            delay = match self.refresh().await {
                Ok(()) => UNIT_REFRESH_INTERVAL,
                Err(err) => {
                    tracing::error!(error = %err, "unit refresh failed, keeping current list");
                    UNIT_REFRESH_RETRY
                }
            };
        }
    }

    async fn refresh(&self) -> io::Result<()> {
        let units = timeout(UNIT_REFRESH_TIMEOUT, fetch_all(&self.pool))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "unit refresh timed out"))??;

        let mut current = self
            .units
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let removed = current.keys().filter(|imei| !units.contains_key(*imei)).count();
        tracing::info!(count = units.len(), removed, "refreshed units from database");
        *current = units;
        Ok(())
    }

    /// `Ok(None)` means the IMEI is in neither the cache nor the database.
    /// An `Err` means the database could not be asked, so the device should
    /// not be treated as unknown.
    pub async fn get_unit_make(&self, imei: &str) -> io::Result<Option<UnitMake>> {
        let imei = imei.trim();
        if let Some(make) = self.cached(imei) {
            return Ok(Some(make));
        }

        let make = timeout(UNIT_LOOKUP_TIMEOUT, self.fetch(imei))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "unit lookup timed out"))??;

        if let Some(make) = make {
            tracing::info!(?make, "unit found in database, added to cache");
            self.units
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(imei.to_string(), make);
        }
        Ok(make)
    }

    fn cached(&self, imei: &str) -> Option<UnitMake> {
        self.units
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(imei)
            .copied()
    }

    async fn fetch(&self, imei: &str) -> io::Result<Option<UnitMake>> {
        let client = self.pool.get().await.map_err(other)?;
        let row = client
            .query_opt(
                r#"SELECT make::text FROM "Unit" WHERE imei = $1 LIMIT 1"#,
                &[&imei],
            )
            .await
            .map_err(|e| pg_to_io("unit lookup err: ", e))?;

        Ok(row.and_then(|row| UnitMake::from_db(row.get::<_, &str>(0))))
    }
}

async fn fetch_all(pool: &DbPool) -> io::Result<HashMap<String, UnitMake>> {
    let client = pool.get().await.map_err(other)?;
    let rows = client
        .query(r#"SELECT imei, make::text FROM "Unit""#, &[])
        .await
        .map_err(|e| pg_to_io("unit snapshot lookup err: ", e))?;

    Ok(units_from_rows(
        rows.iter().map(|row| (row.get::<_, &str>(0), row.get::<_, &str>(1))),
    ))
}

/// Skips rows whose make the broker doesn't handle, so those devices are
/// rejected like unknown ones.
fn units_from_rows<'a>(
    rows: impl Iterator<Item = (&'a str, &'a str)>,
) -> HashMap<String, UnitMake> {
    rows.filter_map(|(imei, make)| Some((imei.trim().to_string(), UnitMake::from_db(make)?)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::units_from_rows;

    #[test]
    fn trims_imeis_and_skips_unknown_makes() {
        let units = units_from_rows(
            [
                (" 356307042441013 ", "TELTONIKA"),
                ("356307042441014", "RUPTELA"),
                ("356307042441015", "SOMETHING_ELSE"),
            ]
            .into_iter(),
        );

        assert_eq!(units.len(), 2);
        assert!(units.contains_key("356307042441013"));
        assert!(units.contains_key("356307042441014"));
    }
}
