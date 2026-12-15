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
use tokio::time::timeout;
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

/// Known units, loaded at startup. On a miss the database is queried for that
/// IMEI, so units added after startup are accepted without a restart.
// AVL data has no unit foreign key; this cache determines which devices are
// accepted. Entries are never evicted: restart the broker after deleting a
// unit.
#[derive(Clone)]
pub struct UnitCache {
    pool: DbPool,
    units: Arc<RwLock<HashMap<String, UnitMake>>>,
}

impl UnitCache {
    pub async fn load(pool: DbPool) -> io::Result<Self> {
        let client = pool.get().await.map_err(other)?;
        let rows = client
            .query(r#"SELECT imei, make::text FROM "Unit""#, &[])
            .await
            .map_err(|e| pg_to_io("unit snapshot lookup err: ", e))?;

        let mut units = HashMap::with_capacity(rows.len());
        for row in rows {
            let imei: String = row.get(0);
            let make: String = row.get(1);
            if let Some(make) = UnitMake::from_db(&make) {
                units.insert(imei.trim().to_string(), make);
            }
        }

        tracing::info!(count = units.len(), "loaded units from database");
        drop(client);
        Ok(Self {
            pool,
            units: Arc::new(RwLock::new(units)),
        })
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
