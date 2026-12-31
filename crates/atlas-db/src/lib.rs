//! # ream-db
//!
//! Async database driver for the Ream framework.
//! Supports SQLite, PostgreSQL, and MySQL via sqlx.
//!
//! All database I/O runs in Rust — TypeScript receives results via NAPI Promises.
//!
//! @implements FR37

use serde::{Deserialize, Serialize};

// sqlx 0.9 refuses a dynamic SQL string unless the caller says, in the type
// system, that it has been audited. Every site in this file is one, because
// composing SQL is what this crate is FOR — and the assertion is honest for
// exactly two reasons, stated once here rather than repeated at each call:
//
//   - the `sql` these functions receive is compiled by `atlas-query` from a
//     structured description. Identifiers go through the dialect's quoting,
//     `whereRaw` fragments through its allowlist, and every VALUE travels in
//     the separate `params` slice as a bound parameter — never through the
//     string. `ATLAS_STRICT` makes the raw escape hatch throw outright.
//   - the three `SET <timeout>` statements interpolate a `u32`, which cannot
//     carry SQL.
//
// A new call site that does NOT meet those two conditions must not reach for
// `AssertSqlSafe` to quiet the compiler; the guard is right and the SQL is
// wrong.
use sqlx::any::AnyPoolOptions;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions, MySqlSslMode};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::sqlite::{
    SqliteAutoVacuum, SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::{AnyPool, Column, Row, TypeInfo};
use sqlx::{AssertSqlSafe, SqlSafeStr};
use std::str::FromStr;
use std::sync::Arc;

pub mod codes;
pub mod listener;
pub use listener::{ListenEvent, Listener};
mod temporal;
mod warm;
use temporal::{
    date_to_json, parse_date, parse_naive_datetime, parse_time, parse_utc_datetime, time_to_json,
    timestamp_to_json, timestamptz_to_json,
};
use warm::{PinnedTransaction, WarmPool};

/// Database configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DbConfig {
    /// Connection URL: "sqlite:data/app.db", "postgres://user:pass@host/db", "mysql://user:pass@host/db"
    pub url: String,
    /// Minimum pool connections (default: 1)
    pub pool_min: Option<u32>,
    /// Maximum pool connections (default: 10)
    pub pool_max: Option<u32>,
    /// Sqlite-only: ordered `(key, value)` pragma pairs applied to every
    /// pooled connection at open-time via `SqliteConnectOptions::pragma`.
    /// Ignored for postgres / mysql URLs.
    pub sqlite_pragmas: Option<Vec<(String, String)>>,
    /// Number of EXTRA attempts to make if the initial connection fails
    /// (default: 0 — a single attempt, the historical behaviour). Useful when
    /// the DB starts a moment after the app (docker-compose / k8s) or for a
    /// transient network blip at boot.
    pub connect_retries: Option<u32>,
    /// Base backoff in milliseconds between connect attempts (default: 200).
    /// The delay grows exponentially (`base * 2^attempt`), capped at 30s.
    pub connect_backoff_ms: Option<u64>,
    /// Per-attempt acquire timeout in milliseconds (sqlx `acquire_timeout`).
    /// sqlx already retries connection establishment INTERNALLY up to this
    /// window (default ~30s), so lowering it makes each `connect_retries`
    /// attempt give up faster — e.g. 5 retries × 2s beats waiting 30s once.
    /// Unset ⇒ sqlx's default.
    pub connect_timeout_ms: Option<u64>,
}

/// A database connection pool. Sqlite gets its own variant so we can use
/// `SqliteConnectOptions::pragma()` — the only sqlx surface that
/// guarantees every connection in the pool starts in the requested
/// `journal_mode` / `synchronous` state. The `AnyPool` path stays for
/// postgres / mysql where pragmas don't apply.
pub enum Database {
    Any(AnyPool),
    Sqlite(WarmPool<sqlx::Sqlite>),
    /// Postgres gets a native `PgPool` rather than the `AnyPool`: the sqlx
    /// `Any` driver has a fixed type-mapping table and rejects `jsonb`
    /// (and other rich PG types) at the column-meta stage, before a single
    /// value is decoded. A native pool decodes `jsonb` straight to
    /// `serde_json::Value`.
    Postgres(WarmPool<sqlx::Postgres>),
    /// MySQL gets a native `MySqlPool` for the same reason: the `Any` driver's
    /// fixed type table can't represent `DATETIME` / `DECIMAL` and rejects them
    /// at the column-meta stage (`Any driver does not support MySql type
    /// Datetime`). The native pool decodes them via `time` / bigdecimal.
    MySql(WarmPool<sqlx::MySql>),
}

/// A single row result — columns as key-value pairs.
#[derive(Debug, Serialize, Deserialize)]
pub struct DbRow {
    /// The cells of one row, in the order the statement selected them.
    ///
    /// The name is shared rather than owned per row. Every row of a result set
    /// carries the same column names, so owning them per row allocated one
    /// `String` per cell — eight hundred thousand of them, holding a handful of
    /// distinct values, for a two hundred thousand row read of four columns.
    pub columns: Vec<(Arc<str>, serde_json::Value)>,
}

/// Result of an execute (INSERT/UPDATE/DELETE).
#[derive(Debug, Serialize, Deserialize)]
pub struct ExecResult {
    pub rows_affected: u64,
    /// Auto-increment id of the last inserted row — `lastInsertRowid` on SQLite,
    /// `last_insert_id` on MySQL. `None` on Postgres (use `RETURNING`) and on
    /// UPDATE/DELETE. Lucid returns `[insertId]` from an insert without
    /// `returning` on MySQL/SQLite.
    #[serde(default)]
    pub last_insert_id: Option<i64>,
}

/// How long [`connect_timed_out`] waits for the server's answer, at most.
const REFUSAL_PROBE: std::time::Duration = std::time::Duration::from_secs(2);

/// The error for a pool that could not open its first connections in time.
///
/// The pool retries what it deems a passing refusal (too many connections, a
/// server still starting, a refused port) until its deadline, then says only
/// that it timed out: the server's answer is lost. One connection opened
/// outside the pool gets that answer back.
async fn connect_timed_out<O>(options: &O, pool_min: u32, config: &DbConfig) -> String
where
    O: sqlx::ConnectOptions,
    O::Connection: Sized,
{
    let waited = config.connect_timeout_ms.unwrap_or(30_000);
    let probe = REFUSAL_PROBE.min(std::time::Duration::from_millis(waited));
    let reason = match tokio::time::timeout(probe, options.connect()).await {
        Ok(Err(error)) => format!("the last attempt failed with: {error}"),
        Ok(Ok(connection)) => {
            let _ = sqlx::Connection::close(connection).await;
            "the server accepts connections now: it was still starting, or at its connection limit"
                .to_string()
        }
        Err(_) => "the server did not answer".to_string(),
    };
    codes::coded(
        codes::CONNECTION_FAILED,
        format!(
            "Database connection failed: the pool could not open its {pool_min} connection(s) \
             within {waited}ms: {reason}"
        ),
    )
}

impl Database {
    /// Connect to a database. Auto-detects driver from URL scheme.
    /// Supports: `sqlite:`, `postgres://`, `mysql://`.
    ///
    /// `pool_min` / `pool_max` are honoured (previously silently ignored — the
    /// default pool of 10 broke in-memory SQLite tests because each connection
    /// got its own isolated memory DB). When unset, defaults are 1 / 10.
    ///
    /// For sqlite URLs, `sqlite_pragmas` is threaded into
    /// `SqliteConnectOptions::pragma()` so every connection in the pool
    /// opens with the requested `journal_mode` / `synchronous` /
    /// `foreign_keys` / etc. state. This is the only sqlx surface that
    /// guarantees the pragma actually lands — running PRAGMA from the
    /// query path can silently no-op when another pooled connection
    /// holds the journal in a different mode.
    pub async fn connect(config: &DbConfig) -> Result<Self, String> {
        // Before the retry loop: a refused `sslmode` is configuration, and no
        // number of attempts changes it. The warning is said once, not once
        // per attempt.
        let postgres = if is_postgres_url(&config.url) {
            let env = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
            let (options, warning) = postgres_options(&config.url, &env)?;
            if let Some(warning) = warning {
                eprintln!("[atlas] {warning}");
            }
            Some(options)
        } else {
            None
        };
        if is_mysql_url(&config.url) {
            let (_, warning) = mysql_options(&config.url)?;
            if let Some(warning) = warning {
                eprintln!("[atlas] {warning}");
            }
        }
        let retries = config.connect_retries.unwrap_or(0);
        let base_backoff = config.connect_backoff_ms.unwrap_or(200);
        let mut attempt: u32 = 0;
        loop {
            match Self::try_connect(config, postgres.as_ref()).await {
                Ok(db) => return Ok(db),
                Err(err) => {
                    if attempt >= retries {
                        return Err(err);
                    }
                    // Exponential backoff: base * 2^attempt, capped at 30s.
                    // `attempt` is clamped before the shift so it can't overflow,
                    // and `saturating_mul` guards a large base.
                    let shift = attempt.min(20);
                    let delay = base_backoff.saturating_mul(1u64 << shift).min(30_000);
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    attempt += 1;
                }
            }
        }
    }

    /// A single connection attempt. `connect` wraps this with optional
    /// retry + exponential backoff (`connect_retries` / `connect_backoff_ms`).
    async fn try_connect(
        config: &DbConfig,
        postgres: Option<&PgConnectOptions>,
    ) -> Result<Self, String> {
        let pool_min = config.pool_min.unwrap_or(1);
        let pool_max = config.pool_max.unwrap_or(10);

        if is_sqlite_url(&config.url) {
            let sqlite_url = strip_sqlite_scheme(&config.url);
            let mut opts = SqliteConnectOptions::from_str(sqlite_url)
                .map_err(|e| {
                    codes::coded(
                        codes::INVALID_CONNECTION_CONFIG,
                        format!("Invalid sqlite URL: {e}"),
                    )
                })?
                // Sqlite refuses to write to a file that doesn't yet exist
                // unless we ask for it. Matches what apps expect for the
                // first run on a fresh checkout.
                .create_if_missing(true);

            if let Some(pragmas) = &config.sqlite_pragmas {
                for (key, value) in pragmas {
                    // sqlx models a handful of common pragmas as typed
                    // setters (journal_mode, synchronous, foreign_keys,
                    // auto_vacuum). Calling `.pragma()` for those is a
                    // SILENT no-op — sqlx ignores it in favour of the
                    // typed slot. Route them through the typed API so
                    // the value actually lands on every connection.
                    let k_lower = key.to_ascii_lowercase();
                    let v_lower = value.to_ascii_lowercase();
                    opts = match k_lower.as_str() {
                        "journal_mode" => {
                            let mode = match v_lower.as_str() {
                                "wal" => SqliteJournalMode::Wal,
                                "delete" => SqliteJournalMode::Delete,
                                "truncate" => SqliteJournalMode::Truncate,
                                "persist" => SqliteJournalMode::Persist,
                                "memory" => SqliteJournalMode::Memory,
                                "off" => SqliteJournalMode::Off,
                                _ => {
                                    return Err(format!(
                                        "{}: Unsupported journal_mode value: {}",
                                        codes::INVALID_PRAGMA,
                                        value
                                    ))
                                }
                            };
                            opts.journal_mode(mode)
                        }
                        "synchronous" => {
                            let sync = match v_lower.as_str() {
                                "off" | "0" => SqliteSynchronous::Off,
                                "normal" | "1" => SqliteSynchronous::Normal,
                                "full" | "2" => SqliteSynchronous::Full,
                                "extra" | "3" => SqliteSynchronous::Extra,
                                _ => {
                                    return Err(format!(
                                        "{}: Unsupported synchronous value: {}",
                                        codes::INVALID_PRAGMA,
                                        value
                                    ))
                                }
                            };
                            opts.synchronous(sync)
                        }
                        "foreign_keys" => {
                            let on = matches!(v_lower.as_str(), "on" | "1" | "true");
                            opts.foreign_keys(on)
                        }
                        "auto_vacuum" => {
                            let av = match v_lower.as_str() {
                                "none" | "0" => SqliteAutoVacuum::None,
                                "full" | "1" => SqliteAutoVacuum::Full,
                                "incremental" | "2" => SqliteAutoVacuum::Incremental,
                                _ => {
                                    return Err(format!(
                                        "{}: Unsupported auto_vacuum value: {}",
                                        codes::INVALID_PRAGMA,
                                        value
                                    ))
                                }
                            };
                            opts.auto_vacuum(av)
                        }
                        _ => opts.pragma(key.clone(), value.clone()),
                    };
                }
            }

            let mut builder = SqlitePoolOptions::new()
                .min_connections(pool_min)
                .max_connections(pool_max);
            if let Some(ms) = config.connect_timeout_ms {
                builder = builder.acquire_timeout(std::time::Duration::from_millis(ms));
            }
            let pool = builder
                .connect_with(opts)
                .await
                .map_err(|e| codes::driver_error("Database connection failed", &e))?;
            return Ok(Self::Sqlite(WarmPool::new(pool)));
        }

        if let Some(options) = postgres {
            let mut builder = PgPoolOptions::new()
                .min_connections(pool_min)
                .max_connections(pool_max);
            if let Some(ms) = config.connect_timeout_ms {
                builder = builder.acquire_timeout(std::time::Duration::from_millis(ms));
            }
            let pool = match builder.connect_with(options.clone()).await {
                Ok(pool) => pool,
                Err(sqlx::Error::PoolTimedOut) => {
                    return Err(connect_timed_out(options, pool_min, config).await);
                }
                Err(e) => return Err(codes::driver_error("Database connection failed", &e)),
            };
            return Ok(Self::Postgres(WarmPool::new(pool)));
        }

        if is_mysql_url(&config.url) {
            let mut builder = MySqlPoolOptions::new()
                .min_connections(pool_min)
                .max_connections(pool_max);
            if let Some(ms) = config.connect_timeout_ms {
                builder = builder.acquire_timeout(std::time::Duration::from_millis(ms));
            }
            let options = mysql_options(&config.url)?.0;
            let pool = match builder.connect_with(options.clone()).await {
                Ok(pool) => pool,
                Err(sqlx::Error::PoolTimedOut) => {
                    return Err(connect_timed_out(&options, pool_min, config).await);
                }
                Err(e) => return Err(codes::driver_error("Database connection failed", &e)),
            };
            return Ok(Self::MySql(WarmPool::new(pool)));
        }

        sqlx::any::install_default_drivers();
        let url = config.url.parse().map_err(|e| {
            codes::coded(
                codes::INVALID_CONNECTION_CONFIG,
                format!("Invalid DB URL: {e}"),
            )
        })?;
        let mut builder = AnyPoolOptions::new()
            .min_connections(pool_min)
            .max_connections(pool_max);
        if let Some(ms) = config.connect_timeout_ms {
            builder = builder.acquire_timeout(std::time::Duration::from_millis(ms));
        }
        let pool = builder
            .connect_with(url)
            .await
            .map_err(|e| codes::driver_error("Database connection failed", &e))?;
        Ok(Self::Any(pool))
    }

    /// Execute a query that returns rows (SELECT).
    pub async fn query(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<Vec<DbRow>, String> {
        match self {
            Self::Any(pool) => {
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_param(q, param);
                }
                let rows = q
                    .fetch_all(pool)
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                rows_to_dbrows(&rows, row_to_dbrow)
            }
            Self::Sqlite(pool) => {
                let mut conn = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_sqlite_param(q, param);
                }
                let rows = q
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                conn.keep_warm();
                rows_to_dbrows(&rows, sqlite_row_to_dbrow)
            }
            Self::Postgres(pool) => {
                // One connection for both steps: the inferred-type probe warms
                // sqlx's per-connection statement cache, and the execution must
                // reuse that very statement.
                let mut conn = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Acquire failed", &e))?;
                let types = pg_param_types(&mut *conn, sql, params.len())
                    .await
                    .unwrap_or_default();
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for (i, param) in params.iter().enumerate() {
                    q = bind_pg_param(q, param, types.get(i).map(String::as_str), i)?;
                }
                let rows = q
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                conn.keep_warm();
                rows_to_dbrows(&rows, pg_row_to_dbrow)
            }
            Self::MySql(pool) => {
                let mut conn = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_mysql_param(q, param);
                }
                let rows = q
                    .fetch_all(&mut *conn)
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                conn.keep_warm();
                rows_to_dbrows(&rows, mysql_row_to_dbrow)
            }
        }
    }

    /// Execute a statement (INSERT/UPDATE/DELETE).
    pub async fn execute(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<ExecResult, String> {
        match self {
            Self::Any(pool) => {
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_param(q, param);
                }
                let result = q
                    .execute(pool)
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                Ok(ExecResult {
                    rows_affected: result.rows_affected(),
                    last_insert_id: None,
                })
            }
            Self::Sqlite(pool) => {
                let mut conn = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_sqlite_param(q, param);
                }
                let result = q
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                conn.keep_warm();
                Ok(ExecResult {
                    rows_affected: result.rows_affected(),
                    last_insert_id: Some(result.last_insert_rowid()),
                })
            }
            Self::Postgres(pool) => {
                let mut conn = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Acquire failed", &e))?;
                let types = pg_param_types(&mut *conn, sql, params.len())
                    .await
                    .unwrap_or_default();
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for (i, param) in params.iter().enumerate() {
                    q = bind_pg_param(q, param, types.get(i).map(String::as_str), i)?;
                }
                let result = q
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                conn.keep_warm();
                Ok(ExecResult {
                    rows_affected: result.rows_affected(),
                    last_insert_id: None,
                })
            }
            Self::MySql(pool) => {
                let mut conn = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_mysql_param(q, param);
                }
                let result = q
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                conn.keep_warm();
                Ok(ExecResult {
                    rows_affected: result.rows_affected(),
                    last_insert_id: Some(result.last_insert_id() as i64),
                })
            }
        }
    }

    /// Like {@link query} but with a SERVER-SIDE statement timeout (Lucid
    /// `timeout(ms, { cancel: true })`): Postgres `statement_timeout`, MySQL
    /// `max_execution_time` (SELECT only), set on a pinned connection and put
    /// back to the value it had before release (see `pg_restore_statement_timeout`).
    /// SQLite has no server timeout — runs normally (the caller's client-side
    /// race still applies).
    pub async fn query_timed(
        &self,
        sql: &str,
        params: &[serde_json::Value],
        timeout_ms: u32,
    ) -> Result<Vec<DbRow>, String> {
        match self {
            Self::Postgres(pool) => {
                let (mut conn, _permit) = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Acquire failed", &e))?
                    .into_parts();
                let previous = pg_set_statement_timeout(&mut conn, timeout_ms).await?;
                let res = async {
                    let types = pg_param_types(&mut *conn, sql, params.len())
                        .await
                        .unwrap_or_default();
                    let mut q = sqlx::query(AssertSqlSafe(sql));
                    for (i, param) in params.iter().enumerate() {
                        q = bind_pg_param(q, param, types.get(i).map(String::as_str), i)?;
                    }
                    q.fetch_all(&mut *conn)
                        .await
                        .map_err(|e| codes::driver_error("Query failed", &e))
                }
                .await;
                // Put the session value back whether the query succeeded or the
                // server cancelled it (SQLSTATE 57014).
                pg_restore_statement_timeout(conn, &previous).await;
                let rows = res?;
                rows_to_dbrows(&rows, pg_row_to_dbrow)
            }
            Self::MySql(pool) => {
                // `max_execution_time` (session var) aborts read-only SELECTs after
                // the deadline. Unlike the `MAX_EXECUTION_TIME` optimizer hint, it is
                // honored under sqlx's binary prepared-statement protocol (the hint is
                // not — MySQL bug #79812). Applied on a dedicated connection and reset
                // before release, so it never leaks to the next borrower.
                let (mut conn, _permit) = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Acquire failed", &e))?
                    .into_parts();
                let previous: i64 =
                    sqlx::query_scalar("SELECT CAST(@@SESSION.max_execution_time AS SIGNED)")
                        .fetch_one(&mut *conn)
                        .await
                        .map_err(|e| codes::driver_error("Read max_execution_time failed", &e))?;
                sqlx::query(AssertSqlSafe(format!(
                    "SET SESSION max_execution_time = {timeout_ms}"
                )))
                .execute(&mut *conn)
                .await
                .map_err(|e| codes::driver_error("Set max_execution_time failed", &e))?;
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_mysql_param(q, param);
                }
                let res = q.fetch_all(&mut *conn).await;
                // Back to the value the session had (the global default, or
                // what it set itself), not to 0, which would switch off a
                // limit the server was configured with.
                let restored = sqlx::query(AssertSqlSafe(format!(
                    "SET SESSION max_execution_time = {previous}"
                )))
                .execute(&mut *conn)
                .await;
                if restored.is_err() {
                    // A connection whose timeout is unknown never goes back to
                    // the pool.
                    let _ = conn.close().await;
                }
                let rows = res.map_err(|e| codes::driver_error("Query failed", &e))?;
                rows_to_dbrows(&rows, mysql_row_to_dbrow)
            }
            _ => self.query(sql, params).await,
        }
    }

    /// Like {@link execute} but with a server-side statement timeout — Postgres
    /// `statement_timeout` (all statements); MySQL has no per-statement timeout
    /// for writes, so it runs normally (the client race still applies).
    pub async fn execute_timed(
        &self,
        sql: &str,
        params: &[serde_json::Value],
        timeout_ms: u32,
    ) -> Result<ExecResult, String> {
        match self {
            Self::Postgres(pool) => {
                let (mut conn, _permit) = pool
                    .acquire()
                    .await
                    .map_err(|e| codes::driver_error("Acquire failed", &e))?
                    .into_parts();
                let previous = pg_set_statement_timeout(&mut conn, timeout_ms).await?;
                let res = async {
                    let types = pg_param_types(&mut *conn, sql, params.len())
                        .await
                        .unwrap_or_default();
                    let mut q = sqlx::query(AssertSqlSafe(sql));
                    for (i, param) in params.iter().enumerate() {
                        q = bind_pg_param(q, param, types.get(i).map(String::as_str), i)?;
                    }
                    q.execute(&mut *conn)
                        .await
                        .map_err(|e| codes::driver_error("Execute failed", &e))
                }
                .await;
                pg_restore_statement_timeout(conn, &previous).await;
                let result = res?;
                Ok(ExecResult {
                    rows_affected: result.rows_affected(),
                    last_insert_id: None,
                })
            }
            _ => self.execute(sql, params).await,
        }
    }

    /// Execute a batch of `(sql, params)` pairs atomically inside a single
    /// sqlx transaction. Either every statement commits or none do.
    ///
    /// Used by MigrationRunner to wrap a migration's `up()` / `down()` SQL
    /// together with the corresponding `_migrations` bookkeeping row — so a
    /// mid-migration failure cannot leave the schema and the tracking table
    /// in an inconsistent state.
    pub async fn run_in_transaction(
        &self,
        statements: &[(String, Vec<serde_json::Value>)],
    ) -> Result<u64, String> {
        match self {
            Self::Any(pool) => {
                let mut tx = pool
                    .begin()
                    .await
                    .map_err(|e| codes::driver_error("BEGIN failed", &e))?;
                let mut total: u64 = 0;
                for (sql, params) in statements {
                    let mut q = sqlx::query(AssertSqlSafe(sql.as_str()));
                    for param in params {
                        q = bind_param(q, param);
                    }
                    let result = q.execute(&mut *tx).await.map_err(|e| {
                        codes::driver_error(
                            &format!("Transaction aborted on '{}'", truncate(sql, 80)),
                            &e,
                        )
                    })?;
                    total += result.rows_affected();
                }
                tx.commit()
                    .await
                    .map_err(|e| codes::driver_error("COMMIT failed", &e))?;
                Ok(total)
            }
            Self::Sqlite(pool) => {
                let mut tx = begin_sqlite(pool).await?;
                let mut total: u64 = 0;
                for (sql, params) in statements {
                    let mut q = sqlx::query(AssertSqlSafe(sql.as_str()));
                    for param in params {
                        q = bind_sqlite_param(q, param);
                    }
                    let result = q.execute(tx.conn()).await.map_err(|e| {
                        codes::driver_error(
                            &format!("Transaction aborted on '{}'", truncate(sql, 80)),
                            &e,
                        )
                    })?;
                    total += result.rows_affected();
                }
                tx.commit()
                    .await
                    .map_err(|e| codes::driver_error("COMMIT failed", &e))?;
                Ok(total)
            }
            Self::Postgres(pool) => {
                let mut tx = pool
                    .begin(None)
                    .await
                    .map_err(|e| codes::driver_error("BEGIN failed", &e))?;
                let mut total: u64 = 0;
                for (sql, params) in statements {
                    let types =
                        pg_param_types(tx.conn(), sql, params.len())
                            .await
                            .map_err(|e| {
                                codes::driver_error(
                                    &format!("Transaction aborted on '{}'", truncate(sql, 80)),
                                    &e,
                                )
                            })?;
                    let mut q = sqlx::query(AssertSqlSafe(sql.as_str()));
                    for (i, param) in params.iter().enumerate() {
                        q = bind_pg_param(q, param, types.get(i).map(String::as_str), i)?;
                    }
                    let result = q.execute(tx.conn()).await.map_err(|e| {
                        codes::driver_error(
                            &format!("Transaction aborted on '{}'", truncate(sql, 80)),
                            &e,
                        )
                    })?;
                    total += result.rows_affected();
                }
                tx.commit()
                    .await
                    .map_err(|e| codes::driver_error("COMMIT failed", &e))?;
                Ok(total)
            }
            Self::MySql(pool) => {
                let mut tx = pool
                    .begin(None)
                    .await
                    .map_err(|e| codes::driver_error("BEGIN failed", &e))?;
                let mut total: u64 = 0;
                for (sql, params) in statements {
                    let mut q = sqlx::query(AssertSqlSafe(sql.as_str()));
                    for param in params {
                        q = bind_mysql_param(q, param);
                    }
                    let result = q.execute(tx.conn()).await.map_err(|e| {
                        codes::driver_error(
                            &format!("Transaction aborted on '{}'", truncate(sql, 80)),
                            &e,
                        )
                    })?;
                    total += result.rows_affected();
                }
                tx.commit()
                    .await
                    .map_err(|e| codes::driver_error("COMMIT failed", &e))?;
                Ok(total)
            }
        }
    }

    /// Close the pool.
    pub async fn close(&self) {
        match self {
            Self::Any(p) => p.close().await,
            Self::Sqlite(p) => p.close().await,
            Self::Postgres(p) => p.close().await,
            Self::MySql(p) => p.close().await,
        }
    }

    /// Health check.
    pub async fn ping(&self) -> Result<(), String> {
        match self {
            Self::Any(p) => p
                .acquire()
                .await
                .map_err(|e| codes::driver_error("Ping failed", &e))
                .map(|_| ()),
            Self::Sqlite(p) => ping_pool(p).await,
            Self::Postgres(p) => ping_pool(p).await,
            Self::MySql(p) => ping_pool(p).await,
        }
    }

    /// Get pool size info.
    pub fn pool_size(&self) -> u32 {
        match self {
            Self::Any(p) => p.size(),
            Self::Sqlite(p) => p.pool().size(),
            Self::Postgres(p) => p.pool().size(),
            Self::MySql(p) => p.pool().size(),
        }
    }

    /// A dedicated `LISTEN` connection, outside the pool. PostgreSQL only.
    pub async fn listener(&self) -> Result<Listener, String> {
        match self {
            Self::Postgres(p) => Listener::open(p.pool()).await,
            _ => Err(
                "E_ATLAS_LISTEN_UNSUPPORTED: LISTEN / NOTIFY is a PostgreSQL feature".to_string(),
            ),
        }
    }

    /// Open an INTERACTIVE transaction pinned to ONE pooled connection.
    ///
    /// Unlike [`run_in_transaction`](Self::run_in_transaction) (atomic but
    /// non-interactive — it can't read-then-decide-then-write), this returns a
    /// handle that holds its connection: every `query`/`execute` runs on the
    /// SAME connection, and the connection only returns to the pool on
    /// `commit`/`rollback`. Pulling `BEGIN`/`COMMIT` through the pool (a
    /// different connection per call) is NOT a transaction — it scatters
    /// statements across connections and can strand a row lock on an idle
    /// pooled connection, poisoning the pool until `acquire_timeout`.
    ///
    /// `isolation` mirrors Lucid's `isolationLevel` option — one of
    /// `read uncommitted` / `read committed` / `repeatable read` /
    /// `serializable`. Set when the transaction starts, as knex does: on
    /// Postgres `BEGIN ISOLATION LEVEL ...`; on MySQL `SET TRANSACTION
    /// ISOLATION LEVEL ...` sent BEFORE `BEGIN` in the same round trip (MySQL
    /// refuses it inside an open transaction, error 1568, and without the
    /// SESSION keyword it only covers the next transaction, so it never leaks
    /// to the pooled connection's later work). Ignored on SQLite (serializable
    /// by default, no such statement — same as Lucid).
    pub async fn begin(&self, isolation: Option<&str>) -> Result<DbTransaction, String> {
        let iso_sql = match isolation {
            Some(level) => Some(isolation_sql(level)?),
            None => None,
        };
        match self {
            Self::Any(p) => {
                let mut tx = DbTransaction::Any(
                    p.begin()
                        .await
                        .map_err(|e| codes::driver_error("BEGIN failed", &e))?,
                );
                if let Some(sql) = iso_sql {
                    apply_isolation(&mut tx, sql).await?;
                }
                Ok(tx)
            }
            Self::Sqlite(p) => Ok(DbTransaction::Sqlite(begin_sqlite(p).await?)),
            Self::Postgres(p) => {
                // `level` is one of the fixed keywords of `isolation_sql`.
                let tx = match iso_sql {
                    Some(level) => {
                        let begin = AssertSqlSafe(format!("BEGIN ISOLATION LEVEL {level}"));
                        p.begin(Some(begin.into_sql_str())).await
                    }
                    None => p.begin(None).await,
                };
                Ok(DbTransaction::Postgres {
                    tx: tx.map_err(|e| codes::driver_error("BEGIN failed", &e))?,
                    aborted: false,
                })
            }
            Self::MySql(p) => {
                // `level` is one of the fixed keywords of `isolation_sql`. The
                // connection allows several statements per query.
                let tx = match iso_sql {
                    Some(level) => {
                        let begin = AssertSqlSafe(format!(
                            "SET TRANSACTION ISOLATION LEVEL {level}; BEGIN"
                        ));
                        p.begin(Some(begin.into_sql_str())).await
                    }
                    None => p.begin(None).await,
                };
                Ok(DbTransaction::MySql(
                    tx.map_err(|e| codes::driver_error("BEGIN failed", &e))?,
                ))
            }
        }
    }
}

/// Ask the server for an answer: a connection used a moment ago is lent without
/// a test, so borrowing one proves nothing by itself.
async fn ping_pool<DB: sqlx::Database>(pool: &WarmPool<DB>) -> Result<(), String> {
    let failed = |e| codes::driver_error("Ping failed", &e);
    let mut conn = pool.acquire().await.map_err(failed)?;
    sqlx::Connection::ping(&mut *conn).await.map_err(failed)?;
    conn.keep_warm();
    Ok(())
}

/// Open a SQLite transaction that holds the write lock from its start.
///
/// A plain `BEGIN` takes its snapshot at the first read and asks for the write
/// lock at the first write. If another connection wrote in between, SQLite
/// refuses that write at once: waiting cannot refresh a snapshot, so
/// `busy_timeout` has no effect. `BEGIN IMMEDIATE` asks for the lock up front,
/// where `busy_timeout` does make it wait its turn.
///
/// A connection that may only read (`query_only`) has no write lock to take and
/// gets a plain `BEGIN`.
async fn begin_sqlite(
    pool: &WarmPool<sqlx::Sqlite>,
) -> Result<PinnedTransaction<sqlx::Sqlite>, String> {
    let immediate = "BEGIN IMMEDIATE".into_sql_str();
    let tx = match pool.begin(Some(immediate)).await {
        Err(e) if is_sqlite_readonly(&e) => pool.begin(None).await,
        opened => opened,
    };
    tx.map_err(|e| codes::driver_error("BEGIN failed", &e))
}

/// Whether SQLite refused with `SQLITE_READONLY` (8) or one of its extended
/// codes, which keep the primary code in their low byte.
fn is_sqlite_readonly(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .and_then(|code| code.parse::<i32>().ok())
        .is_some_and(|code| code & 0xff == 8)
}

/// Map Lucid's isolation-level names to validated SQL keywords. Returning a
/// fixed `&'static str` (never the caller's string) keeps the value safe to
/// interpolate into `SET TRANSACTION ISOLATION LEVEL`.
fn isolation_sql(level: &str) -> Result<&'static str, String> {
    match level.trim().to_ascii_lowercase().as_str() {
        "read uncommitted" => Ok("READ UNCOMMITTED"),
        "read committed" => Ok("READ COMMITTED"),
        "repeatable read" => Ok("REPEATABLE READ"),
        "serializable" => Ok("SERIALIZABLE"),
        other => Err(format!(
            "{}: Unknown isolation level '{}' (expected: read uncommitted | read committed | repeatable read | serializable)",
            codes::INVALID_ISOLATION_LEVEL,
            other
        )),
    }
}

/// Apply the isolation level as the first statement of a fresh transaction,
/// for the `Any` driver only, whose dialect is not known here. `level_sql` is
/// one of the fixed keywords from [`isolation_sql`].
async fn apply_isolation(tx: &mut DbTransaction, level_sql: &str) -> Result<(), String> {
    tx.execute(
        &format!("SET TRANSACTION ISOLATION LEVEL {}", level_sql),
        &[],
    )
    .await
    .map(|_| ())
}

/// SAVEPOINT / RELEASE SAVEPOINT / ROLLBACK TO — never carry bind params.
fn is_savepoint_stmt(sql: &str) -> bool {
    let s = sql.trim_start().to_ascii_uppercase();
    s.starts_with("SAVEPOINT ")
        || s.starts_with("RELEASE SAVEPOINT ")
        || s.starts_with("ROLLBACK TO ")
}

/// An interactive transaction pinned to a single pooled connection, created by
/// [`Database::begin`]. `query`/`execute` run on that one connection;
/// `commit`/`rollback` consume the handle and release the connection back to
/// the pool. Held across NAPI calls so TS can read-then-decide-then-write
/// atomically (gap-free numbering, multi-statement create/update/delete).
pub enum DbTransaction {
    Any(sqlx::Transaction<'static, sqlx::Any>),
    Sqlite(PinnedTransaction<sqlx::Sqlite>),
    Postgres {
        tx: PinnedTransaction<sqlx::Postgres>,
        /// Whether a statement failed on the server since the last one that
        /// succeeded. PostgreSQL then aborts the whole transaction: every
        /// statement but `ROLLBACK [TO SAVEPOINT]` is refused, and `COMMIT`
        /// is answered by a `ROLLBACK` with no error, which sqlx cannot tell
        /// from a commit. A later success (a `ROLLBACK TO SAVEPOINT`) means
        /// the transaction is usable again.
        aborted: bool,
    },
    MySql(PinnedTransaction<sqlx::MySql>),
}

/// Record on `aborted` whether a PostgreSQL statement left its transaction
/// aborted: an error the server sent does, a client-side one (a parameter
/// that cannot be encoded, never sent) does not, a success clears it.
fn track_pg_abort<T>(aborted: &mut bool, result: &Result<T, sqlx::Error>) {
    match result {
        Ok(_) => *aborted = false,
        Err(sqlx::Error::Database(_)) => *aborted = true,
        Err(_) => {}
    }
}

impl DbTransaction {
    /// Run a SELECT on the pinned connection.
    pub async fn query(
        &mut self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<Vec<DbRow>, String> {
        match self {
            Self::Any(tx) => {
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_param(q, param);
                }
                let rows = q
                    .fetch_all(&mut **tx)
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                rows_to_dbrows(&rows, row_to_dbrow)
            }
            Self::Sqlite(tx) => {
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_sqlite_param(q, param);
                }
                let rows = q
                    .fetch_all(tx.conn())
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                rows_to_dbrows(&rows, sqlite_row_to_dbrow)
            }
            Self::Postgres { tx, aborted } => {
                let types = pg_param_types(tx.conn(), sql, params.len()).await;
                // Only a failure says something here: with no parameter
                // nothing is sent, so an `Ok` proves nothing.
                if matches!(types, Err(sqlx::Error::Database(_))) {
                    *aborted = true;
                }
                let types = types.map_err(|e| codes::driver_error("Query failed", &e))?;
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for (i, param) in params.iter().enumerate() {
                    q = bind_pg_param(q, param, types.get(i).map(String::as_str), i)?;
                }
                let rows = q.fetch_all(tx.conn()).await;
                track_pg_abort(aborted, &rows);
                let rows = rows.map_err(|e| codes::driver_error("Query failed", &e))?;
                rows_to_dbrows(&rows, pg_row_to_dbrow)
            }
            Self::MySql(tx) => {
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_mysql_param(q, param);
                }
                let rows = q
                    .fetch_all(tx.conn())
                    .await
                    .map_err(|e| codes::driver_error("Query failed", &e))?;
                rows_to_dbrows(&rows, mysql_row_to_dbrow)
            }
        }
    }

    /// Run an INSERT/UPDATE/DELETE on the pinned connection.
    pub async fn execute(
        &mut self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<ExecResult, String> {
        match self {
            Self::Any(tx) => {
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_param(q, param);
                }
                let r = q
                    .execute(&mut **tx)
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                Ok(ExecResult {
                    rows_affected: r.rows_affected(),
                    last_insert_id: None,
                })
            }
            Self::Sqlite(tx) => {
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_sqlite_param(q, param);
                }
                let r = q
                    .execute(tx.conn())
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                Ok(ExecResult {
                    rows_affected: r.rows_affected(),
                    last_insert_id: Some(r.last_insert_rowid()),
                })
            }
            Self::Postgres { tx, aborted } => {
                let types = pg_param_types(tx.conn(), sql, params.len()).await;
                // Only a failure says something here: with no parameter
                // nothing is sent, so an `Ok` proves nothing.
                if matches!(types, Err(sqlx::Error::Database(_))) {
                    *aborted = true;
                }
                let types = types.map_err(|e| codes::driver_error("Execute failed", &e))?;
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for (i, param) in params.iter().enumerate() {
                    q = bind_pg_param(q, param, types.get(i).map(String::as_str), i)?;
                }
                let r = q.execute(tx.conn()).await;
                track_pg_abort(aborted, &r);
                let r = r.map_err(|e| codes::driver_error("Execute failed", &e))?;
                Ok(ExecResult {
                    rows_affected: r.rows_affected(),
                    last_insert_id: None,
                })
            }
            Self::MySql(tx) => {
                let mut q = sqlx::query(AssertSqlSafe(sql));
                for param in params {
                    q = bind_mysql_param(q, param);
                }
                let r = q
                    .execute(tx.conn())
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                Ok(ExecResult {
                    rows_affected: r.rows_affected(),
                    last_insert_id: Some(r.last_insert_id() as i64),
                })
            }
        }
    }

    /// True when `sql` must run via the text (simple) protocol rather than a
    /// prepared statement: MySQL rejects SAVEPOINT-family statements over the
    /// binary prepared protocol (error 1295). SQLite/Postgres prepare them fine.
    pub fn wants_text_protocol(&self, sql: &str) -> bool {
        matches!(self, Self::MySql(_)) && is_savepoint_stmt(sql)
    }

    /// Execute a parameter-less statement via the text protocol. Its future is
    /// NOT `Send` (sqlx `raw_sql`), so callers must drive it WITHOUT `spawn` —
    /// the napi layer runs it under `block_in_place` + `block_on`. Only reached
    /// for {@link wants_text_protocol} statements (MySQL savepoints).
    pub async fn execute_text(&mut self, sql: &str) -> Result<ExecResult, String> {
        match self {
            Self::MySql(tx) => {
                let r = sqlx::raw_sql(AssertSqlSafe(sql))
                    .execute(tx.conn())
                    .await
                    .map_err(|e| codes::driver_error("Execute failed", &e))?;
                Ok(ExecResult {
                    rows_affected: r.rows_affected(),
                    last_insert_id: None,
                })
            }
            // Never reached (wants_text_protocol gates on MySql) — fall back safely.
            _ => self.execute(sql, &[]).await,
        }
    }

    /// Commit the transaction and release the connection back to the pool.
    pub async fn commit(self) -> Result<(), String> {
        match self {
            Self::Any(tx) => tx
                .commit()
                .await
                .map_err(|e| codes::driver_error("COMMIT failed", &e)),
            Self::Sqlite(tx) => tx
                .commit()
                .await
                .map_err(|e| codes::driver_error("COMMIT failed", &e)),
            // PostgreSQL would answer this COMMIT with a ROLLBACK and no
            // error, and the caller would take its writes for durable: roll
            // back and say so. Beyond Lucid and knex, which report success.
            Self::Postgres { tx, aborted: true } => {
                tx.rollback()
                    .await
                    .map_err(|e| codes::driver_error("ROLLBACK failed", &e))?;
                Err(codes::coded(
                    codes::TRANSACTION_ABORTED,
                    "a statement failed in this transaction, so PostgreSQL aborted it: it was rolled back, not committed",
                ))
            }
            Self::Postgres { tx, aborted: false } => tx
                .commit()
                .await
                .map_err(|e| codes::driver_error("COMMIT failed", &e)),
            Self::MySql(tx) => tx
                .commit()
                .await
                .map_err(|e| codes::driver_error("COMMIT failed", &e)),
        }
    }

    /// Roll back the transaction and release the connection back to the pool.
    pub async fn rollback(self) -> Result<(), String> {
        match self {
            Self::Any(tx) => tx
                .rollback()
                .await
                .map_err(|e| codes::driver_error("ROLLBACK failed", &e)),
            Self::Sqlite(tx) => tx
                .rollback()
                .await
                .map_err(|e| codes::driver_error("ROLLBACK failed", &e)),
            Self::Postgres { tx, .. } => tx
                .rollback()
                .await
                .map_err(|e| codes::driver_error("ROLLBACK failed", &e)),
            Self::MySql(tx) => tx
                .rollback()
                .await
                .map_err(|e| codes::driver_error("ROLLBACK failed", &e)),
        }
    }
}

fn is_sqlite_url(url: &str) -> bool {
    url.starts_with("sqlite:") || url.starts_with("sqlite://")
}

fn is_mysql_url(url: &str) -> bool {
    url.starts_with("mysql:") || url.starts_with("mariadb:")
}

fn is_postgres_url(url: &str) -> bool {
    url.starts_with("postgres:") || url.starts_with("postgresql:")
}

/// The connect options for a PostgreSQL URL, under atlas's TLS rule, and the
/// warning the chosen mode deserves.
///
/// TLS is opt-in. sqlx's own default is `prefer` — try TLS, fall back to
/// plaintext without a word — and with a TLS stack compiled in, that would
/// make whether a session is encrypted depend on what the server happens to
/// offer. So:
///
/// - no `sslmode` in the URL and no `PGSSLMODE`: `disable`, plaintext, which
///   is how every connection behaved before TLS was compiled in;
/// - `prefer` / `allow`: refused, they ARE the silent fallback;
/// - `require` / `verify-ca`: encrypted but the server's name is not checked,
///   accepted with a warning;
/// - `disable` / `verify-full`: accepted as written.
///
/// NAMED DEVIATION — node-postgres, under Lucid, also connects in plaintext
/// unless told otherwise, but has no mode that falls back, so there was
/// nothing to refuse there.
///
/// `env` reads the environment (`PGSSLMODE`, and the `PGSSL*` certificate
/// paths), which sqlx uses as its defaults. It is passed in, and the mode
/// applied here rather than left to sqlx, so the rule does not depend on the
/// process environment a test runs in.
fn postgres_options(
    url: &str,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<(PgConnectOptions, Option<String>), String> {
    let mut options = PgConnectOptions::from_str(url).map_err(|e| {
        codes::coded(
            codes::INVALID_CONNECTION_CONFIG,
            format!("Invalid PostgreSQL URL: {e}"),
        )
    })?;
    if !url_states_sslmode(url) {
        options = match env("PGSSLMODE").as_deref() {
            None => options.ssl_mode(PgSslMode::Disable),
            Some(raw) => options.ssl_mode(PgSslMode::from_str(raw).map_err(|e| {
                codes::coded(
                    codes::INVALID_CONNECTION_CONFIG,
                    format!("Invalid PGSSLMODE: {e}"),
                )
            })?),
        };
    }
    let falls_back = |mode: &str| {
        format!(
            "E_ATLAS_INSECURE_SSLMODE: sslmode={mode} falls back to plaintext without saying so. \
             Write sslmode=disable for a plaintext connection, or sslmode=verify-full \
             (with sslrootcert) to require TLS and check the server."
        )
    };
    let warning = match options.get_ssl_mode() {
        PgSslMode::Disable | PgSslMode::VerifyFull => None,
        PgSslMode::Prefer => return Err(falls_back("prefer")),
        PgSslMode::Allow => return Err(falls_back("allow")),
        PgSslMode::Require | PgSslMode::VerifyCa => Some(
            "this PostgreSQL connection is encrypted, but the server's certificate is not \
             checked against its name. Use sslmode=verify-full to check it."
                .to_string(),
        ),
    };
    if !matches!(options.get_ssl_mode(), PgSslMode::Disable) {
        check_tls_files(url, env)?;
    }
    Ok((options, warning))
}

/// Read every certificate file the connection names, before the first attempt.
///
/// sqlx reads them during the handshake and says only "No such file or
/// directory", or "no keys found pem file" for an encrypted key, without
/// naming the file. The paths stay with sqlx afterwards, which reads them
/// again for each new connection, so a renewed certificate is picked up
/// without a restart.
fn check_tls_files(url: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<(), String> {
    let pairs: Vec<(String, String)> = url::Url::parse(url)
        .map(|parsed| parsed.query_pairs().into_owned().collect())
        .unwrap_or_default();
    // The spellings sqlx accepts, and the variable it falls back to.
    let files: [(&str, &[&str], &str); 3] = [
        (
            "root certificate",
            &["sslrootcert", "ssl-root-cert", "ssl-ca"],
            "PGSSLROOTCERT",
        ),
        ("client certificate", &["sslcert", "ssl-cert"], "PGSSLCERT"),
        ("client key", &["sslkey", "ssl-key"], "PGSSLKEY"),
    ];
    for (label, keys, variable) in files {
        let path = pairs
            .iter()
            .rev()
            .find(|(key, _)| keys.contains(&key.as_str()))
            .map(|(_, value)| value.clone())
            .or_else(|| env(variable));
        let Some(path) = path else { continue };
        let pem = std::fs::read_to_string(&path).map_err(|e| {
            codes::coded(
                codes::INVALID_CONNECTION_CONFIG,
                format!("Cannot read the TLS {label} {path}: {e}"),
            )
        })?;
        if !pem.contains("-----BEGIN ") {
            return Err(codes::coded(
                codes::INVALID_CONNECTION_CONFIG,
                format!("The TLS {label} {path} is not a PEM file"),
            ));
        }
        if label == "client key" && pem.contains("ENCRYPTED") {
            return Err(format!(
                "{}: The TLS client key {path} is encrypted, and atlas cannot read an encrypted key. \
                 Store it decrypted, readable by this process only: \
                 openssl pkey -in {path} -out <decrypted key>",
                codes::INVALID_CONNECTION_CONFIG
            ));
        }
    }
    Ok(())
}

/// The connect options for a MySQL URL: plaintext unless the URL asks for TLS,
/// under the same TLS rule as PostgreSQL, and the warning the mode deserves.
///
/// sqlx's default is `PREFERRED`, which with a TLS stack compiled in would
/// encrypt whenever the server offers it — MySQL 8 does out of the box — and
/// fall back to plaintext otherwise. TLS is opt-in here as it is for
/// PostgreSQL: a URL naming no `ssl-mode` connects as it did before.
///
/// - `PREFERRED`: refused, it IS the silent fallback (an active attacker strips
///   TLS and reads the credentials);
/// - `REQUIRED` / `VERIFY_CA`: encrypted but the server's name is not
///   checked, accepted with a warning;
/// - `DISABLED` / `VERIFY_IDENTITY`: accepted as written.
///
/// NAMED DEVIATION — mysql2, under Lucid, takes its `ssl` options as given;
/// this is atlas's own hardening, one rule for both network dialects.
fn mysql_options(url: &str) -> Result<(MySqlConnectOptions, Option<String>), String> {
    let options = MySqlConnectOptions::from_str(url).map_err(|e| {
        codes::coded(
            codes::INVALID_CONNECTION_CONFIG,
            format!("Invalid MySQL URL: {e}"),
        )
    })?;
    if !url_states_sslmode(url) {
        return Ok((options.ssl_mode(MySqlSslMode::Disabled), None));
    }
    let warning = match options.get_ssl_mode() {
        MySqlSslMode::Disabled | MySqlSslMode::VerifyIdentity => None,
        MySqlSslMode::Preferred => {
            return Err(
                "E_ATLAS_INSECURE_SSLMODE: ssl-mode=PREFERRED falls back to plaintext without \
                 saying so. Write ssl-mode=DISABLED for a plaintext connection, or \
                 ssl-mode=VERIFY_IDENTITY (with ssl-ca) to require TLS and check the server."
                    .to_string(),
            )
        }
        MySqlSslMode::Required | MySqlSslMode::VerifyCa => Some(
            "this MySQL connection is encrypted, but the server's certificate is not \
             checked against its name. Use ssl-mode=VERIFY_IDENTITY to check it."
                .to_string(),
        ),
    };
    if !matches!(options.get_ssl_mode(), MySqlSslMode::Disabled) {
        // No environment fallback: the PGSSL* variables are PostgreSQL's.
        check_tls_files(url, &|_| None)?;
    }
    Ok((options, warning))
}

/// Whether the URL itself names an SSL mode, under either spelling sqlx reads
/// (the same two for PostgreSQL and MySQL).
fn url_states_sslmode(url: &str) -> bool {
    let Some((_, query)) = url.split_once('?') else {
        return false;
    };
    query
        .split('&')
        .any(|pair| matches!(pair.split('=').next(), Some("sslmode" | "ssl-mode")))
}

/// `SqliteConnectOptions::from_str` accepts either the bare path or the
/// full `sqlite:...` URL. We strip the scheme so both styles end up the
/// same — and so `sqlite::memory:` keeps working.
fn strip_sqlite_scheme(url: &str) -> &str {
    if let Some(rest) = url.strip_prefix("sqlite://") {
        rest
    } else if let Some(rest) = url.strip_prefix("sqlite:") {
        rest
    } else {
        url
    }
}

/// The first `n` characters of `s`, for an error message. Cut on a character
/// boundary: slicing at byte `n` panicked inside a multi-byte character, and
/// the panic replaced the database's error with "task panicked".
fn truncate(s: &str, n: usize) -> String {
    match s.char_indices().nth(n) {
        Some((end, _)) => format!("{}...", &s[..end]),
        None => s.to_string(),
    }
}

/// JS `Number` holds integers exactly only within ±(2^53−1). i64/u64 values
/// beyond that are emitted as a JSON STRING so the JS side (`JSON.parse` → f64)
/// doesn't silently round them — mirroring the pg/mysql drivers, which return
/// bigints as strings. Values inside the safe range stay JSON numbers.
const JS_MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;

fn i64_to_json(v: i64) -> serde_json::Value {
    if !(-JS_MAX_SAFE_INTEGER..=JS_MAX_SAFE_INTEGER).contains(&v) {
        serde_json::Value::String(v.to_string())
    } else {
        serde_json::Value::from(v)
    }
}

fn u64_to_json(v: u64) -> serde_json::Value {
    if v > JS_MAX_SAFE_INTEGER as u64 {
        serde_json::Value::String(v.to_string())
    } else {
        serde_json::Value::from(v)
    }
}

/// A float as a JSON number; NaN and the infinities, which JSON cannot write,
/// become `null`.
fn f64_to_json(v: f64) -> serde_json::Value {
    serde_json::Number::from_f64(v)
        .map(serde_json::Value::Number)
        .unwrap_or(serde_json::Value::Null)
}

/// A decimal as a STRING, to keep arbitrary precision — an f64 would silently
/// truncate an 18+-digit decimal. `normalized()` drops the trailing zeros sqlx
/// pads in from Postgres's base-10000 NBASE grouping (raw `to_string()` of
/// `…789` yields `…7890`), so the JS decimal adapter consumes the exact value.
fn decimal_to_json(v: sqlx::types::BigDecimal) -> serde_json::Value {
    serde_json::Value::String(v.normalized().to_string())
}

/// Encode raw bytes (BLOB / BYTEA) as the napi envelope `{"$bytes": "<base64>"}`
/// so binary survives the JSON boundary; the TS reviver rebuilds a `Uint8Array`.
fn bytes_to_json(bytes: &[u8]) -> serde_json::Value {
    use base64::Engine;
    let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
    serde_json::json!({ "$bytes": b64 })
}

/// A recognized param envelope decoded from a JSON object. The TS side sends
/// `BigInt` as `{"$bigint": "123"}` and `Uint8Array`/`Buffer` as
/// `{"$bytes": "<base64>"}` — neither survives a plain `JSON.stringify` — and
/// escapes a data object of the same shape as `{"$json": <object>}`.
enum EnvelopeBind<'a> {
    BigInt(i64),
    Bytes(Vec<u8>),
    Text(String),
    /// A data object that only looked like an envelope: bound as the JSON
    /// it is, exactly as any other object.
    Json(&'a serde_json::Value),
}

/// The keys the boundary reserves for its envelopes.
const ENVELOPE_KEYS: [&str; 3] = ["$bigint", "$bytes", "$json"];

/// Whether `value` has an envelope's shape: an object with one reserved key.
fn is_envelope_shaped(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(map) => {
            map.len() == 1 && map.keys().all(|k| ENVELOPE_KEYS.contains(&k.as_str()))
        }
        _ => false,
    }
}

/// A JSON cell as the boundary sends it: a document with an envelope's shape
/// is escaped as `{"$json": <document>}`, so the reader cannot take a stored
/// `{"$bytes": "AAAA"}` for a binary cell.
fn json_cell(value: serde_json::Value) -> serde_json::Value {
    if is_envelope_shaped(&value) {
        serde_json::json!({ "$json": value })
    } else {
        value
    }
}

/// Decode a `$bigint` / `$bytes` / `$json` envelope object. Only an object
/// with exactly one reserved key is one; anything else returns `None` and the
/// caller binds it as JSON text, the behaviour for arbitrary objects.
fn decode_envelope(map: &serde_json::Map<String, serde_json::Value>) -> Option<EnvelopeBind<'_>> {
    if map.len() != 1 {
        return None;
    }
    if let Some(inner) = map.get("$json") {
        return Some(EnvelopeBind::Json(inner));
    }
    if let Some(serde_json::Value::String(s)) = map.get("$bigint") {
        return Some(match s.parse::<i64>() {
            Ok(i) => EnvelopeBind::BigInt(i),
            // Beyond i64 range — bind as text so pg NUMERIC / mysql DECIMAL still
            // receive the exact digits rather than a truncated float.
            Err(_) => EnvelopeBind::Text(s.clone()),
        });
    }
    if let Some(serde_json::Value::String(b64)) = map.get("$bytes") {
        use base64::Engine;
        if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(b64) {
            return Some(EnvelopeBind::Bytes(bytes));
        }
    }
    None
}

fn bind_param<'q>(
    query: sqlx::query::Query<'q, sqlx::Any, sqlx::any::AnyArguments>,
    value: &'q serde_json::Value,
) -> sqlx::query::Query<'q, sqlx::Any, sqlx::any::AnyArguments> {
    match value {
        serde_json::Value::Null => query.bind(None::<String>),
        serde_json::Value::Bool(b) => query.bind(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                query.bind(i)
            } else if let Some(f) = n.as_f64() {
                query.bind(f)
            } else {
                query.bind(n.to_string())
            }
        }
        serde_json::Value::String(s) => query.bind(s.as_str()),
        serde_json::Value::Object(map) => match decode_envelope(map) {
            Some(EnvelopeBind::BigInt(i)) => query.bind(i),
            Some(EnvelopeBind::Bytes(b)) => query.bind(b),
            Some(EnvelopeBind::Text(s)) => query.bind(s),
            Some(EnvelopeBind::Json(inner)) => query.bind(inner.to_string()),
            None => query.bind(value.to_string()),
        },
        _ => query.bind(value.to_string()),
    }
}

fn bind_sqlite_param<'q>(
    query: sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>,
    value: &'q serde_json::Value,
) -> sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments> {
    match value {
        serde_json::Value::Null => query.bind(None::<String>),
        serde_json::Value::Bool(b) => query.bind(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                query.bind(i)
            } else if let Some(f) = n.as_f64() {
                query.bind(f)
            } else {
                query.bind(n.to_string())
            }
        }
        serde_json::Value::String(s) => query.bind(s.as_str()),
        serde_json::Value::Object(map) => match decode_envelope(map) {
            Some(EnvelopeBind::BigInt(i)) => query.bind(i),
            Some(EnvelopeBind::Bytes(b)) => query.bind(b),
            Some(EnvelopeBind::Text(s)) => query.bind(s),
            Some(EnvelopeBind::Json(inner)) => query.bind(inner.to_string()),
            None => query.bind(value.to_string()),
        },
        _ => query.bind(value.to_string()),
    }
}

/// The column names of a result set, allocated once and shared by every row.
///
/// Taken from the first row because every row of one statement carries the same
/// columns, which is what makes reading them once correct. An empty result set
/// has no names to share and no rows to share them with.
fn shared_column_names<R: Row>(rows: &[R]) -> Vec<Arc<str>> {
    rows.first()
        .map(|row| {
            row.columns()
                .iter()
                .map(|column| Arc::from(column.name()))
                .collect()
        })
        .unwrap_or_default()
}

/// Decode a whole result set, sharing one set of column names across it.
fn rows_to_dbrows<R, F>(rows: &[R], decode: F) -> Result<Vec<DbRow>, String>
where
    R: Row,
    F: Fn(&R, &[Arc<str>]) -> Result<DbRow, String>,
{
    let names = shared_column_names(rows);
    rows.iter().map(|row| decode(row, &names)).collect()
}

fn row_to_dbrow(row: &sqlx::any::AnyRow, names: &[Arc<str>]) -> Result<DbRow, String> {
    let mut columns = Vec::with_capacity(row.columns().len());
    for col in row.columns() {
        let name = names
            .get(col.ordinal())
            .cloned()
            .unwrap_or_else(|| Arc::from(col.name()));
        let type_name = col.type_info().name();
        let ordinal = col.ordinal();

        // Decode each column as `Option<T>` so that SQL NULL becomes `None`
        // and a real decode error (type mismatch, bad column) propagates up
        // instead of being silently coerced to JSON null. Corrupt reads used
        // to vanish into `unwrap_or(Null)` — the audit caught it as a
        // medium-severity integrity risk.
        let value: serde_json::Value = match type_name {
            "INTEGER" | "INT4" | "INT8" | "BIGINT" | "INT" => {
                match row.try_get::<Option<i64>, _>(ordinal) {
                    Ok(Some(v)) => i64_to_json(v),
                    Ok(None) => serde_json::Value::Null,
                    Err(e) => {
                        return Err(format!(
                            "{}: Column '{}' (type {}): decode failed: {}",
                            codes::DECODE_FAILED,
                            name,
                            type_name,
                            e
                        ))
                    }
                }
            }
            "REAL" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "NUMERIC" | "DECIMAL" => {
                match row.try_get::<Option<f64>, _>(ordinal) {
                    Ok(Some(v)) => serde_json::Number::from_f64(v)
                        .map(serde_json::Value::Number)
                        .unwrap_or(serde_json::Value::Null),
                    Ok(None) => serde_json::Value::Null,
                    Err(e) => {
                        return Err(format!(
                            "{}: Column '{}' (type {}): decode failed: {}",
                            codes::DECODE_FAILED,
                            name,
                            type_name,
                            e
                        ))
                    }
                }
            }
            "BOOLEAN" | "BOOL" => match row.try_get::<Option<bool>, _>(ordinal) {
                Ok(Some(v)) => serde_json::Value::Bool(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            // Unknown / dynamic type — e.g. SQLite PRAGMA results report
            // `type_info().name() == "NULL"` regardless of the real value.
            // Try integer → float → string in order (most common → least).
            "BLOB" | "BYTEA" => match row.try_get::<Option<Vec<u8>>, _>(ordinal) {
                Ok(Some(v)) => bytes_to_json(&v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            _ => try_decode_any(row, ordinal).map_err(|e| {
                format!(
                    "{}: Column '{}' (type {}): decode failed: {}",
                    codes::DECODE_FAILED,
                    name,
                    type_name,
                    e
                )
            })?,
        };
        columns.push((name, value));
    }
    Ok(DbRow { columns })
}

/// Mirror of `row_to_dbrow` for `SqliteRow`. Same decoding rules — try
/// each concrete type by ordinal and propagate decode failures as a
/// `Result::Err` rather than coercing to JSON null.
fn sqlite_row_to_dbrow(row: &sqlx::sqlite::SqliteRow, names: &[Arc<str>]) -> Result<DbRow, String> {
    let mut columns = Vec::with_capacity(row.columns().len());
    for col in row.columns() {
        let name = names
            .get(col.ordinal())
            .cloned()
            .unwrap_or_else(|| Arc::from(col.name()));
        let type_name = col.type_info().name();
        let ordinal = col.ordinal();
        let value: serde_json::Value = match type_name {
            "INTEGER" | "INT4" | "INT8" | "BIGINT" | "INT" => {
                match row.try_get::<Option<i64>, _>(ordinal) {
                    Ok(Some(v)) => i64_to_json(v),
                    Ok(None) => serde_json::Value::Null,
                    Err(e) => {
                        return Err(format!(
                            "{}: Column '{}' (type {}): decode failed: {}",
                            codes::DECODE_FAILED,
                            name,
                            type_name,
                            e
                        ))
                    }
                }
            }
            "REAL" | "FLOAT4" | "FLOAT8" | "DOUBLE" | "NUMERIC" | "DECIMAL" => {
                match row.try_get::<Option<f64>, _>(ordinal) {
                    Ok(Some(v)) => serde_json::Number::from_f64(v)
                        .map(serde_json::Value::Number)
                        .unwrap_or(serde_json::Value::Null),
                    Ok(None) => serde_json::Value::Null,
                    Err(e) => {
                        return Err(format!(
                            "{}: Column '{}' (type {}): decode failed: {}",
                            codes::DECODE_FAILED,
                            name,
                            type_name,
                            e
                        ))
                    }
                }
            }
            "BOOLEAN" | "BOOL" => match row.try_get::<Option<bool>, _>(ordinal) {
                Ok(Some(v)) => serde_json::Value::Bool(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "BLOB" => match row.try_get::<Option<Vec<u8>>, _>(ordinal) {
                Ok(Some(v)) => bytes_to_json(&v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            _ => try_decode_sqlite(row, ordinal).map_err(|e| {
                format!(
                    "{}: Column '{}' (type {}): decode failed: {}",
                    codes::DECODE_FAILED,
                    name,
                    type_name,
                    e
                )
            })?,
        };
        columns.push((name, value));
    }
    Ok(DbRow { columns })
}

fn try_decode_sqlite(
    row: &sqlx::sqlite::SqliteRow,
    ordinal: usize,
) -> Result<serde_json::Value, sqlx::Error> {
    if let Ok(v) = row.try_get::<Option<i64>, _>(ordinal) {
        return Ok(match v {
            Some(n) => i64_to_json(n),
            None => serde_json::Value::Null,
        });
    }
    if let Ok(v) = row.try_get::<Option<f64>, _>(ordinal) {
        return Ok(match v {
            Some(f) => serde_json::Number::from_f64(f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            None => serde_json::Value::Null,
        });
    }
    match row.try_get::<Option<String>, _>(ordinal)? {
        Some(s) => Ok(serde_json::Value::String(s)),
        None => Ok(serde_json::Value::Null),
    }
}

/// Strict dynamic decoder used for columns whose static type info is missing
/// or `"NULL"` (SQLite PRAGMA). Tries the common scalar shapes in order and
/// returns the first successful decode. Only errors out if every attempt fails.
fn try_decode_any(
    row: &sqlx::any::AnyRow,
    ordinal: usize,
) -> Result<serde_json::Value, sqlx::Error> {
    if let Ok(v) = row.try_get::<Option<i64>, _>(ordinal) {
        return Ok(match v {
            Some(n) => i64_to_json(n),
            None => serde_json::Value::Null,
        });
    }
    if let Ok(v) = row.try_get::<Option<f64>, _>(ordinal) {
        return Ok(match v {
            Some(f) => serde_json::Number::from_f64(f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            None => serde_json::Value::Null,
        });
    }
    // Last resort — propagate the string decode error if it fails too.
    match row.try_get::<Option<String>, _>(ordinal)? {
        Some(s) => Ok(serde_json::Value::String(s)),
        None => Ok(serde_json::Value::Null),
    }
}

type PgQuery<'q> = sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>;

/// Set `statement_timeout` for the next statement on a pinned Postgres
/// connection, returning the value it replaced.
///
/// The value is read first because a session-level SET outranks the role,
/// database and startup (`options`) defaults: resetting to a hard-coded 0
/// afterwards switched off the limit a DBA configured, on that pooled
/// connection, for the rest of its life.
async fn pg_set_statement_timeout(
    conn: &mut sqlx::pool::PoolConnection<sqlx::Postgres>,
    timeout_ms: u32,
) -> Result<String, String> {
    let previous: String = sqlx::query_scalar("SELECT current_setting('statement_timeout')")
        .fetch_one(&mut **conn)
        .await
        .map_err(|e| codes::driver_error("Read statement_timeout failed", &e))?;
    sqlx::query("SELECT set_config('statement_timeout', $1, false)")
        .bind(timeout_ms.to_string())
        .execute(&mut **conn)
        .await
        .map_err(|e| codes::driver_error("Set statement_timeout failed", &e))?;
    Ok(previous)
}

/// Put back the `statement_timeout` [`pg_set_statement_timeout`] replaced. A
/// connection it cannot restore is closed rather than returned to the pool
/// with a timeout nobody chose.
async fn pg_restore_statement_timeout(
    mut conn: sqlx::pool::PoolConnection<sqlx::Postgres>,
    previous: &str,
) {
    let restored = sqlx::query("SELECT set_config('statement_timeout', $1, false)")
        .bind(previous)
        .execute(&mut *conn)
        .await;
    if restored.is_err() {
        let _ = conn.close().await;
    }
}

/// Ask Postgres which type it infers for each `$n` in `sql`.
///
/// Lucid (through knex and node-postgres) sends every parameter UNTYPED and
/// lets Postgres resolve it from context, which is why
/// `db.rawQuery('… where id = ?', [uuid])` needs no cast there. sqlx cannot do
/// that — it always declares a concrete OID in Parse and always binds in BINARY
/// format, so an "unspecified" parameter gets a text payload Postgres refuses
/// (SQLSTATE 22P03). REAM/RUST PARTICULARITY, named: instead of leaving the
/// parameter untyped, we ASK for the type Postgres would have inferred and then
/// convert the JSON value into it. Same result as Lucid, one round trip.
///
/// `prepare_with(sql, &[])` is the request: an EMPTY parameter-type list makes
/// Postgres infer every position. sqlx caches the prepared statement per
/// connection, so this costs one round trip per (connection, sql) and nothing
/// afterwards — and the execution that follows reuses that very statement,
/// which is why both must run on the SAME connection.
///
/// An empty list means "bind as before": Postgres genuinely cannot infer some
/// queries (a bare `SELECT $1`), and outside a transaction that must stay a
/// working query, not a failure introduced by asking — so a caller on a pooled
/// connection ignores the error (`unwrap_or_default`). Inside a transaction a
/// failed PREPARE has already aborted the transaction, and the statement that
/// follows could only report "current transaction is aborted": the PREPARE's
/// error (an unknown relation, a syntax error) is the statement's own, so a
/// transaction caller returns it. A statement with no parameter has nothing
/// to infer and is not prepared here at all.
async fn pg_param_types<'c, E>(
    executor: E,
    sql: &str,
    param_count: usize,
) -> Result<Vec<String>, sqlx::Error>
where
    E: sqlx::Executor<'c, Database = sqlx::Postgres>,
{
    use sqlx::{Statement, TypeInfo};
    if param_count == 0 {
        return Ok(Vec::new());
    }
    let stmt = executor
        .prepare_with(AssertSqlSafe(sql).into_sql_str(), &[])
        .await?;
    Ok(match stmt.parameters() {
        Some(sqlx::Either::Left(types)) => types.iter().map(|t| t.name().to_string()).collect(),
        _ => Vec::new(),
    })
}

/// Parse a string parameter into `target`, or explain why it does not fit.
/// Mirrors the decode table in `pg_row_to_dbrow`, so a value round-trips
/// through the same type on the way out as on the way in.
fn bind_pg_string<'q>(
    query: PgQuery<'q>,
    s: std::borrow::Cow<'q, str>,
    target: &str,
    index: usize,
) -> Result<PgQuery<'q>, String> {
    fn bad(index: usize, s: &str, target: &str) -> String {
        format!(
            "{}: parameter ${}: '{}' is not a valid {}",
            codes::INVALID_BINDING,
            index + 1,
            s,
            target
        )
    }
    let s: &str = &s;
    Ok(match target {
        "UUID" => query.bind(
            s.parse::<sqlx::types::Uuid>()
                .map_err(|_| bad(index, s, "uuid"))?,
        ),
        "TIMESTAMPTZ" => {
            query.bind(parse_utc_datetime(s).ok_or_else(|| bad(index, s, "timestamptz"))?)
        }
        "TIMESTAMP" => {
            query.bind(parse_naive_datetime(s).ok_or_else(|| bad(index, s, "timestamp"))?)
        }
        "DATE" => query.bind(parse_date(s).ok_or_else(|| bad(index, s, "date"))?),
        "TIME" => query.bind(parse_time(s).ok_or_else(|| bad(index, s, "time"))?),
        "INT2" | "SMALLINT" => query.bind(s.parse::<i16>().map_err(|_| bad(index, s, "smallint"))?),
        "INT4" | "INT" | "SERIAL" => {
            query.bind(s.parse::<i32>().map_err(|_| bad(index, s, "integer"))?)
        }
        "INT8" | "BIGINT" => query.bind(s.parse::<i64>().map_err(|_| bad(index, s, "bigint"))?),
        "FLOAT4" => query.bind(s.parse::<f32>().map_err(|_| bad(index, s, "real"))?),
        "FLOAT8" | "DOUBLE PRECISION" => query.bind(
            s.parse::<f64>()
                .map_err(|_| bad(index, s, "double precision"))?,
        ),
        // Kept as a decimal string end to end, exactly like the decode side:
        // going through f64 would silently truncate an 18+-digit value.
        "NUMERIC" | "DECIMAL" => query.bind(
            s.parse::<sqlx::types::BigDecimal>()
                .map_err(|_| bad(index, s, "numeric"))?,
        ),
        "BOOL" | "BOOLEAN" => query.bind(match s {
            "true" | "t" | "1" => true,
            "false" | "f" | "0" => false,
            _ => return Err(bad(index, s, "boolean")),
        }),
        "JSON" | "JSONB" => query
            .bind(serde_json::from_str::<serde_json::Value>(s).map_err(|_| bad(index, s, "json"))?),
        // TEXT / VARCHAR / unknown / not inferable — the string as it stands.
        // Owned when it came out of a `{"$text": …}` envelope, borrowed when it
        // came straight from the params array.
        _ => query.bind(s.to_owned()),
    })
}

/// A typed NULL. `bind(None::<String>)` declares a TEXT null, which Postgres
/// rejects against a uuid/timestamp parameter just as it rejects a text value.
fn bind_pg_null<'q>(query: PgQuery<'q>, target: &str) -> PgQuery<'q> {
    use temporal::{Date, TimeOfDay, Timestamp, TimestampTz};
    match target {
        "UUID" => query.bind(None::<sqlx::types::Uuid>),
        "TIMESTAMPTZ" => query.bind(None::<TimestampTz>),
        "TIMESTAMP" => query.bind(None::<Timestamp>),
        "DATE" => query.bind(None::<Date>),
        "TIME" => query.bind(None::<TimeOfDay>),
        "INT2" | "SMALLINT" => query.bind(None::<i16>),
        "INT4" | "INT" | "SERIAL" => query.bind(None::<i32>),
        "INT8" | "BIGINT" => query.bind(None::<i64>),
        "FLOAT4" => query.bind(None::<f32>),
        "FLOAT8" | "DOUBLE PRECISION" => query.bind(None::<f64>),
        "NUMERIC" | "DECIMAL" => query.bind(None::<sqlx::types::BigDecimal>),
        "BOOL" | "BOOLEAN" => query.bind(None::<bool>),
        "JSON" | "JSONB" => query.bind(None::<serde_json::Value>),
        "BYTEA" => query.bind(None::<Vec<u8>>),
        _ => query.bind(None::<String>),
    }
}

/// A JSON number as the integer type Postgres inferred for its parameter.
///
/// A fraction, or a value outside the target's range, is refused with the
/// error a string parameter gets: casting wrapped it (`4294967297` bound to
/// an `int4` became `1`, so `find(4294967297)` read row 1) and a fraction
/// became `0`. Postgres itself answers "out of range" for both.
fn pg_int_param<T: TryFrom<i64>>(
    n: &serde_json::Number,
    index: usize,
    target: &str,
) -> Result<T, String> {
    n.as_i64().and_then(|i| T::try_from(i).ok()).ok_or_else(|| {
        format!(
            "{}: parameter ${}: '{}' is not a valid {}",
            codes::INVALID_BINDING,
            index + 1,
            n,
            target
        )
    })
}

/// Bind one parameter as the type Postgres inferred for its position.
///
/// `target` is that type's name (see `pg_param_types`); `None` — or a name we
/// do not special-case — falls back to the historical untyped binding. Once the
/// statement has been prepared with inferred types, EVERY parameter must match
/// the inferred type exactly, since Bind carries no types of its own — hence
/// the numeric and boolean arms, not just the string ones.
fn bind_pg_param<'q>(
    query: PgQuery<'q>,
    value: &'q serde_json::Value,
    target: Option<&str>,
    index: usize,
) -> Result<PgQuery<'q>, String> {
    let target = target.unwrap_or("");
    Ok(match value {
        serde_json::Value::Null => bind_pg_null(query, target),
        serde_json::Value::String(s) => {
            bind_pg_string(query, std::borrow::Cow::Borrowed(s.as_str()), target, index)?
        }
        serde_json::Value::Bool(b) => match target {
            "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" => query.bind(if *b { "true" } else { "false" }),
            "JSON" | "JSONB" => query.bind(serde_json::Value::Bool(*b)),
            _ => query.bind(*b),
        },
        serde_json::Value::Number(n) => match target {
            "INT2" | "SMALLINT" => query.bind(pg_int_param::<i16>(n, index, "smallint")?),
            "INT4" | "INT" | "SERIAL" => query.bind(pg_int_param::<i32>(n, index, "integer")?),
            "INT8" | "BIGINT" => query.bind(pg_int_param::<i64>(n, index, "bigint")?),
            "FLOAT4" => query.bind(n.as_f64().unwrap_or_default() as f32),
            "FLOAT8" | "DOUBLE PRECISION" => query.bind(n.as_f64().unwrap_or_default()),
            "NUMERIC" | "DECIMAL" => query.bind(
                n.to_string()
                    .parse::<sqlx::types::BigDecimal>()
                    .map_err(|_| {
                        codes::coded(
                            codes::INVALID_BINDING,
                            format!("parameter ${}: '{}' is not a valid numeric", index + 1, n),
                        )
                    })?,
            ),
            "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" => query.bind(n.to_string()),
            "JSON" | "JSONB" => query.bind(serde_json::Value::Number(n.clone())),
            _ => {
                if let Some(i) = n.as_i64() {
                    query.bind(i)
                } else if let Some(f) = n.as_f64() {
                    query.bind(f)
                } else {
                    query.bind(n.to_string())
                }
            }
        },
        serde_json::Value::Object(map) => match decode_envelope(map) {
            Some(EnvelopeBind::BigInt(i)) => query.bind(i),
            Some(EnvelopeBind::Bytes(b)) => query.bind(b),
            Some(EnvelopeBind::Text(s)) => {
                bind_pg_string(query, std::borrow::Cow::Owned(s), target, index)?
            }
            Some(EnvelopeBind::Json(inner)) => match target {
                "JSON" | "JSONB" => query.bind(inner.clone()),
                _ => query.bind(inner.to_string()),
            },
            None => match target {
                "JSON" | "JSONB" => query.bind(value.clone()),
                _ => query.bind(value.to_string()),
            },
        },
        _ => match target {
            "JSON" | "JSONB" => query.bind(value.clone()),
            _ => query.bind(value.to_string()),
        },
    })
}

fn bind_mysql_param<'q>(
    query: sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    value: &'q serde_json::Value,
) -> sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments> {
    match value {
        serde_json::Value::Null => query.bind(None::<String>),
        serde_json::Value::Bool(b) => query.bind(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                query.bind(i)
            } else if let Some(f) = n.as_f64() {
                query.bind(f)
            } else {
                query.bind(n.to_string())
            }
        }
        serde_json::Value::String(s) => query.bind(s.as_str()),
        serde_json::Value::Object(map) => match decode_envelope(map) {
            Some(EnvelopeBind::BigInt(i)) => query.bind(i),
            Some(EnvelopeBind::Bytes(b)) => query.bind(b),
            Some(EnvelopeBind::Text(s)) => query.bind(s),
            Some(EnvelopeBind::Json(inner)) => query.bind(inner.to_string()),
            None => query.bind(value.to_string()),
        },
        _ => query.bind(value.to_string()),
    }
}

/// Mirror of `row_to_dbrow` for a native `PgRow`. Postgres decode is strict
/// (an `int4` column refuses an `i64` target, unlike the lenient `Any`
/// driver), so each numeric type is matched to its exact Rust width. The
/// payoff is the `json`/`jsonb` arm: a native pool decodes them straight to
/// `serde_json::Value`, which the `Any` driver cannot represent at all.
fn pg_row_to_dbrow(row: &sqlx::postgres::PgRow, names: &[Arc<str>]) -> Result<DbRow, String> {
    let mut columns = Vec::with_capacity(row.columns().len());
    for col in row.columns() {
        let name = names
            .get(col.ordinal())
            .cloned()
            .unwrap_or_else(|| Arc::from(col.name()));
        let type_name = col.type_info().name();
        let ordinal = col.ordinal();
        let value: serde_json::Value = match type_name {
            "INT2" | "SMALLINT" => match row.try_get::<Option<i16>, _>(ordinal) {
                Ok(Some(v)) => serde_json::Value::from(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "INT4" | "INT" | "SERIAL" => match row.try_get::<Option<i32>, _>(ordinal) {
                Ok(Some(v)) => serde_json::Value::from(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "INT8" | "BIGINT" => match row.try_get::<Option<i64>, _>(ordinal) {
                Ok(Some(v)) => i64_to_json(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "FLOAT4" => match row.try_get::<Option<f32>, _>(ordinal) {
                Ok(Some(v)) => f64_to_json(f64::from(v)),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "FLOAT8" | "DOUBLE PRECISION" => match row.try_get::<Option<f64>, _>(ordinal) {
                Ok(Some(v)) => f64_to_json(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "NUMERIC" | "DECIMAL" => {
                match row.try_get::<Option<sqlx::types::BigDecimal>, _>(ordinal) {
                    Ok(Some(v)) => decimal_to_json(v),
                    Ok(None) => serde_json::Value::Null,
                    Err(e) => {
                        return Err(format!(
                            "{}: Column '{}' (type {}): decode failed: {}",
                            codes::DECODE_FAILED,
                            name,
                            type_name,
                            e
                        ))
                    }
                }
            }
            "BOOL" | "BOOLEAN" => match row.try_get::<Option<bool>, _>(ordinal) {
                Ok(Some(v)) => serde_json::Value::Bool(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "JSON" | "JSONB" => match row.try_get::<Option<serde_json::Value>, _>(ordinal) {
                Ok(Some(v)) => json_cell(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            // Native non-text types: sqlx's strict Postgres decoder REFUSES to
            // hand these back as `String`, so they must be decoded to their real
            // Rust type and re-serialised to a string the JS side can hydrate
            // (`new Date(...)` / uuid string). Without these arms the default
            // `try_get::<String>` arm fails with "Rust type Option<String> (as
            // SQL TEXT) is not compatible with SQL type TIMESTAMP/UUID/...".
            "UUID" => match row.try_get::<Option<sqlx::types::Uuid>, _>(ordinal) {
                Ok(Some(v)) => serde_json::Value::String(v.to_string()),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "TIMESTAMP" => match row.try_get::<Option<temporal::Timestamp>, _>(ordinal) {
                Ok(Some(v)) => timestamp_to_json(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "TIMESTAMPTZ" => match row.try_get::<Option<temporal::TimestampTz>, _>(ordinal) {
                Ok(Some(v)) => timestamptz_to_json(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "DATE" => match row.try_get::<Option<temporal::Date>, _>(ordinal) {
                Ok(Some(v)) => date_to_json(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "TIME" => match row.try_get::<Option<temporal::TimeOfDay>, _>(ordinal) {
                Ok(Some(v)) => time_to_json(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "BYTEA" => match row.try_get::<Option<Vec<u8>>, _>(ordinal) {
                Ok(Some(v)) => bytes_to_json(&v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            // What a function returning `void` (`pg_sleep`, `pg_notify`, a
            // `RETURNS void` of the application) yields. sqlx has no decoder
            // for it, so the text arm below refused it and failed the whole
            // query; node-postgres reads its empty text output as `''`.
            "VOID" => match row.try_get_raw(ordinal) {
                Ok(raw) if sqlx::ValueRef::is_null(&raw) => serde_json::Value::Null,
                Ok(_) => serde_json::Value::String(String::new()),
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            // Arrays, then TEXT / VARCHAR / anything else (see `try_decode_pg`).
            _ => pg_array_cell(row, ordinal, type_name)
                .unwrap_or_else(|| try_decode_pg(row, ordinal))
                .map_err(|e| {
                    format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    )
                })?,
        };
        columns.push((name, value));
    }
    Ok(DbRow { columns })
}

/// A one-dimensional Postgres array as a JSON array, each element mapped as the
/// scalar arm of its type maps a cell, a NULL element as `null` — node-postgres
/// returns these as JS arrays as well (pg-types registers a parser per array
/// OID). `None` when `type_name` is not one of the arrays handled here.
///
/// `JSON[]`/`JSONB[]` elements go out verbatim, without `json_cell`: the
/// TypeScript reviver only looks at a cell, and an array cell is never
/// envelope-shaped, so nothing inside it is read as an envelope. `BYTEA[]` is
/// not handled for that same reason: its elements would be `$bytes` envelopes
/// inside an array the reviver does not enter, and would reach JS as objects.
fn pg_array_cell(
    row: &sqlx::postgres::PgRow,
    ordinal: usize,
    type_name: &str,
) -> Option<Result<serde_json::Value, sqlx::Error>> {
    use serde_json::Value;
    use temporal::{Date, TimeOfDay, Timestamp, TimestampTz};
    Some(match type_name {
        "TEXT[]" | "VARCHAR[]" | "CHAR[]" | "NAME[]" => {
            pg_array::<String>(row, ordinal, Value::String)
        }
        "INT2[]" => pg_array::<i16>(row, ordinal, Value::from),
        "INT4[]" => pg_array::<i32>(row, ordinal, Value::from),
        "INT8[]" => pg_array::<i64>(row, ordinal, i64_to_json),
        "FLOAT4[]" => pg_array::<f32>(row, ordinal, |v| f64_to_json(f64::from(v))),
        "FLOAT8[]" => pg_array::<f64>(row, ordinal, f64_to_json),
        "NUMERIC[]" => pg_array::<sqlx::types::BigDecimal>(row, ordinal, decimal_to_json),
        "BOOL[]" => pg_array::<bool>(row, ordinal, Value::Bool),
        "UUID[]" => pg_array::<sqlx::types::Uuid>(row, ordinal, |v| Value::String(v.to_string())),
        "JSON[]" | "JSONB[]" => pg_array::<Value>(row, ordinal, |v| v),
        "TIMESTAMP[]" => pg_array::<Timestamp>(row, ordinal, timestamp_to_json),
        "TIMESTAMPTZ[]" => pg_array::<TimestampTz>(row, ordinal, timestamptz_to_json),
        "DATE[]" => pg_array::<Date>(row, ordinal, date_to_json),
        "TIME[]" => pg_array::<TimeOfDay>(row, ordinal, time_to_json),
        _ => return None,
    })
}

/// Decode the array cell at `ordinal` with element type `T`, then map each
/// non-NULL element through `element`. A multi-dimensional array, or one whose
/// lower bound is not 1, is refused by sqlx with an error naming why.
fn pg_array<T>(
    row: &sqlx::postgres::PgRow,
    ordinal: usize,
    element: impl Fn(T) -> serde_json::Value,
) -> Result<serde_json::Value, sqlx::Error>
where
    T: for<'r> sqlx::Decode<'r, sqlx::Postgres>
        + sqlx::Type<sqlx::Postgres>
        + sqlx::postgres::PgHasArrayType,
{
    Ok(match row.try_get::<Option<Vec<Option<T>>>, _>(ordinal)? {
        Some(items) => serde_json::Value::Array(
            items
                .into_iter()
                .map(|item| item.map(&element).unwrap_or(serde_json::Value::Null))
                .collect(),
        ),
        None => serde_json::Value::Null,
    })
}

/// Every type no other arm names: TEXT, VARCHAR, CHAR, NAME, citext and
/// whatever else sqlx accepts as a `String`. Past that, only what can be read
/// without guessing:
///
/// - a NULL is `null`, whatever its type;
/// - an enum's binary form IS its label (`enum_send`), and so is each element
///   of an enum array;
/// - a value the server sent in text format is that text, which is what
///   node-postgres hands back for a type it has no parser for.
///
/// Anything else stays an error naming the column: reading another type's
/// binary form as text would hand back garbage instead of the value.
fn try_decode_pg(
    row: &sqlx::postgres::PgRow,
    ordinal: usize,
) -> Result<serde_json::Value, sqlx::Error> {
    use sqlx::postgres::{PgTypeKind, PgValueFormat};
    use sqlx::ValueRef;
    let not_text = match row.try_get::<Option<String>, _>(ordinal) {
        Ok(Some(s)) => return Ok(serde_json::Value::String(s)),
        Ok(None) => return Ok(serde_json::Value::Null),
        Err(e) => e,
    };
    let raw = row.try_get_raw(ordinal)?;
    if raw.is_null() {
        return Ok(serde_json::Value::Null);
    }
    let is_enum = |ty: &sqlx::postgres::PgTypeInfo| matches!(ty.kind(), PgTypeKind::Enum(_));
    let type_info = raw.type_info();
    if is_enum(&type_info) {
        return row
            .try_get_unchecked::<String, _>(ordinal)
            .map(serde_json::Value::String);
    }
    if let PgTypeKind::Array(element) = type_info.kind() {
        if is_enum(element) {
            return row
                .try_get_unchecked::<Vec<Option<String>>, _>(ordinal)
                .map(|labels| {
                    serde_json::Value::Array(
                        labels
                            .into_iter()
                            .map(|label| {
                                label
                                    .map(serde_json::Value::String)
                                    .unwrap_or(serde_json::Value::Null)
                            })
                            .collect(),
                    )
                });
        }
    }
    if matches!(raw.format(), PgValueFormat::Text) {
        return raw
            .as_str()
            .map(|text| serde_json::Value::String(text.to_owned()))
            .map_err(sqlx::Error::Decode);
    }
    Err(not_text)
}

/// Native `MySqlRow` decode — mirror of `pg_row_to_dbrow`. The sqlx `Any` driver
/// (which MySQL used to ride) can't represent `DATETIME` / `DECIMAL`, so those
/// need their real Rust type. MySQL has no native uuid (it's CHAR/BINARY) and no
/// bool (it's `TINYINT(1)`), so those flow through the integer/string fallback.
fn mysql_row_to_dbrow(row: &sqlx::mysql::MySqlRow, names: &[Arc<str>]) -> Result<DbRow, String> {
    let mut columns = Vec::with_capacity(row.columns().len());
    for col in row.columns() {
        let name = names
            .get(col.ordinal())
            .cloned()
            .unwrap_or_else(|| Arc::from(col.name()));
        let type_name = col.type_info().name();
        let ordinal = col.ordinal();
        let value: serde_json::Value = match type_name {
            "DATETIME" | "TIMESTAMP" => {
                match row.try_get::<Option<temporal::Timestamp>, _>(ordinal) {
                    Ok(Some(v)) => timestamp_to_json(v),
                    Ok(None) => serde_json::Value::Null,
                    Err(e) => {
                        return Err(format!(
                            "{}: Column '{}' (type {}): decode failed: {}",
                            codes::DECODE_FAILED,
                            name,
                            type_name,
                            e
                        ))
                    }
                }
            }
            "DATE" => match row.try_get::<Option<temporal::Date>, _>(ordinal) {
                Ok(Some(v)) => date_to_json(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            // MySQL TIME spans -838:59:59..838:59:59 (a duration), which a
            // time of day can't hold — surface the raw string.
            "TIME" => match row.try_get::<Option<String>, _>(ordinal) {
                Ok(opt) => opt
                    .map(serde_json::Value::String)
                    .unwrap_or(serde_json::Value::Null),
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "DECIMAL" => match row.try_get::<Option<sqlx::types::BigDecimal>, _>(ordinal) {
                Ok(Some(v)) => serde_json::Value::String(v.normalized().to_string()),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "JSON" => match row.try_get::<Option<serde_json::Value>, _>(ordinal) {
                Ok(Some(v)) => json_cell(v),
                Ok(None) => serde_json::Value::Null,
                Err(e) => {
                    return Err(format!(
                        "{}: Column '{}' (type {}): decode failed: {}",
                        codes::DECODE_FAILED,
                        name,
                        type_name,
                        e
                    ))
                }
            },
            "BLOB" | "TINYBLOB" | "MEDIUMBLOB" | "LONGBLOB" | "BINARY" | "VARBINARY" => {
                match row.try_get::<Option<Vec<u8>>, _>(ordinal) {
                    Ok(Some(v)) => bytes_to_json(&v),
                    Ok(None) => serde_json::Value::Null,
                    Err(e) => {
                        return Err(format!(
                            "{}: Column '{}' (type {}): decode failed: {}",
                            codes::DECODE_FAILED,
                            name,
                            type_name,
                            e
                        ))
                    }
                }
            }
            _ => try_decode_mysql(row, ordinal).map_err(|e| {
                format!(
                    "{}: Column '{}' (type {}): decode failed: {}",
                    codes::DECODE_FAILED,
                    name,
                    type_name,
                    e
                )
            })?,
        };
        columns.push((name, value));
    }
    Ok(DbRow { columns })
}

/// Tolerant decode for MySQL columns whose type we don't special-case: integers
/// of any width/signedness, floats, `TINYINT(1)` booleans, and text/blob/enum.
/// Tries in widening order and returns the first success — avoids enumerating
/// the full signed/unsigned/width matrix of MySQL integer type names.
fn try_decode_mysql(
    row: &sqlx::mysql::MySqlRow,
    ordinal: usize,
) -> Result<serde_json::Value, sqlx::Error> {
    if let Ok(v) = row.try_get::<Option<i64>, _>(ordinal) {
        return Ok(v.map(i64_to_json).unwrap_or(serde_json::Value::Null));
    }
    if let Ok(v) = row.try_get::<Option<u64>, _>(ordinal) {
        return Ok(v.map(u64_to_json).unwrap_or(serde_json::Value::Null));
    }
    if let Ok(v) = row.try_get::<Option<f64>, _>(ordinal) {
        return Ok(v
            .and_then(serde_json::Number::from_f64)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null));
    }
    if let Ok(v) = row.try_get::<Option<bool>, _>(ordinal) {
        return Ok(v
            .map(serde_json::Value::Bool)
            .unwrap_or(serde_json::Value::Null));
    }
    match row.try_get::<Option<String>, _>(ordinal)? {
        Some(s) => Ok(serde_json::Value::String(s)),
        None => Ok(serde_json::Value::Null),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_cuts_on_a_character_boundary() {
        // Byte 80 falls inside the two-byte `é` at characters 79-80.
        let sql = format!("{}é -- note", "x".repeat(79));
        assert_eq!(truncate(&sql, 80), format!("{}é...", "x".repeat(79)));
        assert_eq!(truncate("🦀🦀🦀", 2), "🦀🦀...");
        assert_eq!(truncate("short", 80), "short");
        assert_eq!(truncate("exact", 5), "exact");
    }

    #[test]
    fn pg_int_param_refuses_what_does_not_fit_instead_of_wrapping() {
        let num = |v: serde_json::Value| match v {
            serde_json::Value::Number(n) => n,
            other => panic!("{other} is not a number"),
        };
        assert_eq!(
            pg_int_param::<i32>(&num(serde_json::json!(42)), 0, "integer"),
            Ok(42)
        );
        assert_eq!(
            pg_int_param::<i64>(&num(serde_json::json!(4294967297_i64)), 0, "bigint"),
            Ok(4294967297)
        );
        for (value, target) in [
            (serde_json::json!(4294967297_i64), "integer"),
            (serde_json::json!(2147483648_i64), "integer"),
            (serde_json::json!(1.5), "integer"),
            (serde_json::json!(1e20), "integer"),
            (serde_json::json!(32768), "smallint"),
        ] {
            let n = num(value);
            let err = if target == "smallint" {
                pg_int_param::<i16>(&n, 1, target).map(i64::from)
            } else {
                pg_int_param::<i32>(&n, 1, target).map(i64::from)
            };
            assert_eq!(
                err,
                Err(format!(
                    "E_ATLAS_INVALID_BINDING: parameter $2: '{n}' is not a valid {target}"
                )),
                "{n}"
            );
        }
        for value in [serde_json::json!(1.5), serde_json::json!(1e20)] {
            assert!(pg_int_param::<i64>(&num(value), 0, "bigint").is_err());
        }
    }

    fn mode_of(url: &str, pgsslmode: Option<&str>) -> Result<(PgSslMode, bool), String> {
        let env = |name: &str| {
            (name == "PGSSLMODE")
                .then(|| pgsslmode.map(str::to_string))
                .flatten()
        };
        postgres_options(url, &env)
            .map(|(options, warning)| (options.get_ssl_mode(), warning.is_some()))
    }

    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn tls_fixture(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("atlas-tls-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("ca.crt"), "-----BEGIN CERTIFICATE-----\n").unwrap();
        std::fs::write(dir.join("app.crt"), "-----BEGIN CERTIFICATE-----\n").unwrap();
        std::fs::write(dir.join("app.key"), "-----BEGIN PRIVATE KEY-----\n").unwrap();
        std::fs::write(
            dir.join("locked.key"),
            "-----BEGIN ENCRYPTED PRIVATE KEY-----\n",
        )
        .unwrap();
        dir
    }

    fn verify_full(dir: &std::path::Path, key: &str) -> String {
        let d = dir.display();
        format!(
            "postgres://app@db/app?sslmode=verify-full&sslrootcert={d}/ca.crt&sslcert={d}/app.crt&sslkey={d}/{key}"
        )
    }

    #[test]
    fn mysql_stays_plaintext_unless_the_url_asks_for_tls() {
        let (plain, warned) = mysql_options("mysql://app:pw@db/app").unwrap();
        assert!(matches!(plain.get_ssl_mode(), MySqlSslMode::Disabled));
        assert!(warned.is_none());
        let (asked, warned) =
            mysql_options("mysql://app:pw@db/app?ssl-mode=VERIFY_IDENTITY").unwrap();
        assert!(matches!(asked.get_ssl_mode(), MySqlSslMode::VerifyIdentity));
        assert!(warned.is_none());
        let (off, warned) = mysql_options("mysql://app:pw@db/app?ssl-mode=DISABLED").unwrap();
        assert!(matches!(off.get_ssl_mode(), MySqlSslMode::Disabled));
        assert!(warned.is_none());
    }

    #[test]
    fn mysql_preferred_is_refused_like_postgres_prefer() {
        for raw in ["PREFERRED", "preferred"] {
            let url = format!("mysql://app:pw@db/app?ssl-mode={raw}");
            let err = mysql_options(&url).unwrap_err();
            assert!(err.starts_with("E_ATLAS_INSECURE_SSLMODE:"), "{err}");
        }
    }

    #[test]
    fn mysql_modes_that_skip_the_name_check_warn() {
        for raw in ["REQUIRED", "VERIFY_CA"] {
            let url = format!("mysql://app:pw@db/app?ssl-mode={raw}");
            let (_, warned) = mysql_options(&url).unwrap();
            assert!(warned.is_some(), "{raw} should warn");
        }
    }

    #[test]
    fn mysql_certificate_files_are_read_before_connecting() {
        let err =
            mysql_options("mysql://app@db/app?ssl-mode=VERIFY_IDENTITY&ssl-ca=/nowhere/ca.pem")
                .unwrap_err();
        assert!(err.contains("/nowhere/ca.pem"), "{err}");
    }

    #[test]
    fn readable_certificate_files_pass() {
        let dir = tls_fixture("readable");
        assert!(postgres_options(&verify_full(&dir, "app.key"), &no_env).is_ok());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_missing_certificate_file_is_named() {
        let dir = tls_fixture("missing");
        let err = postgres_options(&verify_full(&dir, "absent.key"), &no_env).unwrap_err();
        assert!(err.contains("client key"), "{err}");
        assert!(err.contains("absent.key"), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_encrypted_client_key_is_refused_with_the_way_out() {
        let dir = tls_fixture("encrypted");
        let err = postgres_options(&verify_full(&dir, "locked.key"), &no_env).unwrap_err();
        assert!(err.contains("locked.key"), "{err}");
        assert!(err.contains("encrypted"), "{err}");
        assert!(err.contains("openssl pkey"), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn certificate_paths_also_come_from_the_environment() {
        let env = |name: &str| (name == "PGSSLKEY").then(|| "/nowhere/env.key".to_string());
        let err = postgres_options("postgres://app@db/app?sslmode=verify-full", &env).unwrap_err();
        assert!(err.contains("/nowhere/env.key"), "{err}");
    }

    #[test]
    fn certificate_files_are_not_read_for_a_plaintext_connection() {
        let url = "postgres://app@db/app?sslmode=disable&sslkey=/nowhere/app.key";
        assert!(postgres_options(url, &no_env).is_ok());
    }

    #[test]
    fn a_url_without_sslmode_stays_plaintext_without_a_word() {
        let (mode, warned) = mode_of("postgres://app:pw@db/app", None).unwrap();
        assert!(matches!(mode, PgSslMode::Disable));
        assert!(!warned);
    }

    #[test]
    fn the_modes_that_fall_back_to_plaintext_are_refused() {
        for mode in ["prefer", "allow"] {
            let url = format!("postgres://app:pw@db/app?sslmode={mode}");
            let err = mode_of(&url, None).unwrap_err();
            assert!(err.starts_with("E_ATLAS_INSECURE_SSLMODE:"), "{err}");
            assert!(err.contains(&format!("sslmode={mode}")), "{err}");
        }
        let err = mode_of("postgres://app:pw@db/app?ssl-mode=prefer", None).unwrap_err();
        assert!(err.starts_with("E_ATLAS_INSECURE_SSLMODE:"), "{err}");
    }

    #[test]
    fn pgsslmode_counts_when_the_url_names_no_mode() {
        let err = mode_of("postgres://app:pw@db/app", Some("prefer")).unwrap_err();
        assert!(err.starts_with("E_ATLAS_INSECURE_SSLMODE:"), "{err}");
        let (mode, _) = mode_of("postgres://app:pw@db/app", Some("verify-full")).unwrap();
        assert!(matches!(mode, PgSslMode::VerifyFull));
        // The URL wins over the environment, as it does for libpq.
        let (mode, _) =
            mode_of("postgres://app:pw@db/app?sslmode=disable", Some("prefer")).unwrap();
        assert!(matches!(mode, PgSslMode::Disable));
        let err = mode_of("postgres://app:pw@db/app", Some("sometimes")).unwrap_err();
        assert!(
            err.starts_with("E_ATLAS_INVALID_CONNECTION_CONFIG: Invalid PGSSLMODE"),
            "{err}"
        );
        let err = mode_of("postgres://app:pw@db:notaport/app", None).unwrap_err();
        assert!(
            err.starts_with("E_ATLAS_INVALID_CONNECTION_CONFIG: Invalid PostgreSQL URL"),
            "{err}"
        );
    }

    #[test]
    fn disable_and_verify_full_are_taken_as_written() {
        for (raw, expected) in [
            ("disable", PgSslMode::Disable),
            ("verify-full", PgSslMode::VerifyFull),
        ] {
            let url = format!("postgres://app:pw@db/app?sslmode={raw}");
            let (mode, warned) = mode_of(&url, None).unwrap();
            assert_eq!(
                std::mem::discriminant(&mode),
                std::mem::discriminant(&expected)
            );
            assert!(!warned, "{raw} should not warn");
        }
    }

    #[test]
    fn modes_that_skip_the_name_check_are_accepted_with_a_warning() {
        for raw in ["require", "verify-ca"] {
            let url = format!("postgres://app:pw@db/app?sslmode={raw}");
            let (_, warned) = mode_of(&url, None).unwrap();
            assert!(warned, "{raw} should warn");
        }
    }

    #[test]
    fn i64_beyond_js_safe_range_becomes_string() {
        // Inside ±(2^53−1): stays a JSON number.
        assert_eq!(i64_to_json(42), serde_json::json!(42));
        assert_eq!(
            i64_to_json(JS_MAX_SAFE_INTEGER),
            serde_json::json!(JS_MAX_SAFE_INTEGER)
        );
        assert_eq!(
            i64_to_json(-JS_MAX_SAFE_INTEGER),
            serde_json::json!(-JS_MAX_SAFE_INTEGER)
        );
        // Beyond it: emitted as a STRING so JS JSON.parse doesn't round it.
        assert_eq!(
            i64_to_json(JS_MAX_SAFE_INTEGER + 1),
            serde_json::json!("9007199254740992")
        );
        assert_eq!(
            i64_to_json(i64::MAX),
            serde_json::json!("9223372036854775807")
        );
        assert_eq!(
            i64_to_json(i64::MIN),
            serde_json::json!("-9223372036854775808")
        );
        // u64 above the safe range too.
        assert_eq!(u64_to_json(42), serde_json::json!(42));
        assert_eq!(
            u64_to_json(u64::MAX),
            serde_json::json!("18446744073709551615")
        );
    }

    #[test]
    fn decode_envelope_reads_bigint_and_bytes() {
        // $bigint within i64 → BigInt(i64).
        let m = serde_json::json!({ "$bigint": "9223372036854775807" });
        assert!(matches!(
            decode_envelope(m.as_object().unwrap()),
            Some(EnvelopeBind::BigInt(i)) if i == i64::MAX
        ));
        // $bigint beyond i64 → Text (bind as digits, no truncation).
        let big = serde_json::json!({ "$bigint": "99999999999999999999999" });
        assert!(matches!(
            decode_envelope(big.as_object().unwrap()),
            Some(EnvelopeBind::Text(_))
        ));
        // $bytes base64 → the exact bytes.
        let b = serde_json::json!({ "$bytes": "AAEC/w==" }); // [0,1,2,255]
        match decode_envelope(b.as_object().unwrap()) {
            Some(EnvelopeBind::Bytes(v)) => assert_eq!(v, vec![0u8, 1, 2, 255]),
            _ => panic!("expected Bytes"),
        }
        // A plain object is not an envelope.
        let plain = serde_json::json!({ "foo": "bar" });
        assert!(decode_envelope(plain.as_object().unwrap()).is_none());
        // Nor is an object carrying a reserved key beside other keys.
        let mixed = serde_json::json!({ "$bigint": "42", "note": "x" });
        assert!(decode_envelope(mixed.as_object().unwrap()).is_none());
        // An escaped data object is unwrapped once and bound as JSON.
        let escaped = serde_json::json!({ "$json": { "$bigint": "42" } });
        match decode_envelope(escaped.as_object().unwrap()) {
            Some(EnvelopeBind::Json(inner)) => {
                assert_eq!(inner, &serde_json::json!({ "$bigint": "42" }))
            }
            _ => panic!("expected Json"),
        }
    }

    #[test]
    fn json_cell_escapes_only_envelope_shaped_documents() {
        for doc in [
            serde_json::json!({ "$bytes": "AAAA" }),
            serde_json::json!({ "$bigint": "1" }),
            serde_json::json!({ "$json": 1 }),
        ] {
            assert_eq!(json_cell(doc.clone()), serde_json::json!({ "$json": doc }));
        }
        for doc in [
            serde_json::json!({ "a": { "$bytes": "AAAA" } }),
            serde_json::json!({ "$bytes": "AAAA", "b": 1 }),
            serde_json::json!([1, 2]),
        ] {
            assert_eq!(json_cell(doc.clone()), doc);
        }
    }

    #[test]
    fn bytes_to_json_roundtrips_via_base64() {
        let v = bytes_to_json(&[0u8, 1, 2, 255]);
        assert_eq!(v, serde_json::json!({ "$bytes": "AAEC/w==" }));
    }

    #[tokio::test]
    async fn test_sqlite_connect() {
        let db = Database::connect(&DbConfig {
            url: "sqlite:file:testdb?mode=memory&cache=shared".into(),
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: None,
        })
        .await
        .unwrap();
        db.ping().await.unwrap();
        db.close().await;
    }

    #[test]
    fn isolation_sql_maps_known_levels_and_rejects_the_rest() {
        assert_eq!(isolation_sql("read committed").unwrap(), "READ COMMITTED");
        assert_eq!(isolation_sql("SERIALIZABLE").unwrap(), "SERIALIZABLE");
        assert_eq!(
            isolation_sql(" Repeatable Read ").unwrap(),
            "REPEATABLE READ"
        );
        assert_eq!(
            isolation_sql("read uncommitted").unwrap(),
            "READ UNCOMMITTED"
        );
        // Anything off the allow-list is rejected — nothing arbitrary can reach
        // the interpolated isolation-level statement.
        for level in ["serializable; DROP TABLE users", "nonsense"] {
            let error = isolation_sql(level).unwrap_err();
            assert!(
                error.starts_with("E_ATLAS_INVALID_ISOLATION_LEVEL: Unknown isolation level"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn interactive_transaction_commits_and_rolls_back() {
        let db = Database::connect(&DbConfig {
            url: "sqlite:file:trxtest?mode=memory&cache=shared".into(),
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: None,
        })
        .await
        .unwrap();
        db.execute(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
            &[],
        )
        .await
        .unwrap();
        db.execute("INSERT INTO t (id, n) VALUES (1, 0)", &[])
            .await
            .unwrap();

        fn n_of(rows: &[DbRow]) -> i64 {
            let (_, v) = rows[0].columns.iter().find(|(k, _)| &**k == "n").unwrap();
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                .unwrap()
        }

        // Commit persists the write.
        let mut tx = db.begin(None).await.unwrap();
        tx.execute("UPDATE t SET n = 5 WHERE id = 1", &[])
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            n_of(&db.query("SELECT n FROM t WHERE id = 1", &[]).await.unwrap()),
            5
        );

        // Rollback discards it.
        let mut tx2 = db.begin(None).await.unwrap();
        tx2.execute("UPDATE t SET n = 99 WHERE id = 1", &[])
            .await
            .unwrap();
        tx2.rollback().await.unwrap();
        assert_eq!(
            n_of(&db.query("SELECT n FROM t WHERE id = 1", &[]).await.unwrap()),
            5
        );

        db.close().await;
    }

    #[tokio::test]
    async fn a_refused_connection_is_named_when_the_pool_gives_up() {
        for scheme in ["postgres", "mysql"] {
            let error = Database::connect(&DbConfig {
                url: format!("{scheme}://u:secret@127.0.0.1:1/none"),
                pool_min: Some(1),
                pool_max: Some(2),
                sqlite_pragmas: None,
                connect_retries: None,
                connect_backoff_ms: None,
                connect_timeout_ms: Some(300),
            })
            .await
            .err()
            .unwrap();
            assert!(error.starts_with("E_ATLAS_CONNECTION_FAILED: "), "{error}");
            assert!(error.contains("os error"), "{error}");
            assert!(!error.contains("secret"), "{error}");
        }
    }

    #[tokio::test]
    async fn a_query_that_waits_for_the_transactions_connection_says_so() {
        let db = Database::connect(&DbConfig {
            url: "sqlite::memory:".into(),
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: Some(300),
        })
        .await
        .unwrap();
        let tx = db.begin(None).await.unwrap();
        let error = db.query("SELECT 1", &[]).await.err().unwrap();
        assert!(error.starts_with("E_ATLAS_CONNECTION_FAILED: "), "{error}");
        assert!(error.contains("open transaction"), "{error}");
        tx.rollback().await.unwrap();
        db.query("SELECT 1", &[]).await.unwrap();
    }

    #[tokio::test]
    async fn test_connect_retries_apply_backoff() {
        // An invalid URL fails fast at the parse stage (no 30s sqlx acquire
        // wait), so the elapsed time isolates the backoff our loop adds.
        let start = std::time::Instant::now();
        let result = Database::connect(&DbConfig {
            url: "not-a-valid-url".into(),
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: Some(2),
            connect_backoff_ms: Some(20),
            connect_timeout_ms: None,
        })
        .await;
        let elapsed = start.elapsed();
        assert!(result.is_err(), "invalid URL must error");
        // 2 retries at base 20ms ⇒ 20 + 40 = 60ms of backoff minimum.
        assert!(
            elapsed >= std::time::Duration::from_millis(50),
            "expected backoff to delay the failure, got {:?}",
            elapsed
        );
    }

    #[tokio::test]
    async fn test_no_retries_fails_fast() {
        let start = std::time::Instant::now();
        let result = Database::connect(&DbConfig {
            url: "not-a-valid-url".into(),
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: Some(0),
            connect_backoff_ms: Some(20),
            connect_timeout_ms: None,
        })
        .await;
        let elapsed = start.elapsed();
        assert!(result.is_err());
        // No retry ⇒ the retry loop adds NO backoff sleeps. The bound is generous
        // (500ms, not tens of ms) on purpose: connect-error latency itself is
        // variable on a loaded CI, so a tight bound flakes. What this still catches
        // is a real regression where retries=0 nonetheless runs the backoff loop —
        // that would compound `connect_backoff_ms` across attempts into whole
        // seconds, well past 500ms. Micro-timing is deliberately not asserted.
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "no-retry connect should not run the backoff loop, got {:?}",
            elapsed
        );
    }

    #[tokio::test]
    async fn test_sqlite_crud() {
        let db = Database::connect(&DbConfig {
            url: "sqlite:file:testdb?mode=memory&cache=shared".into(),
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: None,
        })
        .await
        .unwrap();

        db.execute(
            "CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            &[],
        )
        .await
        .unwrap();

        let result = db
            .execute(
                "INSERT INTO test (name) VALUES (?)",
                &[serde_json::Value::String("hello".into())],
            )
            .await
            .unwrap();
        assert_eq!(result.rows_affected, 1);

        let rows = db.query("SELECT id, name FROM test", &[]).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].columns[1].1,
            serde_json::Value::String("hello".into())
        );

        db.close().await;
    }

    #[tokio::test]
    async fn test_sqlite_wal_pragma_lands() {
        let path = format!("/tmp/atlas_wal_test_{}.db", std::process::id());
        let _ = std::fs::remove_file(&path);
        let db = Database::connect(&DbConfig {
            url: format!("sqlite:{path}"),
            pool_min: Some(1),
            pool_max: Some(4),
            sqlite_pragmas: Some(vec![
                ("journal_mode".into(), "WAL".into()),
                ("synchronous".into(), "NORMAL".into()),
            ]),
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: None,
        })
        .await
        .unwrap();

        db.execute("CREATE TABLE x (a INTEGER)", &[]).await.unwrap();
        let mode = db.query("PRAGMA journal_mode;", &[]).await.unwrap();
        let sync = db.query("PRAGMA synchronous;", &[]).await.unwrap();
        assert_eq!(
            mode[0].columns[0].1,
            serde_json::Value::String("wal".into()),
            "journal_mode pragma did not land"
        );
        assert_eq!(
            sync[0].columns[0].1,
            serde_json::Value::from(1),
            "synchronous=NORMAL pragma did not land"
        );

        db.close().await;
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-shm", path));
        let _ = std::fs::remove_file(format!("{}-wal", path));
    }

    #[tokio::test]
    async fn test_sqlite_params() {
        let db = Database::connect(&DbConfig {
            url: "sqlite:file:testdb?mode=memory&cache=shared".into(),
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: None,
        })
        .await
        .unwrap();

        db.execute(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, age INTEGER)",
            &[],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO users (email, age) VALUES (?, ?)",
            &[serde_json::json!("test@example.com"), serde_json::json!(25)],
        )
        .await
        .unwrap();

        let rows = db
            .query(
                "SELECT * FROM users WHERE age > ?",
                &[serde_json::json!(20)],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);

        db.close().await;
    }

    /// Postgres native-type decode regression (gated behind `ATLAS_PG_TEST_URL`).
    /// Repros the bug where a SELECT over a `uuid` / `timestamp` / `date` column
    /// failed at decode because every non-numeric/bool/json column fell through
    /// to `try_get::<Option<String>>` — sqlx's strict Postgres decoder rejects
    /// `String` for those native types. Run with e.g.:
    ///   ATLAS_PG_TEST_URL=postgres://atlas:atlas@127.0.0.1:5433/atlas \
    ///     cargo test -p atlas-db pg_native -- --nocapture
    #[tokio::test]
    async fn test_pg_native_type_decode() {
        let url = match std::env::var("ATLAS_PG_TEST_URL") {
            Ok(u) => u,
            Err(_) => return, // no PG configured — skip
        };
        let db = Database::connect(&DbConfig {
            url,
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: None,
        })
        .await
        .unwrap();

        db.execute("DROP TABLE IF EXISTS atlas_decode_probe", &[])
            .await
            .unwrap();
        db.execute(
            "CREATE TABLE atlas_decode_probe (id uuid, created_at timestamp, updated_at timestamptz, day date, amount numeric(30,3), name text)",
            &[],
        ).await.unwrap();
        db.execute(
            "INSERT INTO atlas_decode_probe VALUES \
             ('00000000-0000-4000-8000-000000000001'::uuid, \
              '2026-06-09 12:34:56'::timestamp, \
              '2026-06-09 12:34:56Z'::timestamptz, \
              '2026-06-09'::date, \
              1234567890123456.789, 'ada')",
            &[],
        )
        .await
        .unwrap();

        let rows = db
            .query(
                "SELECT id, created_at, updated_at, day, amount, name FROM atlas_decode_probe",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let cols = &rows[0].columns;
        // Each native column decodes to a non-null string, not a decode error.
        assert!(
            matches!(&cols[0].1, serde_json::Value::String(s) if s.contains("0000-4000")),
            "uuid: {:?}",
            cols[0].1
        );
        assert!(
            matches!(&cols[1].1, serde_json::Value::String(s) if s.contains("2026-06-09")),
            "timestamp: {:?}",
            cols[1].1
        );
        assert!(
            matches!(&cols[2].1, serde_json::Value::String(s) if s.contains("2026-06-09")),
            "timestamptz: {:?}",
            cols[2].1
        );
        assert!(
            matches!(&cols[3].1, serde_json::Value::String(s) if s == "2026-06-09"),
            "date: {:?}",
            cols[3].1
        );
        // NUMERIC must round-trip to the EXACT decimal string (precision-safe).
        assert_eq!(
            cols[4].1,
            serde_json::Value::String("1234567890123456.789".into()),
            "numeric: {:?}",
            cols[4].1
        );
        assert_eq!(cols[5].1, serde_json::Value::String("ada".into()));

        db.execute("DROP TABLE atlas_decode_probe", &[])
            .await
            .unwrap();
        db.close().await;
    }

    /// Postgres arrays decode to JSON arrays (gated behind `ATLAS_PG_TEST_URL`).
    /// A `text[]` column fell through to `try_get::<Option<String>>`, which sqlx
    /// refuses for `TEXT[]` — so every `SELECT *` over its table failed. Each
    /// element is mapped as the scalar of its type is; a NULL element is `null`.
    #[tokio::test]
    async fn test_pg_array_decode() {
        let url = match std::env::var("ATLAS_PG_TEST_URL") {
            Ok(u) => u,
            Err(_) => return, // no PG configured — skip
        };
        let db = Database::connect(&DbConfig {
            url,
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: None,
        })
        .await
        .unwrap();

        let rows = db
            .query(
                "SELECT \
                   ARRAY['ab', NULL, 'c,\"d']::text[] AS texts, \
                   '{}'::text[] AS empty, \
                   NULL::text[] AS absent, \
                   ARRAY['x']::varchar[] AS varchars, \
                   ARRAY[1, NULL]::int2[] AS smalls, \
                   ARRAY[2147483647]::int4[] AS ints, \
                   ARRAY[42, 9007199254740993]::int8[] AS bigs, \
                   ARRAY[1.5]::float4[] AS reals, \
                   ARRAY[2.25]::float8[] AS doubles, \
                   ARRAY[1234567890123456.789, NULL]::numeric[] AS decimals, \
                   ARRAY[true, false, NULL]::bool[] AS flags, \
                   ARRAY['00000000-0000-4000-8000-000000000001']::uuid[] AS ids, \
                   ARRAY['{\"$bytes\":\"AAAA\"}', '[1]']::jsonb[] AS docs, \
                   ARRAY['2026-06-09 12:34:56']::timestamp[] AS stamps, \
                   ARRAY['2026-06-09 12:34:56Z']::timestamptz[] AS zoned, \
                   ARRAY['2026-06-09']::date[] AS days, \
                   ARRAY['12:34:56']::time[] AS times",
                &[],
            )
            .await
            .unwrap();
        let cell = |name: &str| {
            rows[0]
                .columns
                .iter()
                .find(|(column, _)| &**column == name)
                .map(|(_, value)| value.clone())
                .unwrap_or_else(|| panic!("no column {name}"))
        };
        use serde_json::json;
        assert_eq!(cell("texts"), json!(["ab", null, "c,\"d"]));
        assert_eq!(cell("empty"), json!([]));
        assert_eq!(cell("absent"), json!(null));
        assert_eq!(cell("varchars"), json!(["x"]));
        assert_eq!(cell("smalls"), json!([1, null]));
        assert_eq!(cell("ints"), json!([2147483647]));
        assert_eq!(cell("bigs"), json!([42, "9007199254740993"]));
        assert_eq!(cell("reals"), json!([1.5]));
        assert_eq!(cell("doubles"), json!([2.25]));
        assert_eq!(cell("decimals"), json!(["1234567890123456.789", null]));
        assert_eq!(cell("flags"), json!([true, false, null]));
        assert_eq!(cell("ids"), json!(["00000000-0000-4000-8000-000000000001"]));
        assert_eq!(cell("docs"), json!([{ "$bytes": "AAAA" }, [1]]));
        assert_eq!(cell("stamps"), json!(["2026-06-09T12:34:56.000000Z"]));
        assert_eq!(cell("zoned"), json!(["2026-06-09T12:34:56+00:00"]));
        assert_eq!(cell("days"), json!(["2026-06-09"]));
        assert_eq!(cell("times"), json!(["12:34:56"]));

        // Enums: the binary form of a label is the label, for a cell and for
        // each element of an enum array.
        db.execute("DROP TYPE IF EXISTS atlas_probe_mood", &[])
            .await
            .unwrap();
        db.execute("CREATE TYPE atlas_probe_mood AS ENUM ('ok', 'meh')", &[])
            .await
            .unwrap();
        let rows = db
            .query(
                "SELECT 'meh'::atlas_probe_mood AS mood, \
                   ARRAY['ok', NULL, 'meh']::atlas_probe_mood[] AS moods",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(rows[0].columns[0].1, json!("meh"));
        assert_eq!(rows[0].columns[1].1, json!(["ok", null, "meh"]));
        db.execute("DROP TYPE atlas_probe_mood", &[]).await.unwrap();

        // A type with no decoder: NULL is still null, a value is an error
        // naming the column rather than its binary form read as text.
        let rows = db
            .query("SELECT NULL::interval AS span", &[])
            .await
            .unwrap();
        assert_eq!(rows[0].columns[0].1, json!(null));
        let err = db
            .query("SELECT '1 day'::interval AS span", &[])
            .await
            .unwrap_err();
        assert!(
            err.contains("Column 'span' (type INTERVAL): decode failed"),
            "{err}"
        );
        // sqlx reads one-dimensional arrays only: refused, not flattened.
        let err = db
            .query("SELECT ARRAY[['a'], ['b']]::text[] AS grid", &[])
            .await
            .unwrap_err();
        assert!(err.contains("only one-dimensional arrays"), "{err}");

        db.close().await;
    }

    /// MySQL native-type decode (gated behind `ATLAS_MYSQL_TEST_URL`). MySQL used
    /// to ride the `Any` pool, which can't even represent DATETIME/DECIMAL; this
    /// proves the native `MySqlPool` path decodes them. Run with e.g.:
    ///   ATLAS_MYSQL_TEST_URL=mysql://atlas:atlas@127.0.0.1:3307/atlas \
    ///     cargo test -p atlas-db mysql_native -- --nocapture
    #[tokio::test]
    async fn test_mysql_native_type_decode() {
        let url = match std::env::var("ATLAS_MYSQL_TEST_URL") {
            Ok(u) => u,
            Err(_) => return,
        };
        let db = Database::connect(&DbConfig {
            url,
            pool_min: Some(1),
            pool_max: Some(1),
            sqlite_pragmas: None,
            connect_retries: None,
            connect_backoff_ms: None,
            connect_timeout_ms: None,
        })
        .await
        .unwrap();

        db.execute("DROP TABLE IF EXISTS atlas_my_probe", &[])
            .await
            .unwrap();
        db.execute(
            "CREATE TABLE atlas_my_probe (id int, big bigint unsigned, created_at datetime, \
             day date, amount decimal(30,3), flag tinyint(1), name varchar(50))",
            &[],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO atlas_my_probe VALUES \
             (42, 18446744073709551615, '2026-06-09 12:34:56', '2026-06-09', \
              1234567890123456.789, 1, 'ada')",
            &[],
        )
        .await
        .unwrap();

        let rows = db
            .query(
                "SELECT id, big, created_at, day, amount, flag, name FROM atlas_my_probe",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let c = &rows[0].columns;
        assert_eq!(c[0].1, serde_json::Value::from(42i64), "int: {:?}", c[0].1);
        // bigint unsigned max — decoded through the u64 path, and past 2^53 a
        // JS number would round it, so it arrives as its exact decimal string
        // (`u64_to_json`).
        assert_eq!(
            c[1].1,
            serde_json::json!("18446744073709551615"),
            "bigint unsigned: {:?}",
            c[1].1
        );
        assert!(
            matches!(&c[2].1, serde_json::Value::String(s) if s.contains("2026-06-09")),
            "datetime: {:?}",
            c[2].1
        );
        assert!(
            matches!(&c[3].1, serde_json::Value::String(s) if s == "2026-06-09"),
            "date: {:?}",
            c[3].1
        );
        assert_eq!(
            c[4].1,
            serde_json::Value::String("1234567890123456.789".into()),
            "decimal: {:?}",
            c[4].1
        );
        // TINYINT(1) is MySQL's "bool" — surfaces as an integer 0/1.
        assert!(
            matches!(&c[5].1, serde_json::Value::Number(_)),
            "tinyint: {:?}",
            c[5].1
        );
        assert_eq!(c[6].1, serde_json::Value::String("ada".into()));

        db.execute("DROP TABLE atlas_my_probe", &[]).await.unwrap();
        db.close().await;
    }
}
