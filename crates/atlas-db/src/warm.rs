//! Reuse of a connection that has just served a statement.
//!
//! The sqlx pool sends a ping before it lends a connection and another one
//! after it gets it back. The second cannot be switched off. Every query then
//! costs three round trips to the server instead of one, and a one-row read
//! spends more time on the pings than on its own statement.
//!
//! [`WarmPool`] sits in front of the sqlx pool. A connection whose statement
//! succeeded waits here for the next one, for [`WARM_FOR`] at most, and is lent
//! again without a ping. Everything else still goes through sqlx and its pings:
//! a connection idle for longer, one whose statement failed or was cancelled,
//! and one that carried a transaction.
//!
//! What it changes: a server that goes away is noticed by the first statement
//! sent within [`WARM_FOR`] of the previous one, not by a ping before it.

use sqlx::pool::PoolConnection;
use sqlx::{Database, Error, Pool, SqlStr, Transaction};
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// How long a connection may wait here before it goes back to sqlx.
const WARM_FOR: Duration = Duration::from_secs(1);

/// How long a connection in constant use may stay out of the sqlx pool, which
/// is where `max_lifetime` is applied.
const CHECK_IN_AFTER: Duration = Duration::from_secs(30);

struct WarmConnection<DB: Database> {
    conn: PoolConnection<DB>,
    /// When sqlx lent it.
    out_since: Instant,
    idle_since: Instant,
}

struct Shelf<DB: Database> {
    /// Oldest first; the most recently used one is lent first, so a quiet
    /// application keeps few connections busy.
    idle: Vec<WarmConnection<DB>>,
    /// Whether the task that empties the shelf is running.
    sweeping: bool,
    closed: bool,
}

struct Inner<DB: Database> {
    pool: Pool<DB>,
    /// One permit per connection of the pool. Whoever holds one is certain to
    /// get a connection: either one waits on the shelf, or sqlx has one to
    /// lend. Without it, a caller waiting on sqlx would never see a connection
    /// put on the shelf.
    permits: Arc<Semaphore>,
    shelf: Mutex<Shelf<DB>>,
}

impl<DB: Database> Inner<DB> {
    fn shelf(&self) -> MutexGuard<'_, Shelf<DB>> {
        self.shelf.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A sqlx pool that lends a connection used a moment ago without testing it.
pub struct WarmPool<DB: Database> {
    inner: Arc<Inner<DB>>,
}

impl<DB: Database> WarmPool<DB> {
    pub fn new(pool: Pool<DB>) -> Self {
        let max = usize::try_from(pool.options().get_max_connections()).unwrap_or(usize::MAX);
        Self {
            inner: Arc::new(Inner {
                pool,
                permits: Arc::new(Semaphore::new(max.min(Semaphore::MAX_PERMITS))),
                shelf: Mutex::new(Shelf {
                    idle: Vec::new(),
                    sweeping: false,
                    closed: false,
                }),
            }),
        }
    }

    /// The sqlx pool behind. Do not acquire from it: see [`Inner::permits`].
    pub fn pool(&self) -> &Pool<DB> {
        &self.inner.pool
    }

    /// Borrow a connection, waiting at most the pool's acquire timeout.
    pub async fn acquire(&self) -> Result<Lease<DB>, Error> {
        let limit = self.inner.pool.options().get_acquire_timeout();
        tokio::time::timeout(limit, self.acquire_untimed())
            .await
            .unwrap_or(Err(Error::PoolTimedOut))
    }

    async fn acquire_untimed(&self) -> Result<Lease<DB>, Error> {
        let permit = Arc::clone(&self.inner.permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::PoolClosed)?;
        let warm = self.inner.shelf().idle.pop();
        let (conn, out_since) = match warm {
            Some(warm) if warm.idle_since.elapsed() < WARM_FOR => (warm.conn, warm.out_since),
            stale => {
                // Back to sqlx, which tests it before it is lent again.
                drop(stale);
                (self.inner.pool.acquire().await?, Instant::now())
            }
        };
        Ok(Lease {
            conn,
            out_since,
            inner: Arc::clone(&self.inner),
            permit,
        })
    }

    /// Open a transaction, with `statement` in place of a plain `BEGIN`.
    pub async fn begin(&self, statement: Option<SqlStr>) -> Result<PinnedTransaction<DB>, Error> {
        let (conn, permit) = self.acquire().await?.into_parts();
        Ok(PinnedTransaction {
            tx: Transaction::begin(conn, statement).await?,
            _permit: permit,
        })
    }

    pub async fn close(&self) {
        self.inner.permits.close();
        let idle = {
            let mut shelf = self.inner.shelf();
            shelf.closed = true;
            std::mem::take(&mut shelf.idle)
        };
        drop(idle);
        self.inner.pool.close().await;
    }
}

/// A borrowed connection. Dropped, it goes back to sqlx, which tests it;
/// [`Lease::keep_warm`] is for a connection known to be in a good state.
pub struct Lease<DB: Database> {
    // Field order is drop order: the connection goes before its permit.
    conn: PoolConnection<DB>,
    out_since: Instant,
    inner: Arc<Inner<DB>>,
    permit: OwnedSemaphorePermit,
}

impl<DB: Database> Lease<DB> {
    /// Hand the connection to the next caller without a test. Only after a
    /// statement that ran to its end without an error.
    pub fn keep_warm(self) {
        let Self {
            conn,
            out_since,
            inner,
            permit,
        } = self;
        if out_since.elapsed() >= CHECK_IN_AFTER {
            return;
        }
        let sweep = {
            let mut shelf = inner.shelf();
            if shelf.closed {
                drop(shelf);
                return;
            }
            shelf.idle.push(WarmConnection {
                conn,
                out_since,
                idle_since: Instant::now(),
            });
            !std::mem::replace(&mut shelf.sweeping, true)
        };
        // Only now may the next caller look at the shelf.
        drop(permit);
        if sweep {
            tokio::spawn(sweep_shelf(inner));
        }
    }

    /// The connection and its permit, for a use that ends with a drop. The
    /// permit has to live as long as the connection is held.
    pub fn into_parts(self) -> (PoolConnection<DB>, OwnedSemaphorePermit) {
        (self.conn, self.permit)
    }
}

impl<DB: Database> Deref for Lease<DB> {
    type Target = DB::Connection;

    fn deref(&self) -> &Self::Target {
        &self.conn
    }
}

impl<DB: Database> DerefMut for Lease<DB> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.conn
    }
}

/// Give back to sqlx the connections nobody asked for, until none is left.
///
/// It owns the pool rather than watching it: a connection dropped outside the
/// runtime (by the JavaScript garbage collector) would panic, so the pool must
/// outlive its shelf.
async fn sweep_shelf<DB: Database>(inner: Arc<Inner<DB>>) {
    loop {
        tokio::time::sleep(WARM_FOR).await;
        let cold: Vec<_> = {
            let mut shelf = inner.shelf();
            let count = shelf
                .idle
                .iter()
                .take_while(|warm| warm.idle_since.elapsed() >= WARM_FOR)
                .count();
            let cold = shelf.idle.drain(..count).collect();
            if shelf.idle.is_empty() {
                shelf.sweeping = false;
                drop(shelf);
                return drop::<Vec<WarmConnection<DB>>>(cold);
            }
            cold
        };
        drop(cold);
    }
}

/// A transaction that holds its place in the pool until it ends.
pub struct PinnedTransaction<DB: Database> {
    tx: Transaction<'static, DB>,
    _permit: OwnedSemaphorePermit,
}

impl<DB: Database> PinnedTransaction<DB> {
    pub fn conn(&mut self) -> &mut DB::Connection {
        &mut self.tx
    }

    pub async fn commit(self) -> Result<(), Error> {
        self.tx.commit().await
    }

    pub async fn rollback(self) -> Result<(), Error> {
        self.tx.rollback().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;
    use sqlx::Sqlite;

    async fn pool(max: u32) -> WarmPool<Sqlite> {
        WarmPool::new(
            SqlitePoolOptions::new()
                .max_connections(max)
                .acquire_timeout(Duration::from_millis(300))
                .connect("sqlite::memory:")
                .await
                .expect("in-memory database"),
        )
    }

    fn shelved(pool: &WarmPool<Sqlite>) -> usize {
        pool.inner.shelf().idle.len()
    }

    #[tokio::test]
    async fn a_warm_connection_is_lent_again() {
        let pool = pool(4).await;
        let mut lease = pool.acquire().await.unwrap();
        sqlx::query("CREATE TEMP TABLE mine (x)")
            .execute(&mut *lease)
            .await
            .unwrap();
        lease.keep_warm();
        assert_eq!(shelved(&pool), 1);
        // A temporary table is only visible to the connection that made it.
        let mut lease = pool.acquire().await.unwrap();
        sqlx::query("SELECT * FROM mine")
            .fetch_all(&mut *lease)
            .await
            .unwrap();
        assert_eq!(pool.pool().size(), 1);
    }

    #[tokio::test]
    async fn a_dropped_lease_goes_back_to_sqlx() {
        let pool = pool(1).await;
        drop(pool.acquire().await.unwrap());
        assert_eq!(shelved(&pool), 0);
        pool.acquire().await.unwrap();
    }

    #[tokio::test]
    async fn the_shelf_empties_itself() {
        let pool = pool(2).await;
        pool.acquire().await.unwrap().keep_warm();
        assert_eq!(shelved(&pool), 1);
        tokio::time::sleep(WARM_FOR * 5 / 2).await;
        assert_eq!(shelved(&pool), 0);
        assert!(!pool.inner.shelf().sweeping);
        assert_eq!(pool.pool().num_idle(), 1);
    }

    #[tokio::test]
    async fn never_more_than_max_and_a_waiter_gets_the_warm_one() {
        let pool = pool(1).await;
        let lease = pool.acquire().await.unwrap();
        assert!(matches!(pool.acquire().await, Err(Error::PoolTimedOut)));
        let (next, ()) = tokio::join!(pool.acquire(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            lease.keep_warm();
        });
        next.unwrap();
        assert_eq!(pool.pool().size(), 1);
    }

    #[tokio::test]
    async fn a_transaction_holds_its_place() {
        let pool = pool(1).await;
        pool.acquire().await.unwrap().keep_warm();
        let tx = pool.begin(None).await.unwrap();
        assert!(matches!(pool.acquire().await, Err(Error::PoolTimedOut)));
        tx.commit().await.unwrap();
        pool.acquire().await.unwrap();
    }

    #[tokio::test]
    async fn many_callers_share_few_connections() {
        let pool = Arc::new(pool(3).await);
        let tasks: Vec<_> = (0..300)
            .map(|i| {
                let pool = Arc::clone(&pool);
                tokio::spawn(async move {
                    let mut lease = pool.acquire().await.unwrap();
                    sqlx::query("SELECT 1").execute(&mut *lease).await.unwrap();
                    if i % 3 == 0 {
                        drop(lease);
                    } else {
                        lease.keep_warm();
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        assert!(pool.pool().size() <= 3);
    }

    #[tokio::test]
    async fn close_empties_the_shelf_and_refuses_new_callers() {
        let pool = pool(2).await;
        let held = pool.acquire().await.unwrap();
        pool.acquire().await.unwrap().keep_warm();
        let ((), ()) = tokio::join!(pool.close(), async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            held.keep_warm();
        });
        assert_eq!(shelved(&pool), 0);
        assert_eq!(pool.pool().size(), 0);
        assert!(matches!(pool.acquire().await, Err(Error::PoolClosed)));
    }
}
