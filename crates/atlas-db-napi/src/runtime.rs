//! The Tokio runtime that runs every native database call.
//!
//! napi-rs runs each `async fn` of this addon on a runtime of its own. The
//! calls used to hop from there onto a second, shared runtime
//! (`ream_napi_core::shared_runtime`), which cost a cross-thread wake-up and a
//! second set of worker threads per query for no gain: the result had to come
//! back to the first one to settle the promise. Measured on a one-row read with
//! 32 calls in flight, the napi workers alone were 15 percent of the CPU spent
//! by the whole process.
//!
//! There is now one runtime, built here and handed to napi-rs, so the pool, the
//! decoder and the promise all live on the same workers.
//!
//! One worker thread by default, as in ream: the JavaScript thread is the
//! bottleneck of a Node process and extra workers only compete with it for the
//! same cores. `REAM_WORKER_THREADS` holds a positive integer that raises the
//! count.

use napi_derive::module_init;

/// Environment variable that overrides the number of runtime workers.
const WORKER_THREADS_ENV: &str = "REAM_WORKER_THREADS";

/// Worker count when `REAM_WORKER_THREADS` is unset or invalid.
const DEFAULT_WORKER_THREADS: usize = 1;

fn worker_threads(requested: Option<&str>) -> usize {
    requested
        .and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|count| *count > 0)
        .unwrap_or(DEFAULT_WORKER_THREADS)
}

#[module_init]
fn init_runtime() {
    let workers = worker_threads(std::env::var(WORKER_THREADS_ENV).ok().as_deref());
    match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .thread_name("atlas-worker")
        .build()
    {
        Ok(runtime) => napi::bindgen_prelude::create_custom_tokio_runtime(runtime),
        // napi-rs then builds its own default runtime at the first call, which
        // is slower but correct.
        Err(error) => eprintln!("atlas: custom runtime not built, using the default: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_one_worker() {
        assert_eq!(worker_threads(None), 1);
    }

    #[test]
    fn honours_a_positive_override() {
        assert_eq!(worker_threads(Some("1")), 1);
        assert_eq!(worker_threads(Some(" 3 ")), 3);
    }

    #[test]
    fn ignores_an_invalid_override() {
        for bad in ["0", "-1", "two", ""] {
            assert_eq!(worker_threads(Some(bad)), DEFAULT_WORKER_THREADS);
        }
    }
}
