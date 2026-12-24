// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;
use std::ffi::c_void;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread::available_parallelism;

use tokio::sync::oneshot;

use crate::error::OpenDALError;
use crate::result::OpendalExecutorResult;
use crate::utils::config_invalid_error;

static DEFAULT_EXECUTOR: OnceLock<Arc<Executor>> = OnceLock::new();

type CanceledCallback = extern "C" fn(context: i64);

/// Unfinished operations, by the context of their completion callback.
static OPERATIONS: LazyLock<Mutex<HashMap<i64, oneshot::Sender<CanceledCallback>>>> =
    LazyLock::new(Default::default);

fn operations() -> MutexGuard<'static, HashMap<i64, oneshot::Sender<CanceledCallback>>> {
    OPERATIONS.lock().unwrap_or_else(PoisonError::into_inner)
}

pub struct Executor {
    runtime: Option<tokio::runtime::Runtime>,
}

impl Executor {
    fn new(threads: usize) -> Result<Self, OpenDALError> {
        if threads == 0 {
            return Err(config_invalid_error(
                "executor threads must be greater than 0",
            ));
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .map_err(|e| {
                OpenDALError::from_opendal_error(
                    opendal::Error::new(
                        opendal::ErrorKind::Unexpected,
                        "failed to create tokio runtime",
                    )
                    .set_source(e),
                )
            })?;

        Ok(Self {
            runtime: Some(runtime),
        })
    }

    fn runtime(&self) -> &tokio::runtime::Runtime {
        self.runtime
            .as_ref()
            .expect("executor runtime is only taken in Drop")
    }

    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime().block_on(future)
    }

    pub fn spawn<F>(self: &Arc<Self>, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        // Keep the executor alive until the spawned future finishes so freeing
        // the caller's handles does not cancel in-flight FFI callbacks.
        let keep_alive = Arc::clone(self);
        self.runtime().spawn(async move {
            let _keep_alive = keep_alive;
            future.await
        })
    }

    /// Spawn an operation that ends by invoking its completion callback.
    ///
    /// `operation_cancel` can stop it before that. The canceled callback then runs
    /// instead, after the operation has been dropped.
    pub fn spawn_operation(
        self: &Arc<Self>,
        context: i64,
        operation: impl Future<Output = ()> + Send + 'static,
    ) {
        let (cancel, canceled) = oneshot::channel();
        operations().insert(context, cancel);
        self.spawn(async move {
            tokio::select! {
                // Prefer a finished operation, so that its result is not lost.
                biased;
                _ = operation => {
                    operations().remove(&context);
                }
                Ok(callback) = canceled => callback(context),
            }
        });
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        let Some(runtime) = self.runtime.take() else {
            return;
        };

        // Dropping a Tokio runtime inside an async runtime context panics and
        // aborts across `extern "C"`. Use non-blocking shutdown when the last
        // reference drops on a runtime thread (for example when the final
        // in-flight task finishes or a completion callback frees handles).
        if tokio::runtime::Handle::try_current().is_ok() {
            runtime.shutdown_background();
        } else {
            drop(runtime);
        }
    }
}

fn default_executor() -> Result<Arc<Executor>, OpenDALError> {
    if let Some(executor) = DEFAULT_EXECUTOR.get() {
        return Ok(executor.clone());
    }

    let threads = available_parallelism().map(NonZeroUsize::get).unwrap_or(1);
    let executor = Arc::new(Executor::new(threads)?);

    if DEFAULT_EXECUTOR.set(executor.clone()).is_ok() {
        return Ok(executor);
    }

    if let Some(existing) = DEFAULT_EXECUTOR.get() {
        return Ok(existing.clone());
    }

    Ok(executor)
}

/// Resolve the executor an operator binds at construction.
///
/// # Safety
///
/// `executor` must be either null or a pointer previously returned by
/// `executor_create` that stays alive for the duration of this call. The
/// returned clone keeps the runtime alive on its own afterwards.
pub(crate) unsafe fn executor_or_default(
    executor: *const c_void,
) -> Result<Arc<Executor>, OpenDALError> {
    if executor.is_null() {
        return default_executor();
    }

    // SAFETY: per the contract above the pointer came from `executor_create`'s
    // `Arc::into_raw` and is still alive, so bumping the strong count and
    // rebuilding an owned clone is sound.
    unsafe {
        let executor = executor as *const Executor;
        Arc::increment_strong_count(executor);
        Ok(Arc::from_raw(executor))
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn executor_create(threads: usize) -> OpendalExecutorResult {
    match Executor::new(threads) {
        Ok(executor) => OpendalExecutorResult::ok(Arc::into_raw(Arc::new(executor)) as *mut c_void),
        Err(error) => OpendalExecutorResult::from_error(error),
    }
}

/// # Safety
///
/// - `executor` must be either null or a pointer returned by `executor_create`.
/// - The pointer must not be used after this call.
/// - This function must be called at most once for the same pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn executor_free(executor: *mut c_void) {
    if executor.is_null() {
        return;
    }

    // SAFETY: reclaims the reference handed out by `executor_create`.
    // Operators and in-flight spawned tasks hold their own clones, so work
    // keeps its runtime alive until completion.
    unsafe {
        drop(Arc::from_raw(executor as *const Executor));
    }
}

/// Request that the operation with the given callback context stops.
///
/// Exactly one callback runs for each operation: its own if it finishes first, or
/// `callback` after it has stopped. A finished operation ignores this call.
///
/// A stopped operation sends no further requests. One that the HTTP client is
/// already sending, or file I/O that already started, can still take effect.
/// # Safety
///
/// - `callback` must be a valid function pointer and remain callable until invoked.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn operation_cancel(context: i64, callback: Option<CanceledCallback>) {
    let Some(callback) = callback else {
        return;
    };

    if let Some(cancel) = operations().remove(&context) {
        // Sending fails if the operation has just finished.
        let _ = cancel.send(callback);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn spawn_keeps_runtime_alive_after_external_drop() {
        let executor = Arc::new(Executor::new(1).expect("create executor"));
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();

        let handle = executor.spawn(async move {
            started_tx.send(()).expect("signal task started");
            release_rx.await.expect("receive release signal");
            42usize
        });

        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("spawned task should start");

        // Drop the caller's last handle while the spawned task is suspended.
        drop(executor);

        release_tx
            .send(())
            .expect("runtime must not cancel in-flight task when caller drops executor");

        let output = futures::executor::block_on(handle).expect(
            "in-flight task must finish without cancellation or panic on final executor drop",
        );
        assert_eq!(output, 42);
    }

    #[test]
    fn dropping_executor_inside_runtime_does_not_panic() {
        let host = Arc::new(Executor::new(1).expect("create host executor"));
        let target = Arc::new(Executor::new(1).expect("create target executor"));

        let handle = host.spawn(async move {
            drop(target);
        });

        futures::executor::block_on(handle)
            .expect("dropping executor on a Tokio worker thread must not panic");
    }

    #[test]
    fn canceled_operation_stops_before_its_callback() {
        static STOPPED: OnceLock<()> = OnceLock::new();
        static CALLBACK: OnceLock<mpsc::Sender<bool>> = OnceLock::new();

        struct Operation;
        impl Drop for Operation {
            fn drop(&mut self) {
                let _ = STOPPED.set(());
            }
        }

        extern "C" fn on_canceled(_: i64) {
            let stopped = STOPPED.get().is_some();
            let _ = CALLBACK.get().map(|sender| sender.send(stopped));
        }

        let (sender, receiver) = mpsc::channel();
        CALLBACK.set(sender).expect("set callback once");
        let executor = Arc::new(Executor::new(1).expect("create executor"));
        let operation = Operation;
        executor.spawn_operation(i64::MIN, async move {
            let _operation = operation;
            std::future::pending::<()>().await;
        });

        unsafe { operation_cancel(i64::MIN, Some(on_canceled)) };

        assert_eq!(receiver.recv_timeout(Duration::from_secs(5)), Ok(true));
    }
}
