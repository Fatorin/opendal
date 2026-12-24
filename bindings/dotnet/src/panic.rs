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

//! Panic containment for the FFI boundary.
//!
//! A panic that reaches an `extern "C"` function aborts the process, and a
//! panic in a spawned operation skips its completion callback, which leaves the
//! managed task pending forever. Exports and spawned operations run through
//! these helpers so the caller receives an error instead.

use std::any::Any;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};

use asyncband::mutex::{Mutex, MutexGuard};
use futures::FutureExt;

use crate::error::{ErrorCode, OpenDALError};

#[cfg(panic = "abort")]
compile_error!(
    "the .NET binding catches panics at its FFI boundary and requires panic = \"unwind\""
);

/// Run the body of an export and report a panic as its error.
pub fn catch_panic<T>(body: impl FnOnce() -> Result<T, OpenDALError>) -> Result<T, OpenDALError> {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|payload| Err(panic_error(&*payload)))
}

/// Run a spawned operation and report a panic as its error.
///
/// Invoke the completion callback after this returns, so that it runs exactly
/// once whether or not the operation panicked.
pub async fn catch_panic_async<T>(
    operation: impl Future<Output = Result<T, OpenDALError>>,
) -> Result<T, OpenDALError> {
    AssertUnwindSafe(operation)
        .catch_unwind()
        .await
        .unwrap_or_else(|payload| Err(panic_error(&*payload)))
}

/// Run the body of a release export, which has no way to report an error.
///
/// The panic hook has already logged the panic when this discards it.
pub fn catch_release_panic(release: impl FnOnce()) {
    let _ = catch_unwind(AssertUnwindSafe(release));
}

fn panic_error(payload: &(dyn Any + Send)) -> OpenDALError {
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic payload");
    OpenDALError::from_error(
        ErrorCode::Unexpected,
        format!("native code panicked: {message}"),
    )
}

/// An async mutex that rejects further use once a holder has panicked.
///
/// A panic can leave a writer, reader, or lister partway through an operation.
/// Continuing from there could commit a truncated object or skip data, so later
/// calls fail instead. Only an abort may still run.
pub struct PoisonMutex<T> {
    inner: Mutex<T>,
    poisoned: AtomicBool,
}

impl<T> PoisonMutex<T> {
    pub fn new(value: T) -> Self {
        Self {
            inner: Mutex::new(value),
            poisoned: AtomicBool::new(false),
        }
    }

    pub async fn lock(&self) -> Result<PoisonGuard<'_, T>, OpenDALError> {
        let guard = self.lock_for_abort().await;
        // The mutex orders this load after the store in `PoisonGuard::drop`.
        if self.poisoned.load(Ordering::Relaxed) {
            return Err(OpenDALError::from_error(
                ErrorCode::Unexpected,
                "the handle is unusable because native code panicked in an earlier call",
            ));
        }

        Ok(guard)
    }

    /// Lock even after a panic, for aborting only.
    ///
    /// Abort discards the write, so it cannot commit what the panic left
    /// behind, and it lets the backend clean up the parts already uploaded.
    pub async fn lock_for_abort(&self) -> PoisonGuard<'_, T> {
        PoisonGuard {
            guard: self.inner.lock().await,
            poisoned: &self.poisoned,
        }
    }
}

pub struct PoisonGuard<'a, T> {
    guard: MutexGuard<'a, T>,
    poisoned: &'a AtomicBool,
}

impl<T> Deref for PoisonGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T> DerefMut for PoisonGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

impl<T> Drop for PoisonGuard<'_, T> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.poisoned.store(true, Ordering::Relaxed);
        }
    }
}
