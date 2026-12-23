//! Test-only helpers shared across the crate's `#[cfg(test)]` modules.
//!
//! Several test modules need to mutate process environment variables
//! (most often `PACEFLOW_HOME`) and rely on a mutex to serialize those
//! mutations. Previously each module had its own local `OnceLock<Mutex<()>>`,
//! which meant a test in one module could change a shared env var while a
//! test in another module was mid-flight. This module exposes a single
//! process-wide lock plus a `ScopedEnvVar` RAII guard so every test that
//! touches the environment goes through the same critical section.
//!
//! `ScopedEnvVar` checks that its thread holds the lock both when it changes a
//! variable and when it puts the old value back. A value restored after the
//! lock is released lands in the middle of the next test.

use std::cell::Cell;
use std::ffi::{OsStr, OsString};
use std::sync::{Mutex, MutexGuard, OnceLock};

thread_local! {
    static HOLDS_ENV_LOCK: Cell<bool> = const { Cell::new(false) };
}

pub fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

/// The process-wide env lock. Every `ScopedEnvVar` must drop before it: take
/// it first in a test, and put it after any `ScopedEnvVar` in a struct or
/// tuple, whose fields drop in declaration order.
pub struct EnvLock {
    _guard: MutexGuard<'static, ()>,
}

impl Drop for EnvLock {
    fn drop(&mut self) {
        HOLDS_ENV_LOCK.with(|held| held.set(false));
    }
}

pub fn lock_env() -> EnvLock {
    let guard = env_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    HOLDS_ENV_LOCK.with(|held| held.set(true));
    EnvLock { _guard: guard }
}

fn assert_env_locked(key: &str, action: &str) {
    // A second panic while unwinding would abort the whole test binary.
    if !HOLDS_ENV_LOCK.with(Cell::get) && !std::thread::panicking() {
        panic!(
            "{action} {key} without holding test_support::lock_env(); \
             take the lock before the first ScopedEnvVar and drop it after the last"
        );
    }
}

pub struct ScopedEnvVar {
    key: &'static str,
    original: Option<OsString>,
}

impl ScopedEnvVar {
    pub fn set(key: &'static str, value: impl AsRef<OsStr>) -> Self {
        assert_env_locked(key, "set");
        let original = std::env::var_os(key);
        unsafe {
            std::env::set_var(key, value);
        }
        Self { key, original }
    }

    pub fn unset(key: &'static str) -> Self {
        assert_env_locked(key, "unset");
        let original = std::env::var_os(key);
        unsafe {
            std::env::remove_var(key);
        }
        Self { key, original }
    }
}

impl Drop for ScopedEnvVar {
    fn drop(&mut self) {
        assert_env_locked(self.key, "restored");
        match &self.original {
            Some(value) => unsafe {
                std::env::set_var(self.key, value);
            },
            None => unsafe {
                std::env::remove_var(self.key);
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "VCA_TEST_SUPPORT_PROBE";

    #[test]
    fn a_variable_is_restored_while_the_lock_is_still_held() {
        let _lock = lock_env();
        {
            let _var = ScopedEnvVar::set(KEY, "inside");
            assert_eq!(std::env::var(KEY).as_deref(), Ok("inside"));
        }
        assert!(std::env::var_os(KEY).is_none());
    }

    #[test]
    #[should_panic(expected = "without holding test_support::lock_env()")]
    fn changing_a_variable_without_the_lock_panics() {
        let _var = ScopedEnvVar::set(KEY, "unlocked");
    }

    #[test]
    fn restoring_after_the_lock_is_released_panics() {
        // The bug behind the flaky Codex test: a (lock, var) tuple drops the
        // lock first, so the old value came back during the next test.
        let result = std::panic::catch_unwind(|| {
            let lock = lock_env();
            let var = ScopedEnvVar::set(KEY, "leaked");
            drop((lock, var));
        });
        let message = result.unwrap_err();
        let message = message
            .downcast_ref::<String>()
            .map(String::as_str)
            .unwrap_or_default();
        assert!(message.starts_with("restored"), "{message}");
        // The panic came before the restore; clean up under the lock.
        let _lock = lock_env();
        unsafe {
            std::env::remove_var(KEY);
        }
    }
}
