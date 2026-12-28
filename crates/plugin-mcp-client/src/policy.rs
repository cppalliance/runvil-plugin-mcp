//! Execution limits live with the configured server, across runs and reconnects.
//! They affect live work, not destination identity or recorded catalogs.

use std::sync::Arc;
use std::time::Duration;

use runvil_plugin_sdk::{ToolError, ToolErrorKind, sys::RV_MAX_RESULT};
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) const DEFAULT_STARTUP: Duration = Duration::from_mins(2);
const DEFAULT_CALL: Duration = Duration::from_mins(5);

#[derive(Debug)]
pub(crate) struct Policy {
    pub startup: Duration,
    call: Duration,
    result_bytes: usize,
    max_concurrent: u64,
    queue_capacity: u64,
    gate: Option<Gate>,
}

#[derive(Debug)]
struct Gate {
    admitted: Arc<Semaphore>,
    running: Arc<Semaphore>,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            startup: DEFAULT_STARTUP,
            call: DEFAULT_CALL,
            result_bytes: RV_MAX_RESULT,
            max_concurrent: 0,
            queue_capacity: 0,
            gate: None,
        }
    }
}

impl Policy {
    pub(crate) fn fingerprint_into(&self, digest: &mut sha2::Sha256) {
        use sha2::Digest;
        digest.update(self.startup.as_secs().to_be_bytes());
        digest.update(self.call.as_secs().to_be_bytes());
        digest.update((self.result_bytes as u64).to_be_bytes());
        digest.update(self.max_concurrent.to_be_bytes());
        digest.update(self.queue_capacity.to_be_bytes());
    }

    pub(crate) fn parse(entry: &Value) -> Result<Self, &'static str> {
        let mut policy = Self::default();
        let seconds = |value: &Value| value.as_u64().filter(|v| (1..=86_400).contains(v));
        if let Some(value) = entry.get("startupTimeout") {
            policy.startup = Duration::from_secs(
                seconds(value).ok_or("startupTimeout must be 1 to 86400 whole seconds")?,
            );
        }
        if let Some(value) = entry.get("callTimeout") {
            policy.call = Duration::from_secs(
                seconds(value).ok_or("callTimeout must be 1 to 86400 whole seconds")?,
            );
        }
        if let Some(value) = entry.get("maxResultBytes") {
            policy.result_bytes = value
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| (1..=RV_MAX_RESULT).contains(n))
                .ok_or("maxResultBytes must be 1 to 16777216 bytes")?;
        }
        if let Some(value) = entry.get("maxConcurrentCalls") {
            let running = value
                .as_u64()
                .filter(|n| (1..=65535).contains(n))
                .ok_or("maxConcurrentCalls must be an integer from 1 to 65535")?;
            let queued = match entry.get("queueCapacity") {
                None => 0,
                Some(value) => value
                    .as_u64()
                    .filter(|n| *n <= 65535)
                    .ok_or("queueCapacity must be an integer from 0 to 65535")?,
            };
            policy.max_concurrent = running;
            policy.queue_capacity = queued;
            policy.gate = Some(Gate {
                admitted: Arc::new(Semaphore::new((running + queued) as usize)),
                running: Arc::new(Semaphore::new(running as usize)),
            });
        } else if entry.get("queueCapacity").is_some() {
            return Err("queueCapacity requires maxConcurrentCalls");
        }
        Ok(policy)
    }

    pub(crate) async fn admit(&self) -> Result<Permit, ToolError> {
        let permits = if let Some(gate) = &self.gate {
            let admitted = gate.admitted.clone().try_acquire_owned().map_err(|_| {
                ToolError::new(
                    ToolErrorKind::Transport,
                    "MCP server is busy; call was not sent",
                )
            })?;
            let running = gate.running.clone().acquire_owned().await.map_err(|_| {
                ToolError::new(
                    ToolErrorKind::Transport,
                    "MCP server stopped before dispatch",
                )
            })?;
            Some((running, admitted))
        } else {
            None
        };
        Ok(Permit {
            deadline: self.call,
            result_bytes: self.result_bytes,
            _permits: permits,
        })
    }
}

/// Move both permits into the operation. Dropping a queued, failed or
/// cancelled call releases its capacity, including on runtime shutdown.
pub(crate) struct Permit {
    pub(crate) deadline: Duration,
    pub(crate) result_bytes: usize,
    _permits: Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)>,
}

impl Permit {
    pub(crate) fn finish(self, result: Result<String, ToolError>) -> Result<String, ToolError> {
        // Remote error bodies are checked before conversion to ToolError.
        // A small result budget must not mask client-generated diagnostics.
        if result
            .as_ref()
            .is_ok_and(|text| text.len() > self.result_bytes)
        {
            return Err(oversized(self.result_bytes));
        }
        result
    }
}

pub(crate) fn oversized(limit: usize) -> ToolError {
    ToolError::new(
        ToolErrorKind::Backend,
        format!("MCP result exceeds {limit} bytes"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validate_limits_without_echoing_configured_values() {
        let defaults = Policy::parse(&json!({})).unwrap();
        assert_eq!(defaults.startup.as_secs(), 120);
        assert_eq!(defaults.call.as_secs(), 300);
        assert_eq!(defaults.result_bytes, RV_MAX_RESULT);
        assert!(defaults.gate.is_none());
        for bad in [
            json!({"startupTimeout":0}),
            json!({"callTimeout":86401}),
            json!({"callTimeout":1.5}),
            json!({"callTimeout":"private"}),
            json!({"maxConcurrentCalls":0}),
            json!({"queueCapacity":1}),
            json!({"maxConcurrentCalls":1,"queueCapacity":-1}),
            json!({"maxResultBytes":0}),
            json!({"maxResultBytes":RV_MAX_RESULT + 1}),
        ] {
            assert!(!Policy::parse(&bad).unwrap_err().contains("private"));
        }
    }

    #[tokio::test]
    async fn bound_the_queue_and_release_slots_on_cancellation() {
        let policy = Policy::parse(&json!({"maxConcurrentCalls":1, "queueCapacity":1})).unwrap();
        let active = policy.admit().await.unwrap();
        let mut queued = Box::pin(policy.admit());
        assert!(futures_util::poll!(&mut queued).is_pending());
        assert!(policy.admit().await.is_err());
        drop(queued);
        let mut next = Box::pin(policy.admit());
        assert!(futures_util::poll!(&mut next).is_pending());
        drop(active);
        assert!(next.await.is_ok());
    }

    #[tokio::test]
    async fn measure_utf8_bytes_and_preserve_client_diagnostics() {
        let policy = Policy::parse(&json!({"maxResultBytes":2})).unwrap();
        let permit = policy.admit().await.unwrap();
        assert_eq!(permit.finish(Ok("é".into())).unwrap(), "é");
        let permit = policy.admit().await.unwrap();
        assert!(permit.finish(Ok("é!".into())).is_err());
        let permit = policy.admit().await.unwrap();
        let error = ToolError::new(ToolErrorKind::InvalidArguments, "invalid parameters");
        assert_eq!(permit.finish(Err(error.clone())).unwrap_err(), error);
    }
}
