//! The gateway's dependencies, its configuration cache and the in-process
//! signals (completion and cancel) shared by the use cases.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use thiserror::Error;
use tokio::sync::{Semaphore, broadcast, watch};
use uuid::Uuid;

use crate::domain::admission::AdmissionError;

use super::ports::{
    BudgetStore, ConfigSnapshot, ConfigSource, CounterStore, HealthStore, LedgerStore, PortError,
    Providers, RequestStore, StickyStore, SweepStore,
};
use super::telemetry::Telemetry;

#[derive(Debug, Error)]
pub enum UseCaseError {
    #[error("{0:?}")]
    Admission(AdmissionError),
    /// Same request id, different input hash (gRPC ALREADY_EXISTS).
    #[error("request id reused with a different input")]
    Conflict,
    #[error("request not found")]
    NotFound,
    /// Retry later with the same request id (gRPC UNAVAILABLE).
    #[error("{0}")]
    Unavailable(String),
    #[error(transparent)]
    Port(#[from] PortError),
}

impl From<AdmissionError> for UseCaseError {
    fn from(error: AdmissionError) -> Self {
        UseCaseError::Admission(error)
    }
}

#[derive(Clone, Debug)]
pub struct Settings {
    /// Unique per process; lease owners are `<instance>:<execution uuid>`.
    pub instance_id: String,
    pub lease_ttl: Duration,
    /// Route stickiness lifetime.
    pub sticky_ttl: Duration,
    /// How long a lost attempt's reservation keeps counting until the
    /// reconciler settles it.
    pub reconcile_hold: Duration,
    /// Hosts image URLs may point at (https only).
    pub image_hosts: Vec<String>,
    /// Callers that see every request (Get, Cancel, replays); any other
    /// caller sees only the requests it created.
    pub shared_callers: Vec<String>,
    /// Sync Runs one replica drives at once (each on its own task, see
    /// `detached`); more are refused with UNAVAILABLE.
    pub max_detached_runs: u32,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            instance_id: format!("gw-{}", Uuid::new_v4()),
            lease_ttl: Duration::from_secs(30),
            sticky_ttl: Duration::from_secs(600),
            reconcile_hold: Duration::from_secs(900),
            image_hosts: vec!["cdn.example.com".to_owned()],
            shared_callers: Vec::new(),
            max_detached_runs: 64,
        }
    }
}

/// Every port the use cases use.
#[derive(Clone)]
pub struct Ports {
    pub config: Arc<dyn ConfigSource>,
    pub requests: Arc<dyn RequestStore>,
    pub budgets: Arc<dyn BudgetStore>,
    pub counters: Arc<dyn CounterStore>,
    pub health: Arc<dyn HealthStore>,
    pub sticky: Arc<dyn StickyStore>,
    pub ledger: Arc<dyn LedgerStore>,
    pub sweep: Arc<dyn SweepStore>,
    pub providers: Providers,
    pub telemetry: Arc<dyn Telemetry>,
}

/// The application service. Cheap to clone.
#[derive(Clone)]
pub struct Gateway {
    pub(crate) ports: Ports,
    pub(crate) settings: Arc<Settings>,
    snapshot: Arc<RwLock<Arc<ConfigSnapshot>>>,
    signals: Arc<Signals>,
    /// Slots of the sync Runs in flight (`Settings::max_detached_runs`).
    detached: Arc<Semaphore>,
}

impl Gateway {
    pub fn new(ports: Ports, settings: Settings) -> Gateway {
        let slots = settings.max_detached_runs.max(1) as usize;
        Gateway {
            ports,
            settings: Arc::new(settings),
            snapshot: Arc::new(RwLock::new(Arc::new(ConfigSnapshot::default()))),
            signals: Arc::new(Signals::new()),
            detached: Arc::new(Semaphore::new(slots)),
        }
    }

    pub(crate) fn detached_runs(&self) -> Arc<Semaphore> {
        self.detached.clone()
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    pub fn config(&self) -> Arc<ConfigSnapshot> {
        self.snapshot
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }

    pub fn config_loaded(&self) -> bool {
        self.config().version > 0
    }

    /// Reloads rules, steps and prices when `ai.config_version` moved.
    /// Returns whether a reload happened.
    pub async fn refresh_config(&self) -> Result<bool, PortError> {
        let current = self.config().version;
        let version = self.ports.config.version().await?;
        if version == current && current > 0 {
            return Ok(false);
        }
        let snapshot = self.ports.config.load().await?;
        tracing::info!(
            version = snapshot.version,
            operations = snapshot.rules.len(),
            "routing config loaded"
        );
        if let Ok(mut guard) = self.snapshot.write() {
            *guard = Arc::new(snapshot);
        }
        Ok(true)
    }

    pub(crate) fn new_lease_owner(&self) -> String {
        format!("{}:{}", self.settings.instance_id, Uuid::new_v4())
    }

    pub(crate) fn signals(&self) -> &Arc<Signals> {
        &self.signals
    }
}

/// In-process completion and cancel signals. Other replicas learn about a
/// cancel from the lease renewal (`cancel_requested`), and about completion
/// from the row.
pub(crate) struct Signals {
    completed: broadcast::Sender<Uuid>,
    cancels: Mutex<HashMap<Uuid, watch::Sender<bool>>>,
}

impl Signals {
    fn new() -> Signals {
        let (completed, _) = broadcast::channel(1024);
        Signals {
            completed,
            cancels: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn completed(&self, id: Uuid) {
        let _ = self.completed.send(id);
    }

    pub(crate) fn subscribe_completed(&self) -> broadcast::Receiver<Uuid> {
        self.completed.subscribe()
    }

    /// Registers a running execution; its receiver flips to `true` on
    /// cancel. Dropping the registration (also when the driving future is
    /// dropped) removes it from the map.
    pub(crate) fn register_cancel(self: &Arc<Self>, id: Uuid) -> CancelRegistration {
        let (sender, _) = watch::channel(false);
        if let Ok(mut map) = self.cancels.lock() {
            map.insert(id, sender.clone());
        }
        CancelRegistration {
            signals: self.clone(),
            id,
            sender,
        }
    }

    #[cfg(test)]
    pub(crate) fn registered_cancels(&self) -> usize {
        self.cancels.lock().map(|map| map.len()).unwrap_or(0)
    }

    /// Cancels a local execution; `true` when one was running here.
    pub(crate) fn cancel_local(&self, id: Uuid) -> bool {
        match self.cancels.lock() {
            Ok(map) => map
                .get(&id)
                .map(|sender| {
                    sender.send_replace(true);
                    true
                })
                .unwrap_or(false),
            Err(_) => false,
        }
    }
}

/// A registered cancel channel; unregisters itself on drop (only if the map
/// still holds this registration, not a newer one for the same id).
pub(crate) struct CancelRegistration {
    signals: Arc<Signals>,
    id: Uuid,
    sender: watch::Sender<bool>,
}

impl CancelRegistration {
    pub(crate) fn receiver(&self) -> watch::Receiver<bool> {
        self.sender.subscribe()
    }

    pub(crate) fn sender(&self) -> watch::Sender<bool> {
        self.sender.clone()
    }
}

impl Drop for CancelRegistration {
    fn drop(&mut self) {
        if let Ok(mut map) = self.signals.cancels.lock()
            && map
                .get(&self.id)
                .is_some_and(|current| current.same_channel(&self.sender))
        {
            map.remove(&self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dropped_registration_leaves_the_cancel_map() {
        let signals = Arc::new(Signals::new());
        let id = Uuid::new_v4();
        let first = signals.register_cancel(id);
        assert_eq!(signals.registered_cancels(), 1);
        // A newer registration of the same id survives the old one's drop.
        let second = signals.register_cancel(id);
        drop(first);
        assert_eq!(signals.registered_cancels(), 1);
        assert!(signals.cancel_local(id));
        assert!(*second.receiver().borrow());
        drop(second);
        assert_eq!(signals.registered_cancels(), 0);
        assert!(!signals.cancel_local(id));
    }
}
