//! Composition root: configuration, logging, the adapters, the background
//! loops (config refresh, sweep, gauges), the job workers, the gRPC listener
//! and the health/metrics port.

pub mod config;

use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use sqlx::postgres::PgConnectOptions;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

use crate::application::ports::{Provider, Providers};
use crate::application::{Gateway, Ports, Settings};
use crate::domain::route::Route;
use crate::infrastructure::metrics::Metrics;
use crate::infrastructure::postgres::PgStore;
use crate::infrastructure::postgres::queue::{WorkerLimits, run_workers};
use crate::infrastructure::providers::{HttpProvider, HttpProviderConfig, MockProvider};
use crate::interface::grpc::service::{CallerPolicy, GatewayService};
use crate::interface::http::{self, HttpState, MetricsText, Readiness};

pub use config::{Config, ConfigError, ProviderConfig};

#[derive(Debug, Error)]
pub enum BootstrapError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("cannot open the database pool: {0}")]
    Database(String),
    #[error("cannot apply the migrations: {0}")]
    Migrate(String),
    #[error("provider setup: {0}")]
    Provider(String),
    #[error("cannot serve: {0}")]
    Io(#[from] std::io::Error),
    #[error("gRPC server failed: {0}")]
    Grpc(#[from] tonic::transport::Error),
}

/// How long shutdown may take after SIGTERM: long enough for the longest
/// request deadline (10 minutes) plus bookkeeping.
const SHUTDOWN_BUDGET: Duration = Duration::from_secs(620);

/// Everything the process wires, kept so the tests can build the same graph.
pub struct Wiring {
    pub gateway: Gateway,
    pub store: PgStore,
    pub metrics: Arc<Metrics>,
}

/// Builds the gateway over the given adapters.
pub fn wire(store: PgStore, providers: Providers, settings: Settings) -> Wiring {
    let metrics = Arc::new(Metrics::new());
    let shared = Arc::new(store.clone());
    let ports = Ports {
        config: shared.clone(),
        requests: shared.clone(),
        budgets: shared.clone(),
        counters: shared.clone(),
        health: shared.clone(),
        sticky: shared.clone(),
        ledger: shared.clone(),
        sweep: shared,
        providers,
        telemetry: metrics.clone(),
    };
    Wiring {
        gateway: Gateway::new(ports, settings),
        store,
        metrics,
    }
}

/// The provider adapters of the configured routes.
pub fn build_providers(config: &Config) -> Result<Providers, BootstrapError> {
    let mut providers = Providers::new();
    for (route, provider) in &config.providers {
        let adapter: Arc<dyn Provider> = match provider {
            ProviderConfig::Mock => Arc::new(MockProvider::new()),
            ProviderConfig::Http {
                base_url,
                style,
                api_key,
                api_version,
            } => Arc::new(
                HttpProvider::new(HttpProviderConfig {
                    base_url: base_url.clone(),
                    style: *style,
                    api_key: api_key.expose().to_owned(),
                    api_version: api_version.clone(),
                })
                .map_err(BootstrapError::Provider)?,
            ),
        };
        providers = providers.with(*route, adapter);
    }
    Ok(providers)
}

/// Config refresh, sweep and gauges until `shutdown` flips.
pub fn spawn_loops(
    gateway: Gateway,
    config_refresh: Duration,
    sweep_period: Duration,
    gauge_period: Duration,
    shutdown: watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let refresh = {
        let gateway = gateway.clone();
        every(
            config_refresh,
            Duration::ZERO,
            shutdown.clone(),
            move || {
                let gateway = gateway.clone();
                async move {
                    if let Err(error) = gateway.refresh_config().await {
                        tracing::warn!(%error, "routing config refresh failed");
                    }
                }
            },
        )
    };
    // Replicas run the sweep at different offsets; every step is idempotent.
    let jitter = Duration::from_millis(
        (uuid::Uuid::new_v4().as_u128() % sweep_period.as_millis().max(1)) as u64,
    );
    let sweep = {
        let gateway = gateway.clone();
        every(sweep_period, jitter, shutdown.clone(), move || {
            let gateway = gateway.clone();
            async move {
                match gateway.sweep_once(Utc::now()).await {
                    Ok(report) => tracing::info!(?report, "sweep finished"),
                    Err(error) => tracing::warn!(%error, "sweep failed"),
                }
            }
        })
    };
    let gauges = every(gauge_period, Duration::from_secs(1), shutdown, move || {
        let gateway = gateway.clone();
        async move {
            if let Err(error) = gateway.refresh_gauges(Utc::now()).await {
                tracing::warn!(%error, "gauge refresh failed");
            }
        }
    });
    vec![refresh, sweep, gauges]
}

fn every<F, Fut>(
    period: Duration,
    first_delay: Duration,
    mut shutdown: watch::Receiver<bool>,
    task: F,
) -> tokio::task::JoinHandle<()>
where
    F: Fn() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    tokio::spawn(async move {
        let mut delay = first_delay;
        loop {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.changed() => {}
            }
            if *shutdown.borrow() {
                return;
            }
            task().await;
            delay = period;
        }
    })
}

/// `/readyz`: database reachable, routing config loaded, not shutting down.
pub struct GatewayReadiness {
    pub store: PgStore,
    pub gateway: Gateway,
    pub shutdown: watch::Receiver<bool>,
}

#[async_trait]
impl Readiness for GatewayReadiness {
    async fn ready(&self) -> Result<(), String> {
        if *self.shutdown.borrow() {
            return Err("shutting down".into());
        }
        self.store.ping().await.map_err(|_| "database".to_owned())?;
        if !self.gateway.config_loaded() {
            return Err("routing config".into());
        }
        Ok(())
    }
}

struct MetricsBody(Arc<Metrics>);

impl MetricsText for MetricsBody {
    fn render(&self) -> String {
        self.0.encode()
    }
}

pub async fn run() -> Result<(), BootstrapError> {
    let config = Config::from_lookup(|key| std::env::var(key).ok())?;
    init_logging(config.json_logs);

    let options = PgConnectOptions::from_str(config.database_url.expose())
        .map_err(|e| BootstrapError::Database(e.to_string()))?
        .application_name("llm-gateway");
    let store = PgStore::connect_lazy(options, config.pool_max);
    store
        .migrate()
        .await
        .map_err(|e| BootstrapError::Migrate(e.to_string()))?;
    if config.demo_seed {
        store
            .apply_demo_seed()
            .await
            .map_err(|e| BootstrapError::Migrate(e.to_string()))?;
    }
    let routes: Vec<Route> = config.providers.iter().map(|(route, _)| *route).collect();
    store
        .mark_configured(&routes)
        .await
        .map_err(|e| BootstrapError::Database(e.to_string()))?;

    let settings = Settings {
        image_hosts: config.image_hosts.clone(),
        shared_callers: config
            .callers
            .iter()
            .filter(|caller| caller.admin)
            .map(|caller| caller.name.clone())
            .collect(),
        ..Settings::default()
    };
    let wiring = wire(store, build_providers(&config)?, settings);
    let gateway = wiring.gateway.clone();
    if let Err(error) = gateway.refresh_config().await {
        tracing::warn!(%error, "initial routing config load failed; retrying in the loop");
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let loops = spawn_loops(
        gateway.clone(),
        config.config_refresh,
        config.sweep_period,
        config.gauge_period,
        shutdown_rx.clone(),
    );
    let workers = tokio::spawn(run_workers(
        Arc::new(wiring.store.clone()),
        gateway.clone(),
        WorkerLimits {
            drain_budget: SHUTDOWN_BUDGET,
            ..config.workers.clone()
        },
        shutdown_rx.clone(),
    ));

    let state = HttpState {
        readiness: Arc::new(GatewayReadiness {
            store: wiring.store.clone(),
            gateway: gateway.clone(),
            shutdown: shutdown_rx.clone(),
        }),
        metrics: Arc::new(MetricsBody(wiring.metrics.clone())),
    };
    let health_address: SocketAddr = format!("{}:{}", config.listen_host, config.health_port)
        .parse()
        .map_err(|_| BootstrapError::Config(ConfigError::Invalid("LISTEN_HOST")))?;
    let health_listener = TcpListener::bind(health_address).await?;
    let health = tokio::spawn({
        let mut shutdown = shutdown_rx.clone();
        async move {
            let _ = axum::serve(health_listener, http::router_with(state))
                .with_graceful_shutdown(async move {
                    let _ = shutdown.changed().await;
                })
                .await;
        }
    });
    tracing::info!(%health_address, "health port listening");

    let grpc_address: SocketAddr = format!("{}:{}", config.listen_host, config.grpc_port)
        .parse()
        .map_err(|_| BootstrapError::Config(ConfigError::Invalid("LISTEN_HOST")))?;
    let policy = CallerPolicy::new(config.callers.iter().map(|c| c.to_caller()).collect());
    let service = GatewayService::new(gateway.clone(), policy);
    tracing::info!(%grpc_address, "gRPC listening");
    let mut grpc_shutdown = shutdown_rx.clone();
    let mut grpc = tokio::spawn(
        tonic::transport::Server::builder()
            .http2_keepalive_interval(Some(Duration::from_secs(30)))
            .max_concurrent_streams(Some(256))
            .concurrency_limit_per_connection(256)
            .add_service(service.into_server())
            .serve_with_shutdown(grpc_address, async move {
                let _ = grpc_shutdown.changed().await;
            }),
    );

    // On SIGTERM: readiness goes false, the job workers stop taking jobs, and
    // in-flight calls (gRPC and queue) finish within their deadlines before
    // the process exits. Sync Runs whose caller already hung up still run on
    // their own tasks: awaited after the gRPC server stopped, within what is
    // left of the shutdown budget.
    let early = tokio::select! {
        result = &mut grpc => Some(result),
        () = shutdown_signal() => None,
    };
    let stopping = std::time::Instant::now();
    tracing::info!("shutting down");
    shutdown_tx.send_replace(true);
    let grpc_result = match early {
        Some(result) => result,
        None => grpc.await,
    };
    let left = SHUTDOWN_BUDGET.saturating_sub(stopping.elapsed());
    if !gateway.drain_detached(left).await {
        tracing::warn!("sync runs still running at the end of the shutdown budget");
    }
    let _ = workers.await;
    for task in loops {
        let _ = task.await;
    }
    let _ = health.await;
    let served = match grpc_result {
        Ok(result) => result.map_err(BootstrapError::from),
        Err(join) => Err(BootstrapError::Io(std::io::Error::other(join.to_string()))),
    };
    tracing::info!("llm-gateway stopped");
    served
}

fn init_logging(json: bool) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt().with_env_filter(filter);
    if json {
        builder.json().init();
    } else {
        builder.init();
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}
