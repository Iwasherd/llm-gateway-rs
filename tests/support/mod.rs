//! Shared harness of the integration tests: a disposable Postgres
//! (`scripts/test-env.sh up`, then `source .test-env`), scriptable mock
//! providers on the three routes, and the gateway's gRPC service on a random
//! local port. Without `TEST_DATABASE_URL` every test returns early, unless
//! `LLM_IT_REQUIRED=1` (CI): then a missing environment fails the test.

#![allow(dead_code)]

pub mod faults;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use llm_gateway::application::ports::Providers;
use llm_gateway::application::{Gateway, Settings};
use llm_gateway::bootstrap::wire;
use llm_gateway::domain::route::Route;
use llm_gateway::infrastructure::metrics::Metrics;
use llm_gateway::infrastructure::postgres::PgStore;
use llm_gateway::infrastructure::postgres::queue::{WorkerLimits, run_workers};
use llm_gateway::infrastructure::providers::MockProvider;
use llm_gateway::interface::grpc::pb;
use llm_gateway::interface::grpc::pb::llm_gateway_client::LlmGatewayClient;
use llm_gateway::interface::grpc::service::{Caller, CallerPolicy, GatewayService};
use sqlx::PgPool;
use tokio::sync::{Mutex, MutexGuard, watch};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};
use uuid::Uuid;

/// Tests of one binary share the database: run them one at a time.
static SERIAL: Mutex<()> = Mutex::const_new(());

pub const APP_TOKEN: &str = "app-token-0123456789abcdef";
pub const OTHER_TOKEN: &str = "other-token-0123456789abcdef";
pub const ADMIN_TOKEN: &str = "admin-token-0123456789abcdef";

pub fn policy() -> CallerPolicy {
    CallerPolicy::new(vec![
        Caller::new("app", APP_TOKEN, false),
        Caller::new("other", OTHER_TOKEN, false),
        Caller::new("ops", ADMIN_TOKEN, true),
    ])
}

fn database_url() -> Option<String> {
    let url = std::env::var("TEST_DATABASE_URL")
        .ok()
        .filter(|v| !v.is_empty());
    if url.is_none() && std::env::var("LLM_IT_REQUIRED").as_deref() == Ok("1") {
        panic!("LLM_IT_REQUIRED=1 but TEST_DATABASE_URL is missing (source .test-env)");
    }
    url
}

pub fn settings(lease_ttl: Duration) -> Settings {
    Settings {
        lease_ttl,
        shared_callers: vec!["ops".into()],
        ..Settings::default()
    }
}

/// One running gateway (gRPC on a random port) over the shared database.
pub struct Harness {
    _serial: MutexGuard<'static, ()>,
    pub admin: PgPool,
    pub store: PgStore,
    pub primary: Arc<MockProvider>,
    pub secondary: Arc<MockProvider>,
    pub local: Arc<MockProvider>,
    pub gateway: Gateway,
    pub metrics: Arc<Metrics>,
    pub grpc: SocketAddr,
    shutdown: watch::Sender<bool>,
}

impl Harness {
    /// `None` (test skipped) when the disposable database is not up.
    pub async fn start() -> Option<Harness> {
        Harness::start_with(settings(Duration::from_secs(3))).await
    }

    pub async fn start_with(settings: Settings) -> Option<Harness> {
        let Some(url) = database_url() else {
            eprintln!("skipped: run scripts/test-env.sh up and source .test-env");
            return None;
        };
        let serial = SERIAL.lock().await;
        let admin = PgPool::connect(&url).await.unwrap();
        let store = PgStore::connect(&url, 8).await.unwrap();
        store.migrate().await.unwrap();
        reset_database(&admin).await;
        store.apply_demo_seed().await.unwrap();
        store
            .mark_configured(&[Route::Primary, Route::Secondary, Route::Local])
            .await
            .unwrap();

        let primary = Arc::new(MockProvider::new());
        let secondary = Arc::new(MockProvider::new());
        let local = Arc::new(MockProvider::new());
        let providers = Providers::new()
            .with(Route::Primary, primary.clone())
            .with(Route::Secondary, secondary.clone())
            .with(Route::Local, local.clone());
        let wiring = wire(store.clone(), providers, settings);
        wiring.gateway.refresh_config().await.unwrap();

        let (shutdown, shutdown_rx) = watch::channel(false);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc = listener.local_addr().unwrap();
        let service = GatewayService::new(wiring.gateway.clone(), policy());
        let mut stop = shutdown_rx.clone();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = stop.changed().await;
                })
                .await;
        });
        Some(Harness {
            _serial: serial,
            admin,
            store,
            primary,
            secondary,
            local,
            gateway: wiring.gateway,
            metrics: wiring.metrics,
            grpc,
            shutdown,
        })
    }

    pub fn provider(&self, route: Route) -> &Arc<MockProvider> {
        match route {
            Route::Primary => &self.primary,
            Route::Secondary => &self.secondary,
            Route::Local => &self.local,
        }
    }

    /// Enables exactly `routes` for `operation` and reloads the config.
    pub async fn route(&self, operation: &str, routes: &[&str]) {
        sqlx::query("UPDATE ai.route_steps SET enabled = (route = ANY($2)) WHERE operation = $1")
            .bind(operation)
            .bind(routes)
            .execute(&self.admin)
            .await
            .unwrap();
        self.gateway.refresh_config().await.unwrap();
    }

    pub async fn sql(&self, statement: &str) {
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement.to_owned()))
            .execute(&self.admin)
            .await
            .unwrap();
    }

    pub async fn scalar_i64(&self, query: &str) -> i64 {
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query.to_owned()))
            .fetch_one(&self.admin)
            .await
            .unwrap()
    }

    pub async fn scalar_text(&self, query: &str) -> String {
        sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(query.to_owned()))
            .fetch_one(&self.admin)
            .await
            .unwrap()
    }

    /// A client that sends `token` as its bearer token.
    pub async fn client(&self, token: &str) -> Client {
        let channel = Endpoint::from_shared(format!("http://{}", self.grpc))
            .unwrap()
            .connect()
            .await
            .unwrap();
        Client {
            inner: LlmGatewayClient::new(channel),
            token: token.to_owned(),
        }
    }

    pub async fn app(&self) -> Client {
        self.client(APP_TOKEN).await
    }

    /// Starts the job workers for `gateway`; returns the stop switch.
    pub fn start_workers(
        &self,
        gateway: Gateway,
        limits: WorkerLimits,
    ) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>) {
        let (stop, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run_workers(
            Arc::new(self.store.clone()),
            gateway,
            limits,
            stop_rx,
        ));
        (stop, task)
    }
}

pub fn fast_workers() -> WorkerLimits {
    WorkerLimits {
        poll_interval: Duration::from_millis(30),
        ..WorkerLimits::default()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
    }
}

async fn reset_database(admin: &PgPool) {
    sqlx::raw_sql(
        "TRUNCATE ai.requests, ai.spend_reservations, ai.daily_counter_claims, \
           ai.daily_counters, ai.sticky_routes, ai.spend_totals, ai.usage_events, \
           ai.operation_rules, ai.budgets, ai.model_prices CASCADE; \
         UPDATE ai.provider_health SET configured = true, state = 'closed', failures = 0, \
           window_started_at = NULL, open_until = NULL, probe_token = NULL, probe_until = NULL, \
           last_error_class = NULL;",
    )
    .execute(admin)
    .await
    .unwrap();
}

/// A gRPC client that adds the bearer token to every call.
pub struct Client {
    inner: LlmGatewayClient<Channel>,
    token: String,
}

impl Client {
    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", self.token).parse().unwrap(),
        );
        request
    }

    pub async fn run(&mut self, message: pb::RunRequest) -> Result<pb::RunResponse, Status> {
        let request = self.request(message);
        self.inner.run(request).await.map(Response::into_inner)
    }

    pub async fn submit(
        &mut self,
        message: pb::SubmitRequest,
    ) -> Result<pb::SubmitResponse, Status> {
        let request = self.request(message);
        self.inner.submit(request).await.map(Response::into_inner)
    }

    pub async fn get(&mut self, message: pb::GetRequest) -> Result<pb::GetResponse, Status> {
        let request = self.request(message);
        self.inner.get(request).await.map(Response::into_inner)
    }

    pub async fn cancel(
        &mut self,
        message: pb::CancelRequest,
    ) -> Result<pb::CancelResponse, Status> {
        let request = self.request(message);
        self.inner.cancel(request).await.map(Response::into_inner)
    }

    pub async fn cancel_subject(
        &mut self,
        message: pb::CancelSubjectRequest,
    ) -> Result<pb::CancelSubjectResponse, Status> {
        let request = self.request(message);
        self.inner
            .cancel_subject(request)
            .await
            .map(Response::into_inner)
    }

    /// A sync run of `text` as the operation of `meta`.
    pub async fn run_text(
        &mut self,
        meta: pb::RequestMeta,
        text: &str,
    ) -> Result<pb::RunResponse, Status> {
        self.run(pb::RunRequest {
            meta: Some(meta),
            input: Some(text_input(text)),
        })
        .await
    }
}

/// A request without subjects.
pub fn meta(operation: &str, deadline_ms: u32) -> pb::RequestMeta {
    pb::RequestMeta {
        request_id: Uuid::new_v4().to_string(),
        operation: operation.into(),
        deadline_ms,
        tenant_id: Uuid::new_v4().to_string(),
        caller_ref: "test:1".into(),
        ..Default::default()
    }
}

/// A request about one subject (a quota subject).
pub fn subject_meta(operation: &str, subject: Uuid, deadline_ms: u32) -> pb::RequestMeta {
    pb::RequestMeta {
        subject_ids: vec![subject.to_string()],
        ..meta(operation, deadline_ms)
    }
}

pub fn text_input(text: &str) -> pb::AiInput {
    pb::AiInput {
        system: "Summarize.".into(),
        parts: vec![pb::PromptPart {
            text: text.into(),
            cacheable: false,
        }],
        ..Default::default()
    }
}

/// Polls `check` every 50 ms until it holds or `within` passes.
pub async fn eventually<F, Fut>(within: Duration, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let until = tokio::time::Instant::now() + within;
    loop {
        if check().await {
            return true;
        }
        if tokio::time::Instant::now() >= until {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
