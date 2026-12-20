//! HTTP port: liveness and readiness probes and Prometheus `/metrics`.

use std::sync::Arc;

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::{Json, Router, routing::get};
use serde_json::{Value, json};

/// What `/readyz` checks (database, configuration, job workers).
#[async_trait]
pub trait Readiness: Send + Sync {
    /// `Err` names the first dependency that is not ready.
    async fn ready(&self) -> Result<(), String>;
}

/// The Prometheus text body.
pub trait MetricsText: Send + Sync {
    fn render(&self) -> String;
}

#[derive(Clone)]
pub struct HttpState {
    pub readiness: Arc<dyn Readiness>,
    pub metrics: Arc<dyn MetricsText>,
}

/// Liveness only (no dependencies).
pub fn router() -> Router {
    Router::new().route("/healthz", get(healthz))
}

pub fn router_with(state: HttpState) -> Router {
    Router::new()
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .with_state(state)
        .merge(router())
}

/// Liveness: the process serves requests.
async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

async fn readyz(State(state): State<HttpState>) -> (StatusCode, Json<Value>) {
    match state.readiness.ready().await {
        Ok(()) => (StatusCode::OK, Json(json!({ "status": "ready" }))),
        Err(reason) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "not_ready", "reason": reason })),
        ),
    }
}

async fn metrics(State(state): State<HttpState>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        state.metrics.render(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    struct Fixed(Result<(), String>);

    #[async_trait]
    impl Readiness for Fixed {
        async fn ready(&self) -> Result<(), String> {
            self.0.clone()
        }
    }

    struct Text;

    impl MetricsText for Text {
        fn render(&self) -> String {
            "llm_gateway_results_unconsumed 0\n".into()
        }
    }

    async fn call(router: Router, path: &str) -> (StatusCode, String) {
        let response = router
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    fn state(ready: Result<(), String>) -> HttpState {
        HttpState {
            readiness: Arc::new(Fixed(ready)),
            metrics: Arc::new(Text),
        }
    }

    #[tokio::test]
    async fn healthz_answers_ok() {
        let (status, body) = call(router(), "/healthz").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, r#"{"status":"ok"}"#);
    }

    #[tokio::test]
    async fn readyz_reports_the_failing_dependency() {
        let (status, _) = call(router_with(state(Ok(()))), "/readyz").await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) = call(router_with(state(Err("database".into()))), "/readyz").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("database"));
    }

    #[tokio::test]
    async fn metrics_are_served() {
        let (status, body) = call(router_with(state(Ok(()))), "/metrics").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("llm_gateway_results_unconsumed"));
    }
}
