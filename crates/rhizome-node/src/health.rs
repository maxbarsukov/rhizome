//! HTTP health endpoints.
//!
//! Two probes, Kubernetes-compatible:
//!
//! * `GET /live` - returns `200 OK` as long as the process is up and
//!   the axum handler is responsive. "Liveness" does not inspect
//!   application state; a deadlocked service that can still schedule
//!   this handler is still "live" by design. This matches the
//!   Kubernetes-recommended split where liveness restarts are
//!   triggered only by truly wedged processes.
//!
//! * `GET /ready` - reports whether the node has finished local
//!   startup and is ready to serve traffic. Readiness is toggled by
//!   the main wiring code once `bedrock`, `clockwork-ferryman`, and
//!   the gRPC server are all up. While not ready, returns
//!   `503 Service Unavailable`.
//!
//! `axum` was chosen over `hyper` directly to keep the routing code
//! three lines of build-time routing; we do not pull in the rest of
//! the Kubernetes probe machinery.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use axum::{http::StatusCode, routing::get, Router};

/// Shared readiness gate. Cloneable into each subsystem so
/// orchestration code can flip it to `true` exactly once at the end
/// of startup.
#[derive(Debug, Clone)]
pub struct Readiness {
    flag: Arc<AtomicBool>,
}

impl Readiness {
    #[must_use]
    pub fn new() -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Mark the node as ready to receive traffic.
    pub fn mark_ready(&self) {
        self.flag.store(true, Ordering::Release);
    }

    /// Mark the node as not-ready (useful when triggering graceful
    /// drain before shutdown).
    pub fn mark_unready(&self) {
        self.flag.store(false, Ordering::Release);
    }

    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

impl Default for Readiness {
    fn default() -> Self {
        Self::new()
    }
}

/// Build the axum [`Router`] with both health endpoints wired up.
pub fn router(readiness: &Readiness) -> Router {
    let readiness = readiness.clone();
    Router::new().route("/live", get(live)).route(
        "/ready",
        get(move || {
            let readiness = readiness.clone();
            async move { ready(&readiness) }
        }),
    )
}

async fn live() -> StatusCode {
    StatusCode::OK
}

fn ready(readiness: &Readiness) -> StatusCode {
    if readiness.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn live_always_ok() {
        let app = router(&Readiness::new());
        let res = app
            .oneshot(Request::builder().uri("/live").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn ready_starts_unavailable() {
        let app = router(&Readiness::new());
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn ready_flips_ok_after_mark_ready() {
        let readiness = Readiness::new();
        let app = router(&readiness);
        readiness.mark_ready();
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn ready_can_flip_back_for_drain() {
        let readiness = Readiness::new();
        readiness.mark_ready();
        readiness.mark_unready();

        let app = router(&readiness);
        let res = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn readiness_is_observable_across_clones() {
        let r1 = Readiness::new();
        let r2 = r1.clone();
        assert!(!r2.is_ready());
        r1.mark_ready();
        assert!(r2.is_ready());
    }
}
