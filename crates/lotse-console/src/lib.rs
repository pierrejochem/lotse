//! `lotse-console`: the management console, run on its own node.
//!
//! The browser talks only to this process: REST/JSON (described by OpenAPI)
//! plus one WebSocket for live updates. This process talks to the clusters,
//! always as the signed-in user; only the background metrics sampler uses
//! the console's own read-only identity.

#![warn(missing_docs)]

pub mod acls;
pub mod api;
pub mod assets;
pub mod auth;
pub mod certs;
pub mod cli;
pub mod cluster;
pub mod config;
pub mod error;
pub mod hub;
pub mod metrics;
pub mod model;
pub mod time;
pub mod ws;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::http::{HeaderValue, header};
use axum::response::Response;
use axum::routing::{delete, get, post, put};

use crate::auth::{AuthConfig, Sessions};
use crate::cluster::Cluster;
use crate::hub::Hub;
use crate::metrics::MetricsStore;

/// Shared state of all handlers.
#[derive(Clone, Debug)]
pub struct AppState {
    /// Managed clusters by ID.
    pub clusters: Arc<BTreeMap<String, Arc<dyn Cluster>>>,
    /// Sign-in settings.
    pub auth: Arc<AuthConfig>,
    /// Chart history.
    pub metrics: Arc<MetricsStore>,
    /// Live updates.
    pub hub: Arc<Hub>,
    /// Signed-in browsers, in `oidc` mode.
    pub sessions: Option<Arc<Sessions>>,
}

impl AppState {
    /// State for `clusters`, polling live topics every `live`.
    pub fn new(clusters: Vec<Arc<dyn Cluster>>, auth: AuthConfig, metrics: Arc<MetricsStore>, live: Duration) -> Self {
        let clusters: BTreeMap<String, Arc<dyn Cluster>> =
            clusters.into_iter().map(|c| (c.id().to_owned(), c)).collect();
        let hub = Hub::new(clusters.clone(), live);
        AppState { clusters: Arc::new(clusters), auth: Arc::new(auth), metrics, hub, sessions: None }
    }
}

impl AppState {
    /// The same state, signing users in with `sessions`.
    pub fn with_sessions(self, sessions: Arc<Sessions>) -> Self {
        AppState { sessions: Some(sessions), ..self }
    }
}

/// The whole HTTP surface.
pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/me", get(api::me))
        .route("/clusters", get(api::clusters))
        .route("/clusters/{cluster}/overview", get(api::overview))
        .route("/clusters/{cluster}/nodes", get(api::nodes))
        .route("/clusters/{cluster}/upgrade/pause", post(api::pause_upgrade))
        .route("/clusters/{cluster}/upgrade/resume", post(api::resume_upgrade))
        .route("/clusters/{cluster}/upgrade/raise", post(api::raise_cluster_version))
        .route("/clusters/{cluster}/streams", get(api::streams))
        .route("/clusters/{cluster}/streams/{name}", get(api::stream))
        .route("/clusters/{cluster}/streams/{name}/records", get(api::read_records))
        .route("/clusters/{cluster}/queues", get(api::queues).post(api::create_queue))
        .route("/clusters/{cluster}/queues/{name}", get(api::queue))
        .route("/clusters/{cluster}/queues/{name}/purge", post(api::purge_queue))
        .route("/clusters/{cluster}/queues/{name}/requeue", post(api::requeue))
        .route("/clusters/{cluster}/leaders", post(api::move_leader))
        .route("/clusters/{cluster}/replication", post(api::set_replication))
        .route("/clusters/{cluster}/quotas", post(api::set_quota))
        .route("/clusters/{cluster}/rates", post(api::set_rate))
        .route("/clusters/{cluster}/connection-limits", post(api::set_connection_limit))
        .route("/clusters/{cluster}/placements", post(api::place_partition))
        .route("/clusters/{cluster}/sessions", get(api::sessions))
        .route("/clusters/{cluster}/tenants", get(api::tenants))
        .route("/clusters/{cluster}/users", get(api::users).post(api::create_user))
        .route("/clusters/{cluster}/users/{name}/credential", put(api::set_credential))
        .route("/clusters/{cluster}/users/{name}", delete(api::delete_user))
        .route("/clusters/{cluster}/bindings", get(api::bindings).post(api::add_binding).delete(api::remove_binding))
        .route("/clusters/{cluster}/acls", get(api::acls).post(api::create_acl).delete(api::delete_acl))
        .route("/clusters/{cluster}/sessions/revoke", post(api::revoke_sessions))
        .route("/clusters/{cluster}/tokens", get(api::tokens).post(api::create_token))
        .route("/clusters/{cluster}/audit", get(api::audit))
        .route("/clusters/{cluster}/tokens/{id}/revoke", post(api::revoke_token))
        .route("/clusters/{cluster}/certificates", get(api::certificates))
        .route("/clusters/{cluster}/certificates/revoke", post(api::revoke_certificate))
        .route(
            "/clusters/{cluster}/certificate-requests",
            get(api::certificate_requests).post(api::request_certificate),
        )
        .route("/clusters/{cluster}/metrics", get(api::metrics))
        .route("/ws", get(ws::upgrade))
        .layer(axum::middleware::from_fn_with_state(state.clone(), auth::session_layer));
    Router::new()
        .nest("/api/v1", api)
        .route("/auth/login", get(auth::login))
        .route("/auth/callback", get(auth::callback))
        .route("/auth/logout", post(auth::logout))
        .route("/api/openapi.json", get(|| async { axum::Json(openapi()) }))
        .fallback(assets::serve)
        .layer(axum::middleware::map_response(security_headers))
        .with_state(state)
}

/// The OpenAPI document as JSON.
pub fn openapi() -> utoipa::openapi::OpenApi {
    <api::ApiDoc as utoipa::OpenApi>::openapi()
}

async fn security_headers(mut res: Response) -> Response {
    let h = res.headers_mut();
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(header::REFERRER_POLICY, HeaderValue::from_static("same-origin"));
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; connect-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; \
             font-src 'self'; frame-ancestors 'none'; base-uri 'none'",
        ),
    );
    res
}
