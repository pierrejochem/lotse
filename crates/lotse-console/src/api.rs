//! REST handlers and the OpenAPI document.
//!
//! Every route is described with `#[utoipa::path]`; `lotse-console
//! --print-openapi` writes the document that `console/web` generates its
//! TypeScript client from.

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use utoipa::{IntoParams, OpenApi, ToSchema};

use crate::AppState;
use crate::auth::Identity;
use crate::cli;
use crate::cluster::Cluster;
use crate::error::{ApiError, ApiResult};
use crate::metrics::{QueryError, SERIES};
use crate::model::*;

/// The OpenAPI document.
#[derive(Debug, OpenApi)]
#[openapi(
    info(title = "Lotse Console API", description = "HTTP gateway and UI backend of lotse-console."),
    paths(
        me,
        clusters,
        overview,
        nodes,
        pause_upgrade,
        resume_upgrade,
        raise_cluster_version,
        streams,
        stream,
        read_records,
        queues,
        queue,
        create_queue,
        purge_queue,
        requeue,
        move_leader,
        set_replication,
        set_quota,
        set_rate,
        set_connection_limit,
        place_partition,
        sessions,
        users,
        create_user,
        set_credential,
        delete_user,
        bindings,
        add_binding,
        remove_binding,
        acls,
        create_acl,
        delete_acl,
        revoke_sessions,
        tokens,
        audit,
        create_token,
        revoke_token,
        revoke_certificate,
        certificates,
        certificate_requests,
        request_certificate,
        tenants,
        metrics
    ),
    components(schemas(ErrorBody, Tone, Chip, PhaseState, ReplicaState, TxnState, Isolation, Range))
)]
pub struct ApiDoc;

/// `n messages`, with thousands grouped as everywhere in the console.
fn messages(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    format!("{out} message{}", if n == 1 { "" } else { "s" })
}

fn cluster(st: &AppState, id: &str) -> ApiResult<Arc<dyn Cluster>> {
    st.clusters
        .get(id)
        .cloned()
        .ok_or_else(|| ApiError::NotFound(format!("There is no cluster \"{id}\" in this console.")))
}

/// The signed-in user.
#[utoipa::path(get, path = "/api/v1/me", responses((status = 200, description = "Success.", body = Me)))]
pub async fn me(State(st): State<AppState>, who: Identity) -> Json<Me> {
    Json(Me { principal: who.principal, display_name: who.display_name, auth_mode: st.auth.mode().into() })
}

/// Clusters this console manages.
#[utoipa::path(get, path = "/api/v1/clusters", responses((status = 200, description = "Success.", body = [ClusterRef])))]
pub async fn clusters(State(st): State<AppState>, who: Identity) -> ApiResult<Json<Vec<ClusterRef>>> {
    let mut out = Vec::with_capacity(st.clusters.len());
    for c in st.clusters.values() {
        out.push(c.summary(&who).await?);
    }
    Ok(Json(out))
}

/// The overview screen.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/overview",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = Overview), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn overview(State(st): State<AppState>, who: Identity, Path(id): Path<String>) -> ApiResult<Json<Overview>> {
    Ok(Json(cluster(&st, &id)?.overview(&who).await?))
}

/// Nodes, rolling upgrade and operator events.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/nodes",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = NodesView), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn nodes(State(st): State<AppState>, who: Identity, Path(id): Path<String>) -> ApiResult<Json<NodesView>> {
    Ok(Json(cluster(&st, &id)?.nodes(&who).await?))
}

/// Stops the rolling upgrade after the node it is on.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/upgrade/pause",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = Done), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn pause_upgrade(State(st): State<AppState>, who: Identity, Path(id): Path<String>) -> ApiResult<Json<Done>> {
    cluster(&st, &id)?.pause_upgrade(&who).await?;
    Ok(Json(Done {
        message: "The upgrade stops after the node it is on.".into(),
        cli: "lotse upgrade hold --config <cluster.toml> <admin>".into(),
    }))
}

/// Resumes a paused rolling upgrade (ADR 0127).
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/upgrade/resume",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = Done), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn resume_upgrade(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<Done>> {
    cluster(&st, &id)?.resume_upgrade(&who).await?;
    Ok(Json(Done {
        message: "The upgrade goes on with the next node.".into(),
        cli: "lotse upgrade resume --config <cluster.toml> <admin>".into(),
    }))
}

/// Raises the cluster version to the newest every node runs with (ADR
/// 0127): new formats come into use, and no node can go back to the
/// previous release.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/upgrade/raise",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "Not every node runs with a newer version.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn raise_cluster_version(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<Done>> {
    let version = cluster(&st, &id)?.raise_cluster_version(&who).await?;
    Ok(Json(Done {
        message: format!("The cluster runs at cluster version {version}."),
        cli: format!("lotse upgrade finalize --config <cluster.toml> --version {version} <admin>"),
    }))
}

/// All streams.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/streams",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = [StreamRow])))]
pub async fn streams(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<StreamRow>>> {
    Ok(Json(cluster(&st, &id)?.streams(&who).await?))
}

/// One stream.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/streams/{name}",
    params(("cluster" = String, Path, description = "Cluster ID"), ("name" = String, Path, description = "Stream name")),
    responses((status = 200, description = "Success.", body = StreamDetail), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn stream(
    State(st): State<AppState>,
    who: Identity,
    Path((id, name)): Path<(String, String)>,
) -> ApiResult<Json<StreamDetail>> {
    Ok(Json(cluster(&st, &id)?.stream(&who, &name).await?))
}

/// Where and how to read records.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ReadParams {
    /// Partition.
    pub partition: u32,
    /// First offset.
    pub offset: u64,
    /// Records to return, 1–500 (default 50).
    pub count: Option<u32>,
    /// Default `committed`.
    pub isolation: Option<Isolation>,
}

/// Reads records without joining a consumer group.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/streams/{name}/records",
    params(("cluster" = String, Path, description = "Cluster ID"), ("name" = String, Path, description = "Stream name"), ReadParams),
    responses((status = 200, description = "Success.", body = RecordPage), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn read_records(
    State(st): State<AppState>,
    who: Identity,
    Path((id, name)): Path<(String, String)>,
    Query(q): Query<ReadParams>,
) -> ApiResult<Json<RecordPage>> {
    let count = q.count.unwrap_or(50);
    if !(1..=500).contains(&count) {
        return Err(ApiError::BadRequest("count must be between 1 and 500.".into()));
    }
    let isolation = q.isolation.unwrap_or(Isolation::Committed);
    let records = cluster(&st, &id)?.read(&who, &name, q.partition, q.offset, count, isolation).await?;
    let next_offset = records.last().map_or(q.offset, |r| r.offset + 1);
    tracing::info!(principal = %who.principal, cluster = %id, stream = %name, partition = q.partition, offset = q.offset, count, "records read");
    Ok(Json(RecordPage { records, next_offset, cli: cli::read(&name, q.partition, q.offset, count, isolation) }))
}

/// All queues.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/queues",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = [QueueRow])))]
pub async fn queues(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<QueueRow>>> {
    Ok(Json(cluster(&st, &id)?.queues(&who).await?))
}

/// One queue.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/queues/{name}",
    params(("cluster" = String, Path, description = "Cluster ID"), ("name" = String, Path, description = "Queue name")),
    responses((status = 200, description = "Success.", body = QueueDetail), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn queue(
    State(st): State<AppState>,
    who: Identity,
    Path((id, name)): Path<(String, String)>,
) -> ApiResult<Json<QueueDetail>> {
    Ok(Json(cluster(&st, &id)?.queue(&who, &name).await?))
}

/// Settles a queue's ready messages: what consumers hold stays theirs.
/// Destructive: the body names the queue again.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/queues/{name}/purge",
    params(("cluster" = String, Path, description = "Cluster ID"), ("name" = String, Path, description = "Queue name")),
    request_body = PurgeQueue,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn purge_queue(
    State(st): State<AppState>,
    who: Identity,
    Path((id, name)): Path<(String, String)>,
    Json(req): Json<PurgeQueue>,
) -> ApiResult<Json<Done>> {
    if req.confirm != name {
        return Err(ApiError::BadRequest(format!("Type the queue's name, {name}, to purge it.")));
    }
    let n = cluster(&st, &id)?.purge_queue(&who, &name).await?;
    tracing::info!(principal = %who.principal, cluster = %id, queue = %name, purged = n, "queue purged");
    let message = format!("Purged {} from {name}.", messages(n));
    Ok(Json(Done { message, cli: cli::purge_queue(&name) }))
}

/// Moves the ready messages of a dead-letter queue back to the queues they
/// came from, each once.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/queues/{name}/requeue",
    params(("cluster" = String, Path, description = "Cluster ID"), ("name" = String, Path, description = "Dead-letter queue name")),
    responses((status = 200, description = "Success.", body = Done), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn requeue(
    State(st): State<AppState>,
    who: Identity,
    Path((id, name)): Path<(String, String)>,
) -> ApiResult<Json<Done>> {
    let n = cluster(&st, &id)?.requeue(&who, &name).await?;
    tracing::info!(principal = %who.principal, cluster = %id, queue = %name, requeued = n, "dead letters requeued");
    let message = format!("Requeued {} from {name} to their queues.", messages(n));
    Ok(Json(Done { message, cli: cli::requeue(&name) }))
}

/// Pins a partition's leader to one of its replicas, or unpins it.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/leaders",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = MoveLeader,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn move_leader(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<MoveLeader>,
) -> ApiResult<Json<Done>> {
    cluster(&st, &id)?.move_leader(&who, &req).await?;
    tracing::info!(principal = %who.principal, cluster = %id, resource = %req.resource, partition = req.partition, node = ?req.node, "leader pinned");
    let message = match &req.node {
        Some(node) => format!(
            "Partition {} of {} is pinned to {node}. Its leader moves there within a few seconds.",
            req.partition, req.resource
        ),
        None => format!(
            "Partition {} of {} is unpinned. The cluster places leaders again by itself.",
            req.partition, req.resource
        ),
    };
    Ok(Json(Done { message, cli: cli::move_leader(&req) }))
}

/// Gives every partition of a stream or queue a number of replicas. Moves
/// four partitions at a time and releases placed partitions (ADR 0115).
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/replication",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = SetReplication,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn set_replication(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<SetReplication>,
) -> ApiResult<Json<Done>> {
    if req.factor == 0 {
        return Err(ApiError::BadRequest("A partition needs at least 1 replica.".into()));
    }
    cluster(&st, &id)?.set_replication(&who, &req).await?;
    tracing::info!(principal = %who.principal, cluster = %id, resource = %req.resource, factor = req.factor, "replication factor set");
    let message = format!(
        "{} goes to {} replica{} per partition, four partitions at a time. Placed partitions are released.",
        req.resource,
        req.factor,
        if req.factor == 1 { "" } else { "s" }
    );
    Ok(Json(Done { message, cli: cli::set_replication(&req) }))
}

/// Sets or removes a storage limit of a tenant or a name prefix in it, as
/// the signed-in user (ADR 0147).
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/quotas",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = SetQuota,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster or tenant.", body = ErrorBody)))]
pub async fn set_quota(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<SetQuota>,
) -> ApiResult<Json<Done>> {
    if req.bytes == Some(0) {
        return Err(ApiError::BadRequest("A limit is at least 1 byte; leave it out to remove the limit.".into()));
    }
    cluster(&st, &id)?.set_quota(&who, &req).await?;
    tracing::info!(principal = %who.principal, cluster = %id, tenant = %req.tenant, prefix = %req.prefix, bytes = ?req.bytes, "storage limit set");
    let what = if req.prefix.is_empty() {
        format!("tenant {}", req.tenant)
    } else {
        format!("prefix {} in tenant {}", req.prefix, req.tenant)
    };
    let message = match req.bytes {
        Some(n) => format!("The storage limit of {what} is {n} bytes. Usage is counted every few seconds."),
        None => format!("The storage limit of {what} is removed."),
    };
    Ok(Json(Done { message, cli: cli::set_quota(&req) }))
}

/// Sets or removes a byte rate of a tenant, or of a user or group in it,
/// on each node, as the signed-in user (ADR 0148).
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/rates",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = SetRate,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster or tenant.", body = ErrorBody)))]
pub async fn set_rate(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<SetRate>,
) -> ApiResult<Json<Done>> {
    if req.in_bps == Some(0) || req.out_bps == Some(0) {
        return Err(ApiError::BadRequest(
            "A rate is at least 1 byte per second; leave a direction out for no limit that way.".into(),
        ));
    }
    cluster(&st, &id)?.set_rate(&who, &req).await?;
    tracing::info!(principal = %who.principal, cluster = %id, tenant = %req.tenant, subject = ?req.subject, in_bps = ?req.in_bps, out_bps = ?req.out_bps, "rate set");
    let what = match &req.subject {
        Some(s) => format!("{} {} in tenant {}", s.auth, s.name, req.tenant),
        None => format!("tenant {}", req.tenant),
    };
    let way = |v: Option<u64>| v.map_or_else(|| "no limit".to_string(), |n| format!("{n} bytes per second"));
    let message = if req.in_bps.is_none() && req.out_bps.is_none() {
        format!("The rate of {what} is removed.")
    } else {
        format!("The rate of {what} is {} in and {} out on each node.", way(req.in_bps), way(req.out_bps))
    };
    Ok(Json(Done { message, cli: cli::set_rate(&req) }))
}

/// Sets or removes how many connections a user, a group or every principal
/// may hold open on one node, as the signed-in user (ADR 0148).
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/connection-limits",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = SetConnectionLimit,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster.", body = ErrorBody)))]
pub async fn set_connection_limit(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<SetConnectionLimit>,
) -> ApiResult<Json<Done>> {
    if req.max == Some(0) {
        return Err(ApiError::BadRequest("A connection limit is at least 1; leave it out to remove the limit.".into()));
    }
    cluster(&st, &id)?.set_connection_limit(&who, &req).await?;
    tracing::info!(principal = %who.principal, cluster = %id, subject = ?req.subject, max = ?req.max, "connection limit set");
    let what = match &req.subject {
        Some(s) => format!("{} {}", s.auth, s.name),
        None => "every principal by default".to_string(),
    };
    let message = match req.max {
        Some(n) => {
            format!("The connection limit of {what} is {n} on each node. Open connections stay; new ones are refused.")
        }
        None => format!("The connection limit of {what} is removed."),
    };
    Ok(Json(Done { message, cli: cli::set_connection_limit(&req) }))
}

/// Places a partition's replicas on named nodes, or releases it to the
/// planner with no nodes (ADR 0115).
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/placements",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = PlacePartition,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn place_partition(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<PlacePartition>,
) -> ApiResult<Json<Done>> {
    let mut seen = std::collections::BTreeSet::new();
    if let Some(twice) = req.nodes.iter().find(|n| !seen.insert(n.as_str())) {
        return Err(ApiError::BadRequest(format!("{twice} is named twice; name each node once.")));
    }
    cluster(&st, &id)?.place_partition(&who, &req).await?;
    tracing::info!(principal = %who.principal, cluster = %id, resource = %req.resource, partition = req.partition, nodes = ?req.nodes, "partition placed");
    let message = if req.nodes.is_empty() {
        format!("Partition {} of {} is released. The cluster places it again.", req.partition, req.resource)
    } else {
        format!(
            "Partition {} of {} moves to {}. Rebalancing and replication factor changes do not move it.",
            req.partition,
            req.resource,
            req.nodes.join(", ")
        )
    };
    Ok(Json(Done { message, cli: cli::place_partition(&req) }))
}

/// The open client sessions on every node: all of them for a cluster admin
/// or viewer, the signed-in user's own otherwise (ADR 0121).
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/sessions",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = SessionsView), (status = 404, description = "No such cluster.", body = ErrorBody)))]
pub async fn sessions(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<SessionsView>> {
    Ok(Json(cluster(&st, &id)?.sessions(&who).await?))
}

/// SCRAM users. The broker lets only cluster admins list them.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/users",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = UsersView), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn users(State(st): State<AppState>, who: Identity, Path(id): Path<String>) -> ApiResult<Json<UsersView>> {
    Ok(Json(cluster(&st, &id)?.users(&who).await?))
}

/// A SCRAM user name the broker and the SCRAM exchange can carry.
fn check_user_name(name: &str) -> ApiResult<()> {
    if name.is_empty() || name.len() > 128 || name.chars().any(|c| c.is_control() || c == ',' || c == '=') {
        return Err(ApiError::BadRequest(
            "A user name has 1 to 128 characters, none of them a comma, an equals sign or a control character.".into(),
        ));
    }
    Ok(())
}

/// Creates a user with a credential the browser derived.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/users",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = CreateUser,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn create_user(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<CreateUser>,
) -> ApiResult<Json<Done>> {
    check_user_name(&req.name)?;
    let c = cluster(&st, &id)?;
    if c.users(&who).await?.users.iter().any(|u| u.name == req.name) {
        return Err(ApiError::Conflict(format!("{} exists already; set a new password instead.", req.name)));
    }
    c.set_user_credential(&who, &req.name, &req.credential).await?;
    tracing::info!(principal = %who.principal, cluster = %id, user = %req.name, "user created");
    Ok(Json(Done { message: format!("Created {}.", req.name), cli: cli::set_user_password(&req.name) }))
}

/// Sets a new password for a user, as a derived credential.
#[utoipa::path(put, path = "/api/v1/clusters/{cluster}/users/{name}/credential",
    params(("cluster" = String, Path, description = "Cluster ID"), ("name" = String, Path, description = "User name")),
    request_body = Credential,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn set_credential(
    State(st): State<AppState>,
    who: Identity,
    Path((id, name)): Path<(String, String)>,
    Json(req): Json<Credential>,
) -> ApiResult<Json<Done>> {
    check_user_name(&name)?;
    cluster(&st, &id)?.set_user_credential(&who, &name, &req).await?;
    tracing::info!(principal = %who.principal, cluster = %id, user = %name, "user password set");
    Ok(Json(Done {
        message: format!("Set a new password for {name}. Open sessions stay until they end or are revoked."),
        cli: cli::set_user_password(&name),
    }))
}

/// Deletes a user. Destructive: the body names the user again.
#[utoipa::path(delete, path = "/api/v1/clusters/{cluster}/users/{name}",
    params(("cluster" = String, Path, description = "Cluster ID"), ("name" = String, Path, description = "User name")),
    request_body = DeleteUser,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 404, description = "No such cluster or resource.", body = ErrorBody)))]
pub async fn delete_user(
    State(st): State<AppState>,
    who: Identity,
    Path((id, name)): Path<(String, String)>,
    Json(req): Json<DeleteUser>,
) -> ApiResult<Json<Done>> {
    if req.confirm != name {
        return Err(ApiError::BadRequest(format!("Type the user's name, {name}, to delete it.")));
    }
    cluster(&st, &id)?.delete_user(&who, &name).await?;
    tracing::info!(principal = %who.principal, cluster = %id, user = %name, "user deleted");
    Ok(Json(Done {
        message: format!("Deleted {name}. Open sessions end at the latest when the node's session limit is up."),
        cli: cli::delete_user(&name),
    }))
}

/// Role bindings: all for a cluster admin, one's own for everyone else.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/bindings",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = BindingsView), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn bindings(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<BindingsView>> {
    Ok(Json(cluster(&st, &id)?.bindings(&who).await?))
}

/// Adds a role binding.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/bindings",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = BindingRow,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn add_binding(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<BindingRow>,
) -> ApiResult<Json<Done>> {
    cluster(&st, &id)?.alter_binding(&who, &req, true).await?;
    tracing::info!(principal = %who.principal, cluster = %id, subject = %req.subject, role = %req.role, tenant = %req.tenant, "binding added");
    Ok(Json(Done { message: format!("{} is now {}.", req.subject, binding_text(&req)), cli: cli::bind(&req, true) }))
}

/// Removes a role binding.
#[utoipa::path(delete, path = "/api/v1/clusters/{cluster}/bindings",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = BindingRow,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn remove_binding(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<BindingRow>,
) -> ApiResult<Json<Done>> {
    cluster(&st, &id)?.alter_binding(&who, &req, false).await?;
    tracing::info!(principal = %who.principal, cluster = %id, subject = %req.subject, role = %req.role, tenant = %req.tenant, "binding removed");
    Ok(Json(Done {
        message: format!("{} is no longer {}.", req.subject, binding_text(&req)),
        cli: cli::bind(&req, false),
    }))
}

/// `producer in payments for events.*`, for the messages.
fn binding_text(b: &BindingRow) -> String {
    match (b.tenant.is_empty(), b.prefix.is_empty()) {
        (true, _) => b.role.clone(),
        (false, true) => format!("{} in {}", b.role, b.tenant),
        (false, false) => format!("{} in {} for {}*", b.role, b.tenant, b.prefix),
    }
}

/// Query of the ACL list.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AclsParams {
    /// The tenant whose ACLs to list.
    pub tenant: String,
}

/// A tenant's Kafka ACLs (ADR 0156), for an admin of the whole tenant or a
/// cluster admin; anyone else is refused, whatever ACLs they hold.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/acls",
    params(("cluster" = String, Path, description = "Cluster ID"), AclsParams),
    responses((status = 200, description = "Success.", body = AclsView), (status = 403, description = "The signed-in user may not manage ACLs in the tenant.", body = ErrorBody), (status = 409, description = "The cluster does not keep ACLs yet.", body = ErrorBody)))]
pub async fn acls(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Query(q): Query<AclsParams>,
) -> ApiResult<Json<AclsView>> {
    if q.tenant.is_empty() {
        return Err(ApiError::BadRequest("Name the tenant whose ACLs to list.".into()));
    }
    Ok(Json(cluster(&st, &id)?.acls(&who, &q.tenant).await?))
}

/// Adds one ACL entry to a tenant.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/acls",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = AclChange,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not manage ACLs in the tenant.", body = ErrorBody), (status = 409, description = "The cluster does not keep ACLs yet.", body = ErrorBody)))]
pub async fn create_acl(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<AclChange>,
) -> ApiResult<Json<Done>> {
    let c = cluster(&st, &id)?;
    crate::acls::entry(&req.acl)?;
    c.create_acl(&who, &req).await?;
    let what = crate::acls::text(&req.acl);
    tracing::info!(principal = %who.principal, cluster = %id, tenant = %req.tenant, acl = %what, "acl created");
    Ok(Json(Done { message: format!("Added to {}: {what}.", req.tenant), cli: cli::acl(&req, true) }))
}

/// Deletes exactly one ACL entry of a tenant: the one every field of the
/// body names, never others a broader filter would match.
#[utoipa::path(delete, path = "/api/v1/clusters/{cluster}/acls",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = AclChange,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not manage ACLs in the tenant.", body = ErrorBody), (status = 404, description = "No such ACL entry.", body = ErrorBody)))]
pub async fn delete_acl(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<AclChange>,
) -> ApiResult<Json<Done>> {
    let c = cluster(&st, &id)?;
    crate::acls::entry(&req.acl)?;
    c.delete_acl(&who, &req).await?;
    let what = crate::acls::text(&req.acl);
    tracing::info!(principal = %who.principal, cluster = %id, tenant = %req.tenant, acl = %what, "acl deleted");
    Ok(Json(Done { message: format!("Deleted from {}: {what}.", req.tenant), cli: cli::acl(&req, false) }))
}

/// Ends the sessions of a user or an IdP group that began before now.
/// Destructive: the body names the subject again.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/sessions/revoke",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = RevokeSessions,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn revoke_sessions(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<RevokeSessions>,
) -> ApiResult<Json<Done>> {
    if req.subject.is_empty() || req.confirm != req.subject {
        return Err(ApiError::BadRequest(format!("Type the name, {}, to revoke its sessions.", req.subject)));
    }
    cluster(&st, &id)?.revoke_sessions(&who, &req.subject, req.group).await?;
    tracing::info!(principal = %who.principal, cluster = %id, subject = %req.subject, group = req.group, "sessions revoked");
    let message = format!(
        "Revoked the sessions of {}. Tokens issued before now are refused; a SCRAM user with the password can sign in again.",
        req.subject
    );
    Ok(Json(Done { message, cli: cli::revoke_sessions(&req.subject, req.group) }))
}

/// Query of the token list.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct TokensParams {
    /// A user whose tokens to list. Only cluster admins and viewers see
    /// anyone's but their own; for everyone else the list is empty.
    pub owner: Option<String>,
}

/// A page of the audit log, as the signed-in user may see it (ADR 0149):
/// every event for a cluster admin or auditor, a tenant's events for an
/// admin of that whole tenant. Read on from `next`.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/audit",
    params(("cluster" = String, Path, description = "Cluster ID"), AuditParams),
    responses((status = 200, description = "Success.", body = AuditView), (status = 403, description = "The signed-in user may not read the audit log.", body = ErrorBody), (status = 409, description = "The cluster does not keep an audit log yet.", body = ErrorBody)))]
pub async fn audit(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Query(q): Query<AuditParams>,
) -> ApiResult<Json<AuditView>> {
    Ok(Json(cluster(&st, &id)?.audit(&who, &q).await?))
}

/// The access tokens of the signed-in user, or of `owner`. Never the text.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/tokens",
    params(("cluster" = String, Path, description = "Cluster ID"), TokensParams),
    responses((status = 200, description = "Success.", body = TokensView), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn tokens(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Query(q): Query<TokensParams>,
) -> ApiResult<Json<TokensView>> {
    Ok(Json(cluster(&st, &id)?.tokens(&who, q.owner.as_deref()).await?))
}

/// Makes an access token. The answer holds its text, the only time anyone
/// sees it: keep it out of logs and lists.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/tokens",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = CreateTokenBody,
    responses((status = 200, description = "Success.", body = CreatedTokenView), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 409, description = "The cluster does not take tokens yet.", body = ErrorBody)))]
pub async fn create_token(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<CreateTokenBody>,
) -> ApiResult<Json<CreatedTokenView>> {
    req.lifetime()?;
    let owner = req.owner.clone();
    let made = cluster(&st, &id)?.create_token(&who, req).await?;
    // The id and the owner, never the text.
    tracing::info!(principal = %who.principal, cluster = %id, token = made.id, owner = owner.as_deref().unwrap_or(""), "token created");
    Ok(Json(made))
}

/// Revokes an access token: the sessions it opened end and it is refused
/// from then on.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/tokens/{id}/revoke",
    params(("cluster" = String, Path, description = "Cluster ID"), ("id" = u64, Path, description = "Token ID")),
    responses((status = 200, description = "Success.", body = Done), (status = 404, description = "No such token.", body = ErrorBody)))]
pub async fn revoke_token(
    State(st): State<AppState>,
    who: Identity,
    Path((id, token)): Path<(String, u64)>,
) -> ApiResult<Json<Done>> {
    cluster(&st, &id)?.revoke_token(&who, token).await?;
    tracing::info!(principal = %who.principal, cluster = %id, token, "token revoked");
    Ok(Json(Done {
        message: format!("Revoked token {token}. Sessions it opened end and it is refused from now on."),
        cli: cli::revoke_token(token),
    }))
}

/// The client certificates the cluster has seen or had revoked, by expiry.
/// The broker lets only cluster admins list them.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/certificates",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = CertificatesView), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn certificates(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<CertificatesView>> {
    Ok(Json(cluster(&st, &id)?.certificates(&who).await?))
}

/// The requests for client certificates, newest first, with the certificate
/// of each that was signed: every request for a cluster admin, the caller's
/// own for everyone else.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/certificate-requests",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = CertificateRequestsView), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn certificate_requests(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<CertificateRequestsView>> {
    Ok(Json(cluster(&st, &id)?.certificate_requests(&who).await?))
}

/// Asks the CA holder for a client certificate: a cluster admin in any name,
/// everyone else in their own, where a new request replaces their pending
/// one. The body carries a signing request made in the browser: the private
/// key never reaches the console, and the CA holder signs with
/// `lotse certs --sign`.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/certificate-requests",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = RequestCertificate,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn request_certificate(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<RequestCertificate>,
) -> ApiResult<Json<Done>> {
    use base64::Engine as _;
    let csr = base64::engine::general_purpose::STANDARD
        .decode(req.csr.trim())
        .map_err(|_| ApiError::BadRequest("The signing request is base64 of its DER form.".into()))?;
    cluster(&st, &id)?.request_certificate(&who, &req.principal, csr).await?;
    tracing::info!(principal = %who.principal, cluster = %id, requested = %req.principal, "certificate requested");
    let message = format!(
        "Requested a certificate for {}. The CA holder signs it with `lotse certs --sign`; the request lapses after 7 days.",
        req.principal
    );
    Ok(Json(Done { message, cli: cli::sign_certificates() }))
}

/// Decodes hex, or says what is wrong with `what`.
fn hex(what: &str, text: &str) -> ApiResult<Vec<u8>> {
    let bad = || ApiError::BadRequest(format!("The {what} is hexadecimal: pairs of 0-9 and a-f."));
    if text.is_empty() || !text.len().is_multiple_of(2) {
        return Err(bad());
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2).ok_or_else(bad)?, 16).map_err(|_| bad()))
        .collect()
}

/// Revokes one client certificate, by issuer and serial. Every node refuses
/// it from then on and ends the connections that showed it. Destructive: the
/// body names the serial again.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/certificates/revoke",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = RevokeCertificate,
    responses((status = 200, description = "Success.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn revoke_certificate(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<RevokeCertificate>,
) -> ApiResult<Json<Done>> {
    let serial = hex("serial", &req.serial)?;
    if !req.confirm.eq_ignore_ascii_case(&req.serial) {
        return Err(ApiError::BadRequest(format!("Type the serial, {}, to revoke the certificate.", req.serial)));
    }
    let issuer: [u8; 32] = hex("issuer", &req.issuer)?.try_into().map_err(|_| {
        ApiError::BadRequest("The issuer is 64 hex digits: the SHA-256 of the issuer's name and key identifier.".into())
    })?;
    cluster(&st, &id)?.revoke_certificate(&who, issuer, &serial, req.not_after_ms, &req.reason).await?;
    tracing::info!(principal = %who.principal, cluster = %id, serial = %req.serial, "certificate revoked");
    let message = format!(
        "Revoked the certificate with serial {}. Connections that showed it end; it is refused until it expires.",
        req.serial
    );
    Ok(Json(Done { message, cli: cli::revoke_certificate(&req) }))
}

/// Creates a queue.
#[utoipa::path(post, path = "/api/v1/clusters/{cluster}/queues",
    params(("cluster" = String, Path, description = "Cluster ID")),
    request_body = CreateQueue,
    responses((status = 201, description = "Created.", body = Done), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody), (status = 409, description = "A resource with this name exists.", body = ErrorBody)))]
pub async fn create_queue(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Json(req): Json<CreateQueue>,
) -> ApiResult<(StatusCode, Json<Done>)> {
    cli::validate_create_queue(&req)?;
    cluster(&st, &id)?.create_queue(&who, &req).await?;
    tracing::info!(principal = %who.principal, cluster = %id, queue = %req.name, "queue created");
    Ok((
        StatusCode::CREATED,
        Json(Done { message: format!("Created queue {}.", req.name), cli: cli::create_queue(&req) }),
    ))
}

/// Tenants, quotas and role bindings.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/tenants",
    params(("cluster" = String, Path, description = "Cluster ID")),
    responses((status = 200, description = "Success.", body = TenantsView)))]
pub async fn tenants(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
) -> ApiResult<Json<TenantsView>> {
    Ok(Json(cluster(&st, &id)?.tenants(&who).await?))
}

/// Chart time range.
#[derive(Debug, Clone, Copy, Deserialize, ToSchema)]
pub enum Range {
    /// 15 minutes.
    #[serde(rename = "15m")]
    M15,
    /// 1 hour.
    #[serde(rename = "1h")]
    H1,
    /// 6 hours.
    #[serde(rename = "6h")]
    H6,
    /// 24 hours.
    #[serde(rename = "24h")]
    H24,
}

impl Range {
    fn duration(self) -> Duration {
        Duration::from_secs(match self {
            Range::M15 => 900,
            Range::H1 => 3_600,
            Range::H6 => 21_600,
            Range::H24 => 86_400,
        })
    }
}

/// Which series and how far back.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct MetricsParams {
    /// `in_bytes_per_sec`, `out_bytes_per_sec`, `records_per_sec` or `commit_p99_ms`.
    pub series: String,
    /// Time range.
    pub range: Range,
}

/// Chart history from the console's in-memory buffer (at most 180 points):
/// the sum over the streams and queues the caller may see; the commit
/// latency only for cluster admins and cluster viewers.
#[utoipa::path(get, path = "/api/v1/clusters/{cluster}/metrics",
    params(("cluster" = String, Path, description = "Cluster ID"), MetricsParams),
    responses((status = 200, description = "Success.", body = Series), (status = 400, description = "The request is not valid.", body = ErrorBody), (status = 403, description = "The signed-in user may not do this.", body = ErrorBody)))]
pub async fn metrics(
    State(st): State<AppState>,
    who: Identity,
    Path(id): Path<String>,
    Query(q): Query<MetricsParams>,
) -> ApiResult<Json<Series>> {
    let c = cluster(&st, &id)?;
    let (name, unit) = SERIES
        .iter()
        .find(|(n, _)| *n == q.series)
        .ok_or_else(|| ApiError::BadRequest(format!("Unknown series \"{}\".", q.series)))?;
    // The resources the user may see now, as the cluster tells them.
    let vis = c.visibility(&who).await?;
    let points = st.metrics.query(&id, name, q.range.duration(), 180, &vis).map_err(|e| match e {
        QueryError::Unknown(_) => ApiError::BadRequest(e.to_string()),
        QueryError::ClusterWide(_) => ApiError::Forbidden(e.to_string()),
    })?;
    Ok(Json(Series { name: (*name).into(), unit: (*unit).into(), points }))
}

#[cfg(test)]
mod tests {
    #[test]
    fn counts_of_messages_read_as_elsewhere() {
        assert_eq!(super::messages(0), "0 messages");
        assert_eq!(super::messages(1), "1 message");
        assert_eq!(super::messages(1_942), "1,942 messages");
        assert_eq!(super::messages(18_442_107), "18,442,107 messages");
    }
}
