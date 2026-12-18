//! Shared wiring and domain conversions for the generated services.

use std::sync::Arc;

use axum::{Router, middleware};
use buffa::{Message, MessageName};
use connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use rayflow_api::connect::{from_domain, procedure_paths, v1};
use rayflow_core::{
    graph::{GraphStore, domain::dag::DAG},
    pagination::PageRequest,
};
use serde::Serialize;
use uuid::Uuid;

use super::{App, AppError};
use crate::auth::{self, AuthState, User};

pub(super) fn routes<S>(app: App<S>, auth: AuthState) -> Router
where
    S: GraphStore<Uuid, G = DAG> + Clone + Send + Sync + 'static,
    S::load(..): Send,
    S::graphs(..): Send,
    S::Err: Send + Sync + 'static,
{
    let app = Arc::new(app);
    let router = connectrpc::Router::new();
    let router = v1::GraphServiceExt::register(app.clone(), router);
    let router = v1::RunServiceExt::register(app.clone(), router);
    let router = v1::JobServiceExt::register(app.clone(), router);
    let router = v1::AgentServiceExt::register(app.clone(), router);
    let router = v1::AssetServiceExt::register(app.clone(), router);
    let router = v1::UserServiceExt::register(app, router);
    let service = v1::AuthServiceExt::register(Arc::new(auth.clone()), router)
        .with_route_limits(
            "/rayflow.v1.AuthService/Login",
            connectrpc::Limits::default()
                .with_max_request_body_size(16 * 1024)
                .with_max_message_size(16 * 1024),
        )
        .into_axum_service();
    procedure_paths()
        .fold(Router::new(), |router, path| {
            router.route_service(&path, service.clone())
        })
        .route_layer(middleware::from_fn_with_state(auth, auth::require_rpc_auth))
}

pub(super) fn uuid(value: &str) -> Result<Uuid, ConnectError> {
    Uuid::parse_str(value).map_err(|_| ConnectError::invalid_argument("invalid UUID"))
}

pub(super) fn optional_uuid(value: Option<&str>) -> Result<Option<Uuid>, ConnectError> {
    value.map(uuid).transpose()
}

pub(super) fn page(before: Option<u64>, limit: Option<u32>) -> Result<PageRequest, ConnectError> {
    let limit = limit.map_or_else(|| PageRequest::default().limit(), |limit| limit as usize);
    PageRequest::new(before, limit).map_err(|error| AppError::from(error).into())
}

pub(super) fn actor<'a>(context: &'a RequestContext, fallback: &'a str) -> &'a str {
    context
        .extensions()
        .get::<User>()
        .map_or(fallback, |user| user.id.as_str())
}

pub(super) fn encode<Res: Message + MessageName>(
    value: &impl Serialize,
) -> Result<Res, ConnectError> {
    from_domain(value).map_err(|error| {
        tracing::error!(%error, response = Res::FULL_NAME, "could not encode API response");
        ConnectError::internal("invalid typed API response")
    })
}

pub(super) fn reply<Res: Message + MessageName>(value: &impl Serialize) -> ServiceResult<Res> {
    Response::ok(encode(value)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_zero_page_limits() {
        assert!(page(None, Some(0)).is_err());
    }

    #[test]
    fn applies_default_page_limit() {
        assert_eq!(page(None, None).unwrap().limit(), 50);
    }
}
