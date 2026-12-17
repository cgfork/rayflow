use rayflow_api::user::{ResolveUsersRequest, ResolveUsersResponse};

use axum::{Json, Router, extract::State, routing::post};

use crate::app::{App, AppError};

pub(super) fn routes<S>() -> Router<App<S>>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new().route("/users/resolve", post(resolve_users::<S>))
}

async fn resolve_users<S>(
    State(app): State<App<S>>,
    Json(request): Json<ResolveUsersRequest>,
) -> Result<Json<ResolveUsersResponse>, AppError> {
    app.resolve_users(request.ids).await.map(Json)
}
