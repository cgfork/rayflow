use connectrpc::{Encodable, RequestContext, Response, ServiceRequest, ServiceResult};
use rayflow_api::connect::v1::{ResolveUsersRequest, ResolveUsersResponse, UserService};

use crate::auth::UserRecord;

use super::{App, AppError};

const MAX_USER_IDS: usize = 100;

impl<S: Send + Sync + 'static> UserService for App<S> {
    async fn resolve_users<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, ResolveUsersRequest>,
    ) -> ServiceResult<impl Encodable<ResolveUsersResponse> + Send + use<'a, S>> {
        let mut ids = request.to_owned_message().ids;
        if ids.len() > MAX_USER_IDS {
            return Err(AppError::InvalidRequest(format!(
                "at most {MAX_USER_IDS} user IDs can be resolved at once"
            ))
            .into());
        }
        if ids
            .iter()
            .any(|id| id.len() != 64 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()))
        {
            return Err(AppError::InvalidRequest(
                "user IDs must be 64 hexadecimal characters".into(),
            )
            .into());
        }
        if !self.config.auth.enabled || ids.is_empty() {
            return Response::ok(ResolveUsersResponse::default());
        }

        ids.sort_unstable();
        ids.dedup();
        let rows = UserRecord::filter(UserRecord::fields().user_id().in_list(ids))
            .exec(&mut self.db.clone())
            .await
            .map_err(AppError::from)?;
        let users = rows
            .into_iter()
            .filter_map(|row| {
                let name = row.profile.get("name")?.as_str()?;
                (!name.trim().is_empty()).then(|| (row.user_id, name.to_owned()))
            })
            .collect();
        Response::ok(ResolveUsersResponse {
            users,
            ..Default::default()
        })
    }
}
