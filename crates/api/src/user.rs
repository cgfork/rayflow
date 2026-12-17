//! User directory lookups.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
pub struct ResolveUsersRequest {
    pub ids: Vec<String>,
}

pub type ResolveUsersResponse = HashMap<String, String>;
