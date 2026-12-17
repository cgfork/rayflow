//! Login requests and authenticated user information.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct User {
    pub id: String,
    pub provider: String,
    pub subject: String,
    pub name: String,
    pub email: Option<String>,
}

impl User {
    pub fn new(provider: &str, subject: &str, name: String, email: Option<String>) -> Self {
        let identity =
            serde_json::to_string(&(provider, subject)).expect("identity strings serialize");
        Self {
            id: format!("{:x}", Sha256::digest(identity)),
            provider: provider.into(),
            subject: subject.into(),
            name,
            email,
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct LoginRequest {
    pub provider: String,
    pub username: String,
    pub password: String,
}

#[derive(Deserialize, Serialize)]
pub struct OidcCallbackQuery {
    pub state: String,
    pub code: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AuthErrorBody {
    pub error: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ProvidersResponse {
    pub enabled: bool,
    pub company_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_url: Option<String>,
    pub providers: Vec<LoginProvider>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LoginProvider {
    pub id: String,
    pub label: String,
    pub kind: LoginProviderKind,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoginProviderKind {
    Password,
    Redirect,
}
