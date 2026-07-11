// src/auth.rs — BTDLib authentication configuration and state management.

use crate::proto::AuthCall;

#[derive(Debug, Clone)]
pub struct AuthCredentials {
    pub identity: String,
    pub credential: Vec<u8>,
}

impl AuthCredentials {
    pub fn new(identity: impl Into<String>, credential: impl Into<Vec<u8>>) -> Self {
        Self {
            identity: identity.into(),
            credential: credential.into(),
        }
    }
}

impl From<AuthCredentials> for AuthCall {
    fn from(creds: AuthCredentials) -> Self {
        Self {
            identity: creds.identity,
            credential: creds.credential,
            totp_code: String::new(),
        }
    }
}
