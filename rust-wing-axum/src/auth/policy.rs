use std::time::{Duration, Instant};

use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header::ORIGIN};
use rust_wing_core::{Identity, RustWingError};

use super::{AxumAuthContext, AxumAuthError, AxumAuthenticator, DEFAULT_AUTH_TIMEOUT};

// Upgrade-time checks remain separate from application identity verification 升级阶段检查与应用身份校验分离
#[derive(Debug, Clone)]
pub struct AxumAuthPolicy {
    timeout: Duration,
    allowed_origins: Option<Vec<HeaderValue>>,
    allow_missing_origin: bool,
}

impl Default for AxumAuthPolicy {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_AUTH_TIMEOUT,
            allowed_origins: None,
            allow_missing_origin: false,
        }
    }
}

impl AxumAuthPolicy {
    // Bound authentication before any session or HTTP 101 is created 创建会话或发送 HTTP 101 前限制认证时间
    pub fn with_timeout(mut self, timeout: Duration) -> rust_wing_core::Result<Self> {
        if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
            return Err(RustWingError::InvalidConfig(
                "authentication timeout must be nonzero and representable".into(),
            ));
        }
        self.timeout = timeout;
        Ok(self)
    }

    // Match exact serialized HTTP(S) origins; no wildcards, paths or credentials 精确匹配序列化 HTTP(S) Origin，不允许通配符、路径或凭据
    pub fn with_allowed_origins(
        mut self,
        origins: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> rust_wing_core::Result<Self> {
        let mut allowed = Vec::new();
        for origin in origins {
            let origin = origin.as_ref();
            let invalid = || {
                RustWingError::InvalidConfig("allowed origins must be serialized http(s) origins without paths or credentials".into())
            };
            let uri = origin.parse::<Uri>().map_err(|_| invalid())?;
            let scheme = uri.scheme_str().ok_or_else(invalid)?;
            let authority = uri.authority().ok_or_else(invalid)?;
            // Uri permits non-numeric port text; a browser origin requires a valid serialized authority Uri 允许非数值端口文本，浏览器 Origin 需要有效的序列化 authority
            let valid_authority = authority.as_str() == authority.host()
                || authority.port_u16().is_some_and(|port| {
                    authority.as_str() == format!("{}:{port}", authority.host())
                });
            if !matches!(scheme, "http" | "https")
                || authority.host().is_empty()
                || authority.as_str().contains('@')
                || authority.as_str().contains('*')
                || !valid_authority
                || origin != format!("{scheme}://{authority}")
            {
                return Err(invalid());
            }
            allowed.push(HeaderValue::from_str(origin).map_err(|_| invalid())?);
        }
        if allowed.is_empty() {
            return Err(RustWingError::InvalidConfig(
                "allowed origins cannot be empty".into(),
            ));
        }
        self.allowed_origins = Some(allowed);
        Ok(self)
    }

    // Enable only for clients whose missing Origin is expected and independently authenticated 仅为预期不带 Origin 且独立认证的客户端启用
    pub fn with_allow_missing_origin(mut self, allow: bool) -> Self {
        self.allow_missing_origin = allow;
        self
    }

    fn check_origin(&self, headers: &HeaderMap) -> Result<(), AxumAuthError> {
        let Some(allowed) = &self.allowed_origins else {
            return Ok(());
        };
        let mut origins = headers.get_all(ORIGIN).iter();
        match (origins.next(), origins.next()) {
            (None, None) if self.allow_missing_origin => Ok(()),
            (Some(origin), None) if allowed.contains(origin) => Ok(()),
            _ => Err(AxumAuthError::forbidden("websocket origin is not allowed")),
        }
    }

    pub(crate) async fn authenticate<A: AxumAuthenticator>(
        &self,
        authenticator: &A,
        context: AxumAuthContext,
    ) -> Result<Identity, AxumAuthError> {
        self.check_origin(&context.headers)?;
        tokio::time::timeout(self.timeout, authenticator.authenticate(context))
            .await
            .map_err(|_| AxumAuthError {
                status: StatusCode::GATEWAY_TIMEOUT,
                message: "authentication timed out".into(),
            })?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Configuration errors must not silently create permissive browser access 配置错误不能悄悄放宽浏览器接入
    #[test]
    fn origin_configuration_rejects_ambiguous_values() {
        for origin in [
            "null",
            "*",
            "https://*.example.com",
            "https://user:secret@example.com",
            "https://example.com/",
            "https://example.com/path",
            "https://example.com?query=1",
            "https://example.com#fragment",
            "https://example.com:abc",
            "https://example.com:65536",
            "https://example.com:",
            "ftp://example.com",
        ] {
            assert!(
                AxumAuthPolicy::default()
                    .with_allowed_origins([origin])
                    .is_err(),
                "{origin}"
            );
        }
        assert!(
            AxumAuthPolicy::default()
                .with_allowed_origins(Vec::<String>::new())
                .is_err()
        );
        assert!(
            AxumAuthPolicy::default()
                .with_timeout(Duration::ZERO)
                .is_err()
        );
        assert!(
            AxumAuthPolicy::default()
                .with_allowed_origins([
                    "https://example.com",
                    "http://localhost:3000",
                    "http://[::1]:3000"
                ])
                .is_ok()
        );
    }
}
