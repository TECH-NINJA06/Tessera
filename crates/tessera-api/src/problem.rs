//! RFC 9457 problem details with stable type codes (spec: "Errors follow RFC 9457 (problem details) with stable type
//! codes such as connection.quota_exhausted").

use std::borrow::Cow;

use axum::http::{HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};
pub use tessera_core::FieldError;

pub const TYPE_PREFIX: &str = "urn:tessera:problem:";

#[derive(Debug)]
pub struct Problem {
    pub status: StatusCode,
    pub code: Cow<'static, str>,
    pub title: Cow<'static, str>,
    pub detail: Option<String>,
    pub extensions: Map<String, Value>,
    headers: Vec<(HeaderName, HeaderValue)>,
}

impl Problem {
    pub fn new(
        status: StatusCode,
        code: impl Into<Cow<'static, str>>,
        title: impl Into<Cow<'static, str>>,
    ) -> Self {
        Problem {
            status,
            code: code.into(),
            title: title.into(),
            detail: None,
            extensions: Map::new(),
            headers: vec![],
        }
    }

    pub fn detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    pub fn with(mut self, key: &str, value: impl Into<Value>) -> Self {
        self.extensions.insert(key.to_string(), value.into());
        self
    }

    pub fn header(mut self, name: HeaderName, value: &'static str) -> Self {
        self.headers.push((name, HeaderValue::from_static(value)));
        self
    }

    pub fn not_found(what: &'static str) -> Self {
        Problem::new(StatusCode::NOT_FOUND, "resource.not_found", "Not found")
            .detail(format!("no such {what}"))
    }

    pub fn bad_request(code: &'static str, detail: impl Into<String>) -> Self {
        Problem::new(StatusCode::BAD_REQUEST, code, "Bad request").detail(detail)
    }

    /// 422 with a per-field list (RFC 9457's "invalid-params" pattern).
    pub fn invalid(code: &'static str, errors: Vec<FieldError>) -> Self {
        let detail = errors
            .iter()
            .map(|e| format!("{}: {}", e.field, e.message))
            .collect::<Vec<_>>()
            .join("; ");
        Problem::new(StatusCode::UNPROCESSABLE_ENTITY, code, "Invalid request")
            .detail(detail)
            .with(
                "errors",
                errors
                    .into_iter()
                    .map(|e| json!({"field": e.field, "message": e.message}))
                    .collect::<Vec<_>>(),
            )
    }

    /// 500 that reveals nothing; the cause is logged with the request.
    pub fn internal(cause: impl std::fmt::Display) -> Self {
        tracing::error!(error = %cause, "internal error");
        Problem::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "Internal server error",
        )
    }

    pub fn to_json(&self) -> Value {
        let mut body = Map::new();
        body.insert("type".into(), format!("{TYPE_PREFIX}{}", self.code).into());
        body.insert("code".into(), self.code.clone().into_owned().into());
        body.insert("title".into(), self.title.clone().into_owned().into());
        body.insert("status".into(), self.status.as_u16().into());
        if let Some(d) = &self.detail {
            body.insert("detail".into(), d.clone().into());
        }
        for (k, v) in &self.extensions {
            body.entry(k.clone()).or_insert_with(|| v.clone());
        }
        Value::Object(body)
    }
}

impl IntoResponse for Problem {
    fn into_response(self) -> Response {
        let body = serde_json::to_vec(&self.to_json()).unwrap_or_default();
        let mut resp = (self.status, body).into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/problem+json"),
        );
        for (k, v) in self.headers {
            resp.headers_mut().insert(k, v);
        }
        // For the request metrics: who caused a 5xx (crate::metrics).
        resp.extensions_mut().insert(ProblemCode(self.code));
        resp
    }
}

/// The problem code of an error response (a response extension).
#[derive(Debug, Clone)]
pub struct ProblemCode(pub Cow<'static, str>);

impl From<tessera_db::sqlx::Error> for Problem {
    fn from(e: tessera_db::sqlx::Error) -> Self {
        Problem::internal(format!("database: {e}"))
    }
}

impl From<tessera_core::vault::VaultError> for Problem {
    fn from(e: tessera_core::vault::VaultError) -> Self {
        Problem::internal(format!("vault: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_format() {
        let p = Problem::not_found("connection");
        let v = p.to_json();
        assert_eq!(v["type"], "urn:tessera:problem:resource.not_found");
        assert_eq!(v["code"], "resource.not_found");
        assert_eq!(v["status"], 404);
        assert_eq!(v["detail"], "no such connection");
    }

    #[test]
    fn extensions_cannot_override_standard_members() {
        let v = Problem::bad_request("x", "d").with("status", 200).with("extra", 1).to_json();
        assert_eq!(v["status"], 400);
        assert_eq!(v["extra"], 1);
    }
}
