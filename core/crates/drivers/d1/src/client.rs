use std::time::Duration;

use reqwest::{Client, StatusCode};
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use tablepro_core::{
    CallOptions, ConfigError, Credentials, DriverError, NetworkTarget, QueryResult, ServerDiagnostics, TimeoutPhase,
    TlsMode, TransportKind, Value, deadline_elapsed,
};
use tablepro_sqlite_dialect::PendingColumns;

const HOST: &str = "api.cloudflare.com";
const MAX_RESPONSE: usize = 32 * 1024 * 1024;

pub(crate) struct D1Client {
    http: Client,
    url: String,
    token: SecretString,
}

#[derive(Serialize)]
struct Query<'a> {
    sql: &'a str,
    params: Vec<Json>,
}

#[derive(Deserialize)]
struct Envelope {
    success: bool,
    #[serde(default)]
    result: Option<Vec<RawResult>>,
    #[serde(default)]
    errors: Vec<ApiError>,
}

#[derive(Deserialize)]
struct ApiError {
    message: String,
}

#[derive(Deserialize)]
struct RawResult {
    success: bool,
    results: Option<RawRows>,
}

#[derive(Deserialize)]
struct RawRows {
    columns: Vec<String>,
    rows: Vec<Vec<Json>>,
}

impl D1Client {
    pub(crate) fn new(target: &NetworkTarget, timeout: Duration) -> Result<Self, DriverError> {
        let Credentials::Password { username, password } = &target.credentials else {
            return Err(ConfigError::AuthModeUnsupported.into());
        };
        if username.len() != 32 || !username.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(DriverError::Protocol(
                "Enter the Cloudflare Account ID as the username".into(),
            ));
        }
        let database = target.database.as_deref().ok_or(ConfigError::DatabaseRequired)?;
        let database =
            uuid::Uuid::parse_str(database).map_err(|_| DriverError::Protocol("Enter the D1 database UUID".into()))?;
        let endpoint = target.transport.service_endpoint();
        if endpoint.host() != HOST || endpoint.port() != 443 || target.transport.kind() != TransportKind::DirectTcp {
            return Err(DriverError::Protocol(
                "D1 requires a direct connection to api.cloudflare.com:443".into(),
            ));
        }
        if target.tls.mode != TlsMode::VerifyFull {
            return Err(ConfigError::UnsupportedTlsMode.into());
        }
        let http = Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(timeout)
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|_| DriverError::Protocol("Could not create the D1 HTTP client".into()))?;
        Ok(Self {
            http,
            url: format!("https://{HOST}/client/v4/accounts/{username}/d1/database/{database}/raw"),
            token: password.clone(),
        })
    }

    pub(crate) async fn query(
        &self,
        sql: &str,
        params: Vec<Json>,
        options: &CallOptions,
    ) -> Result<QueryResult, DriverError> {
        tokio::select! {
            biased;
            () = options.cancel().cancelled() => Err(DriverError::Cancelled),
            () = deadline_elapsed(options.deadline()) => Err(DriverError::Timeout {
                phase: TimeoutPhase::Statement,
                server_cancelled: false,
            }),
            result = self.request(sql, params) => result,
        }
    }

    async fn request(&self, sql: &str, params: Vec<Json>) -> Result<QueryResult, DriverError> {
        let mut response = self
            .http
            .post(&self.url)
            .bearer_auth(self.token.expose_secret())
            .json(&Query { sql, params })
            .send()
            .await
            .map_err(network_error)?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(DriverError::Auth { diagnostics: None });
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(network_error)? {
            if body.len().saturating_add(chunk.len()) > MAX_RESPONSE {
                return Err(DriverError::Protocol(
                    "D1 response exceeded 32 MiB. Use a smaller query.".into(),
                ));
            }
            body.extend_from_slice(&chunk);
        }
        let envelope: Envelope = serde_json::from_slice(&body)
            .map_err(|_| DriverError::Protocol(format!("Invalid D1 response (HTTP {status})")))?;
        if !status.is_success() || !envelope.success {
            let message = envelope
                .errors
                .into_iter()
                .map(|error| error.message)
                .collect::<Vec<_>>()
                .join("; ");
            return Err(DriverError::Server(Box::new(ServerDiagnostics {
                message: if message.is_empty() {
                    format!("Cloudflare D1 HTTP {status}")
                } else {
                    message
                },
                ..Default::default()
            })));
        }
        let mut results = envelope.result.unwrap_or_default().into_iter();
        let result = results
            .next()
            .ok_or_else(|| DriverError::Protocol("D1 returned no result".into()))?;
        if !result.success || results.next().is_some() {
            return Err(DriverError::Protocol("Expected one successful D1 result".into()));
        }
        decode(
            result
                .results
                .ok_or_else(|| DriverError::Protocol("D1 returned no rows or columns".into()))?,
        )
    }
}

fn network_error(error: reqwest::Error) -> DriverError {
    if error.is_timeout() {
        DriverError::Timeout {
            phase: TimeoutPhase::Statement,
            server_cancelled: false,
        }
    } else if error.is_connect() {
        DriverError::ConnectionLost {
            during: tablepro_core::LossPhase::Statement,
        }
    } else {
        DriverError::Protocol("Cloudflare D1 HTTP request failed".into())
    }
}

fn decode(raw: RawRows) -> Result<QueryResult, DriverError> {
    let mut columns = PendingColumns::new(raw.columns.into_iter().map(|name| (name, None)));
    let mut rows = Vec::with_capacity(raw.rows.len());
    for row in raw.rows {
        if row.len() != columns.len() {
            return Err(DriverError::Protocol("D1 returned a row with the wrong width".into()));
        }
        let row = row.into_iter().map(value).collect::<Result<Vec<_>, _>>()?;
        columns.resolve(&row);
        rows.push(row);
    }
    Ok(QueryResult::new(columns.finish(), rows))
}

fn value(value: Json) -> Result<Value, DriverError> {
    match value {
        Json::Null => Ok(Value::Null),
        Json::Bool(value) => Ok(Value::Bool(value)),
        Json::Number(number) => {
            if let Some(value) = number.as_i64() {
                Ok(Value::Int(value))
            } else if let Some(value) = number.as_u64() {
                Ok(Value::UInt(value))
            } else {
                number
                    .as_f64()
                    .map(Value::Float64)
                    .ok_or_else(|| DriverError::Protocol("Invalid D1 number".into()))
            }
        }
        Json::String(value) => Ok(Value::Text(value)),
        Json::Array(values) => {
            let bytes = values
                .into_iter()
                .map(|value| value.as_u64().and_then(|number| u8::try_from(number).ok()))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| DriverError::Protocol("Invalid D1 blob".into()))?;
            Ok(Value::Bytes(bytes))
        }
        Json::Object(_) => Err(DriverError::Protocol("Unexpected D1 cell type".into())),
    }
}

pub(crate) fn parameter(value: &Value) -> Result<Json, DriverError> {
    match value {
        Value::Null => Ok(Json::Null),
        Value::Bool(value) => Ok(json!(i64::from(*value))),
        Value::Int32(value) => Ok(json!(value)),
        Value::Int(value) => Ok(json!(value)),
        Value::UInt(value) => Ok(json!(value)),
        Value::Float32(value) if value.is_finite() => Ok(json!(value)),
        Value::Float64(value) if value.is_finite() => Ok(json!(value)),
        Value::Text(value) => Ok(json!(value)),
        Value::Bytes(value) => Ok(json!(value)),
        _ => Err(DriverError::Protocol("D1 cannot bind this value".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_rows_keep_column_order_and_duplicate_names() {
        let raw = serde_json::from_str(
            r#"{
            "columns": ["a", "a", "blob", "null"],
            "rows": [[42, "text", [1, 255], null]]
        }"#,
        )
        .expect("raw rows");
        let result = decode(raw).expect("decoded rows");
        assert_eq!(result.columns[0].name, result.columns[1].name);
        assert_eq!(
            result.rows[0],
            vec![
                Value::Int(42),
                Value::Text("text".into()),
                Value::Bytes(vec![1, 255]),
                Value::Null
            ]
        );
    }
}
