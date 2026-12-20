//! A small ClickHouse client over its HTTP interface (port 8123): DDL, batched
//! `JSONEachRow` inserts and parameterized `JSONEachRow` queries. Values never go
//! into SQL text: queries use `{name:Type}` placeholders bound as `param_name`.

use std::time::Duration;

use serde::de::DeserializeOwned;
use tessera_core::SecretString;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("ClickHouse unreachable: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("ClickHouse error {code}: {message}")]
    Server { code: String, message: String },
    #[error("unexpected ClickHouse response: {0}")]
    Decode(String),
    #[error("invalid configuration: {0}")]
    Config(String),
}

#[derive(Clone)]
pub struct ClickHouse {
    http: reqwest::Client,
    url: String,
    database: String,
    user: String,
    password: SecretString,
}

impl std::fmt::Debug for ClickHouse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouse")
            .field("url", &self.url)
            .field("database", &self.database)
            .field("user", &self.user)
            .finish_non_exhaustive()
    }
}

/// Output formats are interpolated into SQL text, so they are restricted too.
fn check_format(s: &str) -> Result<(), Error> {
    let ok = !s.is_empty() && s.len() <= 32 && s.bytes().all(|b| b.is_ascii_alphanumeric());
    if ok { Ok(()) } else { Err(Error::Config(format!("{s:?}: not a format name"))) }
}

/// Database and table names are interpolated into DDL, so they are restricted.
pub(crate) fn check_ident(s: &str) -> Result<(), Error> {
    let ok = !s.is_empty()
        && s.len() <= 64
        && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !s.as_bytes()[0].is_ascii_digit();
    if ok { Ok(()) } else { Err(Error::Config(format!("{s:?}: use a-z, 0-9 and _"))) }
}

impl ClickHouse {
    pub fn new(url: &str, database: &str, user: &str, password: SecretString) -> Result<Self, Error> {
        check_ident(database)?;
        let u = url::Url::parse(url).map_err(|e| Error::Config(format!("TESSERA_CLICKHOUSE_URL: {e}")))?;
        if !matches!(u.scheme(), "http" | "https") || !u.username().is_empty() || u.password().is_some() {
            return Err(Error::Config(
                "TESSERA_CLICKHOUSE_URL: http(s) URL without credentials (use TESSERA_CLICKHOUSE_USER/_PASSWORD)".into(),
            ));
        }
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(60))
            .build()?;
        Ok(ClickHouse {
            http,
            url: url.trim_end_matches('/').to_string() + "/",
            database: database.to_string(),
            user: user.to_string(),
            password,
        })
    }

    /// `TESSERA_CLICKHOUSE_URL` (unset: analytics stay in Postgres), `_DATABASE`
    /// (default `tessera`), `_USER` (default `default`), `_PASSWORD`.
    pub fn from_env() -> Result<Option<Self>, Error> {
        let Ok(url) = std::env::var("TESSERA_CLICKHOUSE_URL") else {
            return Ok(None);
        };
        let db = std::env::var("TESSERA_CLICKHOUSE_DATABASE").unwrap_or_else(|_| "tessera".into());
        let user = std::env::var("TESSERA_CLICKHOUSE_USER").unwrap_or_else(|_| "default".into());
        let pw = SecretString::new(std::env::var("TESSERA_CLICKHOUSE_PASSWORD").unwrap_or_default());
        Self::new(&url, &db, &user, pw).map(Some)
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    /// The same server, another database (tests use throwaway ones).
    pub fn with_database(&self, database: &str) -> Result<Self, Error> {
        check_ident(database)?;
        Ok(ClickHouse { database: database.to_string(), ..self.clone() })
    }

    /// Send a statement; an error status (or exception header) becomes [`Error::Server`].
    async fn send(&self, params: &[(&str, &str)], body: String, use_db: bool, timeout: Option<Duration>) -> Result<reqwest::Response, Error> {
        let mut req = self
            .http
            .post(&self.url)
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", self.password.expose())
            .query(params);
        if use_db {
            req = req.query(&[("database", self.database.as_str())]);
        }
        if let Some(t) = timeout {
            req = req.timeout(t);
        }
        let resp = req.body(body).send().await?;
        let status = resp.status();
        let code = resp
            .headers()
            .get("x-clickhouse-exception-code")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        if !status.is_success() || code.is_some() {
            let text = resp.text().await?;
            let message = text.lines().next().unwrap_or_default().chars().take(500).collect();
            return Err(Error::Server { code: code.unwrap_or_else(|| status.as_u16().to_string()), message });
        }
        Ok(resp)
    }

    async fn post(&self, params: &[(&str, &str)], body: String, use_db: bool) -> Result<String, Error> {
        Ok(self.send(params, body, use_db, None).await?.text().await?)
    }

    /// Run a statement that returns nothing (DDL, `INSERT ... SELECT`, `DELETE`).
    pub async fn execute(&self, sql: &str, params: &[(&str, String)]) -> Result<(), Error> {
        let p = bind(params);
        let p: Vec<(&str, &str)> = p.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        self.post(&p, sql.to_string(), true).await.map(|_| ())
    }

    pub(crate) async fn execute_server(&self, sql: &str) -> Result<(), Error> {
        self.post(&[], sql.to_string(), false).await.map(|_| ())
    }

    /// Insert newline-separated JSON rows. `dedup_token` makes a retried batch a
    /// no-op if the first attempt landed (tables set `non_replicated_deduplication_window`).
    pub async fn insert_lines(&self, table: &str, lines: String, dedup_token: &str) -> Result<(), Error> {
        check_ident(table)?;
        let q = format!("INSERT INTO {table} FORMAT JSONEachRow");
        let params = [
            ("query", q.as_str()),
            ("date_time_input_format", "best_effort"),
            ("input_format_skip_unknown_fields", "1"),
            ("insert_deduplication_token", dedup_token),
            ("deduplicate_blocks_in_dependent_materialized_views", "1"),
            ("async_insert", "0"),
        ];
        self.post(&params, lines, true).await.map(|_| ())
    }

    /// Rows of a `SELECT` (without a FORMAT clause), one `T` per row.
    pub async fn query<T: DeserializeOwned>(&self, sql: &str, params: &[(&str, String)]) -> Result<Vec<T>, Error> {
        let mut p = bind(params);
        p.push(("output_format_json_quote_64bit_integers".into(), "0".into()));
        p.push(("output_format_json_quote_denormals".into(), "0".into()));
        let p: Vec<(&str, &str)> = p.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let text = self.post(&p, format!("{sql}\nFORMAT JSONEachRow"), true).await?;
        text.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).map_err(|e| Error::Decode(format!("{e}: {}", l.chars().take(200).collect::<String>()))))
            .collect()
    }

    /// A `SELECT` (without a FORMAT clause) streamed in `format` (`JSONEachRow`,
    /// `CSVWithNames`, `Parquet`, ...) as it is produced, never buffered whole. An
    /// error before the first byte is returned; one after it ends the stream with an
    /// error (ClickHouse cannot change the status once it has started sending).
    pub async fn query_stream(
        &self,
        sql: &str,
        params: &[(&str, String)],
        format: &str,
        timeout: Duration,
    ) -> Result<impl futures::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send + 'static + use<>, Error> {
        check_format(format)?;
        let mut p = bind(params);
        p.push(("output_format_parquet_string_as_string".into(), "1".into()));
        let p: Vec<(&str, &str)> = p.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let resp = self.send(&p, format!("{sql}\nFORMAT {format}"), true, Some(timeout)).await?;
        Ok(resp.bytes_stream())
    }

    pub async fn ping(&self) -> Result<(), Error> {
        self.post(&[], "SELECT 1".into(), false).await.map(|_| ())
    }

    /// Drop this client's database (tests).
    pub async fn drop_database(&self) -> Result<(), Error> {
        self.execute_server(&format!("DROP DATABASE IF EXISTS {}", self.database)).await
    }
}

fn bind(params: &[(&str, String)]) -> Vec<(String, String)> {
    params.iter().map(|(k, v)| (format!("param_{k}"), v.clone())).collect()
}

/// A timestamp as ClickHouse `DateTime64(3, 'UTC')` text.
pub fn ch_time(t: time::OffsetDateTime) -> String {
    let t = t.to_offset(time::UtcOffset::UTC);
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}",
        t.year(),
        u8::from(t.month()),
        t.day(),
        t.hour(),
        t.minute(),
        t.second(),
        t.millisecond()
    )
}
