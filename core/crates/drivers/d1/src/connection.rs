use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use crate::client::{D1Client, parameter};
use crate::editor::{D1Editor, read_sql};
use async_trait::async_trait;
use serde_json::json;
use tablepro_core::ddl::{InboundForeignKey, OutboundForeignKey, TableDefinition};
use tablepro_core::dialect::SqlDialect;
use tablepro_core::dump::{DumpCatalog, DumpScope};
use tablepro_core::meta::{
    IndexInfo, ObjectDefinition, ObjectInfo, ObjectScope, RowIdentity, SchemaInfo, TableEstimate, TableInfo, TableRef,
    TableStorage,
};
use tablepro_core::query_result::send_query_result;
use tablepro_core::statement::Statement;
use tablepro_core::{
    CallOptions, ColumnInfo, CommitResolution, CommitToken, Connection, DriverError, EditorSession,
    EditorSessionOptions, ForeignKeyInfo, LinkState, LinkWatch, LossPhase, QueryResult, ReadOnlyRefusal, ReadStatement,
    ResultSink, RowLimit, ServerInfo, StreamSummary, Value, WriteBatch, WriteReport,
};
use tablepro_sqlite_dialect::{
    CatalogParam, CatalogQuery, CatalogReader, CatalogRow, RowVisitor, SqliteDialect, SqliteVersion, metadata,
    read_dump_catalog,
};
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

pub(crate) struct D1Connection {
    client: Arc<D1Client>,
    server: ServerInfo,
    dialect: Arc<SqliteDialect>,
    link: LinkWatch,
    closed: CancellationToken,
    timeout: Duration,
}

impl D1Connection {
    pub(crate) fn new(client: Arc<D1Client>, version: SqliteVersion, timeout: Duration) -> Self {
        Self {
            client,
            server: ServerInfo::new(
                "Cloudflare D1",
                "SQLite-compatible",
                version.major,
                version.minor,
                version.patch,
            ),
            dialect: Arc::new(SqliteDialect::libsql_server(version)),
            link: LinkWatch::new(),
            closed: CancellationToken::new(),
            timeout,
        }
    }

    fn bounded(&self, options: CallOptions) -> CallOptions {
        let bound = Instant::now() + self.timeout;
        CallOptions::new(
            Some(options.deadline().map_or(bound, |deadline| bound.min(deadline))),
            options.cancel().clone(),
        )
    }

    async fn read_catalog<T, F, Fut>(&self, options: CallOptions, work: F) -> Result<T, DriverError>
    where
        F: FnOnce(D1Catalog) -> Fut + Send,
        Fut: Future<Output = Result<T, DriverError>> + Send,
    {
        let catalog = D1Catalog {
            client: self.client.clone(),
            options: self.bounded(options),
        };
        tokio::select! {
            () = self.closed.cancelled() => Err(DriverError::ConnectionLost { during: LossPhase::Idle }),
            result = work(catalog) => result,
        }
    }

    async fn query(
        &self,
        sql: &str,
        params: Vec<serde_json::Value>,
        options: CallOptions,
    ) -> Result<QueryResult, DriverError> {
        tokio::select! {
            () = self.closed.cancelled() => Err(DriverError::ConnectionLost { during: LossPhase::Idle }),
            result = self.client.query(sql, params, &options) => result,
        }
    }
}

#[async_trait]
impl Connection for D1Connection {
    fn server_info(&self) -> &ServerInfo {
        &self.server
    }
    fn dialect(&self) -> Arc<dyn SqlDialect> {
        self.dialect.clone()
    }
    fn read_only(&self) -> bool {
        true
    }
    fn link_state(&self) -> LinkState {
        self.link.state()
    }
    fn lost(&self) -> WaitForCancellationFutureOwned {
        self.link.lost()
    }

    async fn probe(&self, options: CallOptions) -> Result<(), DriverError> {
        let result = self.query("SELECT 1", vec![], self.bounded(options)).await;
        if result.as_ref().is_err_and(|error| error.means_link_lost()) {
            self.link.mark_lost();
        }
        result.map(|_| ())
    }

    async fn list_schemas(&self, _options: CallOptions) -> Result<Vec<SchemaInfo>, DriverError> {
        Ok(vec![SchemaInfo {
            name: "main".into(),
            is_default: true,
            is_system: false,
        }])
    }
    async fn list_objects(&self, scope: &ObjectScope, options: CallOptions) -> Result<Vec<ObjectInfo>, DriverError> {
        let scope = scope.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::list_objects(&mut catalog, &scope).await
        })
        .await
    }

    async fn fetch_object_definition(
        &self,
        object: &ObjectInfo,
        options: CallOptions,
    ) -> Result<Option<ObjectDefinition>, DriverError> {
        let object = object.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::fetch_object_definition(&mut catalog, &object).await
        })
        .await
    }

    async fn read_dump_catalog(&self, scope: &DumpScope, options: CallOptions) -> Result<DumpCatalog, DriverError> {
        let scope = scope.clone();
        self.read_catalog(options, move |mut catalog| async move {
            read_dump_catalog(&mut catalog, &scope).await
        })
        .await
    }

    async fn fetch_columns(&self, table: &TableRef, options: CallOptions) -> Result<Vec<ColumnInfo>, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::fetch_columns(&mut catalog, &table).await
        })
        .await
    }

    async fn fetch_indexes(&self, table: &TableRef, options: CallOptions) -> Result<Vec<IndexInfo>, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::fetch_indexes(&mut catalog, &table).await
        })
        .await
    }

    async fn fetch_foreign_keys(
        &self,
        table: &TableRef,
        options: CallOptions,
    ) -> Result<Vec<ForeignKeyInfo>, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::fetch_foreign_keys(&mut catalog, &table).await
        })
        .await
    }

    async fn fetch_outbound_foreign_keys(
        &self,
        table: &TableRef,
        options: CallOptions,
    ) -> Result<Vec<OutboundForeignKey>, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::fetch_outbound_foreign_keys(&mut catalog, &table).await
        })
        .await
    }

    async fn fetch_inbound_foreign_keys(
        &self,
        table: &TableRef,
        options: CallOptions,
    ) -> Result<Vec<InboundForeignKey>, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::fetch_inbound_foreign_keys(&mut catalog, &table).await
        })
        .await
    }

    async fn fetch_table_definition(
        &self,
        table: &TableRef,
        options: CallOptions,
    ) -> Result<TableDefinition, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::fetch_table_definition(&mut catalog, &table).await
        })
        .await
    }

    async fn row_identity(&self, table: &TableRef, options: CallOptions) -> Result<RowIdentity, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::row_identity(&mut catalog, &table).await
        })
        .await
    }

    async fn table_estimate(&self, table: &TableRef, options: CallOptions) -> Result<TableEstimate, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::table_estimate(&mut catalog, &table).await
        })
        .await
    }

    async fn table_info(&self, table: &TableRef, options: CallOptions) -> Result<TableInfo, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::table_info(&mut catalog, &table).await
        })
        .await
    }

    async fn table_storage(&self, table: &TableRef, options: CallOptions) -> Result<TableStorage, DriverError> {
        let table = table.clone();
        self.read_catalog(options, move |mut catalog| async move {
            metadata::table_storage(&mut catalog, &table).await
        })
        .await
    }

    async fn query_bound(
        &self,
        statement: &Statement,
        limit: RowLimit,
        options: CallOptions,
    ) -> Result<QueryResult, DriverError> {
        let mut result = self
            .query(statement.sql(), parameters(statement)?, self.bounded(options))
            .await?;
        retain(&mut result, limit);
        Ok(result)
    }

    async fn stream_bound(
        &self,
        statement: &Statement,
        limit: RowLimit,
        sink: &mut dyn ResultSink,
        options: CallOptions,
    ) -> Result<(), DriverError> {
        send_query_result(self.query_bound(statement, limit, options).await?, sink).await
    }

    async fn count_rows(&self, statement: &Statement, options: CallOptions) -> Result<u64, DriverError> {
        let result = self
            .query(statement.sql(), parameters(statement)?, self.bounded(options))
            .await?;
        match result.cell(0, 0) {
            Some(Value::Int(count)) => {
                u64::try_from(*count).map_err(|_| DriverError::Protocol("Invalid row count".into()))
            }
            _ => Err(DriverError::Protocol("D1 did not return a row count".into())),
        }
    }

    async fn stream_read(
        &self,
        read: &ReadStatement,
        mut sink: Box<dyn ResultSink>,
        options: CallOptions,
    ) -> Result<StreamSummary, DriverError> {
        let result = match read {
            ReadStatement::Generated(statement) => self.query(statement.sql(), parameters(statement)?, options).await?,
            ReadStatement::User(sql) => self.query(&read_sql(sql.as_str())?, vec![], options).await?,
        };
        let count = u64::try_from(result.rows.len()).unwrap_or(u64::MAX);
        send_query_result(result, sink.as_mut()).await?;
        Ok(StreamSummary::new(count))
    }

    async fn write_batch(&self, _batch: &WriteBatch, _options: CallOptions) -> Result<WriteReport, DriverError> {
        Err(DriverError::ReadOnly(ReadOnlyRefusal::ClientGuard))
    }

    async fn resolve_commit(
        &self,
        _token: &CommitToken,
        _options: CallOptions,
    ) -> Result<CommitResolution, DriverError> {
        Ok(CommitResolution::Unresolvable)
    }

    async fn open_editor_session(
        &self,
        options: EditorSessionOptions,
        cancel: CancellationToken,
    ) -> Result<Arc<dyn EditorSession>, DriverError> {
        if cancel.is_cancelled() {
            return Err(DriverError::Cancelled);
        }
        Ok(Arc::new(D1Editor::new(
            self.client.clone(),
            options.statement_timeout.unwrap_or(self.timeout),
        )))
    }

    async fn close(&self) -> Result<(), DriverError> {
        self.closed.cancel();
        self.link.mark_lost();
        Ok(())
    }
}

pub(crate) fn retain(result: &mut QueryResult, limit: RowLimit) {
    if (result.rows.len() as u64) > limit.get() {
        result.rows.truncate(usize::try_from(limit.get()).unwrap_or(usize::MAX));
        result.truncated = true;
    }
}

fn parameters(statement: &Statement) -> Result<Vec<serde_json::Value>, DriverError> {
    statement
        .params()
        .iter()
        .map(|param| parameter(param.value()))
        .collect()
}

struct D1Catalog {
    client: Arc<D1Client>,
    options: CallOptions,
}

#[async_trait]
impl CatalogReader for D1Catalog {
    async fn read(&mut self, query: CatalogQuery, visit: RowVisitor<'_>) -> Result<(), DriverError> {
        let sql = d1_catalog_sql(&query.sql);
        let params = query
            .params
            .into_iter()
            .map(|param| match param {
                CatalogParam::Text(value) => json!(value),
                CatalogParam::Integer(value) => json!(value),
                CatalogParam::Null => serde_json::Value::Null,
            })
            .collect();
        let result = self.client.query(&sql, params, &self.options).await?;
        let names: Vec<_> = result.columns.iter().map(|column| column.name.clone()).collect();
        for values in result.rows {
            visit(&NamedRow { names: &names, values })?;
        }
        Ok(())
    }
}

fn d1_catalog_sql(sql: &str) -> String {
    const SCHEMA: &str = r#""main".sqlite_schema"#;
    // Cloudflare lists its reserved table in sqlite_schema, but refuses reads and PRAGMAs against it.
    // Hide it before SQLite's catalog reader asks each table about foreign keys.
    const VISIBLE_SCHEMA: &str = r#"(SELECT rowid, type, name, tbl_name, rootpage, sql
        FROM "main".sqlite_schema WHERE tbl_name COLLATE NOCASE <> '_cf_KV')"#;
    sql.replace("pragma_database_list", "(SELECT 0 AS seq, 'main' AS name, '' AS file)")
        .replace(SCHEMA, VISIBLE_SCHEMA)
}

struct NamedRow<'a> {
    names: &'a [String],
    values: Vec<Value>,
}

impl NamedRow<'_> {
    fn value(&self, column: &str) -> Result<&Value, DriverError> {
        self.names
            .iter()
            .position(|name| name == column)
            .and_then(|index| self.values.get(index))
            .ok_or_else(|| unexpected(column, "it is not in the row"))
    }
}

impl CatalogRow for NamedRow<'_> {
    fn text(&self, column: &str) -> Result<Option<&str>, DriverError> {
        match self.value(column)? {
            Value::Null => Ok(None),
            Value::Text(text) => Ok(Some(text)),
            _ => Err(unexpected(column, "it is not text")),
        }
    }

    fn integer(&self, column: &str) -> Result<Option<i64>, DriverError> {
        match self.value(column)? {
            Value::Null => Ok(None),
            Value::Int(value) => Ok(Some(*value)),
            _ => Err(unexpected(column, "it is not an integer")),
        }
    }
}

fn unexpected(column: &str, detail: &str) -> DriverError {
    DriverError::Decode {
        column: column.to_owned(),
        detail: detail.to_owned(),
    }
}
