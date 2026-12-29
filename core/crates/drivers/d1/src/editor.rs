use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tablepro_core::query_result::send_query_result;
use tablepro_core::{
    CallOptions, DriverError, EditorSession, EditorSessionId, EditorSessionState, EditorSessionStatus, ReadOnlyRefusal,
    ResultSink, RunEnd, RunOptions, RunSummary, TransactionState, UserSql,
};
use tablepro_sqlite_dialect::{first_word, split_statements};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::client::D1Client;
use crate::connection::retain;

pub(crate) struct D1Editor {
    id: EditorSessionId,
    client: Arc<D1Client>,
    status: EditorSessionStatus,
    closed: CancellationToken,
    timeout: Duration,
}

impl D1Editor {
    pub(crate) fn new(client: Arc<D1Client>, timeout: Duration) -> Self {
        Self {
            id: EditorSessionId::new(),
            client,
            status: EditorSessionStatus::new(),
            closed: CancellationToken::new(),
            timeout,
        }
    }

    async fn execute(&self, sql: &UserSql, options: &RunOptions, sink: &mut dyn ResultSink) -> Result<(), DriverError> {
        let sql = read_sql(sql.as_str())?;
        let deadline = Instant::now() + options.deadline.unwrap_or(self.timeout);
        let call = CallOptions::new(Some(deadline), options.cancel.clone());
        let mut result = self.client.query(&sql, vec![], &call).await?;
        retain(&mut result, options.row_limit);
        send_query_result(result, sink).await
    }
}

struct Running<'a>(&'a EditorSessionStatus);

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.finish();
    }
}

#[async_trait]
impl EditorSession for D1Editor {
    fn id(&self) -> EditorSessionId {
        self.id
    }
    fn state(&self) -> EditorSessionState {
        self.status.state()
    }

    async fn run(
        &self,
        sql: UserSql,
        options: RunOptions,
        mut sink: Box<dyn ResultSink>,
    ) -> Result<RunSummary, DriverError> {
        self.status.begin()?;
        let _running = Running(&self.status);
        let started = Instant::now();
        let result = tokio::select! {
            () = self.closed.cancelled() => Err(DriverError::Cancelled),
            result = self.execute(&sql, &options, sink.as_mut()) => result,
        };
        let end = match result {
            Ok(()) => RunEnd::Completed,
            Err(DriverError::Cancelled) => RunEnd::Cancelled,
            Err(DriverError::Timeout { server_cancelled, .. }) => RunEnd::TimedOut { server_cancelled },
            Err(error) => RunEnd::Failed(error),
        };
        Ok(RunSummary {
            elapsed: started.elapsed(),
            end,
            transaction_state: TransactionState::Idle,
        })
    }

    async fn transaction_state(&self, _options: CallOptions) -> Result<TransactionState, DriverError> {
        Ok(TransactionState::Idle)
    }

    async fn close(&self) {
        self.closed.cancel();
        self.status.lose();
    }
}

pub(crate) fn read_sql(sql: &str) -> Result<String, DriverError> {
    let statements = split_statements(sql);
    let [statement] = statements.as_slice() else {
        return Err(DriverError::ReadOnly(ReadOnlyRefusal::ClientGuard));
    };
    let word = first_word(statement).unwrap_or_default();
    if word.eq_ignore_ascii_case("with") {
        // A subquery accepts a SELECT or CTE read and rejects CTEs attached to writes.
        return Ok(format!(
            "SELECT * FROM (
{statement}
)"
        ));
    }
    if ["select", "values", "explain"]
        .iter()
        .any(|keyword| word.eq_ignore_ascii_case(keyword))
    {
        return Ok((*statement).to_string());
    }
    Err(DriverError::ReadOnly(ReadOnlyRefusal::ClientGuard))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn editor_refuses_writes_and_multiple_statements() {
        assert!(read_sql("SELECT 1").is_ok());
        assert!(read_sql("DELETE FROM users").is_err());
        assert!(read_sql("SELECT 1; DELETE FROM users").is_err());
        assert!(read_sql("PRAGMA user_version=2").is_err());
    }
}
