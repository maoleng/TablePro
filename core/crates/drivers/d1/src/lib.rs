mod client;
mod connection;
mod editor;

use std::sync::Arc;

use async_trait::async_trait;
use tablepro_core::meta::ObjectKind;
use tablepro_core::{
    AuthMode, CommitResolutionSupport, ConnectOptions, ConnectTarget, Connection, DataModel, DatabaseDriver,
    DriverCapabilities, DriverError, EndpointKind, EstimateQuality, ReadOnlyEnforcement, ScriptExecution,
    ServerNameOverride, StatementStop, TlsCapabilities, TlsMode, UnsupportedFeature, WriteAtomicity,
};
use tablepro_sqlite_dialect::SqliteVersion;
use tokio_util::sync::CancellationToken;

use client::D1Client;
use connection::D1Connection;

static CAPABILITIES: DriverCapabilities = DriverCapabilities {
    data_model: DataModel::Relational,
    endpoint: EndpointKind::Network { default_port: 443 },
    auth_modes: &[AuthMode::Password],
    username_required: true,
    tls: Some(TlsCapabilities {
        modes: &[TlsMode::VerifyFull],
        default_mode: TlsMode::VerifyFull,
        tls_ports: &[443],
        ca_file: false,
        client_identity: false,
        server_name_override: ServerNameOverride::Unsupported,
    }),
    read_only: ReadOnlyEnforcement::ClientGuard,
    dml_writes: WriteAtomicity::StatementByStatement,
    ddl_writes: WriteAtomicity::StatementByStatement,
    script_execution: ScriptExecution::SingleStatement,
    commit_resolution: CommitResolutionSupport::Unavailable,
    row_count_estimate: EstimateQuality::Statistics,
    object_kinds: &[ObjectKind::Table, ObjectKind::View, ObjectKind::Trigger],
    database_required: true,
    network_options: &[],
    statement_stop: StatementStop::Abandon,
};

#[derive(Debug, Default, Clone, Copy)]
pub struct D1Driver;

#[async_trait]
impl DatabaseDriver for D1Driver {
    fn id(&self) -> &'static str {
        "d1"
    }

    fn display_name(&self) -> &'static str {
        "Cloudflare D1"
    }

    fn capabilities(&self) -> &'static DriverCapabilities {
        &CAPABILITIES
    }

    async fn connect(
        &self,
        options: ConnectOptions,
        cancel: CancellationToken,
    ) -> Result<Arc<dyn Connection>, DriverError> {
        let ConnectTarget::Network(target) = &options.target else {
            return Err(DriverError::Unsupported {
                feature: UnsupportedFeature::DatabaseFile,
            });
        };
        let client = Arc::new(D1Client::new(target, options.liveness.connect_timeout)?);
        let deadline = tokio::time::Instant::now() + options.liveness.login_timeout;
        client
            .query(
                "SELECT 1",
                vec![],
                &tablepro_core::CallOptions::new(Some(deadline), cancel),
            )
            .await?;
        // D1 denies sqlite_version(); use only the SQLite catalog features it documents.
        let version = SqliteVersion {
            major: 3,
            minor: 43,
            patch: 0,
        };
        Ok(Arc::new(D1Connection::new(
            client,
            version,
            options.workspace_settings.statement_timeout,
        )))
    }
}
