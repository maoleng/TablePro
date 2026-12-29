use std::io::{self, BufRead};
use std::sync::Arc;
use std::time::Duration;

use secrecy::SecretString;
use tablepro_core::meta::{ObjectScope, TableRef};
use tablepro_core::statement::StatementBuilder;
use tablepro_core::{
    CallOptions, ConnectEnvironment, ConnectOptions, ConnectTarget, Credentials, DatabaseDriver, LivenessPolicy,
    NetworkEndpoint, NetworkTarget, RowLimit, TlsConfig, WorkspaceSettings,
};
use tablepro_driver_d1::D1Driver;
use tablepro_net::DirectTcpTransport;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

// Supply account ID, database UUID, token and a table name on separate lines over stdin.
#[tokio::test]
#[ignore = "requires an authorized Cloudflare database"]
async fn reads_remote_catalog_and_table() {
    let mut input = io::stdin().lock().lines();
    let mut line = || input.next().expect("connection setting").expect("input");
    let account = line();
    let database = line();
    let token = SecretString::from(line());
    let name = line();
    let endpoint = NetworkEndpoint::new("api.cloudflare.com", 443).expect("HTTPS endpoint");
    let transport = DirectTcpTransport::new(endpoint, &LivenessPolicy::DESKTOP);
    let options = ConnectOptions {
        target: ConnectTarget::Network(NetworkTarget {
            transport: Arc::new(transport),
            credentials: Credentials::Password {
                username: account,
                password: token,
            },
            database: Some(database),
            tls: TlsConfig::verify_full(),
            options: Default::default(),
        }),
        workspace_settings: WorkspaceSettings::workspace(true),
        liveness: LivenessPolicy::DESKTOP,
        environment: ConnectEnvironment::new("D1 integration test"),
    };
    let connection = D1Driver
        .connect(options, CancellationToken::new())
        .await
        .expect("remote D1 connection");
    let call = || CallOptions::new(Some(Instant::now() + Duration::from_secs(30)), CancellationToken::new());
    assert!(
        connection
            .list_schemas(call())
            .await
            .expect("schema")
            .iter()
            .any(|schema| schema.name == "main")
    );
    let objects = connection
        .list_objects(&ObjectScope::AllSchemas, call())
        .await
        .expect("catalog");
    assert!(objects.iter().any(|object| object.name == name));
    assert!(!objects.iter().any(|object| object.name.eq_ignore_ascii_case("_cf_KV")));
    let table = TableRef::unqualified(name);
    let columns = connection.fetch_columns(&table, call()).await.expect("columns");
    assert!(!columns.is_empty());
    connection
        .fetch_table_definition(&table, call())
        .await
        .expect("table definition");
    connection.fetch_indexes(&table, call()).await.expect("indexes");
    connection.row_identity(&table, call()).await.expect("row identity");
    connection.table_storage(&table, call()).await.expect("table storage");
    let mut sql = StatementBuilder::new();
    sql.push_sql("SELECT count(*) FROM ");
    sql.push_sql(&connection.dialect().quote_identifier(&table.name));
    let result = connection
        .query_bound(&sql.finish(), RowLimit::EDITOR_DEFAULT, call())
        .await
        .expect("table data");
    assert_eq!(result.rows.len(), 1);
    println!(
        "Cloudflare D1 catalog verified: {} objects, {} columns in test table, count query succeeded",
        objects.len(),
        columns.len()
    );
    connection.close().await.expect("close");
}
