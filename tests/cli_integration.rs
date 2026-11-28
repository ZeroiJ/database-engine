use std::io::Write;
use std::process::{Command, Stdio};
use tempfile::TempDir;

fn rustdb_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rustdb")
}

#[test]
fn test_cli_help_and_version() {
    let help = Command::new(rustdb_bin()).arg("--help").output().unwrap();
    assert!(help.status.success());
    let stdout = String::from_utf8_lossy(&help.stdout);
    assert!(stdout.contains("rustdb <database.db>"));
    assert!(stdout.contains(".indexes"));
    assert!(stdout.contains(".dump"));
    assert!(stdout.contains(".export"));

    let ver = Command::new(rustdb_bin()).arg("--version").output().unwrap();
    assert!(ver.status.success());
    let ver_out = String::from_utf8_lossy(&ver.stdout);
    assert!(ver_out.contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn test_cli_query_index_persistence_explain_and_repl_commands() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("cli.db");
    let export_path = dir.path().join("backup.sql");
    let db_str = db_path.to_str().unwrap();

    let run_q = |sql: &str| {
        Command::new(rustdb_bin())
            .args([db_str, "--query", sql])
            .output()
            .unwrap()
    };

    assert!(run_q("CREATE TABLE users (id INT, name TEXT, age INT)")
        .status
        .success());
    assert!(run_q("INSERT INTO users VALUES (1, 'alice', 30)")
        .status
        .success());
    assert!(run_q("INSERT INTO users VALUES (2, 'bob', 25)")
        .status
        .success());
    assert!(run_q("CREATE INDEX idx_age ON users (age)")
        .status
        .success());

    // Reopen in a fresh process: EXPLAIN must report INDEX_SCAN and SELECT must return alice
    let explain = run_q("EXPLAIN SELECT * FROM users WHERE age = 30");
    assert!(explain.status.success());
    let explain_out = String::from_utf8_lossy(&explain.stdout);
    assert!(explain_out.contains("INDEX_SCAN (idx_age)"));

    let select = run_q("SELECT * FROM users WHERE age = 30");
    assert!(select.status.success());
    let select_out = String::from_utf8_lossy(&select.stdout);
    assert!(select_out.contains("alice"));
    assert!(!select_out.contains("bob"));

    // Test REPL commands via stdin
    let mut child = Command::new(rustdb_bin())
        .arg(db_str)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(stdin, ".tables").unwrap();
        writeln!(stdin, ".schema users").unwrap();
        writeln!(stdin, ".indexes").unwrap();
        writeln!(stdin, ".stats").unwrap();
        writeln!(stdin, ".dump").unwrap();
        writeln!(stdin, ".export {}", export_path.to_str().unwrap()).unwrap();
        writeln!(stdin, ".bogus").unwrap();
        writeln!(stdin, ".help").unwrap();
        writeln!(stdin, ".exit").unwrap();
    }
    let repl = child.wait_with_output().unwrap();
    assert!(repl.status.success());
    let repl_out = String::from_utf8_lossy(&repl.stdout);
    assert!(repl_out.contains("users (2 rows)"));
    assert!(repl_out.contains("idx_age"));
    assert!(repl_out.contains("CREATE TABLE users"));
    assert!(repl_out.contains("Unknown command '.bogus'"));
    assert!(repl_out.contains("Exported 1 table(s), 2 row(s), 1 index(es)"));
    assert!(export_path.exists());

    // Import exported SQL into a brand-new DB and verify row + index survive
    let db2_path = dir.path().join("reimported.db");
    let db2_str = db2_path.to_str().unwrap();
    let import = Command::new(rustdb_bin())
        .args([db2_str, "--import", export_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(import.status.success());

    let explain2 = Command::new(rustdb_bin())
        .args([db2_str, "--query", "EXPLAIN SELECT * FROM users WHERE age = 30"])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&explain2.stdout).contains("INDEX_SCAN (idx_age)"));
}

#[test]
fn test_cli_wal_recovery_on_startup() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("recover.db");
    let db_str = db_path.to_str().unwrap();
    let wal_str = database_engine::wal_path(db_str);

    // Create table and flush cleanly via CLI
    let out = Command::new(rustdb_bin())
        .args([db_str, "--query", "CREATE TABLE items (id INT, label TEXT)"])
        .output()
        .unwrap();
    assert!(out.status.success());

    // Simulate uncheckpointed WAL entries written before crash
    database_engine::wal::append(
        &wal_str,
        &database_engine::WalEntry::Insert {
            table: "items".to_string(),
            values: vec![
                database_engine::Value::Integer(1),
                database_engine::Value::Text("recovered_item".to_string()),
            ],
        },
    )
    .unwrap();

    let sel = Command::new(rustdb_bin())
        .args([db_str, "--query", "SELECT * FROM items"])
        .output()
        .unwrap();
    assert!(sel.status.success());
    let stdout = String::from_utf8_lossy(&sel.stdout);
    assert!(stdout.contains("replayed 1 operations"));
    assert!(stdout.contains("recovered_item"));
}
