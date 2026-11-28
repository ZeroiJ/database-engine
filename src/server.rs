use crate::lexer;
use crate::parser;
use crate::parser::Statement;
use crate::planner;
use crate::storage::DiskDatabase as Database;
use crate::wal;
use crate::wal::WalEntry;
use colored::Colorize;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::net::TcpStream;
use std::path::Path;
use std::sync::{Arc, Mutex};

fn preview_sql(input: &str, max_chars: usize) -> String {
    let mut out: String = input.chars().take(max_chars).collect();
    if input.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}

pub fn start(db_path: String, port: u16) {
    let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).unwrap_or_else(|_| {
        eprintln!("{}", format!("✗ Port {} is already in use", port).red());
        std::process::exit(1);
    });
    println!(
        "{}",
        format!("rustdb server listening on port {}", port)
            .cyan()
            .bold()
    );

    let mut db = Database::open(&db_path).unwrap_or_else(|e| {
        eprintln!("{}", format!("✗ Failed to load database: {}", e).red());
        std::process::exit(1);
    });
    let wal_path = crate::wal_path(&db_path);

    if Path::new(&wal_path).exists() {
        match crate::replay_wal(&mut db, &wal_path) {
            Ok(count) => {
                if count > 0 {
                    db.flush().ok();
                    wal::clear(&wal_path).ok();
                    println!(
                        "⚠ WAL recovery: replayed {} operation{}",
                        count.to_string().yellow().bold(),
                        if count == 1 { "" } else { "s" }
                    );
                } else {
                    wal::clear(&wal_path).ok();
                }
            }
            Err(e) => {
                eprintln!("WAL recovery failed: {}", e);
            }
        }
    }

    let db = Arc::new(Mutex::new(db));
    let db_path = Arc::new(db_path);
    let wal_path = Arc::new(wal_path);
    let connection_count = Arc::new(Mutex::new(0usize));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let db = Arc::clone(&db);
                let db_path = Arc::clone(&db_path);
                let wal_path = Arc::clone(&wal_path);
                let connection_count = Arc::clone(&connection_count);

                {
                    let mut count = connection_count.lock().unwrap();
                    *count += 1;
                }

                std::thread::spawn(move || {
                    handle_client(stream, db, db_path, wal_path, connection_count);
                });
            }
            Err(e) => {
                eprintln!("Connection failed: {}", e);
            }
        }
    }
}

fn handle_client(
    mut stream: TcpStream,
    db_mutex: Arc<Mutex<Database>>,
    _db_path: Arc<String>,
    wal_path: Arc<String>,
    connection_count: Arc<Mutex<usize>>,
) {
    let peer = stream.peer_addr().unwrap();
    let active = {
        let count = connection_count.lock().unwrap();
        *count
    };
    println!(
        "{}",
        format!("→ client connected: {} ({} active)", peer, active).cyan()
    );

    stream
        .write_all(format!("rustdb v{} ready\n", env!("CARGO_PKG_VERSION")).as_bytes())
        .ok();

    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();

    loop {
        line.clear();
        let bytes_read = reader.read_line(&mut line).unwrap_or(0);
        if bytes_read == 0 {
            break;
        }

        let input = line.trim();
        if input.is_empty() {
            continue;
        }

        if input == ".exit" {
            stream.write_all(b"bye\n--END--\n").ok();
            break;
        }

        if input == ".quit" {
            {
                let db = db_mutex.lock().unwrap();
                db.flush().ok();
            }
            wal::clear(&wal_path).ok();
            stream.write_all(b"shutting down server\n--END--\n").ok();
            println!("{}", "← server shutting down".yellow());
            return;
        }

        if input.starts_with(".bench") {
            stream
                .write_all(b"bench not supported in server mode\n--END--\n")
                .ok();
            continue;
        }

        if input == ".tables" {
            let tables = db_mutex.lock().unwrap().table_names();
            let mut response = String::new();
            if tables.is_empty() {
                response.push_str("(no tables)\n");
            } else {
                response.push_str("Tables in database:\n");
                for t in tables {
                    response.push_str(&format!("  • {}\n", t));
                }
            }
            response.push_str("--END--\n");
            stream.write_all(response.as_bytes()).ok();
            continue;
        }

        if input == ".schema" || input.starts_with(".schema ") {
            let table_name = input.trim_start_matches(".schema").trim();
            let mut response = String::new();
            let db = db_mutex.lock().unwrap();
            let targets: Vec<String> = if table_name.is_empty() {
                let tables = db.table_names();
                if tables.is_empty() {
                    response.push_str("(no tables)\n");
                }
                tables
            } else if db.get_columns(table_name).is_some() {
                vec![table_name.to_string()]
            } else {
                response.push_str(&format!("Table '{}' not found\n", table_name));
                vec![]
            };
            for t in targets {
                if let Some(columns) = db.get_columns(&t) {
                    response.push_str(&format!("Table: {}\n", t));
                    for col in &columns {
                        let type_str = match col.data_type {
                            crate::parser::DataType::Int => "INT",
                            crate::parser::DataType::Text => "TEXT",
                            crate::parser::DataType::Float => "FLOAT",
                            crate::parser::DataType::Boolean => "BOOLEAN",
                        };
                        response.push_str(&format!("  {:<12} {}\n", col.name, type_str));
                    }
                }
            }
            response.push_str("--END--\n");
            stream.write_all(response.as_bytes()).ok();
            continue;
        }

        if input == ".indexes" || input.starts_with(".indexes ") {
            let filter = input.trim_start_matches(".indexes").trim();
            let db = db_mutex.lock().unwrap();
            let mut response = String::new();
            if !filter.is_empty() && db.get_columns(filter).is_none() {
                response.push_str(&format!("Table '{}' not found\n", filter));
            } else {
                let indexes: Vec<_> = db
                    .list_indexes()
                    .into_iter()
                    .filter(|i| filter.is_empty() || i.table == filter)
                    .collect();
                if indexes.is_empty() {
                    response.push_str("(no secondary indexes)\n");
                } else {
                    response.push_str("Secondary indexes:\n");
                    for idx in indexes {
                        response.push_str(&format!(
                            "  • {} ON {} ({})\n",
                            idx.name, idx.table, idx.column
                        ));
                    }
                }
            }
            response.push_str("--END--\n");
            stream.write_all(response.as_bytes()).ok();
            continue;
        }

        if input == ".dump" || input.starts_with(".dump ") {
            let filter = input.trim_start_matches(".dump").trim();
            let filter_opt = if filter.is_empty() { None } else { Some(filter) };
            let db = db_mutex.lock().unwrap();
            let response = match db.dump_sql(filter_opt) {
                Ok(sql) if sql.is_empty() => "(empty database)\n--END--\n".to_string(),
                Ok(sql) => format!("{}--END--\n", sql),
                Err(e) => format!("✗ {}\n--END--\n", e),
            };
            stream.write_all(response.as_bytes()).ok();
            continue;
        }

        if input == ".stats" {
            let (tables, indexes, total_rows, db_size, wal_size, max_depth) = {
                let db = db_mutex.lock().unwrap();
                let tables = db.table_count();
                let indexes = db.list_indexes().len();
                let total_rows: usize = db
                    .table_names()
                    .iter()
                    .map(|t| db.get_table_row_count(t))
                    .sum();
                let db_size = db.db_file_size();
                let wal_size = std::fs::metadata(wal_path.as_str())
                    .map(|m| m.len())
                    .unwrap_or(0);
                let max_depth = db.max_btree_depth();
                (tables, indexes, total_rows, db_size, wal_size, max_depth)
            };
            let response = format!(
                "Database stats:\n  Tables       : {}\n  Indexes      : {}\n  Total rows   : {}\n  File size    : {} bytes\n  WAL size     : {} bytes\n  B-Tree depth : {}\n--END--\n",
                tables, indexes, total_rows, db_size, wal_size, max_depth
            );
            stream.write_all(response.as_bytes()).ok();
            continue;
        }

        let sql_preview = preview_sql(input.trim(), 200);
        eprintln!(
            "[SERVER] Raw SQL from {} (len={}): {}",
            peer,
            input.trim().chars().count(),
            sql_preview
        );

        if input == ".help" {
            let response = "REPL Commands:\n  .tables           - List all tables\n  .schema [table]   - Show schema\n  .indexes [table]  - List secondary indexes\n  .dump [table]     - Print SQL dump\n  .stats            - Show database statistics\n  .help             - Show this help message\n  .exit             - Disconnect\n  .quit             - Shutdown server\n--END--\n";
            stream.write_all(response.as_bytes()).ok();
            continue;
        }

        if input.starts_with('.') {
            let cmd = input.split_whitespace().next().unwrap_or(input);
            let response = format!(
                "✗ Unknown command '{}'. Send .help for available commands.\n--END--\n",
                cmd
            );
            stream.write_all(response.as_bytes()).ok();
            continue;
        }

        let tokens = lexer::tokenize(input);
        let tokens_for_log = tokens.clone();
        let stmt = match parser::parse(tokens) {
            Ok(s) => s,
            Err(e) => {
                let response = format!("✗ Parse error: {}\n--END--\n", e);
                eprintln!(
                    "[SERVER] Parse error from {}. sql='{}' error='{}' tokens={:?}",
                    peer, sql_preview, e, tokens_for_log
                );
                eprintln!(
                    "[SERVER] Sending response to {}: {}",
                    peer,
                    response.trim_end()
                );
                stream.write_all(response.as_bytes()).ok();
                continue;
            }
        };

        let is_mutation = matches!(
            stmt,
            Statement::CreateTable { .. }
                | Statement::Insert { .. }
                | Statement::Delete { .. }
                | Statement::Update { .. }
                | Statement::CreateIndex { .. }
                | Statement::DropIndex { .. }
        );

        let wal_entry = if is_mutation {
            Some(match &stmt {
                Statement::CreateTable { table, columns } => WalEntry::CreateTable {
                    table: table.clone(),
                    columns: columns.clone(),
                },
                Statement::Insert { table, values } => WalEntry::Insert {
                    table: table.clone(),
                    values: values.clone(),
                },
                Statement::Delete { table, condition } => WalEntry::Delete {
                    table: table.clone(),
                    condition: condition.clone(),
                },
                Statement::Update {
                    table,
                    column,
                    value,
                    condition,
                } => WalEntry::Update {
                    table: table.clone(),
                    column: column.clone(),
                    value: value.clone(),
                    condition: condition.clone(),
                },
                Statement::CreateIndex {
                    index_name,
                    table,
                    column,
                } => WalEntry::CreateIndex {
                    index_name: index_name.clone(),
                    table: table.clone(),
                    column: column.clone(),
                },
                Statement::DropIndex { index_name } => WalEntry::DropIndex {
                    index_name: index_name.clone(),
                },
                _ => continue,
            })
        } else {
            None
        };

        let create_table_name = if let Statement::CreateTable { table, .. } = &stmt {
            Some(table.clone())
        } else {
            None
        };

        let (result, should_save) = if !is_mutation {
            let db = db_mutex.lock().unwrap();
            let result = execute_read(&*db, &stmt);
            (result, false)
        } else {
            if let Some(ref entry) = wal_entry {
                wal::append(&wal_path, entry).ok();
            }

            let mut db = db_mutex.lock().unwrap();
            let result = execute_write(&mut *db, stmt);
            let should_save = db.flush().is_ok();
            (result, should_save)
        };

        match result {
            Ok(res) => {
                if let Some(table) = &create_table_name {
                    eprintln!(
                        "[SERVER] CREATE TABLE succeeded for '{}' from {}",
                        table, peer
                    );
                }
                eprintln!("[SERVER] Success: executed statement, result: {}", res);
                let response = format!("{}\n--END--\n", res);
                eprintln!(
                    "[SERVER] Sending response to {}: {}",
                    peer,
                    response.trim_end()
                );
                stream.write_all(res.as_bytes()).ok();
                stream.write_all(b"\n--END--\n").ok();
                stream.flush().ok();

                if should_save {
                    wal::append(&wal_path, &WalEntry::Checkpoint).ok();
                }
            }
            Err(e) => {
                if let Some(table) = &create_table_name {
                    eprintln!(
                        "[SERVER] CREATE TABLE failed for '{}' from {}: {}",
                        table, peer, e
                    );
                }
                eprintln!("[SERVER] Execution error: {}", e);
                let response = format!("✗ {}\n--END--\n", e);
                eprintln!(
                    "[SERVER] Sending response to {}: {}",
                    peer,
                    response.trim_end()
                );
                stream.write_all(response.as_bytes()).ok();
                stream.flush().ok();
            }
        }
    }

    {
        let mut count = connection_count.lock().unwrap();
        *count -= 1;
    }

    let active = {
        let count = connection_count.lock().unwrap();
        *count
    };
    println!(
        "{}",
        format!("← client disconnected ({} active)", active).yellow()
    );
}

fn execute_read(db: &Database, stmt: &Statement) -> Result<String, String> {
    match stmt {
        Statement::Select {
            table,
            columns,
            condition,
            order_by,
            limit,
        } => {
            let columns_query = columns.clone();
            let condition_query = condition.clone();
            let order_by_query = order_by.clone();
            let limit_query = limit.clone();

            let (rows, _) = db.select(table.clone(), columns_query, condition_query, order_by_query, limit_query)?;
            let columns_def = db.get_columns(table).ok_or("Table not found")?;
            Ok(format_table_plain(&columns_def, columns, &rows))
        }
        Statement::Explain { inner } => {
            if let Some(query_plan) = planner::plan(db, inner) {
                Ok(planner::format_plan(&query_plan))
            } else {
                Ok("EXPLAIN only supported for SELECT statements".to_string())
            }
        }
        _ => Err("Read-only operation".to_string()),
    }
}

fn execute_write(db: &mut Database, stmt: Statement) -> Result<String, String> {
    match stmt {
        Statement::CreateTable { table, columns } => {
            db.create_table(table.clone(), columns)?;
            Ok(format!("✓ Table '{}' created", table))
        }
        Statement::Insert { table, values } => {
            let row_id = db.insert(table.clone(), values)?;
            Ok(format!("✓ row inserted (id: {})", row_id))
        }
        Statement::CreateIndex {
            index_name,
            table,
            column,
        } => {
            db.create_index(table, index_name.clone(), column.clone())?;
            Ok(format!("✓ Index '{}' created", index_name))
        }
        Statement::DropIndex { index_name } => {
            db.drop_index(index_name.clone())?;
            Ok(format!("✓ Index '{}' dropped", index_name))
        }
        Statement::Delete { table, condition } => {
            let count = db.delete(table, condition)?;
            Ok(format!(
                "✓ {} {} deleted",
                count,
                if count == 1 { "row" } else { "rows" }
            ))
        }
        Statement::Update {
            table,
            column,
            value,
            condition,
        } => {
            let count = db.update(table, column, value, condition)?;
            Ok(format!(
                "{} {} updated",
                count,
                if count == 1 { "row" } else { "rows" }
            ))
        }
        _ => Err("Write operation required".to_string()),
    }
}

fn format_table_plain(
    columns: &[parser::ColumnDef],
    requested: &[String],
    rows: &[Vec<parser::Value>],
) -> String {
    if rows.is_empty() {
        return "(empty table)".to_string();
    }

    let headers: Vec<String> = if requested.contains(&"*".to_string()) {
        columns.iter().map(|c| c.name.clone()).collect()
    } else {
        requested.to_vec()
    };

    let widths: Vec<usize> = headers
        .iter()
        .enumerate()
        .map(|(i, h)| {
            let mut w = h.len();
            for row in rows {
                if let Some(val) = row.get(i) {
                    w = w.max(value_width(val));
                }
            }
            w
        })
        .collect();

    let mut output = String::new();
    output.push('+');
    for w in &widths {
        output.push_str(&"-".repeat(w + 2));
        output.push('+');
    }
    output.push('\n');

    output.push('|');
    for (i, h) in headers.iter().enumerate() {
        output.push(' ');
        output.push_str(h);
        output.push_str(&" ".repeat(widths[i] - h.len() + 1));
        output.push('|');
    }
    output.push('\n');

    output.push('+');
    for w in &widths {
        output.push_str(&"-".repeat(w + 2));
        output.push('+');
    }
    output.push('\n');

    for row in rows {
        output.push('|');
        for (i, val) in row.iter().enumerate() {
            output.push(' ');
            let s = value_to_string(val);
            output.push_str(&s);
            output.push_str(&" ".repeat(widths[i] - s.len() + 1));
            output.push('|');
        }
        output.push('\n');
    }

    output.push('+');
    for w in &widths {
        output.push_str(&"-".repeat(w + 2));
        output.push('+');
    }
    output.push('\n');

    output
}

fn value_to_string(v: &parser::Value) -> String {
    match v {
        parser::Value::Integer(n) => n.to_string(),
        parser::Value::Float(f) => {
            let formatted = format!("{:.4}", f);
            formatted
                .trim_end_matches('0')
                .trim_end_matches('.')
                .to_string()
        }
        parser::Value::Boolean(b) => b.to_string(),
        parser::Value::Text(s) => s.clone(),
    }
}

fn value_width(v: &parser::Value) -> usize {
    value_to_string(v).len()
}
