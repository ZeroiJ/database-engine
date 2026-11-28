use colored::Colorize;
use database_engine::lexer;
use database_engine::parser::Statement;
use database_engine::planner;
use database_engine::storage::DiskDatabase as Database;
use database_engine::wal::WalEntry;
use database_engine::{parser, wal_path as engine_wal_path};
use std::env;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::Path;
use std::time::Instant;

const VERSION: &str = env!("CARGO_PKG_VERSION");

fn format_number(n: usize) -> String {
    let s = n.to_string();
    let mut result = String::new();
    let chars: Vec<char> = s.chars().collect();
    for (i, c) in chars.iter().enumerate() {
        if i > 0 && (chars.len() - i) % 3 == 0 {
            result.push(',');
        }
        result.push(*c);
    }
    result
}

fn format_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{} bytes", bytes)
    } else if bytes < 1024 * 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    }
}

fn print_version() {
    println!("{}", format!("rustdb {}", VERSION).bold().yellow());
    println!(
        "{}",
        "A B-Tree backed SQL database engine built in Rust".cyan()
    );
}

fn print_help() {
    println!(
        "{}",
        "rustdb — A page-based B-Tree SQL database engine".cyan().bold()
    );
    println!();
    println!("{}", "USAGE:".yellow().bold());
    println!(
        "  {}                        Open database in interactive REPL",
        "rustdb <database.db>".white()
    );
    println!(
        "  {}      Start TCP server (default port: 7878)",
        "rustdb <database.db> --server [PORT]".white()
    );
    println!(
        "  {}           Run a single query and exit",
        "rustdb <database.db> --query <SQL>".white()
    );
    println!(
        "  {}            Import SQL file (one statement/line)",
        "rustdb <database.db> --import <file>".white()
    );
    println!(
        "  {}                 Connect to running server",
        "rustdb connect [HOST] [PORT]".white()
    );
    println!(
        "  {}                       Show version",
        "rustdb --version".white()
    );
    println!(
        "  {}                        Show this help",
        "rustdb --help".white()
    );
    println!();
    println!("{}", "EXAMPLES:".yellow().bold());
    println!("  {}", "rustdb mydb.db".dimmed());
    println!("  {}", "rustdb mydb.db --server 7878".dimmed());
    println!(
        "  {}",
        "rustdb mydb.db --query \"SELECT * FROM users\"".dimmed()
    );
    println!("  {}", "rustdb mydb.db --import data.sql".dimmed());
    println!("  {}", "rustdb connect localhost 7878".dimmed());
    println!();
    println!("{}", "REPL COMMANDS:".yellow().bold());
    println!("  {}", ".tables           List all tables and row counts".dimmed());
    println!("  {}", ".schema [table]   Show schema (one table or all)".dimmed());
    println!("  {}", ".indexes [table]  List persisted secondary indexes".dimmed());
    println!("  {}", ".stats            Database, B-Tree, and WAL stats".dimmed());
    println!("  {}", ".dump [table]     Print SQL dump to stdout".dimmed());
    println!("  {}", ".export <file>    Export SQL dump to a file".dimmed());
    println!("  {}", ".bench [N]        Benchmark N rows (default: 10000)".dimmed());
    println!("  {}", ".clear            Clear the screen".dimmed());
    println!("  {}", ".help             Show REPL help and SQL syntax".dimmed());
    println!("  {}", ".exit             Flush changes and quit".dimmed());
}

fn print_banner(db_path: &str, table_count: usize, is_new: bool, wal_recovered: usize) {
    println!();
    println!(
        "{}",
        "╔══════════════════════════════════════════════════════════╗".cyan()
    );
    println!(
        "{}",
        "║                                                          ║".cyan()
    );
    println!(
        "{}",
        "║  ██████╗ ██╗   ██╗███████╗████████╗██████╗  ██████╗     ║"
            .cyan()
            .bold()
    );
    println!(
        "{}",
        "║  ██╔══██╗██║   ██║██╔════╝╚══██╔══╝██╔══██╗██╔══██╗     ║"
            .cyan()
            .bold()
    );
    println!(
        "{}",
        "║  ██████╔╝██║   ██║███████╗   ██║   ██║  ██║███████║     ║"
            .cyan()
            .bold()
    );
    println!(
        "{}",
        "║  ██╔══██╗██║   ██║╚════██║   ██║   ██║  ██║██╔══██║     ║"
            .cyan()
            .bold()
    );
    println!(
        "{}",
        "║  ██║  ██║╚██████╔╝███████║   ██║   ██████╔╝███████║     ║"
            .cyan()
            .bold()
    );
    println!(
        "{}",
        "║  ╚═╝  ╚═╝ ╚═════╝ ╚══════╝   ╚═╝   ╚═════╝ ╚════╝      ║"
            .cyan()
            .bold()
    );
    println!(
        "{}",
        "╠══════════════════════════════════════════════════════════╣".cyan()
    );
    println!(
        "{}",
        format!(
            "║  {}  •  {}  •  {}                ║",
            format!("v{}", VERSION).bold().yellow(),
            "by Sujal".bold().white(),
            "built in Rust".dimmed()
        )
        .cyan()
    );
    println!(
        "{}",
        "╠══════════════════════════════════════════════════════════╣".cyan()
    );
    let print_kv = |label: &str, plain_val: &str, styled_val: colored::ColoredString| {
        let pad_len = 56usize.saturating_sub(2 + label.len() + 1 + plain_val.len());
        println!(
            "{}  {} {}{} {}",
            "║".cyan(),
            label.dimmed(),
            styled_val,
            " ".repeat(pad_len),
            "║".cyan()
        );
    };
    print_kv("database", db_path, db_path.bold().yellow());
    let tbl_str = table_count.to_string();
    print_kv("tables", &tbl_str, tbl_str.bold().green());
    if wal_recovered > 0 {
        let rec_str = format!("replayed {} ops", wal_recovered);
        print_kv("recovery", &rec_str, rec_str.bold().yellow());
    }
    if is_new {
        print_kv("status", "new database", "new database".bold().yellow());
    } else {
        print_kv("status", "ready", "ready".bold().green());
    }
    println!(
        "{}",
        "╚══════════════════════════════════════════════════════════╝".cyan()
    );
    println!();
}

fn run_client(host: &str, port: u16) {
    let addr = format!("{}:{}", host, port);
    let mut stream = match TcpStream::connect(&addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!(
                "{}",
                format!("✗ Could not connect to {} — {}", addr, e).red()
            );
            eprintln!("{}", "  Is the server running?".dimmed());
            std::process::exit(1);
        }
    };
    println!("{}", format!("Connected to {}", addr).cyan().bold());
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut welcome_line = String::new();
    if reader.read_line(&mut welcome_line).is_ok() {
        print!("{}", welcome_line);
    }
    loop {
        print!("{}{} ", "db".bold().green(), ">".bold().cyan());
        io::stdout().flush().expect("Failed to flush stdout");
        let mut input = String::new();
        match io::stdin().read_line(&mut input) {
            Ok(0) => {
                stream.write_all(b".exit\n").ok();
                println!("{}", "Disconnected.".yellow());
                break;
            }
            Ok(_) => {
                let input = input.trim();
                if input.is_empty() {
                    continue;
                }
                if input == ".exit" {
                    stream.write_all(b".exit\n").ok();
                    println!("{}", "Disconnected.".yellow());
                    break;
                }
                if input == ".quit" {
                    stream.write_all(b".quit\n").ok();
                    println!("{}", "Server shutting down.".yellow());
                    break;
                }
                let start = Instant::now();
                let msg = format!("{}\n", input);
                if stream.write_all(msg.as_bytes()).is_err() {
                    eprintln!("{}", "✗ Connection lost".red());
                    break;
                }
                let mut response = String::new();
                loop {
                    let mut line = String::new();
                    match reader.read_line(&mut line) {
                        Ok(0) => {
                            eprintln!("{}", "✗ Server closed connection".red());
                            std::process::exit(1);
                        }
                        Ok(_) => {
                            if line.trim() == "--END--" {
                                break;
                            }
                            response.push_str(&line);
                        }
                        Err(e) => {
                            eprintln!("{}", format!("✗ Read error: {}", e).red());
                            std::process::exit(1);
                        }
                    }
                }
                let elapsed = start.elapsed();
                let ms = elapsed.as_secs_f64() * 1000.0;
                let response = response.trim_end();
                if response.starts_with("✗") {
                    println!("{}", response.red());
                } else {
                    println!("{}", response);
                }
                println!("{}", format!("  ({:.1}ms round trip)", ms).dimmed());
            }
            Err(_) => break,
        }
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        print_help();
        return;
    }
    match args[1].as_str() {
        "--version" | "-V" => {
            print_version();
            return;
        }
        "--help" | "-h" => {
            print_help();
            return;
        }
        "connect" => {
            let host = args.get(2).map(|s| s.as_str()).unwrap_or("localhost");
            let port = match args.get(3) {
                Some(p) => match p.parse::<u16>() {
                    Ok(port) => port,
                    Err(_) => {
                        eprintln!(
                            "{}",
                            format!("✗ Invalid port '{}': expected a number between 1 and 65535", p)
                                .red()
                        );
                        std::process::exit(1);
                    }
                },
                None => 7878,
            };
            run_client(host, port);
            return;
        }
        _ => {}
    }
    let mut db_path = String::new();
    let mut server_port: Option<u16> = None;
    let mut query: Option<String> = None;
    let mut import_file: Option<String> = None;
    let mut i = 1;
    let mut unknown_arg: Option<String> = None;
    while i < args.len() {
        let arg = &args[i];
        match arg.as_str() {
            "--server" | "-s" => {
                if let Some(next) = args.get(i + 1) {
                    if !next.starts_with("-") {
                        match next.parse::<u16>() {
                            Ok(port) => {
                                server_port = Some(port);
                                i += 2;
                            }
                            Err(_) => {
                                unknown_arg = Some(next.clone());
                                break;
                            }
                        }
                    } else {
                        server_port = Some(7878);
                        i += 1;
                    }
                } else {
                    server_port = Some(7878);
                    i += 1;
                }
            }
            "--query" | "-q" => {
                if let Some(sql) = args.get(i + 1) {
                    query = Some(sql.clone());
                    i += 2;
                } else {
                    eprintln!("{}", "✗ --query requires a SQL argument".red());
                    std::process::exit(1);
                }
            }
            "--import" | "-i" => {
                if let Some(file) = args.get(i + 1) {
                    import_file = Some(file.clone());
                    i += 2;
                } else {
                    eprintln!("{}", "✗ --import requires a file argument".red());
                    std::process::exit(1);
                }
            }
            _ if arg.starts_with("-") => {
                unknown_arg = Some(arg.clone());
                break;
            }
            _ => {
                if db_path.is_empty() {
                    db_path = arg.clone();
                    i += 1;
                } else {
                    unknown_arg = Some(arg.clone());
                    break;
                }
            }
        }
    }
    if let Some(unknown) = unknown_arg {
        eprintln!("{}", format!("✗ Unknown argument: {}", unknown).red());
        eprintln!("{}", "  Run 'rustdb --help' for usage".dimmed());
        std::process::exit(1);
    }
    if db_path.is_empty() {
        print_help();
        return;
    }
    if let Some(port) = server_port {
        database_engine::server::start(db_path, port);
        return;
    }
    let wal_path = engine_wal_path(&db_path);
    let wal_exists = Path::new(&wal_path).exists();
    let mut db = Database::open(&db_path).unwrap_or_else(|e| {
        eprintln!("{}", format!("✗ Failed to open database: {}", e).red());
        std::process::exit(1);
    });
    let mut wal_recovered = 0;
    if wal_exists {
        match database_engine::replay_wal(&mut db, &wal_path) {
            Ok(count) => {
                if count > 0 {
                    wal_recovered = count;
                    println!(
                        "{}",
                        "⚠  WAL recovery in progress...".yellow().bold()
                    );
                    println!(
                        "{}",
                        format!("⚠  replayed {} operations successfully", count).yellow()
                    );
                    println!();
                    if let Err(e) = db.flush() {
                        eprintln!(
                            "{}",
                            format!("✗ Failed to save recovered database: {}", e).red()
                        );
                    }
                    if let Err(e) = database_engine::wal::clear(&wal_path) {
                        eprintln!(
                            "{}",
                            format!("✗ Failed to clear WAL after recovery: {}", e).red()
                        );
                    }
                } else {
                    database_engine::wal::clear(&wal_path).ok();
                }
            }
            Err(e) => {
                eprintln!("{}", format!("✗ WAL recovery failed: {}", e).red());
            }
        }
    }
    if let Some(ref sql) = query {
        let tokens = lexer::tokenize(sql);
        match parser::parse(tokens) {
            Ok(stmt) => {
                let is_mutation = matches!(
                    stmt,
                    Statement::CreateTable { .. }
                        | Statement::Insert { .. }
                        | Statement::Delete { .. }
                        | Statement::Update { .. }
                        | Statement::CreateIndex { .. }
                        | Statement::DropIndex { .. }
                );
                if is_mutation {
                    if let Some(wal_entry) = statement_to_wal_entry(&stmt) {
                        if let Err(e) = database_engine::wal::append(&wal_path, &wal_entry) {
                            eprintln!(
                                "{} {}",
                                "⚠".yellow().bold(),
                                format!("WAL append failed: {}", e).yellow()
                            );
                        }
                    }
                }
                match execute(&mut db, stmt) {
                    Ok((result, _)) => {
                        println!("{}", result);
                        if is_mutation {
                            if let Err(e) = db.flush() {
                                eprintln!(
                                    "{} {}",
                                    "✗".red().bold(),
                                    format!("Error saving: {}", e).red()
                                );
                                std::process::exit(1);
                            }
                            if let Err(e) = database_engine::wal::clear(&wal_path) {
                                eprintln!(
                                    "{} {}",
                                    "⚠".yellow().bold(),
                                    format!("WAL clear failed: {}", e).yellow()
                                );
                            }
                        }
                    }
                    Err(e) => {
                        if is_mutation {
                            database_engine::wal::clear(&wal_path).ok();
                        }
                        print_runtime_error(&db, &e, true);
                        std::process::exit(1);
                    }
                }
            }
            Err(e) => {
                eprintln!(
                    "{} {}",
                    "✗".red().bold(),
                    format!("Parse error: {}", e).red()
                );
                std::process::exit(1);
            }
        }
        return;
    }
    if let Some(ref file) = import_file {
        println!("{}", "Importing...".cyan().bold());
        let file = match File::open(file) {
            Ok(f) => f,
            Err(e) => {
                eprintln!("{}", format!("✗ Cannot open file '{}': {}", file, e).red());
                std::process::exit(1);
            }
        };
        let reader = BufReader::new(file);
        let mut statements = 0usize;
        let mut succeeded = 0usize;
        let mut failed = 0usize;
        let mut errors_shown = 0usize;
        const MAX_IMPORT_ERRORS: usize = 20;
        let start = Instant::now();
        for (line_idx, line) in reader.lines().enumerate() {
            let line_no = line_idx + 1;
            let line = match line {
                Ok(l) => l,
                Err(e) => {
                    failed += 1;
                    if errors_shown < MAX_IMPORT_ERRORS {
                        eprintln!("  line {}: read error: {}", line_no, e);
                        errors_shown += 1;
                    }
                    continue;
                }
            };
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with("--") {
                continue;
            }
            statements += 1;
            let tokens = lexer::tokenize(trimmed);
            match parser::parse(tokens) {
                Ok(stmt) => {
                    let is_mutation = matches!(
                        stmt,
                        Statement::CreateTable { .. }
                            | Statement::Insert { .. }
                            | Statement::Delete { .. }
                            | Statement::Update { .. }
                            | Statement::CreateIndex { .. }
                            | Statement::DropIndex { .. }
                    );
                    if is_mutation {
                        if let Some(wal_entry) = statement_to_wal_entry(&stmt) {
                            if let Err(e) = database_engine::wal::append(&wal_path, &wal_entry) {
                                eprintln!(
                                    "{} {}",
                                    "⚠".yellow().bold(),
                                    format!("WAL append failed: {}", e).yellow()
                                );
                            }
                        }
                    }
                    match execute(&mut db, stmt) {
                        Ok(_) => {
                            succeeded += 1;
                            if is_mutation && statements % 1000 == 0 {
                                print!(
                                    "\rImporting... {} statements processed",
                                    format_number(statements)
                                );
                                io::stdout().flush().ok();
                            }
                        }
                        Err(e) => {
                            failed += 1;
                            if errors_shown < MAX_IMPORT_ERRORS {
                                eprintln!("  line {}: {}", line_no, e);
                                errors_shown += 1;
                            }
                        }
                    }
                }
                Err(e) => {
                    failed += 1;
                    if errors_shown < MAX_IMPORT_ERRORS {
                        eprintln!("  line {}: parse error: {}", line_no, e);
                        errors_shown += 1;
                    }
                }
            }
        }
        if failed > errors_shown {
            eprintln!(
                "  ... and {} more errors omitted",
                failed - errors_shown
            );
        }
        print!("\r{}", " ".repeat(60));
        print!("\r");
        let elapsed = start.elapsed();
        if failed == 0 {
            println!("{}", "✓ Import complete".bold().green());
        } else {
            println!(
                "{}",
                format!("⚠ Import finished with {} failed statement(s)", failed)
                    .bold()
                    .yellow()
            );
        }
        println!("  {}: {}", "statements".dimmed(), format_number(statements));
        println!(
            "  {}: {}",
            "succeeded".dimmed(),
            format_number(succeeded).green()
        );
        println!("  {}: {}", "failed".dimmed(), format_number(failed).red());
        println!("  {}: {:.1}s", "time".dimmed(), elapsed.as_secs_f64());
        if let Err(e) = db.flush() {
            eprintln!(
                "{} {}",
                "✗".red().bold(),
                format!("Error saving: {}", e).red()
            );
            std::process::exit(1);
        }
        if let Err(e) = database_engine::wal::clear(&wal_path) {
            eprintln!(
                "{} {}",
                "⚠".yellow().bold(),
                format!("WAL clear failed: {}", e).yellow()
            );
        }
        return;
    }
    let table_count = db.table_count();
    print_banner(
        &db_path,
        table_count,
        table_count == 0 && wal_recovered == 0,
        wal_recovered,
    );
    loop {
        print!("{}{} ", "db".bold().green(), ">".bold().cyan());
        io::stdout().flush().expect("Failed to flush stdout");
        let mut input = String::new();
        match io::stdin().read_line(&mut input) {
            Ok(0) => {
                if let Err(e) = db.flush() {
                    println!(
                        "{} {}",
                        "✗".red().bold(),
                        format!("Error saving: {}", e).red()
                    );
                } else {
                    database_engine::wal::clear(&wal_path).ok();
                    println!(
                        "{} {} {}",
                        "✓".bold().green(),
                        "Database saved.".green(),
                        "Goodbye!".bold().white()
                    );
                }
                break;
            }
            Ok(_) => {
                let input = input.trim();
                if input.is_empty() {
                    continue;
                }
                if input == ".exit" {
                    if let Err(e) = db.flush() {
                        println!(
                            "{} {}",
                            "✗".red().bold(),
                            format!("Error saving: {}", e).red()
                        );
                    } else {
                        database_engine::wal::clear(&wal_path).ok();
                        println!(
                            "{} {} {}",
                            "✓".bold().green(),
                            "Database saved.".green(),
                            "Goodbye!".bold().white()
                        );
                    }
                    break;
                }
                if input == ".bench" || input.starts_with(".bench ") {
                    let arg = input.trim_start_matches(".bench").trim();
                    let n: usize = if arg.is_empty() {
                        10000
                    } else {
                        match arg.parse() {
                            Ok(val) if val > 0 => val,
                            _ => {
                                println!(
                                    "{} {}",
                                    "✗".red().bold(),
                                    format!("Usage: .bench [N] (N must be a positive integer, got '{}')", arg).red()
                                );
                                continue;
                            }
                        }
                    };
                    run_benchmark(&mut db, n);
                    continue;
                }
                if input == ".tables" {
                    let tables = db.table_names();
                    if tables.is_empty() {
                        println!("{}", "(no tables yet — try CREATE TABLE)".dimmed().italic());
                    } else {
                        let entries: Vec<String> = tables
                            .iter()
                            .map(|t| {
                                let count = db.get_table_row_count(t);
                                format!(
                                    "{} ({} {})",
                                    t,
                                    format_number(count),
                                    if count == 1 { "row" } else { "rows" }
                                )
                            })
                            .collect();
                        let header = format!("Tables ({})", tables.len());
                        let width = entries
                            .iter()
                            .map(|e| e.len() + 2)
                            .max()
                            .unwrap_or(20)
                            .max(header.len())
                            .max(28);
                        let border = "─".repeat(width + 4);
                        println!("{}", format!("┌{}┐", border).cyan());
                        println!(
                            "{}  {}  {}",
                            "│".cyan(),
                            format!("{:<width$}", header, width = width).bold().yellow(),
                            "│".cyan()
                        );
                        println!("{}", format!("├{}┤", border).cyan());
                        for entry in &entries {
                            println!(
                                "{}  {} {:<w$}  {}",
                                "│".cyan(),
                                "•".cyan(),
                                entry.white(),
                                "│".cyan(),
                                w = width - 2
                            );
                        }
                        println!("{}", format!("└{}┘", border).cyan());
                    }
                    continue;
                }
                if input == ".schema" || input.starts_with(".schema ") {
                    let table_name = input.trim_start_matches(".schema").trim();
                    let target_tables: Vec<String> = if table_name.is_empty() {
                        let tables = db.table_names();
                        if tables.is_empty() {
                            println!("{}", "(no tables yet — try CREATE TABLE)".dimmed().italic());
                            continue;
                        }
                        tables
                    } else if db.get_columns(table_name).is_some() {
                        vec![table_name.to_string()]
                    } else {
                        print_runtime_error(&db, &format!("Table '{}' not found", table_name), false);
                        continue;
                    };

                    let all_indexes = db.list_indexes();
                    for tname in target_tables {
                        if let Some(columns) = db.get_columns(&tname) {
                            let max_col_len = columns
                                .iter()
                                .map(|c| c.name.len())
                                .max()
                                .unwrap_or(0)
                                .max(8)
                                .max(tname.len() + 2);
                            let col_width = max_col_len + 2;
                            let total_inner = col_width + 14;
                            println!("{}", format!("┌{}┐", "─".repeat(total_inner)).cyan());
                            let title_pad = total_inner.saturating_sub(10 + tname.len());
                            println!(
                                "{}  {} {}{} {}",
                                "│".cyan(),
                                "Schema:".bold().yellow(),
                                tname.bold().white(),
                                " ".repeat(title_pad.saturating_sub(1)),
                                "│".cyan()
                            );
                            println!(
                                "{}",
                                format!("├{}┬{}┤", "─".repeat(col_width + 2), "─".repeat(11)).cyan()
                            );
                            println!(
                                "{}  {:<w$}│  {:<9}{}",
                                "│".cyan(),
                                "column".bold().yellow(),
                                "type".bold().yellow(),
                                "│".cyan(),
                                w = col_width
                            );
                            println!(
                                "{}",
                                format!("├{}┼{}┤", "─".repeat(col_width + 2), "─".repeat(11)).cyan()
                            );
                            for col in &columns {
                                let type_str = match col.data_type {
                                    database_engine::parser::DataType::Int => format!("{:<9}", "INT").green(),
                                    database_engine::parser::DataType::Text => format!("{:<9}", "TEXT").yellow(),
                                    database_engine::parser::DataType::Float => format!("{:<9}", "FLOAT").cyan(),
                                    database_engine::parser::DataType::Boolean => format!("{:<9}", "BOOLEAN").magenta(),
                                };
                                println!(
                                    "{}  {:<w$}│  {}{}",
                                    "│".cyan(),
                                    col.name.white(),
                                    type_str,
                                    "│".cyan(),
                                    w = col_width
                                );
                            }
                            println!(
                                "{}",
                                format!("└{}┴{}┘", "─".repeat(col_width + 2), "─".repeat(11)).cyan()
                            );
                            let tbl_indexes: Vec<_> = all_indexes
                                .iter()
                                .filter(|i| i.table == tname)
                                .collect();
                            if !tbl_indexes.is_empty() {
                                let idx_list: Vec<String> = tbl_indexes
                                    .iter()
                                    .map(|i| format!("{}({})", i.name, i.column))
                                    .collect();
                                println!(
                                    "  {} {}",
                                    "indexes:".dimmed(),
                                    idx_list.join(", ").cyan()
                                );
                            }
                        }
                    }
                    continue;
                }
                if input == ".indexes" || input.starts_with(".indexes ") {
                    let filter_table = input.trim_start_matches(".indexes").trim();
                    let filter = if filter_table.is_empty() {
                        None
                    } else {
                        if db.get_columns(filter_table).is_none() {
                            print_runtime_error(
                                &db,
                                &format!("Table '{}' not found", filter_table),
                                false,
                            );
                            continue;
                        }
                        Some(filter_table)
                    };
                    let indexes: Vec<_> = db
                        .list_indexes()
                        .into_iter()
                        .filter(|i| filter.map_or(true, |t| i.table == t))
                        .collect();
                    if indexes.is_empty() {
                        println!(
                            "{}",
                            "(no secondary indexes — create one with CREATE INDEX <name> ON <table> (<col>))"
                                .dimmed()
                                .italic()
                        );
                    } else {
                        let name_w = indexes.iter().map(|i| i.name.len()).max().unwrap_or(5).max(5);
                        let tbl_w = indexes.iter().map(|i| i.table.len()).max().unwrap_or(5).max(5);
                        let col_w = indexes.iter().map(|i| i.column.len()).max().unwrap_or(6).max(6);
                        println!(
                            "{}",
                            format!(
                                "┌{}┬{}┬{}┐",
                                "─".repeat(name_w + 2),
                                "─".repeat(tbl_w + 2),
                                "─".repeat(col_w + 2)
                            )
                            .cyan()
                        );
                        println!(
                            "{} {:<nw$} {} {:<tw$} {} {:<cw$} {}",
                            "│".cyan(),
                            "index".bold().yellow(),
                            "│".cyan(),
                            "table".bold().yellow(),
                            "│".cyan(),
                            "column".bold().yellow(),
                            "│".cyan(),
                            nw = name_w,
                            tw = tbl_w,
                            cw = col_w
                        );
                        println!(
                            "{}",
                            format!(
                                "├{}┼{}┼{}┤",
                                "─".repeat(name_w + 2),
                                "─".repeat(tbl_w + 2),
                                "─".repeat(col_w + 2)
                            )
                            .cyan()
                        );
                        for idx in &indexes {
                            println!(
                                "{} {:<nw$} {} {:<tw$} {} {:<cw$} {}",
                                "│".cyan(),
                                idx.name.white(),
                                "│".cyan(),
                                idx.table.cyan(),
                                "│".cyan(),
                                idx.column.green(),
                                "│".cyan(),
                                nw = name_w,
                                tw = tbl_w,
                                cw = col_w
                            );
                        }
                        println!(
                            "{}",
                            format!(
                                "└{}┴{}┴{}┘",
                                "─".repeat(name_w + 2),
                                "─".repeat(tbl_w + 2),
                                "─".repeat(col_w + 2)
                            )
                            .cyan()
                        );
                    }
                    continue;
                }
                if input == ".dump" || input.starts_with(".dump ") {
                    let table_arg = input.trim_start_matches(".dump").trim();
                    let filter = if table_arg.is_empty() {
                        None
                    } else {
                        Some(table_arg)
                    };
                    match db.dump_sql(filter) {
                        Ok(sql) => {
                            if sql.is_empty() {
                                println!("{}", "(empty database — nothing to dump)".dimmed().italic());
                            } else {
                                print!("{}", sql);
                            }
                        }
                        Err(e) => print_runtime_error(&db, &e, false),
                    }
                    continue;
                }
                if input == ".export" || input.starts_with(".export ") {
                    let file_path = input.trim_start_matches(".export").trim();
                    if file_path.is_empty() {
                        println!(
                            "{} {}",
                            "✗".red().bold(),
                            "Usage: .export <file.sql>".red()
                        );
                        continue;
                    }
                    match db.dump_sql(None) {
                        Ok(sql) => match std::fs::write(file_path, &sql) {
                            Ok(()) => {
                                let tables = db.table_count();
                                let rows: usize = db
                                    .table_names()
                                    .iter()
                                    .map(|t| db.get_table_row_count(t))
                                    .sum();
                                let indexes = db.list_indexes().len();
                                println!(
                                    "{} {}",
                                    "✓".bold().green(),
                                    format!(
                                        "Exported {} table(s), {} row(s), {} index(es) to '{}'",
                                        tables,
                                        format_number(rows),
                                        indexes,
                                        file_path
                                    )
                                    .green()
                                );
                            }
                            Err(e) => println!(
                                "{} {}",
                                "✗".red().bold(),
                                format!("Failed to write '{}': {}", file_path, e).red()
                            ),
                        },
                        Err(e) => print_runtime_error(&db, &e, false),
                    }
                    continue;
                }
                if input == ".stats" {
                    let tables = db.table_count();
                    let indexes = db.list_indexes().len();
                    let total_rows: usize = db
                        .table_names()
                        .iter()
                        .map(|t| db.get_table_row_count(t))
                        .sum();
                    let db_size = if Path::new(&db_path).exists() {
                        std::fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0)
                    } else {
                        0
                    };
                    let wal_size = if Path::new(&wal_path).exists() {
                        std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0)
                    } else {
                        0
                    };
                    let max_depth = db.max_btree_depth();
                    let lines = vec![
                        format!("tables       →  {}", tables),
                        format!("indexes      →  {}", indexes),
                        format!("total rows   →  {}", format_number(total_rows)),
                        format!("db file size →  {}", format_bytes(db_size)),
                        format!("wal size     →  {}", format_bytes(wal_size)),
                        format!("b-tree depth →  {} (max primary)", max_depth),
                    ];
                    let width = lines.iter().map(|l| l.len()).max().unwrap_or(30).max(30);
                    let border = "─".repeat(width + 4);
                    println!("{}", format!("┌{}┐", border).cyan());
                    println!(
                        "{}  {}  {}",
                        "│".cyan(),
                        format!("{:<width$}", "Database Statistics", width = width)
                            .cyan()
                            .bold(),
                        "│".cyan()
                    );
                    println!("{}", format!("├{}┤", border).cyan());
                    for line in &lines {
                        println!(
                            "{}  {}  {}",
                            "│".cyan(),
                            format!("{:<width$}", line, width = width).white(),
                            "│".cyan()
                        );
                    }
                    println!("{}", format!("└{}┘", border).cyan());
                    continue;
                }
                if input == ".clear" {
                    print!("\x1B[2J\x1B[H");
                    io::stdout().flush().ok();
                    continue;
                }
                if input == ".help" {
                    let lines = vec![
                        "REPL Commands".to_string(),
                        "  .tables            List all tables and row counts".to_string(),
                        "  .schema [table]    Show schema (one table or all)".to_string(),
                        "  .indexes [table]   List persisted secondary indexes".to_string(),
                        "  .stats             Database, B-Tree, and WAL stats".to_string(),
                        "  .dump [table]      Print SQL dump to stdout".to_string(),
                        "  .export <file>     Export SQL dump to a file".to_string(),
                        "  .bench [N]         Benchmark N rows (default: 10000)".to_string(),
                        "  .clear             Clear the screen".to_string(),
                        "  .help              Show this help message".to_string(),
                        "  .exit              Flush changes and quit".to_string(),
                        "".to_string(),
                        "SQL Syntax (types: INT, TEXT, FLOAT, BOOLEAN; ops: =, >, <)".to_string(),
                        "  CREATE TABLE name (col TYPE, ...)".to_string(),
                        "  CREATE INDEX name ON table (col)".to_string(),
                        "  DROP INDEX name".to_string(),
                        "  INSERT INTO table VALUES (v1, v2, ...)".to_string(),
                        "  SELECT * | col1, col2 FROM table [WHERE ...] [ORDER BY col [ASC|DESC]] [LIMIT N]".to_string(),
                        "  UPDATE table SET col = val [WHERE ...]".to_string(),
                        "  DELETE FROM table [WHERE ...]".to_string(),
                        "  EXPLAIN SELECT ...".to_string(),
                    ];
                    let width = lines.iter().map(|l| l.len()).max().unwrap_or(50);
                    let border = "─".repeat(width + 4);
                    println!("{}", format!("┌{}┐", border).cyan());
                    println!(
                        "{}  {}  {}",
                        "│".cyan(),
                        format!("{:<width$}", "rustdb — REPL help", width = width)
                            .cyan()
                            .bold(),
                        "│".cyan()
                    );
                    println!("{}", format!("├{}┤", border).cyan());
                    for line in &lines {
                        if line == "REPL Commands" || line.starts_with("SQL Syntax") {
                            println!(
                                "{}  {}  {}",
                                "│".cyan(),
                                format!("{:<width$}", line, width = width).yellow().bold(),
                                "│".cyan()
                            );
                        } else {
                            println!(
                                "{}  {}  {}",
                                "│".cyan(),
                                format!("{:<width$}", line, width = width).white(),
                                "│".cyan()
                            );
                        }
                    }
                    println!("{}", format!("└{}┘", border).cyan());
                    continue;
                }
                if input.starts_with('.') {
                    let cmd = input.split_whitespace().next().unwrap_or(input);
                    println!(
                        "{} {}",
                        "✗".red().bold(),
                        format!("Unknown command '{}'. Type .help for available commands.", cmd).red()
                    );
                    continue;
                }
                let start = Instant::now();
                let tokens = lexer::tokenize(input);
                match parser::parse(tokens) {
                    Ok(stmt) => {
                        let is_mutation = matches!(
                            stmt,
                            Statement::CreateTable { .. }
                                | Statement::Insert { .. }
                                | Statement::Delete { .. }
                                | Statement::Update { .. }
                                | Statement::CreateIndex { .. }
                                | Statement::DropIndex { .. }
                        );
                        if is_mutation {
                            if let Some(wal_entry) = statement_to_wal_entry(&stmt) {
                                if let Err(e) = database_engine::wal::append(&wal_path, &wal_entry) {
                                    println!(
                                        "{} {}",
                                        "⚠".yellow().bold(),
                                        format!("WAL append failed: {}", e).yellow()
                                    );
                                }
                            }
                        }
                        match execute(&mut db, stmt) {
                            Ok((result, row_count)) => {
                                let elapsed = start.elapsed();
                                println!("{}", result);
                                if is_mutation {
                                    if let Err(e) = db.flush() {
                                        println!(
                                            "{} {}",
                                            "✗".red().bold(),
                                            format!("Error auto-saving: {}", e).red()
                                        );
                                    } else if let Err(e) = database_engine::wal::append(
                                        &wal_path,
                                        &WalEntry::Checkpoint,
                                    ) {
                                        println!(
                                            "{} {}",
                                            "⚠".yellow().bold(),
                                            format!("WAL checkpoint failed: {}", e).yellow()
                                        );
                                    }
                                }
                                if row_count > 0 {
                                    println!(
                                        "  {}",
                                        format!(
                                            "• {} {} returned in {:.1}ms",
                                            row_count,
                                            if row_count == 1 { "row" } else { "rows" },
                                            elapsed.as_secs_f64() * 1000.0
                                        )
                                        .dimmed()
                                    );
                                }
                            }
                            Err(e) => {
                                if is_mutation {
                                    database_engine::wal::append(&wal_path, &WalEntry::Checkpoint)
                                        .ok();
                                }
                                print_runtime_error(&db, &e, false);
                            }
                        }
                    }
                    Err(e) => {
                        println!(
                            "{} {}",
                            "✗".red().bold(),
                            format!("Parse error: {}", e).red()
                        );
                    }
                }
            }
            Err(_) => break,
        }
    }
}

fn statement_to_wal_entry(stmt: &Statement) -> Option<WalEntry> {
    match stmt {
        Statement::CreateTable { table, columns } => Some(WalEntry::CreateTable {
            table: table.clone(),
            columns: columns.clone(),
        }),
        Statement::Insert { table, values } => Some(WalEntry::Insert {
            table: table.clone(),
            values: values.clone(),
        }),
        Statement::Delete { table, condition } => Some(WalEntry::Delete {
            table: table.clone(),
            condition: condition.clone(),
        }),
        Statement::Update {
            table,
            column,
            value,
            condition,
        } => Some(WalEntry::Update {
            table: table.clone(),
            column: column.clone(),
            value: value.clone(),
            condition: condition.clone(),
        }),
        Statement::CreateIndex {
            index_name,
            table,
            column,
        } => Some(WalEntry::CreateIndex {
            index_name: index_name.clone(),
            table: table.clone(),
            column: column.clone(),
        }),
        Statement::DropIndex { index_name } => Some(WalEntry::DropIndex {
            index_name: index_name.clone(),
        }),
        _ => None,
    }
}

fn print_runtime_error(db: &Database, err: &str, to_stderr: bool) {
    let msg = format!("✗ {}", err).red().bold().to_string();
    let mut hint: Option<String> = None;
    if err.contains("Table not found") || (err.contains("Table '") && err.contains("not found")) {
        let tables = db.table_names();
        if tables.is_empty() {
            hint = Some("  hint: no tables exist yet — create one with CREATE TABLE <name> (<col> <TYPE>)".to_string());
        } else {
            hint = Some(format!("  hint: available tables: {}", tables.join(", ")));
        }
    } else if err.contains("Index '") && err.contains("not found") {
        let indexes: Vec<String> = db.list_indexes().into_iter().map(|i| i.name).collect();
        if indexes.is_empty() {
            hint = Some("  hint: no secondary indexes exist yet".to_string());
        } else {
            hint = Some(format!("  hint: available indexes: {}", indexes.join(", ")));
        }
    }

    if to_stderr {
        eprintln!("{}", msg);
        if let Some(h) = hint {
            eprintln!("{}", h.dimmed());
        }
    } else {
        println!("{}", msg);
        if let Some(h) = hint {
            println!("{}", h.dimmed());
        }
    }
}

fn execute(db: &mut Database, stmt: Statement) -> Result<(String, usize), String> {
    match stmt {
        Statement::CreateTable { table, columns } => {
            db.create_table(table.clone(), columns)?;
            Ok((
                format!(
                    "{} {}",
                    "✓".bold().green(),
                    format!("Table '{}' created", table).green()
                ),
                0,
            ))
        }
        Statement::Insert { table, values } => {
            let row_id = db.insert(table.clone(), values)?;
            Ok((
                format!(
                    "{} {}",
                    "✓".bold().green(),
                    format!("row inserted (id: {})", row_id.to_string().yellow()).green()
                ),
                1,
            ))
        }
        Statement::Select {
            table,
            columns,
            condition,
            order_by,
            limit,
        } => {
            let table_name = table.clone();
            let requested_cols = columns.clone();
            let (rows, _) = db.select(table, columns, condition, order_by, limit)?;
            let columns_def = db.get_columns(&table_name).ok_or("Table not found")?;
            Ok((format_table(&columns_def, &requested_cols, &rows), rows.len()))
        }
        Statement::CreateIndex {
            index_name,
            table,
            column,
        } => {
            let table_name = table.clone();
            db.create_index(table, index_name.clone(), column.clone())?;
            Ok((
                format!(
                    "{} {}",
                    "✓".bold().green(),
                    format!(
                        "Index '{}' created on {}({})",
                        index_name.green(),
                        table_name.yellow(),
                        column.yellow()
                    )
                    .green()
                ),
                0,
            ))
        }
        Statement::DropIndex { index_name } => {
            db.drop_index(index_name.clone())?;
            Ok((
                format!(
                    "{} {}",
                    "✓".bold().green(),
                    format!("Index '{}' dropped", index_name.green()).green()
                ),
                0,
            ))
        }
        Statement::Delete { table, condition } => {
            let count = db.delete(table, condition)?;
            Ok((
                format!(
                    "{} {}",
                    "✓".bold().green(),
                    format!(
                        "{} {} deleted",
                        count.to_string().green(),
                        if count == 1 { "row" } else { "rows" }
                    )
                    .green()
                ),
                count,
            ))
        }
        Statement::Update {
            table,
            column,
            value,
            condition,
        } => {
            let count = db.update(table, column, value, condition)?;
            Ok((
                format!(
                    "{} {}",
                    "✓".bold().green(),
                    format!(
                        "{} {} updated",
                        count.to_string().green(),
                        if count == 1 { "row" } else { "rows" }
                    )
                    .green()
                ),
                count,
            ))
        }
        Statement::Explain { inner } => {
            if let Some(query_plan) = planner::plan(db, &*inner) {
                Ok((format_explain(&query_plan), 0))
            } else {
                Ok((
                    format!(
                        "{} {}",
                        "✗".red().bold(),
                        "EXPLAIN only supported for SELECT statements".red()
                    ),
                    0,
                ))
            }
        }
    }
}

fn format_explain(plan: &planner::QueryPlan) -> String {
    let op_plain = match &plan.scan_type {
        planner::ScanType::FullScan => "FULL_SCAN".to_string(),
        planner::ScanType::IndexScan { index_name, .. } => {
            format!("INDEX_SCAN ({})", index_name)
        }
        planner::ScanType::IndexRangeScan { index_name, .. } => {
            format!("INDEX_RANGE_SCAN ({})", index_name)
        }
    };
    let mut rows = vec![
        ("operation", op_plain.clone()),
        ("table", plan.table.clone()),
    ];
    if let Some(condition) = &plan.condition {
        rows.push(("condition", condition.clone()));
    }
    if let Some(order_by) = &plan.order_by {
        rows.push(("order by", order_by.clone()));
    }
    if let Some(limit) = &plan.limit {
        rows.push(("limit", limit.to_string()));
    }
    rows.push((
        "est. rows",
        format!(
            "~{} of {}",
            format_number(plan.estimated_rows),
            format_number(plan.total_rows)
        ),
    ));

    let width = rows
        .iter()
        .map(|(k, v)| k.len() + 5 + v.len())
        .max()
        .unwrap_or(30)
        .max(37);
    let border = "─".repeat(width + 4);

    let mut output = String::new();
    output.push_str(&format!("{}\n", format!("┌{}┐", border).cyan()));
    output.push_str(&format!(
        "{}  {}  {}\n",
        "│".cyan(),
        format!("{:<width$}", "Query Plan", width = width).bold().cyan(),
        "│".cyan()
    ));
    output.push_str(&format!("{}\n", format!("├{}┤", border).cyan()));

    for (label, val) in &rows {
        let plain_len = 10 + 5 + val.len();
        let pad_len = width.saturating_sub(plain_len);
        let colored_val = match *label {
            "operation" => match &plan.scan_type {
                planner::ScanType::FullScan => val.yellow().to_string(),
                _ => val.bold().green().to_string(),
            },
            "limit" | "est. rows" => val.green().to_string(),
            _ => val.white().to_string(),
        };
        output.push_str(&format!(
            "{}  {:<10} →  {}{}{}  {}\n",
            "│".cyan(),
            label,
            colored_val,
            " ".repeat(pad_len),
            "",
            "│".cyan()
        ));
    }
    output.push_str(&format!("{}", format!("└{}┘", border).cyan()));
    output
}

fn run_benchmark(db: &mut Database, n: usize) {
    use crate::parser::{ColumnDef, Condition, DataType, Operator, Value, WhereClause};
    let insert_start = Instant::now();
    db.create_table(
        "_bench".to_string(),
        vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "value".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "label".to_string(),
                data_type: DataType::Text,
            },
        ],
    )
    .ok();
    for i in 0..n {
        let _ = db.insert(
            "_bench".to_string(),
            vec![
                Value::Integer(i as i64),
                Value::Integer((i * 7) as i64),
                Value::Text(format!("label_{}", i)),
            ],
        );
    }
    let insert_time = insert_start.elapsed();
    let select_full_start = Instant::now();
    let _ = db.select(
        "_bench".to_string(),
        vec!["*".to_string()],
        Some(WhereClause::Single(Condition {
            column: "value".to_string(),
            operator: Operator::Eq,
            value: Value::Integer(42),
        })),
        None,
        None,
    );
    let select_full_time = select_full_start.elapsed();
    let select_id_start = Instant::now();
    let _ = db.select(
        "_bench".to_string(),
        vec!["*".to_string()],
        Some(WhereClause::Single(Condition {
            column: "id".to_string(),
            operator: Operator::Eq,
            value: Value::Integer((n / 2) as i64),
        })),
        None,
        None,
    );
    let select_id_time = select_id_start.elapsed();
    let index_start = Instant::now();
    let _ = db.create_index(
        "_bench".to_string(),
        "idx_value".to_string(),
        "value".to_string(),
    );
    let index_time = index_start.elapsed();
    let select_index_start = Instant::now();
    let _ = db.select(
        "_bench".to_string(),
        vec!["*".to_string()],
        Some(WhereClause::Single(Condition {
            column: "value".to_string(),
            operator: Operator::Eq,
            value: Value::Integer(42),
        })),
        None,
        None,
    );
    let select_index_time = select_index_start.elapsed();
    let delete_start = Instant::now();
    let _ = db.delete("_bench".to_string(), None);
    let delete_time = delete_start.elapsed();
    let _ = db.drop_index("idx_value".to_string());
    let btree_depth = db.max_btree_depth();
    let rows_per_sec = if insert_time.as_secs_f64() > 0.0 {
        (n as f64 / insert_time.as_secs_f64()) as usize
    } else {
        0
    };
    println!();
    println!(
        "{}",
        format!(
            "╔══════════════════════════════════════════╗\n ║         {}  ║\n ╠══════════════════════════════════════════╣\n ║  INSERT {:<6} rows →   {:>7.1}ms      ║\n ║  SELECT full scan   →   {:>7.1}ms      ║\n ║  SELECT by id       →   {:>7.1}ms      ║\n ║  CREATE INDEX       →   {:>7.1}ms      ║\n ║  SELECT with index  →   {:>7.1}ms      ║\n ║  DELETE all rows    →   {:>7.1}ms      ║\n ╠══════════════════════════════════════════╣\n ║  B-Tree depth       →   {:>7}            ║\n ║  Rows/sec (insert)  →   {:>12}    ║\n ╚══════════════════════════════════════════╝",
            format!("rustdb benchmark — {} rows", n),
            n,
            insert_time.as_secs_f64() * 1000.0,
            select_full_time.as_secs_f64() * 1000.0,
            select_id_time.as_secs_f64() * 1000.0,
            index_time.as_secs_f64() * 1000.0,
            select_index_time.as_secs_f64() * 1000.0,
            delete_time.as_secs_f64() * 1000.0,
            btree_depth,
            format_number(rows_per_sec).yellow()
        )
        .cyan()
        .bold()
    );
    println!();
    let _ = db.drop_table("_bench".to_string());
}

fn format_table(
    columns: &[parser::ColumnDef],
    requested: &[String],
    rows: &[Vec<parser::Value>],
) -> String {
    if rows.is_empty() {
        return "(empty table)".dimmed().italic().to_string();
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
    output.push_str(&"┌".cyan().to_string());
    for (i, w) in widths.iter().enumerate() {
        if i > 0 {
            output.push_str(&"┬".cyan().to_string());
        }
        output.push_str(&"─".repeat(*w + 2));
    }
    output.push_str(&"┐\n".cyan().to_string());
    output.push_str(&"│".cyan().to_string());
    for (i, h) in headers.iter().enumerate() {
        output.push(' ');
        output.push_str(&h.bold().yellow().to_string());
        output.push_str(&format!(
            "{:width$} │",
            "",
            width = widths[i].saturating_sub(h.len())
        ));
    }
    output.push_str("\n");
    output.push_str(&"├".cyan().to_string());
    for (i, w) in widths.iter().enumerate() {
        if i > 0 {
            output.push_str(&"┼".cyan().to_string());
        }
        output.push_str(&"─".repeat(*w + 2));
    }
    output.push_str(&"┤\n".cyan().to_string());
    for row in rows {
        output.push_str(&"│".cyan().to_string());
        for (i, val) in row.iter().enumerate() {
            output.push_str(&" ".to_string());
            if let Some(w) = widths.get(i) {
                output.push_str(&pad(&value_to_string(val), *w).white().to_string());
            }
            output.push_str(&" │".to_string());
        }
        output.push_str("\n");
    }
    output.push_str(&"└".cyan().to_string());
    for (i, w) in widths.iter().enumerate() {
        if i > 0 {
            output.push_str(&"┴".cyan().to_string());
        }
        output.push_str(&"─".repeat(*w + 2));
    }
    output.push_str(&"┘".cyan().to_string());
    output
}

fn value_to_string(v: &parser::Value) -> String {
    match v {
        parser::Value::Integer(n) => n.to_string(),
        parser::Value::Float(f) => format!("{:.4}", f)
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_string(),
        parser::Value::Boolean(b) => b.to_string(),
        parser::Value::Text(s) => s.clone(),
    }
}

fn value_width(v: &parser::Value) -> usize {
    value_to_string(v).len()
}

fn pad(s: &str, width: usize) -> String {
    if s.len() >= width {
        s.to_string()
    } else {
        format!("{}{}", s, " ".repeat(width - s.len()))
    }
}
