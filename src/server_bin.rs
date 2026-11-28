fn main() {
    let args: Vec<String> = std::env::args().collect();
    if let Some(arg1) = args.get(1) {
        match arg1.as_str() {
            "--help" | "-h" => {
                println!("rustdb-server — Start the rustdb TCP server");
                println!();
                println!("USAGE:");
                println!("  rustdb-server [DATABASE] [PORT]   (defaults: rustdb.db 7878)");
                println!("  rustdb-server --help              Show this help");
                println!("  rustdb-server --version           Show version");
                return;
            }
            "--version" | "-V" => {
                println!("rustdb-server {}", env!("CARGO_PKG_VERSION"));
                return;
            }
            _ => {}
        }
    }

    let db_path = args
        .get(1)
        .cloned()
        .unwrap_or_else(|| "rustdb.db".to_string());
    let port: u16 = match args.get(2) {
        Some(p) => match p.parse() {
            Ok(port) => port,
            Err(_) => {
                eprintln!("✗ Invalid port '{}': expected 1..65535", p);
                std::process::exit(1);
            }
        },
        None => 7878,
    };

    database_engine::server::start(db_path, port);
}
