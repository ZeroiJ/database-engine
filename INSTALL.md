# Installing rustdb globally

```bash
cargo install --path .
```

This installs the binaries in `~/.cargo/bin`, including:
- `rustdb` — The main CLI & interactive REPL
- `rustdb-server` — TCP server mode
- `rustdb-client` — Interactive TCP client (`rustyline` history)

## Usage

```bash
# Start the REPL
rustdb mydb.db

# Start a server
rustdb-server mydb.db 7878

# Connect to a server
rustdb-client localhost 7878
```

## Development

Use `just` (or run the commands directly):

```bash
just install    # Install binaries
just run        # Run REPL (rustdb.db)
just server     # Run server (rustdb.db 7878)
just client     # Run client (localhost 7878)
just test       # Run cargo test
just demo       # Run end-to-end demo (bash scripts/demo.sh)
just bench      # Run YCSB benchmark (bench-ycsb)
```
