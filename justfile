# Install all binaries to ~/.cargo/bin
install:
    cargo install --path .

# Run REPL
run db="rustdb.db":
    cargo run --bin rustdb -- {{db}}

# Run server
server db="rustdb.db" port="7878":
    cargo run --bin rustdb-server -- {{db}} {{port}}

# Run client
client host="localhost" port="7878":
    cargo run --bin rustdb-client -- {{host}} {{port}}

# Run tests
test:
    cargo test

# Run interactive end-to-end demo
demo db="/tmp/rustdb_demo.db":
    bash scripts/demo.sh {{db}}

# Run YCSB benchmark
bench:
    cargo run --release --bin bench-ycsb
