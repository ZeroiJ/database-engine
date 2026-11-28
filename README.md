# rustdb (`database-engine` v0.4.1)

A page-based SQL database engine written in Rust, featuring 4 KB paged heap storage, a buffer pool, disk-backed primary B-Tree indexes, persisted secondary index definitions, write-ahead logging (WAL), an interactive REPL, and a TCP client/server mode.

> **Note on storage engines in this repo:** The main `rustdb` CLI, `rustdb-server`, and `rustdb-client` use `DiskDatabase` (binary page-based `.db` + `.wal` files). An earlier in-memory `Database` struct with JSON serialization also exists in `src/storage.rs` for comparison benchmarks (`bench-ycsb`, `bench-1m`), and is not used by the CLI or server.

---

## Quickstart

### Build and inspect CLI help

```bash
cargo build
cargo run --bin rustdb -- --help
```

### Run the guided demo

```bash
# With just (if installed):
just demo

# Or directly with bash:
bash scripts/demo.sh
```

This creates `/tmp/rustdb_demo.db`, creates a `users` table, inserts rows, builds a secondary index, runs `EXPLAIN`, `SELECT`, `UPDATE`, `DELETE`, and prints `.tables`, `.schema`, `.indexes`, `.stats`, and `.dump`.

### Interactive REPL & single-query usage

```bash
# Run single SQL queries against a database file
cargo run --bin rustdb -- mydb.db --query "CREATE TABLE users (id INT, name TEXT, age INT)"
cargo run --bin rustdb -- mydb.db --query "INSERT INTO users VALUES (1, 'alice', 30)"
cargo run --bin rustdb -- mydb.db --query "INSERT INTO users VALUES (2, 'bob', 25)"
cargo run --bin rustdb -- mydb.db --query "SELECT * FROM users ORDER BY age DESC"

# Open the interactive REPL
cargo run --bin rustdb -- mydb.db
```

Example output for `SELECT * FROM users ORDER BY age DESC`:

```text
┌────┬───────┬─────┐
│ id │ name  │ age │
├────┼───────┼─────┤
│ 1  │ alice │ 30  │
│ 2  │ bob   │ 25  │
└────┴───────┴─────┘
```

Example `EXPLAIN` output with an index on `age`:

```bash
cargo run --bin rustdb -- mydb.db --query "CREATE INDEX idx_age ON users (age)"
cargo run --bin rustdb -- mydb.db --query "EXPLAIN SELECT * FROM users WHERE age = 30"
```

```text
┌─────────────────────────────────────────┐
│  Query Plan                             │
├─────────────────────────────────────────┤
│  operation  →  INDEX_SCAN (idx_age)     │
│  table      →  users                    │
│  condition  →  age = 30                 │
│  est. rows  →  ~1 of 2                  │
└─────────────────────────────────────────┘
```

---

## CLI & Server Usage

```bash
# Open interactive REPL (creates mydb.db if it does not exist)
cargo run --bin rustdb -- mydb.db

# Run one SQL statement and exit
cargo run --bin rustdb -- mydb.db --query "SELECT * FROM users"

# Import a SQL file (one statement per line; '--' comments and blank lines skipped)
cargo run --bin rustdb -- mydb.db --import backup.sql

# Start TCP server (default port 7878)
cargo run --bin rustdb -- mydb.db --server 7878
# or using the dedicated server binary (defaults: rustdb.db 7878):
cargo run --bin rustdb-server -- mydb.db 7878

# Connect to a running TCP server
cargo run --bin rustdb -- connect localhost 7878
# or using the dedicated client binary (uses rustyline history at ~/.rustdb_history):
cargo run --bin rustdb-client -- localhost 7878
```

### REPL Commands

| Command | Description |
|---------|-------------|
| `.tables` | List all tables with current row counts |
| `.schema [table]` | Show column definitions and indexes (for one table, or all tables) |
| `.indexes [table]` | List persisted secondary indexes |
| `.stats` | Show table count, index count, total rows, `.db` size, `.wal` size, and max B-Tree depth |
| `.dump [table]` | Print SQL (`CREATE TABLE`, `INSERT`, `CREATE INDEX`) to stdout |
| `.export <file>` | Write the full SQL dump to `<file>` |
| `.bench [N]` | Run a temporary insert/select/index/delete benchmark on `N` rows (default `10000`) |
| `.clear` | Clear the terminal screen |
| `.help` | Show REPL commands and SQL quick reference |
| `.exit` | Flush dirty pages, clear the WAL, and exit |

In TCP client mode (`rustdb connect` / `rustdb-client`), `.tables`, `.schema`, `.indexes`, `.dump`, `.stats`, `.help`, `.exit` (disconnect), and `.quit` (shut down server) are supported; `.bench` and `.export` are local-REPL only.

---

## Supported SQL Syntax

| Statement | Syntax |
|-----------|--------|
| `CREATE TABLE` | `CREATE TABLE <name> (<col> <TYPE>, ...)` |
| `CREATE INDEX` | `CREATE INDEX <name> ON <table> (<column>)` |
| `DROP INDEX` | `DROP INDEX <name>` |
| `INSERT` | `INSERT INTO <table> VALUES (<val>, ...)` |
| `SELECT` | `SELECT * \| <col1>, <col2> FROM <table> [WHERE <expr>] [ORDER BY <col> [ASC\|DESC]] [LIMIT <n>]` |
| `UPDATE` | `UPDATE <table> SET <col> = <val> [WHERE <expr>]` |
| `DELETE` | `DELETE FROM <table> [WHERE <expr>]` |
| `EXPLAIN` | `EXPLAIN SELECT ...` |

- **Column types:** `INT` (`i64`), `TEXT` (`String`), `FLOAT` (`f64`), `BOOLEAN` (`bool`).
- **`WHERE` operators:** `=`, `>`, `<`, combined with `AND` and `OR` (`AND` binds tighter than `OR`).
- **Literals:** integers (`42`, `-5`), floats (`3.14`, `-0.5`), booleans (`true`, `false`), single-quoted strings (`'hello'`, escaped single quotes `'O''Brien'`).
- **Comments & terminators:** `--` line comments are ignored; trailing `;` is accepted.

---

## File Formats (`.db` and `.wal`)

### Database File (`.db`)

`DiskDatabase` stores data in fixed **4096-byte (`4 KB`) binary pages** (`src/disk.rs`, `src/buffer.rs`):

1. **Page 0 (`Catalog`, `src/catalog.rs`):**
   - Version 2 format starts with an 8-byte header (`b"RDBCAT"` + `u16` LE version `2`) followed by `bincode`-serialized `CatalogData` containing:
     - `tables: Vec<TableMeta>` (table name, column schema, `heap_first_page_id`, `heap_last_page_id`, primary `index_root_page_id`, `next_row_id`)
     - `indexes: Vec<IndexMeta>` (secondary index name, table name, column name)
   - Legacy v1 `.db` files (written without the `RDBCAT` header and containing only `tables`) are automatically detected on `DiskDatabase::open()` and upgraded to v2 on the next catalog save.
2. **Heap Pages (`TablePage` / `TableHeap`, `src/table_page.rs`, `src/table_heap.rs`):**
   - Rows are stored in a linked list of `4 KB` `TablePage`s (`BTreeMap<u16, Row>` + `next_page_id`).
3. **Primary B-Tree Pages (`DiskBTree`, `src/disk_btree.rs`):**
   - Each table has a page-backed B-Tree (`MAX_KEYS = 100`) mapping auto-incremented internal `row_id` (`i64`) to `RecordId { page_id, slot_id }`.
4. **Secondary Indexes (`src/storage.rs`):**
   - Secondary index definitions are persisted in Page 0 (`CatalogData.indexes`) and rebuilt into in-memory `BTree<Vec<i64>>` (`BTREE_DEGREE = 32`) structures on `DiskDatabase::open()`.
   - `DiskDatabase::select()` uses secondary indexes for single-predicate `WHERE col = val` (all types) and `WHERE col > val` / `WHERE col < val` (`INT`, `FLOAT`, `BOOLEAN`). `TEXT` indexes use SipHash (`DefaultHasher`), so range predicates (`>`, `<`) on `TEXT` columns fall back to `FULL_SCAN` and are reported honestly as `FULL_SCAN` by `EXPLAIN`.

### Write-Ahead Log (`.wal`)

The WAL path is derived from the database path (`src/lib.rs::wal_path`): `.db` or `.json` extensions are replaced with `.wal`, otherwise `.wal` is appended.

- **Header (`src/wal.rs`):** 8-byte magic `b"RUSTDBWL"` + 2-byte LE version `1`.
- **Records:** sequence of `[u32 LE length][bincode WalEntry]`, synced with `fsync` (`file.sync_all()`) on each append.
- **Entry variants:** `CreateTable`, `Insert`, `Update`, `Delete`, `CreateIndex`, `DropIndex`, `Checkpoint`.

### Crash Recovery Behavior

1. Before executing any mutating SQL statement (`CREATE TABLE`, `INSERT`, `UPDATE`, `DELETE`, `CREATE INDEX`, `DROP INDEX`), `rustdb` / `rustdb-server` appends the operation to `.wal` and calls `sync_all()`.
2. After executing the mutation and flushing dirty pages to `.db`, a `Checkpoint` entry is appended (or `.wal` is cleared on `--query`, `--import`, `.exit`, or `.quit`).
3. On startup (`rustdb` or `rustdb-server`), if a `.wal` file exists, `replay_wal()` scans entries **after the last `Checkpoint`** (or all entries if none exists), replays them in chronological order against both pre-existing and newly created tables, flushes `.db`, and clears `.wal`.
4. Partially written or corrupted trailing entries in a crash-truncated `.wal` are skipped with a warning to `stderr`.

---

## Limitations / Not Supported Yet

- **SQL subset:** No `JOIN`, `GROUP BY`, `HAVING`, aggregate functions (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), `DISTINCT`, `UNION`, subqueries, `NULL` values, `PRIMARY KEY`/`UNIQUE`/`NOT NULL`/`FOREIGN KEY` constraints, or `INSERT INTO t (col1, col2) ...` column lists.
- **DDL:** No `DROP TABLE` or `ALTER TABLE` SQL statements (only `DiskDatabase::drop_table` in the Rust API; dropped table pages are not reclaimed and `.db` files do not shrink).
- **`WHERE` limitations:** Only `=`, `>`, `<` are supported (no `!=`, `<>`, `>=`, `<=`, `LIKE`, `IN`, `BETWEEN`, `IS NULL`, or parentheses `(...)` for grouping).
- **`UPDATE` limitation:** Updates one column per statement (`SET col = val`).
- **Single-line input:** REPL and `--import` process one statement per line; multi-line SQL queries are not supported.
- **No multi-statement transactions:** Each statement is auto-flushed; `BEGIN` / `COMMIT` / `ROLLBACK` are not supported.
- **No cross-process locking:** Do not open the same `.db` file from two separate `rustdb` processes at the same time; use `rustdb-server` for concurrent clients.
- **4 KB catalog & row limits:** Page 0 (`Catalog`) must fit within `4096` bytes total, bounding the number of tables/columns/indexes per database; a single serialized row must also fit within one `4096`-byte `TablePage`.
- **Secondary index trade-offs:**
  - Secondary index trees live in memory and are rebuilt from the heap on `DiskDatabase::open()` (metadata is persisted in Page 0, not separate index B-Tree pages).
  - `TEXT` secondary indexes hash strings, so `>` and `<` queries on `TEXT` columns perform a full heap scan.
  - `SELECT` uses secondary indexes; `UPDATE` and `DELETE` on `DiskDatabase` still scan the table to find matching rows before updating indexes.
- **Benchmarks note:** Benchmark numbers in [`BENCHMARKS.md`](BENCHMARKS.md) (`bench-ycsb` / `bench-sqlite`) exercise the in-memory `Database` struct (`:memory:` equivalent), not the paged `DiskDatabase`.

---

## Project Structure

| File | Purpose |
|------|---------|
| `src/main.rs` | `rustdb` CLI, REPL, `--query`, `--import`, `--server`, `connect` |
| `src/lib.rs` | Library exports, `wal_path()`, `replay_wal()` |
| `src/storage.rs` | `DiskDatabase` (main disk engine) and legacy in-memory `Database` |
| `src/catalog.rs` | Page 0 `Catalog` persistence (tables & secondary index metadata) |
| `src/disk.rs` | `DiskManager` 4 KB page I/O and `RecordId` |
| `src/buffer.rs` | `BufferPoolManager` page frame cache & eviction |
| `src/table_heap.rs` / `src/table_page.rs` | Paged row heap storage |
| `src/disk_btree.rs` | Page-backed primary `DiskBTree` (`row_id -> RecordId`) |
| `src/btree.rs` | In-memory B-Tree (used by secondary indexes & `Database`) |
| `src/wal.rs` | Binary Write-Ahead Log (`RUSTDBWL`) |
| `src/lexer.rs` / `src/parser.rs` | SQL tokenizer and recursive-descent AST parser |
| `src/planner.rs` | Query planner for `EXPLAIN` |
| `src/server.rs` / `src/server_bin.rs` / `src/client.rs` | TCP server and interactive `rustdb-client` |
| `scripts/demo.sh` | Guided end-to-end human demo (`just demo`) |

---

## Testing

```bash
cargo test
```

## License

MIT License — see [LICENSE](LICENSE).
