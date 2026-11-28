# PROJECT KNOWLEDGE BASE

**Branch:** `main`
**Package:** `database-engine` v0.4.1 (`Cargo.toml`, edition 2024)

## OVERVIEW

Page-based SQL database engine in Rust with 4 KB paged heap storage, buffer pool, disk-backed primary B-Tree, persisted secondary index metadata, binary WAL crash recovery, TCP server, and interactive REPL.

## STRUCTURE
```
.
├── Cargo.toml               # Package config, edition 2024, binaries
├── justfile                 # Build/run/test/demo/bench recipes
├── scripts/demo.sh          # Guided CLI + REPL human demo
├── tests/cli_integration.rs # End-to-end CLI, REPL, export/import, WAL tests
└── src/
    ├── lib.rs               # Public exports, wal_path, replay_wal
    ├── main.rs              # `rustdb` CLI & REPL (uses DiskDatabase)
    ├── lexer.rs             # SQL tokenizer
    ├── parser.rs            # Statement AST & parser
    ├── storage.rs           # DiskDatabase (main engine) + legacy in-memory Database
    ├── catalog.rs           # Page 0 metadata (RDBCAT v2, tables + IndexMeta)
    ├── disk.rs              # 4 KB page DiskManager, RecordId
    ├── buffer.rs            # BufferPoolManager (1024 frames default)
    ├── table_heap.rs        # Linked TablePage heap manager
    ├── table_page.rs        # 4 KB TablePage row serialization
    ├── disk_btree.rs        # Disk-backed B-Tree (row_id -> RecordId)
    ├── btree.rs             # In-memory B-Tree (t=32, secondary indexes & Database)
    ├── wal.rs               # Binary WAL (RUSTDBWL v1)
    ├── planner.rs           # EXPLAIN query planner (aligned with DiskDatabase::select)
    ├── server.rs            # Multi-client TCP server (uses DiskDatabase)
    ├── server_bin.rs        # `rustdb-server` binary
    └── client.rs            # `rustdb-client` binary (rustyline)
```

## WHERE TO LOOK
| Task | Location | Notes |
|------|----------|-------|
| SQL lexing/parsing | `src/lexer.rs`, `src/parser.rs` | `Statement`, `WhereClause`, `Value`, `DataType`, `Operator` |
| Disk engine CRUD & indexes | `src/storage.rs` (`DiskDatabase`) | Page 0 catalog + `TableHeap` + `DiskBTree` + `secondary_indexes` |
| Page 0 catalog | `src/catalog.rs` | `RDBCAT` v2 format + v1 migration (`IndexMeta` persisted) |
| WAL & crash recovery | `src/wal.rs` + `src/lib.rs::replay_wal` | Single-pass chronological replay after last `Checkpoint` |
| Query plan (`EXPLAIN`) | `src/planner.rs` | Matches `DiskDatabase::get_usable_index_for_condition` |
| CLI / REPL / Server | `src/main.rs`, `src/server.rs` | `.tables`, `.schema`, `.indexes`, `.stats`, `.dump`, `.export` |

## CONVENTIONS

- **Edition**: Rust 2024 (`Cargo.toml`)
- **Primary binaries**: `rustdb`, `rustdb-server`, `rustdb-client` (plus `rustdb-hammer`, `bench-1m`, `bench-ycsb`, `bench-sqlite`)
- **Active engine**: `main.rs`, `server.rs`, and `planner.rs` all bind `DiskDatabase as Database`. Do not confuse `DiskDatabase` with the legacy in-memory `Database` struct in `src/storage.rs`.
- **Error handling**: `Result<T, String>` with contextual error strings.

## NOTES

- Secondary index metadata (`IndexMeta`) is persisted in Page 0 (`CatalogData.indexes`) and rebuilt into `BTree<Vec<i64>>` (`t = 32`) on `DiskDatabase::open()`.
- `DiskDatabase::select()` uses secondary indexes for single-predicate `=` (all types) and `>` / `<` (`INT`, `FLOAT`, `BOOLEAN`). `TEXT` indexes use SipHash (`DefaultHasher`) and fall back to full scan for range queries.
- `replay_wal()` skips entries at or before the last `WalEntry::Checkpoint` and replays all remaining entries in chronological order (including on pre-existing tables).

## COMMANDS
```bash
cargo build
cargo test
cargo run --bin rustdb -- --help
cargo run --bin rustdb -- mydb.db
cargo run --bin rustdb-server -- mydb.db 7878
bash scripts/demo.sh
```
