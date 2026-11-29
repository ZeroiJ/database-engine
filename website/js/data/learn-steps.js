/**
 * 6-step REPL walkthrough data for /learn/, grounded in src/main.rs,
 * src/storage.rs, src/catalog.rs, src/table_heap.rs, and src/lib.rs.
 */
window.RUSTDB_LEARN_STEPS = [
  {
    id: 'create-db',
    title: 'Create or open DB',
    shortDesc: 'Boot DiskDatabase & Page 0',
    command: 'cargo run --bin rustdb -- mydb.db',
    lines: [
      { cls: 'term-muted', text: '$ cargo run --bin rustdb -- mydb.db' },
      { cls: 'term-cyan', text: '╔══════════════════════════════════════════════════════════╗' },
      { cls: 'term-cyan', text: '║  RUSTDB  •  v0.4.1  •  built in Rust                     ║' },
      { cls: 'term-cyan', text: '╠══════════════════════════════════════════════════════════╣' },
      { cls: 'term-cmd', text: '║  database mydb.db   tables 0   status new database       ║' },
      { cls: 'term-cyan', text: '╚══════════════════════════════════════════════════════════╝' },
      { cls: 'term-prompt', text: 'db> _' }
    ],
    state: {
      db: '1 page (4 KB) · Page 0 Catalog',
      wal: 'none yet',
      rows: '0 tables'
    },
    what: 'DiskDatabase::new("mydb.db") opens a 4 KB page DiskManager, creates a 1,024-frame BufferPoolManager in RAM, and initializes Page 0 with an empty RDBCAT v2 catalog.',
    caveat: 'Only one rustdb process should open mydb.db directly — there is no cross-process file locking. Use rustdb-server for multiple clients.',
    source: 'src/main.rs · src/catalog.rs · src/disk.rs'
  },
  {
    id: 'create-table',
    title: 'CREATE TABLE users',
    shortDesc: 'Allocate heap & B-Tree root',
    command: 'CREATE TABLE users (id INT, name TEXT);',
    lines: [
      { cls: 'term-cmd', text: 'db> CREATE TABLE users (id INT, name TEXT);' },
      { cls: 'term-ok', text: "✓ Table 'users' created" },
      { cls: 'term-muted', text: '  (WAL entry logged -> pages flushed -> Checkpoint appended)' }
    ],
    state: {
      db: '3 pages (12 KB) · P0, P1, P2',
      wal: 'CreateTable + Checkpoint',
      rows: 'users (0 rows)'
    },
    what: 'Lexer and parser build Statement::CreateTable. Before mutating pages, main.rs writes WalEntry::CreateTable to mydb.wal. TableHeap allocates Page 1, DiskBTree allocates root Page 2, and Page 0 saves TableMeta.',
    caveat: 'Page 0 must fit the entire serialized CatalogData inside 4,096 bytes. There is also no DROP TABLE or ALTER TABLE SQL command yet.',
    source: 'src/parser.rs · src/storage.rs (DiskDatabase::create_table)'
  },
  {
    id: 'insert-alice',
    title: "INSERT (1, 'alice')",
    shortDesc: 'WAL -> Heap -> DiskBTree',
    command: "INSERT INTO users VALUES (1, 'alice');",
    lines: [
      { cls: 'term-cmd', text: "db> INSERT INTO users VALUES (1, 'alice');" },
      { cls: 'term-ok', text: '✓ row inserted (id: 1)' },
      { cls: 'term-muted', text: '  • 1 row returned in 0.4ms' }
    ],
    state: {
      db: 'P1 slot 0 = [1, "alice"] | P2: 1->(1,0)',
      wal: 'Insert + Checkpoint',
      rows: '1 row (next_row_id=2)'
    },
    what: 'Values are type-checked against users(id INT, name TEXT). TableHeap writes [1, "alice"] to Page 1 slot 0 and returns RecordId(1, 0). DiskBTree inserts key row_id=1 -> RecordId(1, 0) on Page 2, and Page 0 bumps next_row_id to 2.',
    caveat: 'Every column value must be passed in schema order (no INSERT INTO users (name) ... or NULL values), and each row must fit inside a single 4 KB TablePage.',
    source: 'src/table_heap.rs · src/table_page.rs · src/disk_btree.rs'
  },
  {
    id: 'select-users',
    title: 'SELECT * FROM users',
    shortDesc: 'Read Page 0 & scan heap',
    command: 'SELECT * FROM users;',
    lines: [
      { cls: 'term-cmd', text: 'db> SELECT * FROM users;' },
      { cls: 'term-cyan', text: '┌────┬───────┐' },
      { cls: 'term-cyan', text: '│ id │ name  │' },
      { cls: 'term-cyan', text: '├────┼───────┤' },
      { cls: 'term-cmd', text: '│ 1  │ alice │' },
      { cls: 'term-cyan', text: '└────┴───────┘' },
      { cls: 'term-muted', text: '  • 1 row returned in 0.2ms' }
    ],
    state: {
      db: 'Page 1 pinned & read from Buffer Pool',
      wal: 'unchanged (read-only)',
      rows: '1 row returned'
    },
    what: 'Catalog on Page 0 gives heap_first_page_id = 1. Without a secondary index and WHERE predicate, DiskDatabase::select() calls TableHeap::scan() to walk linked TablePages through BufferPoolManager and format the ASCII table.',
    caveat: 'Adding WHERE id = 1 without CREATE INDEX still scans the heap — DiskBTree only maps internal row_id -> RecordId, not SQL column values.',
    source: 'src/storage.rs (DiskDatabase::select) · src/main.rs'
  },
  {
    id: 'update-delete',
    title: 'UPDATE & DELETE',
    shortDesc: 'Slot replacement & tombstones',
    command: "UPDATE users SET name = 'alice_dev' WHERE id = 1;",
    lines: [
      { cls: 'term-cmd', text: "db> UPDATE users SET name = 'alice_dev' WHERE id = 1;" },
      { cls: 'term-ok', text: '✓ 1 row updated' },
      { cls: 'term-cmd', text: 'db> DELETE FROM users WHERE id = 1;' },
      { cls: 'term-ok', text: '✓ 1 row deleted' }
    ],
    state: {
      db: 'P1 slot 0 deleted -> slot 1 updated -> deleted',
      wal: 'Update + Delete + Checkpoints',
      rows: '0 active rows'
    },
    what: 'TableHeap::update_row() deletes the old slot and inserts a fresh row at a new RecordId, then updates DiskBTree (delete + insert) and any matching secondary indexes.',
    caveat: 'In DiskDatabase, UPDATE and DELETE always scan the entire table heap to find matching rows, and deleted page space is not shrunk out of mydb.db.',
    source: 'src/storage.rs (update / delete) · src/table_heap.rs'
  },
  {
    id: 'crash-recovery',
    title: 'Restart & WAL recovery',
    shortDesc: 'Replay uncheckpointed log',
    command: 'cargo run --bin rustdb -- mydb.db --query "SELECT * FROM users"',
    lines: [
      { cls: 'term-muted', text: '# Suppose process killed after WalEntry::Insert before flush()' },
      { cls: 'term-muted', text: '$ cargo run --bin rustdb -- mydb.db --query "SELECT * FROM users"' },
      { cls: 'term-warn', text: '⚠  WAL recovery in progress...' },
      { cls: 'term-warn', text: '⚠  replayed 1 operations successfully' },
      { cls: 'term-cyan', text: '┌────┬───────┐' },
      { cls: 'term-cmd', text: '│ 1  │ alice │' },
      { cls: 'term-cyan', text: '└────┴───────┘' }
    ],
    state: {
      db: 'Flushed after replay',
      wal: 'Cleared after recovery',
      rows: '1 recovered row'
    },
    what: 'On startup, replay_wal() reads RUSTDBWL records from mydb.wal, skips everything up to the last WalEntry::Checkpoint, replays remaining mutations in order, flushes dirty pages to mydb.db, and truncates mydb.wal.',
    caveat: 'Unit and CLI tests cover WAL replay, but WAL records do not carry per-record CRC checksums and there are no multi-statement BEGIN/ROLLBACK transactions.',
    source: 'src/lib.rs (replay_wal) · src/wal.rs · tests/cli_integration.rs'
  }
];
