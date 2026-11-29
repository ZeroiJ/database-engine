/**
 * Curated simulated SQL scenarios for /playground/.
 * Clearly simulated in JS for educational inspection — NOT live Rust execution.
 */
window.RUSTDB_PLAYGROUND_SCENARIOS = [
  {
    id: 'create',
    label: '1. CREATE TABLE',
    sql: 'CREATE TABLE users (id INT, name TEXT);',
    stage: 'Catalog + Allocation',
    wal: '[RUSTDBWL v1][CreateTable(users)][Checkpoint]',
    buffer: [
      { page: 'P0 (Catalog)', status: 'clean', note: 'users meta saved' },
      { page: 'P1 (TablePage)', status: 'clean', note: '0 rows, next=None' },
      { page: 'P2 (DiskBTree)', status: 'clean', note: 'empty leaf root' },
      { page: 'Frames 3..1023', status: 'free', note: 'free pool' }
    ],
    output: [
      { cls: 'term-ok', text: "✓ Table 'users' created" }
    ],
    files: 'src/lexer.rs · src/parser.rs · src/catalog.rs · src/table_heap.rs · src/disk_btree.rs',
    what: 'Creates TableHeap Page 1 and DiskBTree root Page 2, records users(id INT, name TEXT) in Page 0 RDBCAT v2, flushes mydb.db, and checkpoints mydb.wal.'
  },
  {
    id: 'insert',
    label: "2. INSERT (1, 'alice')",
    sql: "INSERT INTO users VALUES (1, 'alice');",
    stage: 'WAL -> Heap -> DiskBTree',
    wal: '[Insert(users, [1, "alice"])][Checkpoint]',
    buffer: [
      { page: 'P0 (Catalog)', status: 'clean', note: 'next_row_id = 2' },
      { page: 'P1 (TablePage)', status: 'clean', note: "slot 0: [1, 'alice']" },
      { page: 'P2 (DiskBTree)', status: 'clean', note: 'key 1 -> RID(1, 0)' },
      { page: 'Frames 3..1023', status: 'free', note: 'free pool' }
    ],
    output: [
      { cls: 'term-ok', text: '✓ row inserted (id: 1)' },
      { cls: 'term-muted', text: '  • 1 row returned in 0.4ms (simulated)' }
    ],
    files: 'src/wal.rs · src/storage.rs · src/table_page.rs · src/disk_btree.rs',
    what: 'Appends WalEntry::Insert first, validates INT & TEXT, stores [1, "alice"] in Page 1 slot 0, adds row_id 1 -> RecordId(1, 0) to Page 2, and increments Page 0 next_row_id.'
  },
  {
    id: 'select',
    label: '3. SELECT *',
    sql: 'SELECT * FROM users;',
    stage: 'TableHeap::scan()',
    wal: 'unchanged (read-only query)',
    buffer: [
      { page: 'P0 (Catalog)', status: 'clean', note: 'heap_first = 1' },
      { page: 'P1 (TablePage)', status: 'clean', note: 'pinned -> scanned -> unpinned' },
      { page: 'P2 (DiskBTree)', status: 'free', note: 'not used for full scan' },
      { page: 'Frames 3..1023', status: 'free', note: 'free pool' }
    ],
    output: [
      { cls: 'term-cyan', text: '┌────┬───────┐' },
      { cls: 'term-cyan', text: '│ id │ name  │' },
      { cls: 'term-cyan', text: '├────┼───────┤' },
      { cls: 'term-cmd', text: '│ 1  │ alice │' },
      { cls: 'term-cyan', text: '└────┴───────┘' },
      { cls: 'term-muted', text: '  • 1 row returned in 0.2ms (simulated)' }
    ],
    files: 'src/catalog.rs · src/table_heap.rs · src/storage.rs · src/main.rs',
    what: 'Reads heap_first_page_id=1 from Page 0 and walks linked TablePages via BufferPoolManager. No secondary index is needed or used here.'
  },
  {
    id: 'index-explain',
    label: '4. INDEX + EXPLAIN',
    sql: "CREATE INDEX idx_id ON users (id);\nEXPLAIN SELECT * FROM users WHERE id = 1;",
    stage: 'Planner -> IndexScan',
    wal: '[CreateIndex(idx_id on users.id)][Checkpoint]',
    buffer: [
      { page: 'P0 (Catalog)', status: 'clean', note: 'indexes: [idx_id]' },
      { page: 'RAM BTree<Vec<i64>>', status: 'clean', note: 't=32: key 1 -> [row_id 1]' },
      { page: 'P1 (TablePage)', status: 'clean', note: 'fetched by RID(1,0)' },
      { page: 'P2 (DiskBTree)', status: 'clean', note: 'row_id 1 -> RID(1,0)' }
    ],
    output: [
      { cls: 'term-ok', text: "✓ Index 'idx_id' created on users(id)" },
      { cls: 'term-cyan', text: '┌─────────────────────────────────────────┐' },
      { cls: 'term-cyan', text: '│  Query Plan                             │' },
      { cls: 'term-cyan', text: '├─────────────────────────────────────────┤' },
      { cls: 'term-ok', text: '│  operation  →  INDEX_SCAN (idx_id)      │' },
      { cls: 'term-cmd', text: '│  table      →  users                    │' },
      { cls: 'term-cmd', text: '│  condition  →  id = 1                   │' },
      { cls: 'term-ok', text: '│  est. rows  →  ~1 of 1                  │' },
      { cls: 'term-cyan', text: '└─────────────────────────────────────────┘' }
    ],
    files: 'src/planner.rs · src/catalog.rs · src/btree.rs · src/storage.rs',
    what: 'Persists IndexMeta in Page 0 and builds an in-memory BTree<Vec<i64>> (t=32). planner::plan() queries get_usable_index_for_condition() so EXPLAIN matches DiskDatabase::select().'
  },
  {
    id: 'where-order',
    label: '5. WHERE + ORDER + LIMIT',
    sql: 'SELECT name FROM users WHERE id > 0 ORDER BY id DESC LIMIT 5;',
    stage: 'Scan + Sort + Truncate',
    wal: 'unchanged (read-only query)',
    buffer: [
      { page: 'P0 (Catalog)', status: 'clean', note: 'schema: [id, name]' },
      { page: 'P1 (TablePage)', status: 'clean', note: 'row [1, "alice"] matched' },
      { page: 'Sort Buffer', status: 'clean', note: 'ORDER BY id DESC' },
      { page: 'Limit', status: 'free', note: 'truncate(5)' }
    ],
    output: [
      { cls: 'term-cyan', text: '┌───────┐' },
      { cls: 'term-cyan', text: '│ name  │' },
      { cls: 'term-cyan', text: '├───────┤' },
      { cls: 'term-cmd', text: '│ alice │' },
      { cls: 'term-cyan', text: '└───────┘' },
      { cls: 'term-muted', text: '  • 1 row returned in 0.3ms (simulated)' }
    ],
    files: 'src/parser.rs · src/storage.rs (evaluate_where_static)',
    what: 'Evaluates id > 0, projects the name column, sorts in-memory by id DESC, and truncates to LIMIT 5.'
  },
  {
    id: 'update',
    label: '6. UPDATE row',
    sql: "UPDATE users SET name = 'alice_dev' WHERE id = 1;",
    stage: 'Heap Scan -> Replace Slot',
    wal: '[Update(users, name="alice_dev")][Checkpoint]',
    buffer: [
      { page: 'P1 (TablePage)', status: 'dirty', note: 'del slot 0 -> ins slot 1' },
      { page: 'P2 (DiskBTree)', status: 'dirty', note: '1 -> RID(1, 1)' },
      { page: 'P0 (Catalog)', status: 'clean', note: 'metadata updated' },
      { page: 'WAL', status: 'clean', note: 'synced + checkpointed' }
    ],
    output: [
      { cls: 'term-ok', text: '✓ 1 row updated' }
    ],
    files: 'src/storage.rs (DiskDatabase::update) · src/table_heap.rs',
    what: 'Honest detail: DiskDatabase::update() scans the heap and primary B-Tree, deletes slot 0, inserts the new row at slot 1, and updates DiskBTree 1 -> RecordId(1, 1).'
  },
  {
    id: 'join-error',
    label: '7. JOIN (Honest Error)',
    sql: 'SELECT * FROM users JOIN orders ON users.id = orders.user_id;',
    stage: 'Parser Rejection (No JOINs)',
    wal: 'none (aborted before execution)',
    buffer: [
      { page: 'P0..P2', status: 'free', note: 'untouched' },
      { page: 'Parser', status: 'dirty', note: 'unexpected token JOIN' },
      { page: 'Executor', status: 'free', note: 'never reached' },
      { page: 'WAL', status: 'free', note: 'never written' }
    ],
    output: [
      { cls: 'term-err', text: "✗ Parse error: unexpected token identifier 'JOIN' after table name" },
      { cls: 'term-muted', text: '  (JOINs are not implemented in rustdb v0.4.1)' }
    ],
    files: 'src/parser.rs · /limitations/',
    what: 'rustdb does not support JOINs, subqueries, GROUP BY, or aggregates. The parser rejects unexpected tokens after FROM <table> instead of guessing.'
  },
  {
    id: 'wal-crash',
    label: '8. Simulated WAL Crash',
    sql: "-- Crash before flush after: INSERT INTO users VALUES (2, 'bob');\n-- Reopening mydb.db triggers replay_wal()",
    stage: 'replay_wal() -> Flush -> Clear',
    wal: '[Checkpoint][Insert(2, "bob")] -> replayed & cleared',
    buffer: [
      { page: 'P0 (Catalog)', status: 'clean', note: 'next_row_id = 3' },
      { page: 'P1 (TablePage)', status: 'clean', note: 'alice + recovered bob' },
      { page: 'P2 (DiskBTree)', status: 'clean', note: '1->(1,0), 2->(1,1)' },
      { page: 'WAL', status: 'free', note: 'truncated to 0 bytes' }
    ],
    output: [
      { cls: 'term-warn', text: '⚠  WAL recovery in progress...' },
      { cls: 'term-warn', text: '⚠  replayed 1 operations successfully' },
      { cls: 'term-cyan', text: '┌────┬───────┐' },
      { cls: 'term-cyan', text: '│ id │ name  │' },
      { cls: 'term-cyan', text: '├────┼───────┤' },
      { cls: 'term-cmd', text: '│ 1  │ alice │' },
      { cls: 'term-cmd', text: '│ 2  │ bob   │' },
      { cls: 'term-cyan', text: '└────┴───────┘' }
    ],
    files: 'src/lib.rs (replay_wal) · src/wal.rs · src/main.rs',
    what: 'replay_wal() skips everything up to the last Checkpoint, replays the trailing Insert(2, "bob"), flushes dirty pages to mydb.db, and clears mydb.wal.'
  }
];
