/**
 * Single editable data source for the /limitations/ status matrix.
 * Edit `status` ('works' | 'partial' | 'verify' | 'missing' | 'planned')
 * and `message` as rustdb evolves. Verified against v0.4.1 (main).
 */
window.RUSTDB_LIMITATIONS = [
  {
    area: 'Basic SQL CRUD',
    status: 'works',
    message: 'CREATE TABLE, INSERT, SELECT, UPDATE, and DELETE work across DiskDatabase (.db + .wal).',
    evidence: 'src/storage.rs · tests/cli_integration.rs'
  },
  {
    area: 'Data Types (INT, FLOAT, TEXT, BOOLEAN)',
    status: 'works',
    message: 'Four column types supported with type validation on INSERT and UPDATE (plus INT -> FLOAT coercion). No NULL, DATE, or BLOB.',
    evidence: 'src/parser.rs · src/storage.rs'
  },
  {
    area: 'JOINs',
    status: 'missing',
    message: 'Not supported. Queries select from a single table only.',
    evidence: 'src/parser.rs (Statement::Select)'
  },
  {
    area: 'Advanced SQL (GROUP BY, Aggregates, Subqueries, DROP TABLE)',
    status: 'missing',
    message: 'No GROUP BY, HAVING, COUNT/SUM/AVG/MIN/MAX, DISTINCT, UNION, subqueries, FOREIGN KEY, UNIQUE, DROP TABLE, or ALTER TABLE SQL.',
    evidence: 'README.md · src/parser.rs'
  },
  {
    area: 'WHERE Clauses & Operators',
    status: 'partial',
    message: 'Supports =, >, < with AND and OR (AND binds tighter). No !=, <>, >=, <=, LIKE, IN, BETWEEN, IS NULL, or parentheses (...).',
    evidence: 'src/lexer.rs · src/parser.rs'
  },
  {
    area: 'Secondary Index Persistence & SELECT',
    status: 'partial',
    message: 'IndexMeta is persisted on Page 0 (RDBCAT v2) and rebuilt into RAM BTree<Vec<i64>> (t=32) on open(). SELECT uses indexes for single-predicate = and numeric >/<; TEXT indexes use SipHash so >/< falls back to FULL_SCAN.',
    evidence: 'src/catalog.rs · src/storage.rs (DiskDatabase::select)'
  },
  {
    area: 'UPDATE & DELETE Index Execution',
    status: 'partial',
    message: 'Unlike SELECT, DiskDatabase::update() and delete() still scan TableHeap + DiskBTree inorder() to match predicates, then update secondary indexes.',
    evidence: 'src/storage.rs (lines 1321–1491)'
  },
  {
    area: 'EXPLAIN Planner Alignment',
    status: 'works',
    message: 'planner::plan() calls DiskDatabase::get_usable_index_for_condition() so EXPLAIN matches SELECT behavior. EXPLAIN only supports SELECT.',
    evidence: 'src/planner.rs (test_explain_matches_executor_scan_strategy)'
  },
  {
    area: 'WAL Crash Recovery',
    status: 'partial',
    message: 'RUSTDBWL v1 logs mutations with sync_all() and replays entries after the last Checkpoint on startup. Covered by unit + CLI tests, but lacks per-record CRC checksums and power-loss fault injection.',
    evidence: 'src/wal.rs · src/lib.rs · tests/cli_integration.rs'
  },
  {
    area: 'SQL Transactions (BEGIN / COMMIT / ROLLBACK)',
    status: 'missing',
    message: 'No multi-statement transactions or rollback. Each statement auto-flushes in REPL/CLI.',
    evidence: 'src/main.rs · src/server.rs'
  },
  {
    area: 'Concurrency & File Locking',
    status: 'partial',
    message: 'rustdb-server uses one global Arc<Mutex<DiskDatabase>> across TCP client threads. Standalone processes have zero OS file locks on .db files.',
    evidence: 'src/server.rs'
  },
  {
    area: '4KB Page & Single-Page Catalog Ceiling',
    status: 'partial',
    message: 'Page 0 CatalogData and every single serialized row must each fit within 4,096 bytes. Dropped/deleted pages are not reclaimed and .db files do not shrink.',
    evidence: 'src/catalog.rs · src/table_page.rs · src/disk.rs'
  },
  {
    area: 'Production Readiness',
    status: 'missing',
    message: 'Educational and experimental systems project. Great for learning database internals; do not store critical data.',
    evidence: 'README.md'
  },
  {
    area: 'Planned: WAL Checksums, Page Reclamation & >= / != Ops',
    status: 'planned',
    message: 'Next clean engineering wins: CRC32 on WAL records, free-page list for deleted rows/tables, >= / <= / != operators, and index-aware DiskDatabase::update/delete.',
    evidence: 'Roadmap'
  }
];
