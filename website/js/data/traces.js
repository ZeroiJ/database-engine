/**
 * Architecture components + Animated Traces A–D data for /internals/.
 * Every module, constant, and file name maps directly to rustdb v0.4.1.
 */
window.RUSTDB_COMPONENTS = [
  {
    id: 'lexer',
    name: 'Lexer',
    badgeClass: 'sub-parser',
    tag: '[LEX]',
    files: 'src/lexer.rs',
    summary: 'Scans raw SQL text into typed Token variants (Create, Table, Insert, Select, Ident, Number, String, Equals, etc.), skipping -- line comments.',
    symbols: 'tokenize(&str) -> Vec<Token>, Token::UnsupportedOp',
    caveat: 'Only =, >, < operators are supported. Tokens like >=, <=, or != become UnsupportedOp and fail parsing cleanly.'
  },
  {
    id: 'parser',
    name: 'Parser',
    badgeClass: 'sub-parser',
    tag: '[AST]',
    files: 'src/parser.rs',
    summary: 'Recursive-descent parser turning Vec<Token> into Statement AST values (CreateTable, Insert, Select, Update, Delete, CreateIndex, DropIndex, Explain).',
    symbols: 'parse(Vec<Token>) -> Result<Statement, String>, WhereClause, ColumnDef, DataType',
    caveat: 'AND binds tighter than OR, but parenthesized grouping (...) in WHERE and multi-column UPDATE SET are not parsed.'
  },
  {
    id: 'planner',
    name: 'Query Planner',
    badgeClass: 'sub-exec',
    tag: '[PLAN]',
    files: 'src/planner.rs',
    summary: 'Builds EXPLAIN QueryPlan boxes (FULL_SCAN, INDEX_SCAN, INDEX_RANGE_SCAN) using the same index-eligibility check as DiskDatabase::select().',
    symbols: 'planner::plan(&Database, &Statement) -> Option<QueryPlan>',
    caveat: 'Only supports EXPLAIN SELECT. Compound AND/OR predicates and TEXT range queries (>, <) fall back honestly to FULL_SCAN.'
  },
  {
    id: 'executor',
    name: 'Executor, CLI & Server',
    badgeClass: 'sub-exec',
    tag: '[EXEC]',
    files: 'src/main.rs · src/server.rs · src/storage.rs',
    summary: 'Coordinates DiskDatabase operations, prints Unicode box tables in REPL/CLI, appends WAL entries before mutations, and serves TCP clients.',
    symbols: 'DiskDatabase, execute(), start() (TCP 7878)',
    caveat: 'rustdb-server wraps DiskDatabase in one global Arc<Mutex<Database>>. Separate processes opening the same .db file have no lock guard.'
  },
  {
    id: 'wal',
    name: 'Write-Ahead Log (WAL)',
    badgeClass: 'sub-wal',
    tag: '[WAL]',
    files: 'src/wal.rs · src/lib.rs',
    summary: 'Appends length-prefixed bincode WalEntry records to mydb.wal (magic RUSTDBWL v1) with file.sync_all() before data pages flush. Startup calls replay_wal().',
    symbols: 'wal::append(), wal::read(), wal::clear(), replay_wal()',
    caveat: 'Replays entries after the last WalEntry::Checkpoint. Covered by unit and CLI tests, but lacks per-record CRC checksums and power-loss fault injection.'
  },
  {
    id: 'buffer',
    name: 'Buffer Pool Manager',
    badgeClass: 'sub-buffer',
    tag: '[RAM]',
    files: 'src/buffer.rs · src/disk.rs',
    summary: 'Manages 1,024 in-memory 4KB frames (4 MB default), mapping PageId -> pool index, tracking pin_count & is_dirty, and evicting unpinned frames.',
    symbols: 'BufferPoolManager, fetch_page(), new_page(), unpin_page(), flush_all_pages()',
    caveat: 'Uses a VecDeque<usize> unpinned-frame queue for eviction (FIFO order over unpinned frames) and writes dirty pages via DiskManager.'
  },
  {
    id: 'catalog',
    name: 'Page 0 Catalog',
    badgeClass: 'sub-catalog',
    tag: '[P0]',
    files: 'src/catalog.rs',
    summary: 'Stores database directory on Page 0 with RDBCAT v2 header: TableMeta (columns, heap_first/last, index_root, next_row_id) and IndexMeta.',
    symbols: 'Catalog, CatalogData, TableMeta, IndexMeta, encode_catalog()',
    caveat: 'The entire serialized CatalogData must fit inside a single 4,096-byte Page 0, bounding max tables/columns/indexes.'
  },
  {
    id: 'heap_btree',
    name: 'TableHeap & DiskBTree',
    badgeClass: 'sub-heap',
    tag: '[HEAP/BTREE]',
    files: 'src/table_heap.rs · src/table_page.rs · src/disk_btree.rs · src/btree.rs',
    summary: 'TableHeap links 4KB TablePages (BTreeMap<u16, Row>) returning RecordId(page_id, slot_id). DiskBTree (MAX_KEYS=100) maps internal row_id -> RecordId on disk.',
    symbols: 'TableHeap, TablePage, DiskBTree, DiskBTreeNode, BTree<Vec<i64>>',
    caveat: 'DiskBTree indexes internal row_id, not SQL columns. Secondary indexes (BTree<Vec<i64>>, t=32) live in RAM and rebuild from heap on open().'
  }
];

window.RUSTDB_TRACES = {
  create: {
    id: 'create',
    label: 'Trace A: CREATE TABLE',
    sql: 'CREATE TABLE users (id INT, name TEXT);',
    subtitle: 'Allocates Page 1 (Heap) and Page 2 (DiskBTree root), then records TableMeta on Page 0.',
    steps: [
      {
        title: 'Lex & parse SQL statement',
        activeNodes: ['parser'],
        activePath: 'flow-parser-wal',
        file: 'src/lexer.rs · src/parser.rs',
        movement: 'SQL string -> Vec<Token> -> Statement::CreateTable',
        what: 'tokenize() splits CREATE TABLE users (id INT, name TEXT) into tokens, and parse() produces Statement::CreateTable with ColumnDef entries for id: Int and name: Text.',
        ram: 'Statement AST in memory; 0 dirty frames',
        wal: 'Empty (about to log CreateTable)',
        disk: 'Page 0: RDBCAT v2 (tables: [])'
      },
      {
        title: 'Append WalEntry::CreateTable to mydb.wal',
        activeNodes: ['wal'],
        activePath: 'flow-parser-wal',
        file: 'src/main.rs · src/wal.rs',
        movement: 'Statement::CreateTable -> [u32 len][bincode WalEntry] -> mydb.wal',
        what: 'Before touching any .db page, main.rs calls wal::append() to write RUSTDBWL v1 header + CreateTable record and calls file.sync_all().',
        ram: 'Statement ready for DiskDatabase::create_table()',
        wal: '[RUSTDBWL v1][CreateTable(users)] (synced)',
        disk: 'Page 0 unchanged on disk'
      },
      {
        title: 'Allocate Heap Page 1 & B-Tree Root Page 2',
        activeNodes: ['buffer', 'heap', 'btree'],
        activePath: 'flow-buf-heap',
        file: 'src/table_heap.rs · src/disk_btree.rs · src/buffer.rs',
        movement: 'BufferPoolManager::new_page() -> Page 1 (TablePage) & Page 2 (DiskBTreeNode)',
        what: 'TableHeap::new() allocates Page 1 as an empty TablePage (next_slot_id: 0, next_page_id: None). DiskDatabase then allocates Page 2 as an empty leaf DiskBTreeNode.',
        ram: 'Frame[1]=Page 1 (dirty), Frame[2]=Page 2 (dirty)',
        wal: '[CreateTable(users)]',
        disk: 'mydb.db not flushed yet'
      },
      {
        title: 'Write TableMeta to Page 0, flush & checkpoint',
        activeNodes: ['catalog', 'buffer', 'wal'],
        activePath: 'flow-buf-cat',
        file: 'src/catalog.rs · src/storage.rs',
        movement: 'TableMeta(heap: 1..1, index_root: 2, next_row_id: 1) -> Page 0 -> flush_all_pages()',
        what: 'Catalog::add_table() writes users metadata into Page 0, DiskDatabase::flush() writes Pages 0, 1, and 2 to mydb.db, and REPL appends WalEntry::Checkpoint (--query clears WAL).',
        ram: 'Frames 0, 1, 2 clean & unpinned',
        wal: '[CreateTable(users)][Checkpoint]',
        disk: 'mydb.db = 12 KB (Page 0 Catalog, Page 1 Heap, Page 2 B-Tree)'
      }
    ]
  },
  insert: {
    id: 'insert',
    label: 'Trace B: INSERT',
    sql: "INSERT INTO users VALUES (1, 'alice');",
    subtitle: 'Logs to WAL first, inserts row into Heap Page 1 slot 0, links row_id 1 -> RID(1, 0) in B-Tree Page 2.',
    steps: [
      {
        title: 'Lex & parse INSERT statement',
        activeNodes: ['parser'],
        activePath: 'flow-parser-wal',
        file: 'src/lexer.rs · src/parser.rs',
        movement: "SQL -> Statement::Insert { table: 'users', values: [Integer(1), Text('alice')] }",
        what: 'Lexer recognizes integer 1 and single-quoted string \'alice\'. Parser builds Statement::Insert.',
        ram: 'Statement::Insert in executor',
        wal: '[CreateTable][Checkpoint]',
        disk: 'Pages 0, 1, 2 (users has 0 rows)'
      },
      {
        title: 'Append WalEntry::Insert & sync_all()',
        activeNodes: ['wal'],
        activePath: 'flow-parser-wal',
        file: 'src/wal.rs',
        movement: "WalEntry::Insert('users', [1, 'alice']) -> mydb.wal",
        what: 'wal::append() serializes the Insert entry with bincode, prefixes its 4-byte LE length, writes to mydb.wal, and calls sync_all() so recovery is safe if power drops.',
        ram: 'WAL entry durable on disk',
        wal: '...[Checkpoint][Insert(users, 1, alice)] (synced)',
        disk: 'mydb.db still clean'
      },
      {
        title: 'Validate column count & types against Page 0',
        activeNodes: ['catalog'],
        activePath: 'flow-buf-cat',
        file: 'src/storage.rs (DiskDatabase::insert)',
        movement: 'Catalog::get_table("users") -> validate_type(1, INT) & validate_type("alice", TEXT)',
        what: 'Checks values.len() == 2 and verifies types match schema. Reads next_row_id = 1, heap_last_page_id = 1, and index_root_page_id = 2.',
        ram: 'row_id = 1 assigned',
        wal: '...[Insert(users, 1, alice)]',
        disk: 'Page 0 next_row_id = 1'
      },
      {
        title: 'Write row into TablePage (Page 1, slot 0)',
        activeNodes: ['buffer', 'heap'],
        activePath: 'flow-buf-heap',
        file: 'src/table_heap.rs · src/table_page.rs',
        movement: 'fetch_page(1) -> TablePage::insert_row -> RecordId { page_id: 1, slot_id: 0 }',
        what: 'BufferPoolManager pins Page 1. TablePage verifies serialized size <= 4096 bytes, inserts [1, "alice"] at slot 0, re-encodes Page 1, and marks it dirty.',
        ram: 'Page 1 dirty in Buffer Pool (pin=0)',
        wal: '...[Insert(users, 1, alice)]',
        disk: 'Disk Page 1 stale until flush'
      },
      {
        title: 'Insert row_id 1 -> RecordId(1, 0) into DiskBTree',
        activeNodes: ['buffer', 'btree'],
        activePath: 'flow-buf-btree',
        file: 'src/disk_btree.rs',
        movement: 'DiskBTree::insert(1, RecordId(1, 0)) -> Page 2 leaf node',
        what: 'Fetches Page 2 via BufferPoolManager, inserts key 1 with RecordId { page_id: 1, slot_id: 0 } in sorted order, encodes Page 2, and unpins dirty.',
        ram: 'Page 2 dirty: keys=[1], values=[RID(1,0)]',
        wal: '...[Insert(users, 1, alice)]',
        disk: 'Disk Page 2 stale until flush'
      },
      {
        title: 'Update Page 0 next_row_id = 2',
        activeNodes: ['catalog', 'buffer'],
        activePath: 'flow-buf-cat',
        file: 'src/catalog.rs',
        movement: 'users.next_row_id = 2 -> Catalog::save_in_pool()',
        what: 'Updates in-pool Page 0 metadata with next_row_id = 2 (and any updated heap_last_page_id / index_root_page_id).',
        ram: 'Pages 0, 1, 2 dirty in Buffer Pool',
        wal: '...[Insert(users, 1, alice)]',
        disk: 'Waiting for flush_all_pages()'
      },
      {
        title: 'Flush dirty pages & write WAL Checkpoint',
        activeNodes: ['buffer', 'wal'],
        activePath: 'flow-wal-buf',
        file: 'src/buffer.rs · src/main.rs',
        movement: 'flush_all_pages() -> mydb.db; WalEntry::Checkpoint -> mydb.wal',
        what: 'flush_all_pages() writes Pages 0, 1, and 2 to mydb.db. REPL appends WalEntry::Checkpoint so future restarts skip this Insert; --query clears mydb.wal.',
        ram: 'All frames clean',
        wal: '...[Insert(users, 1, alice)][Checkpoint]',
        disk: 'Page 0 (next_row_id=2), Page 1 (slot 0: alice), Page 2 (1->RID(1,0))'
      }
    ]
  },
  select: {
    id: 'select',
    label: 'Trace C: SELECT',
    sql: 'SELECT * FROM users;',
    subtitle: 'Reads Page 0 metadata and scans linked TablePages through BufferPoolManager (no WAL write).',
    steps: [
      {
        title: 'Lex & parse SELECT query',
        activeNodes: ['parser'],
        activePath: 'flow-parser-buf',
        file: 'src/lexer.rs · src/parser.rs',
        movement: "SQL -> Statement::Select { table: 'users', columns: ['*'], condition: None }",
        what: 'Parses SELECT * FROM users. Since it is read-only, main.rs skips wal::append().',
        ram: 'Statement::Select ready',
        wal: 'Untouched',
        disk: 'No writes'
      },
      {
        title: 'Read users TableMeta from Page 0 Catalog',
        activeNodes: ['catalog'],
        activePath: 'flow-buf-cat',
        file: 'src/catalog.rs · src/storage.rs',
        movement: "catalog.get_table('users') -> heap_first: 1, columns: [id, name]",
        what: 'Looks up users schema, verifies requested columns, and checks if a single-predicate secondary index applies (none here because there is no WHERE clause).',
        ram: 'TableMeta read from Catalog',
        wal: 'Untouched',
        disk: 'Page 0 already loaded'
      },
      {
        title: 'Scan TableHeap Page 1 via BufferPoolManager',
        activeNodes: ['buffer', 'heap'],
        activePath: 'flow-buf-heap',
        file: 'src/table_heap.rs · src/buffer.rs',
        movement: 'TableHeap::scan() -> fetch_page(1) -> decode TablePage -> [(RID(1,0), [1, "alice"])]',
        what: 'Walks the linked list starting at heap_first_page_id (1). BufferPoolManager serves Page 1 from RAM if cached or reads 4096 bytes from DiskManager.',
        ram: 'Page 1 pinned during decode, then unpinned clean',
        wal: 'Untouched',
        disk: 'Read-only (cache hit or 4KB read)'
      },
      {
        title: 'Evaluate WHERE / ORDER BY / LIMIT (honest note)',
        activeNodes: ['executor'],
        activePath: 'flow-buf-heap',
        file: 'src/storage.rs (DiskDatabase::select)',
        movement: 'Filter -> Sort -> Truncate -> Vec<Row>',
        what: 'Evaluates predicates (none), ORDER BY (none), and LIMIT (none). Honest architecture note: DiskBTree maps row_id -> RecordId, so WHERE id = 1 also full-scans unless you run CREATE INDEX idx_id ON users (id).',
        ram: 'Result vector: [[Integer(1), Text("alice")]]',
        wal: 'Untouched',
        disk: 'Read-only'
      },
      {
        title: 'Format & print Unicode box table',
        activeNodes: ['executor'],
        activePath: 'flow-parser-buf',
        file: 'src/main.rs (format_table)',
        movement: 'Vec<Row> -> ┌────┬───────┐ stdout',
        what: 'Renders the colored box table showing (1, alice) and timing summary.',
        ram: 'Done',
        wal: 'Untouched',
        disk: 'Clean'
      }
    ]
  },
  recovery: {
    id: 'recovery',
    label: 'Trace D: Crash Recovery',
    sql: '-- Crash after WalEntry::Insert(2, \'bob\') before flush()',
    subtitle: 'Restart detects mydb.wal, replays entries after the last Checkpoint, flushes .db, and clears .wal.',
    steps: [
      {
        title: 'Uncheckpointed INSERT appended before crash',
        activeNodes: ['wal'],
        activePath: 'flow-parser-wal',
        file: 'src/wal.rs',
        movement: "WalEntry::Insert('users', [2, 'bob']) -> mydb.wal + sync_all()",
        what: 'Before running insert(), rustdb synced (2, "bob") into mydb.wal. Page 1 in RAM was mutated (or not yet), and the process crashed before flush_all_pages() + Checkpoint.',
        ram: 'Process terminated (RAM lost!)',
        wal: '...[Checkpoint][Insert(users, 2, bob)]  <-- NO Checkpoint!',
        disk: 'mydb.db only contains (1, alice)'
      },
      {
        title: 'Restart opens mydb.db (Page 0 + secondary indexes)',
        activeNodes: ['catalog', 'buffer'],
        activePath: 'flow-buf-cat',
        file: 'src/storage.rs (DiskDatabase::open)',
        movement: 'DiskDatabase::open("mydb.db") -> Catalog::load(Page 0) -> load_persisted_indexes()',
        what: 'On startup, DiskDatabase::open() reads Page 0 from mydb.db and rebuilds any persisted secondary indexes from the committed heap pages.',
        ram: 'BufferPool initialized with committed .db state',
        wal: 'mydb.wal exists on disk -> triggers recovery',
        disk: 'mydb.db has only (1, alice)'
      },
      {
        title: 'Scan mydb.wal after last Checkpoint',
        activeNodes: ['wal'],
        activePath: 'flow-wal-buf',
        file: 'src/lib.rs (replay_wal) · src/wal.rs',
        movement: 'wal::read() -> rposition(Checkpoint) -> slice [Insert(2, "bob")]',
        what: 'replay_wal() reads RUSTDBWL v1 entries, locates the final WalEntry::Checkpoint, and skips everything before it so (1, alice) is never duplicated. Corrupt trailing bytes are skipped with a stderr warning.',
        ram: '1 trailing entry queued for replay',
        wal: 'Scan pointer sits right after last Checkpoint',
        disk: 'Still waiting for replay'
      },
      {
        title: 'Replay operation into Heap & DiskBTree',
        activeNodes: ['executor', 'heap', 'btree'],
        activePath: 'flow-buf-heap',
        file: 'src/lib.rs · src/table_heap.rs · src/disk_btree.rs',
        movement: "db.insert('users', [2, 'bob']) -> Page 1 slot 1 & DiskBTree 2 -> RID(1,1)",
        what: 'replay_wal() executes each trailing WalEntry chronologically, allocating slot 1 on Page 1 and inserting row_id 2 into DiskBTree Page 2.',
        ram: 'Pages 0, 1, 2 dirty with recovered row (2, bob)',
        wal: 'Replayed 1 operation',
        disk: 'Not yet flushed'
      },
      {
        title: 'Flush mydb.db & truncate mydb.wal',
        activeNodes: ['buffer', 'wal'],
        activePath: 'flow-wal-buf',
        file: 'src/main.rs · src/wal.rs (wal::clear)',
        movement: 'db.flush() -> mydb.db; wal::clear() -> empty mydb.wal',
        what: 'Prints "⚠ replayed 1 operations successfully", flushes recovered pages to mydb.db, and clears mydb.wal. Caveat: covered by unit/CLI tests, but WAL lacks CRC32 checksums and power-loss fault injection.',
        ram: 'Clean & ready for queries',
        wal: '0 bytes (cleared)',
        disk: 'mydb.db recovered: [(1, alice), (2, bob)]'
      }
    ]
  }
};
