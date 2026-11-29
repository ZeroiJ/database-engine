/**
 * Landing Workbench Controller + Live SQL Token Strip animator.
 * Keeps information light, progressive, and animated smoothly.
 */
(function () {
  const SCENARIOS = {
    create: {
      sql: 'CREATE TABLE users (id INT, name TEXT);',
      tokens: ['CREATE', 'TABLE', 'users', '(', 'id INT', ',', 'name TEXT', ')'],
      note: 'Creates a 4KB row page, a B-Tree root page, and saves users in Page 0.',
      file: 'src/catalog.rs',
      repl: [
        { cls: 'term-cmd', text: 'db> CREATE TABLE users (id INT, name TEXT);' },
        { cls: 'term-ok', text: "✓ Table 'users' created" }
      ],
      state: {
        dbSize: '12 KB',
        walSize: 'Ckpt (v1)',
        p0: 'users(P1..P1, P2, next=1)',
        p1: 'empty TablePage (0 rows)',
        p2: 'empty leaf DiskBTreeNode',
        wal: '[CreateTable][Checkpoint]'
      },
      points: [
        { x: 131, y: 66, mod: 'iso-mod-parser', path: 'path-parser-wal', file: 'src/parser.rs', tok: 0 },
        { x: 495, y: 66, mod: 'iso-mod-wal', path: 'path-wal-buf', file: 'src/wal.rs', tok: 2 },
        { x: 320, y: 166, mod: 'iso-mod-buffer', path: 'path-buf-cat', file: 'src/buffer.rs', tok: 4 },
        { x: 114, y: 276, mod: 'iso-mod-catalog', path: 'path-buf-cat', file: 'src/catalog.rs', tok: 6 }
      ]
    },
    insert: {
      sql: "INSERT INTO users VALUES (1, 'alice');",
      tokens: ['INSERT', 'INTO', 'users', 'VALUES', '(', '1', ',', "'alice'", ')'],
      note: "Logs to WAL first, places (1, 'alice') in Page 1 slot 0, and maps row_id 1 in B-Tree Page 2.",
      file: 'src/table_heap.rs',
      repl: [
        { cls: 'term-cmd', text: "db> INSERT INTO users VALUES (1, 'alice');" },
        { cls: 'term-ok', text: '✓ row inserted (id: 1)' }
      ],
      state: {
        dbSize: '12 KB',
        walSize: 'Ckpt (v1)',
        p0: 'users.next_row_id = 2',
        p1: "slot 0 => [1, 'alice']",
        p2: 'key 1 -> RecordId(1, 0)',
        wal: '[Insert(1,alice)][Ckpt]'
      },
      points: [
        { x: 131, y: 66, mod: 'iso-mod-parser', path: 'path-parser-wal', file: 'src/parser.rs', tok: 0 },
        { x: 495, y: 66, mod: 'iso-mod-wal', path: 'path-wal-buf', file: 'src/wal.rs', tok: 2 },
        { x: 320, y: 166, mod: 'iso-mod-buffer', path: 'path-buf-heap', file: 'src/buffer.rs', tok: 5 },
        { x: 320, y: 286, mod: 'iso-mod-heap', path: 'path-buf-btree', file: 'src/table_heap.rs', tok: 7 },
        { x: 526, y: 276, mod: 'iso-mod-btree', path: 'path-buf-btree', file: 'src/disk_btree.rs', tok: 7 }
      ]
    },
    select: {
      sql: 'SELECT * FROM users;',
      tokens: ['SELECT', '*', 'FROM', 'users', ';'],
      note: 'Checks Page 0 for where users lives, then reads Page 1 directly through the RAM cache.',
      file: 'src/storage.rs',
      repl: [
        { cls: 'term-cmd', text: 'db> SELECT * FROM users;' },
        { cls: 'term-cyan', text: '┌────┬───────┐' },
        { cls: 'term-cyan', text: '│ id │ name  │  ->  1 | alice' },
        { cls: 'term-cyan', text: '└────┴───────┘' }
      ],
      state: {
        dbSize: '12 KB',
        walSize: '0 writes',
        p0: 'heap_first = 1',
        p1: 'scanned slot 0 (cached)',
        p2: 'bypassed (full scan)',
        wal: 'untouched'
      },
      points: [
        { x: 131, y: 66, mod: 'iso-mod-parser', path: 'path-parser-buf', file: 'src/parser.rs', tok: 0 },
        { x: 320, y: 166, mod: 'iso-mod-buffer', path: 'path-buf-cat', file: 'src/buffer.rs', tok: 1 },
        { x: 114, y: 276, mod: 'iso-mod-catalog', path: 'path-buf-heap', file: 'src/catalog.rs', tok: 3 },
        { x: 320, y: 286, mod: 'iso-mod-heap', path: 'path-buf-heap', file: 'src/table_heap.rs', tok: 3 }
      ]
    }
  };

  const buttons = document.querySelectorAll('[data-hero-op]');
  const packet = document.getElementById('hero-packet');
  const sqlEl = document.getElementById('hero-step-sql');
  const noteEl = document.getElementById('hero-step-note');
  const fileEl = document.getElementById('hero-step-file');
  const replOutEl = document.getElementById('wb-repl-out');
  const tokStripEl = document.getElementById('wb-token-strip');

  const dbSizeEl = document.getElementById('wb-db-size');
  const walSizeEl = document.getElementById('wb-wal-size');
  const p0El = document.getElementById('wb-p0');
  const p1El = document.getElementById('wb-p1');
  const p2El = document.getElementById('wb-p2');
  const walEl = document.getElementById('wb-wal');

  if (!packet || !buttons.length) return;

  const allModules = ['iso-mod-parser', 'iso-mod-wal', 'iso-mod-buffer', 'iso-mod-catalog', 'iso-mod-heap', 'iso-mod-btree'];
  const allPaths = ['path-parser-wal', 'path-parser-buf', 'path-wal-buf', 'path-buf-cat', 'path-buf-heap', 'path-buf-btree'];

  let currentOp = 'create';
  let stepIdx = 0;
  let timerId = null;

  function renderTokens(sc, litIdx) {
    if (!tokStripEl) return;
    tokStripEl.innerHTML = '';
    sc.tokens.forEach((t, i) => {
      const span = document.createElement('span');
      span.className = 'tok-chip' + (i <= litIdx ? ' is-lit' : '');
      span.textContent = t;
      tokStripEl.appendChild(span);
    });
  }

  function highlightScenarioPoint(scenario, idx) {
    const pt = scenario.points[idx % scenario.points.length];
    allModules.forEach((id) => {
      const el = document.getElementById(id);
      if (!el) return;
      const involved = scenario.points.some((p) => p.mod === id);
      el.style.opacity = pt.mod === id ? '1' : involved ? '0.88' : '0.42';
    });
    allPaths.forEach((id) => {
      const el = document.getElementById(id);
      if (!el) return;
      const active = pt.path === id;
      el.classList.toggle('iso-flow-active', active && !window.rustdbApp.isMotionReduced());
      el.setAttribute('stroke', active ? 'var(--brand-cobalt)' : 'var(--border-strong)');
      el.setAttribute('stroke-width', active ? '3' : '1.8');
    });

    packet.setAttribute('transform', `translate(${pt.x}, ${pt.y})`);
    if (fileEl) fileEl.textContent = pt.file;
    renderTokens(scenario, pt.tok);
  }

  function setScenario(op) {
    currentOp = op;
    stepIdx = 0;
    const sc = SCENARIOS[op];
    buttons.forEach((b) => b.setAttribute('aria-pressed', String(b.getAttribute('data-hero-op') === op)));
    if (sqlEl) sqlEl.textContent = sc.sql;
    if (noteEl) noteEl.textContent = sc.note;

    if (replOutEl) {
      replOutEl.innerHTML = sc.repl
        .map((l) => `<span class="term-line ${l.cls}">${window.rustdbApp.escapeHtml(l.text)}</span>`)
        .join('');
    }
    if (dbSizeEl) dbSizeEl.textContent = sc.state.dbSize;
    if (walSizeEl) walSizeEl.textContent = sc.state.walSize;
    if (p0El) p0El.textContent = sc.state.p0;
    if (p1El) p1El.textContent = sc.state.p1;
    if (p2El) p2El.textContent = sc.state.p2;
    if (walEl) walEl.textContent = sc.state.wal;

    if (window.rustdbApp.isMotionReduced()) {
      highlightScenarioPoint(sc, sc.points.length - 1);
      stopLoop();
      return;
    }

    highlightScenarioPoint(sc, 0);
    restartLoop();
  }

  function stopLoop() {
    if (timerId) {
      window.clearInterval(timerId);
      timerId = null;
    }
  }

  function restartLoop() {
    stopLoop();
    if (window.rustdbApp.isMotionReduced()) return;
    timerId = window.setInterval(() => {
      const sc = SCENARIOS[currentOp];
      stepIdx = (stepIdx + 1) % sc.points.length;
      highlightScenarioPoint(sc, stepIdx);
    }, 1150);
  }

  buttons.forEach((btn) => {
    btn.addEventListener('click', () => {
      const op = btn.getAttribute('data-hero-op');
      if (SCENARIOS[op]) setScenario(op);
    });
  });

  window.addEventListener('rustdb:motion-change', () => {
    setScenario(currentOp);
  });

  setScenario('create');
})();
