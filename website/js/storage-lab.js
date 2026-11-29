/**
 * Interactive Storage Lab (/storage/):
 * 1. 4KB Page & Slot Allocator (Page 0 Catalog + TablePage)
 * 2. Animated DiskBTree Search Beam (row_id -> RecordId)
 * 3. Interactive WAL Crash & Replay Simulator (RUSTDBWL)
 */
(function () {
  // 1. 4KB Slotted Page Allocator
  const page1SlotsEl = document.getElementById('lab-p1-slots');
  const page3CardEl = document.getElementById('lab-p3-card');
  const page0MetaEl = document.getElementById('lab-p0-meta');
  const pageMsgEl = document.getElementById('lab-page-msg');
  const btnAlice = document.getElementById('lab-add-alice');
  const btnBob = document.getElementById('lab-add-bob');
  const btnOverflow = document.getElementById('lab-add-big');
  const btnPageReset = document.getElementById('lab-page-reset');

  if (page1SlotsEl && btnAlice && btnBob && btnOverflow && btnPageReset) {
    let rows = [];
    let overflowed = false;

    function renderPages() {
      page1SlotsEl.innerHTML = '';
      if (rows.length === 0) {
        page1SlotsEl.innerHTML = '<div style="font-family:var(--font-mono); font-size:0.78rem; color:var(--text-muted); padding:8px 0;">Empty TablePage (0 slots used of 4,096 bytes)</div>';
      } else {
        rows.forEach((r) => {
          const div = document.createElement('div');
          div.className = 'slot-row';
          div.innerHTML = `<span>slot ${r.slot}: [${r.id}, '${window.rustdbApp.escapeHtml(r.name)}']</span><span style="color:var(--text-muted);">RID(1, ${r.slot})</span>`;
          page1SlotsEl.appendChild(div);
        });
      }
      if (page3CardEl) page3CardEl.hidden = !overflowed;
      if (page0MetaEl) {
        page0MetaEl.textContent = `heap_first: 1, heap_last: ${overflowed ? 3 : 1}, next_row_id: ${rows.length + (overflowed ? 2 : 1)}`;
      }
    }

    btnAlice.addEventListener('click', () => {
      if (!rows.some((r) => r.id === 1)) {
        rows.push({ slot: rows.length, id: 1, name: 'alice' });
        if (pageMsgEl) pageMsgEl.textContent = "Inserted (1, 'alice') into Page 1 slot 0. Fits easily within 4,096 bytes.";
      }
      renderPages();
    });

    btnBob.addEventListener('click', () => {
      if (!rows.some((r) => r.id === 2)) {
        rows.push({ slot: rows.length, id: 2, name: 'bob' });
        if (pageMsgEl) pageMsgEl.textContent = "Inserted (2, 'bob') into Page 1. BTreeMap<u16, Row> tracks each slot.";
      }
      renderPages();
    });

    btnOverflow.addEventListener('click', () => {
      overflowed = true;
      if (pageMsgEl) {
        pageMsgEl.textContent = 'Page 1 returned "Page Full" (> 4,096 bytes), so TableHeap allocated Page 3 and linked Page 1.next_page_id = Some(3).';
      }
      renderPages();
    });

    btnPageReset.addEventListener('click', () => {
      rows = [];
      overflowed = false;
      if (pageMsgEl) pageMsgEl.textContent = 'Click a button above to watch rows land in 4KB pages.';
      renderPages();
    });

    renderPages();
  }

  // 2. Animated DiskBTree Search Beam
  const btRoot = document.getElementById('lab-bt-root');
  const btLeaf = document.getElementById('lab-bt-leaf');
  const btHeap = document.getElementById('lab-bt-heap');
  const btNote = document.getElementById('lab-bt-note');
  const btnSearch1 = document.getElementById('lab-bt-s1');
  const btnSearchSec = document.getElementById('lab-bt-sec');

  if (btRoot && btLeaf && btHeap && btnSearch1 && btnSearchSec) {
    let btTimers = [];
    function clearBtTimers() {
      btTimers.forEach((t) => window.clearTimeout(t));
      btTimers = [];
    }

    function resetBt() {
      clearBtTimers();
      [btRoot, btLeaf, btHeap].forEach((el) => el.classList.remove('is-lit'));
    }

    function runLookup(mode) {
      resetBt();
      const reduced = window.rustdbApp.isMotionReduced();
      if (mode === 'primary') {
        if (btNote) btNote.textContent = '1. Check DiskBTree Root (Page 2) -> 2. Match row_id 1 -> 3. Jump to Page 1 slot 0!';
        if (reduced) {
          [btRoot, btLeaf, btHeap].forEach((el) => el.classList.add('is-lit'));
          return;
        }
        btRoot.classList.add('is-lit');
        btTimers.push(window.setTimeout(() => btLeaf.classList.add('is-lit'), 420));
        btTimers.push(window.setTimeout(() => btHeap.classList.add('is-lit'), 840));
      } else {
        if (btNote) btNote.textContent = "Secondary Index (BTree<Vec<i64>> in RAM) maps name='alice' -> row_id 1 -> DiskBTree -> RecordId(1, 0)!";
        if (reduced) {
          [btRoot, btLeaf, btHeap].forEach((el) => el.classList.add('is-lit'));
          return;
        }
        btLeaf.classList.add('is-lit');
        btTimers.push(window.setTimeout(() => btRoot.classList.add('is-lit'), 420));
        btTimers.push(window.setTimeout(() => btHeap.classList.add('is-lit'), 840));
      }
    }

    btnSearch1.addEventListener('click', () => runLookup('primary'));
    btnSearchSec.addEventListener('click', () => runLookup('secondary'));
  }

  // 3. WAL Crash & Replay Simulator
  const walTapeEl = document.getElementById('lab-wal-tape');
  const walRamEl = document.getElementById('lab-wal-ram');
  const walDiskEl = document.getElementById('lab-wal-disk');
  const walMsgEl = document.getElementById('lab-wal-msg');
  const btnWalLog = document.getElementById('lab-wal-log');
  const btnWalCrash = document.getElementById('lab-wal-crash');
  const btnWalReplay = document.getElementById('lab-wal-replay');
  const btnWalReset = document.getElementById('lab-wal-reset');

  if (walTapeEl && btnWalLog && btnWalCrash && btnWalReplay && btnWalReset) {
    let walStage = 'clean'; // clean | logged | crashed | recovered

    function renderWalLab() {
      if (walStage === 'clean') {
        walTapeEl.innerHTML = `
          <div class="wal-frame"><strong>HEADER</strong><br/>RUSTDBWL · v1</div>
          <div class="wal-frame is-checkpoint"><strong>CHECKPOINT</strong><br/>(1, 'alice') flushed</div>
        `;
        if (walRamEl) walRamEl.textContent = "(1, 'alice') clean";
        if (walDiskEl) walDiskEl.textContent = "(1, 'alice') on Page 1";
        if (walMsgEl) walMsgEl.textContent = 'Steady state: mydb.db already contains alice.';
      } else if (walStage === 'logged') {
        walTapeEl.innerHTML = `
          <div class="wal-frame"><strong>HEADER</strong><br/>RUSTDBWL · v1</div>
          <div class="wal-frame is-checkpoint"><strong>CHECKPOINT</strong><br/>alice safe</div>
          <div class="wal-frame"><strong>INSERT (SYNCED)</strong><br/>(2, 'bob') in .wal</div>
        `;
        if (walRamEl) walRamEl.textContent = "DIRTY: (1, 'alice'), (2, 'bob')";
        if (walDiskEl) walDiskEl.textContent = "STALE: only (1, 'alice')";
        if (walMsgEl) walMsgEl.textContent = 'WalEntry::Insert synced to mydb.wal before flushing .db pages.';
      } else if (walStage === 'crashed') {
        walTapeEl.innerHTML = `
          <div class="wal-frame"><strong>HEADER</strong><br/>RUSTDBWL · v1</div>
          <div class="wal-frame is-checkpoint"><strong>CHECKPOINT</strong><br/>skip up to here</div>
          <div class="wal-frame is-crashed"><strong>UNCHECKPOINTED</strong><br/>(2, 'bob') waiting!</div>
        `;
        if (walRamEl) walRamEl.textContent = 'WIPED (process killed!)';
        if (walDiskEl) walDiskEl.textContent = "mydb.db still only has (1, 'alice')";
        if (walMsgEl) walMsgEl.textContent = 'Crash! RAM was lost before flush_all_pages(), but mydb.wal still holds bob.';
      } else if (walStage === 'recovered') {
        walTapeEl.innerHTML = `
          <div class="wal-frame is-replayed"><strong>REPLAYED &amp; CLEARED</strong><br/>mydb.wal truncated to 0B</div>
        `;
        if (walRamEl) walRamEl.textContent = "(1, 'alice'), (2, 'bob') clean";
        if (walDiskEl) walDiskEl.textContent = "RECOVERED: (1, 'alice'), (2, 'bob')";
        if (walMsgEl) walMsgEl.textContent = 'Restart ran replay_wal(): skipped up to Checkpoint, replayed (2, "bob"), flushed .db, cleared .wal!';
      }
    }

    btnWalLog.addEventListener('click', () => {
      walStage = 'logged';
      renderWalLab();
    });
    btnWalCrash.addEventListener('click', () => {
      walStage = 'crashed';
      renderWalLab();
    });
    btnWalReplay.addEventListener('click', () => {
      walStage = 'recovered';
      renderWalLab();
    });
    btnWalReset.addEventListener('click', () => {
      walStage = 'clean';
      renderWalLab();
    });

    renderWalLab();
  }
})();
