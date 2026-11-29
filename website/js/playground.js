/**
 * Curated simulated SQL trace playground controller.
 * Explicitly prevents pretending custom uncurated SQL executed in live Rust.
 */
(function () {
  const scenarios = window.RUSTDB_PLAYGROUND_SCENARIOS || [];
  const listEl = document.getElementById('pg-scenario-list');
  const sqlInput = document.getElementById('pg-sql-input');
  const runBtn = document.getElementById('pg-run-btn');
  const resetBtn = document.getElementById('pg-reset-btn');
  const outputEl = document.getElementById('pg-output');
  const noticeEl = document.getElementById('pg-custom-notice');

  const stageEl = document.getElementById('pg-stage');
  const walEl = document.getElementById('pg-wal');
  const bufferEl = document.getElementById('pg-buffer');
  const whatEl = document.getElementById('pg-what');
  const filesEl = document.getElementById('pg-files');

  if (!scenarios.length || !listEl || !sqlInput || !outputEl) return;

  let current = scenarios[0];

  function normalizeSql(s) {
    return s.trim().replace(/\s+/g, ' ').toLowerCase();
  }

  function renderScenarioResult(sc) {
    if (noticeEl) noticeEl.hidden = true;
    outputEl.innerHTML = '';
    const reduced = window.rustdbApp.isMotionReduced();
    sc.output.forEach((line, i) => {
      const span = document.createElement('span');
      span.className = `term-line ${line.cls || ''}`;
      span.textContent = line.text;
      if (!reduced) {
        span.classList.add('is-entering');
        outputEl.appendChild(span);
        window.setTimeout(() => span.classList.remove('is-entering'), 30 + i * 65);
      } else {
        outputEl.appendChild(span);
      }
    });

    if (stageEl) stageEl.textContent = sc.stage;
    if (walEl) walEl.textContent = sc.wal;
    if (whatEl) whatEl.textContent = sc.what;
    if (filesEl) filesEl.textContent = sc.files;

    if (bufferEl) {
      bufferEl.innerHTML = '';
      sc.buffer.forEach((slot) => {
        const div = document.createElement('div');
        const cls = slot.status === 'dirty' ? 'is-dirty' : slot.status === 'clean' ? 'is-clean' : '';
        div.className = `buffer-frame ${cls}`;
        div.innerHTML = `<strong>${window.rustdbApp.escapeHtml(slot.page)}</strong><br/><span style="color:var(--text-muted);">${window.rustdbApp.escapeHtml(slot.note)}</span>`;
        bufferEl.appendChild(div);
      });
    }
  }

  function selectScenario(sc) {
    current = sc;
    sqlInput.value = sc.sql;
    listEl.querySelectorAll('button').forEach((b) => {
      b.setAttribute('aria-pressed', String(b.getAttribute('data-pg-id') === sc.id));
    });
    renderScenarioResult(sc);
  }

  scenarios.forEach((sc, idx) => {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'pill-btn';
    btn.setAttribute('data-pg-id', sc.id);
    btn.setAttribute('aria-pressed', idx === 0 ? 'true' : 'false');
    btn.textContent = sc.label;
    btn.addEventListener('click', () => selectScenario(sc));
    listEl.appendChild(btn);
  });

  if (runBtn) {
    runBtn.addEventListener('click', () => {
      const typed = normalizeSql(sqlInput.value);
      const match = scenarios.find((s) => normalizeSql(s.sql) === typed);
      if (match) {
        selectScenario(match);
        window.rustdbApp.announce(`Simulated trace ran for ${match.label}`);
        return;
      }

      // Honest handling when user writes arbitrary custom SQL
      if (noticeEl) noticeEl.hidden = false;
      outputEl.innerHTML = `
        <span class="term-line term-warn">⚠ Simulated Playground Notice</span>
        <span class="term-line term-muted">  This browser page displays curated traces — it does not execute live Rust/WASM.</span>
        <span class="term-line term-cmd">  To run your exact SQL against real DiskDatabase:</span>
        <span class="term-line term-cyan">  cargo run --bin rustdb -- mydb.db --query "${window.rustdbApp.escapeHtml(sqlInput.value.trim().replace(/\n/g, ' '))}"</span>
      `;
      if (stageEl) stageEl.textContent = 'Uncurated custom query (not simulated)';
      if (whatEl) whatEl.textContent = 'Pick any of the 8 curated scenario buttons above to inspect an exact simulated trace, or run the Cargo CLI command shown in the output panel against a real .db file.';
      window.rustdbApp.announce('Custom SQL is not executed in browser; pick a curated scenario or run via Cargo CLI.');
    });
  }

  if (resetBtn) {
    resetBtn.addEventListener('click', () => selectScenario(scenarios[0]));
  }

  selectScenario(scenarios[0]);
})();
