/**
 * Interactive 6-step REPL & state controller for /learn/.
 */
(function () {
  const steps = window.RUSTDB_LEARN_STEPS || [];
  const listEl = document.getElementById('learn-step-list');
  const titleEl = document.getElementById('learn-term-title');
  const outputEl = document.getElementById('learn-term-output');
  const copyBtn = document.getElementById('learn-copy-btn');
  const replayBtn = document.getElementById('learn-replay-btn');

  const dbEl = document.getElementById('learn-state-db');
  const walEl = document.getElementById('learn-state-wal');
  const rowsEl = document.getElementById('learn-state-rows');
  const whatEl = document.getElementById('learn-what-happened');
  const caveatEl = document.getElementById('learn-caveat');
  const sourceEl = document.getElementById('learn-source-file');

  if (!steps.length || !listEl || !outputEl) return;

  let activeIdx = 0;
  let lineTimers = [];

  function clearLineTimers() {
    lineTimers.forEach((t) => window.clearTimeout(t));
    lineTimers = [];
  }

  function renderTerminalLines(lines, animate) {
    clearLineTimers();
    outputEl.innerHTML = '';
    const reduced = !animate || window.rustdbApp.isMotionReduced();

    lines.forEach((line, idx) => {
      const span = document.createElement('span');
      span.className = `term-line ${line.cls || ''}`;
      span.textContent = line.text;
      if (!reduced) {
        span.classList.add('is-entering');
        outputEl.appendChild(span);
        const t = window.setTimeout(() => {
          span.classList.remove('is-entering');
        }, 20 + idx * 55);
        lineTimers.push(t);
      } else {
        outputEl.appendChild(span);
      }
    });
  }

  function selectStep(idx, animate) {
    activeIdx = idx;
    const step = steps[idx];
    if (!step) return;

    listEl.querySelectorAll('button').forEach((btn, i) => {
      btn.setAttribute('aria-current', i === idx ? 'step' : 'false');
    });

    if (titleEl) titleEl.textContent = `Step ${idx + 1} · ${step.title}`;
    if (copyBtn) copyBtn.setAttribute('data-copy-text', step.command);
    if (dbEl) dbEl.textContent = step.state.db;
    if (walEl) walEl.textContent = step.state.wal;
    if (rowsEl) rowsEl.textContent = step.state.rows;
    if (whatEl) whatEl.textContent = step.what;
    if (caveatEl) caveatEl.textContent = step.caveat;
    if (sourceEl) sourceEl.textContent = step.source;

    renderTerminalLines(step.lines, animate);
  }

  steps.forEach((step, idx) => {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'step-item-btn';
    btn.setAttribute('role', 'tab');
    btn.setAttribute('aria-current', idx === 0 ? 'step' : 'false');
    btn.innerHTML = `
      <span class="step-num">${idx + 1}</span>
      <span>
        <strong style="display:block; font-size:0.95rem;">${window.rustdbApp.escapeHtml(step.title)}</strong>
        <span style="display:block; font-size:0.8rem; color:var(--text-muted);">${window.rustdbApp.escapeHtml(step.shortDesc)}</span>
      </span>
    `;
    btn.addEventListener('click', () => selectStep(idx, true));
    listEl.appendChild(btn);
  });

  if (replayBtn) {
    replayBtn.addEventListener('click', () => selectStep(activeIdx, true));
  }

  selectStep(0, true);
})();
