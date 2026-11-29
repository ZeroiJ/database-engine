/**
 * Architecture Map Inspector (/internals/) + Animated Trace A–D Scrubber (/traces/).
 * Supports progressive disclosure ("Show Rust details") and reduced motion.
 */
(function () {
  const components = window.RUSTDB_COMPONENTS || [];
  const traces = window.RUSTDB_TRACES || {};

  // 1. Architecture Map Inspector (/internals/)
  const archGrid = document.getElementById('arch-grid');
  const archInspector = document.getElementById('arch-inspector');
  if (archGrid && archInspector && components.length) {
    function renderInspector(comp) {
      archInspector.innerHTML = `
        <div style="display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:10px; margin-bottom:10px;">
          <div style="display:flex; align-items:center; gap:10px; flex-wrap:wrap;">
            <span class="sub-pill ${comp.badgeClass}">${window.rustdbApp.escapeHtml(comp.tag)}</span>
            <h3 style="margin:0;">${window.rustdbApp.escapeHtml(comp.name)}</h3>
          </div>
          <span class="file-pill">${window.rustdbApp.escapeHtml(comp.files)}</span>
        </div>
        <p style="margin-bottom:12px;">${window.rustdbApp.escapeHtml(comp.summary)}</p>
        <details class="rust-details">
          <summary>
            <span>Show Rust symbols &amp; honest caveats</span>
            <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><line x1="12" y1="5" x2="12" y2="19"></line><line x1="5" y1="12" x2="19" y2="12"></line></svg>
          </summary>
          <div class="rust-details-body" style="display:grid; gap:10px;">
            <div><strong>Key symbols:</strong> <code class="inline-code">${window.rustdbApp.escapeHtml(comp.symbols)}</code></div>
            <div><strong>Honest caveat:</strong> ${window.rustdbApp.escapeHtml(comp.caveat)}</div>
          </div>
        </details>
      `;
    }

    components.forEach((comp, idx) => {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'arch-node-btn';
      btn.setAttribute('aria-pressed', idx === 0 ? 'true' : 'false');
      btn.innerHTML = `
        <span class="sub-pill ${comp.badgeClass}">${window.rustdbApp.escapeHtml(comp.tag)}</span>
        <strong style="font-family:var(--font-display); font-size:1.05rem; color:var(--text-primary);">${window.rustdbApp.escapeHtml(comp.name)}</strong>
        <span style="font-family:var(--font-mono); font-size:0.74rem; color:var(--text-muted);">${window.rustdbApp.escapeHtml(comp.files)}</span>
      `;
      btn.addEventListener('click', () => {
        archGrid.querySelectorAll('button').forEach((b) => b.setAttribute('aria-pressed', 'false'));
        btn.setAttribute('aria-pressed', 'true');
        renderInspector(comp);
      });
      archGrid.appendChild(btn);
    });

    renderInspector(components[0]);
  }

  // 2. Animated Trace A–D Scrubber (/traces/)
  const traceTabs = document.getElementById('trace-tabs');
  const prevBtn = document.getElementById('trace-prev');
  const playBtn = document.getElementById('trace-play');
  const nextBtn = document.getElementById('trace-next');
  const speedBtns = document.querySelectorAll('[data-trace-speed]');
  const dotsWrap = document.getElementById('trace-dots');
  const stepCounter = document.getElementById('trace-step-counter');
  const traceSqlEl = document.getElementById('trace-sql');
  const traceTitleEl = document.getElementById('trace-step-title');
  const traceWhatEl = document.getElementById('trace-step-what');
  const traceFileEl = document.getElementById('trace-step-file');
  const traceMoveEl = document.getElementById('trace-step-move');
  const traceRamEl = document.getElementById('trace-state-ram');
  const traceWalEl = document.getElementById('trace-state-wal');
  const traceDiskEl = document.getElementById('trace-state-disk');
  const tracePanel = document.getElementById('trace-player-panel');

  if (!traceTabs || !prevBtn || !playBtn || !nextBtn) return;

  const traceKeys = ['create', 'insert', 'select', 'recovery'];
  let activeTraceId = 'create';
  let stepIdx = 0;
  let speed = 1;
  let playTimer = null;

  const svgNodeIds = ['tn-parser', 'tn-wal', 'tn-executor', 'tn-buffer', 'tn-catalog', 'tn-heap', 'tn-btree'];
  const svgPathIds = ['flow-parser-wal', 'flow-parser-buf', 'flow-wal-buf', 'flow-buf-cat', 'flow-buf-heap', 'flow-buf-btree'];

  function stopPlayback() {
    if (playTimer) {
      window.clearInterval(playTimer);
      playTimer = null;
    }
    playBtn.setAttribute('aria-pressed', 'false');
    playBtn.textContent = 'Play';
  }

  function startPlayback() {
    stopPlayback();
    playBtn.setAttribute('aria-pressed', 'true');
    playBtn.textContent = 'Pause';
    const intervalMs = Math.round(1800 / speed);
    playTimer = window.setInterval(() => {
      const tr = traces[activeTraceId];
      if (!tr) return;
      if (stepIdx < tr.steps.length - 1) {
        stepIdx += 1;
        renderStep();
      } else {
        stopPlayback();
      }
    }, intervalMs);
  }

  function renderDots(tr) {
    dotsWrap.innerHTML = '';
    tr.steps.forEach((_, i) => {
      const d = document.createElement('button');
      d.type = 'button';
      d.className = 'step-dot-btn';
      d.textContent = String(i + 1);
      d.setAttribute('aria-label', `Step ${i + 1}`);
      d.setAttribute('aria-current', i === stepIdx ? 'step' : 'false');
      d.addEventListener('click', () => {
        stopPlayback();
        stepIdx = i;
        renderStep();
      });
      dotsWrap.appendChild(d);
    });
  }

  function renderStep() {
    const tr = traces[activeTraceId];
    if (!tr) return;
    const step = tr.steps[stepIdx];
    if (!step) return;

    if (traceSqlEl) traceSqlEl.textContent = tr.sql;
    if (stepCounter) stepCounter.textContent = `Step ${stepIdx + 1} / ${tr.steps.length}`;
    if (traceTitleEl) traceTitleEl.textContent = step.title;
    if (traceWhatEl) traceWhatEl.textContent = step.what;
    if (traceFileEl) traceFileEl.textContent = step.file;
    if (traceMoveEl) traceMoveEl.textContent = step.movement;
    if (traceRamEl) traceRamEl.textContent = step.ram;
    if (traceWalEl) traceWalEl.textContent = step.wal;
    if (traceDiskEl) traceDiskEl.textContent = step.disk;

    prevBtn.disabled = stepIdx === 0;
    nextBtn.disabled = stepIdx === tr.steps.length - 1;

    dotsWrap.querySelectorAll('button').forEach((b, i) => {
      b.setAttribute('aria-current', i === stepIdx ? 'step' : 'false');
    });

    svgNodeIds.forEach((id) => {
      const el = document.getElementById(id);
      if (!el) return;
      const key = id.replace('tn-', '');
      const active = step.activeNodes.includes(key);
      el.classList.toggle('is-active', active);
      el.classList.toggle('is-dim', !active);
    });

    svgPathIds.forEach((id) => {
      const p = document.getElementById(id);
      if (!p) return;
      const active = step.activePath === id;
      p.setAttribute('stroke', active ? 'var(--brand-cobalt-fg)' : 'var(--border-strong)');
      p.setAttribute('stroke-width', active ? '3' : '1.8');
      p.classList.toggle('iso-flow-active', active && !window.rustdbApp.isMotionReduced());
    });
  }

  function selectTrace(key) {
    stopPlayback();
    activeTraceId = key;
    stepIdx = 0;
    traceTabs.querySelectorAll('button').forEach((btn) => {
      btn.setAttribute('aria-selected', String(btn.getAttribute('data-trace-id') === key));
    });
    renderDots(traces[key]);
    renderStep();
  }

  traceKeys.forEach((key) => {
    const tr = traces[key];
    if (!tr) return;
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'pill-btn';
    btn.setAttribute('role', 'tab');
    btn.setAttribute('data-trace-id', key);
    btn.setAttribute('aria-selected', String(key === activeTraceId));
    btn.textContent = tr.label;
    btn.addEventListener('click', () => selectTrace(key));
    traceTabs.appendChild(btn);
  });

  prevBtn.addEventListener('click', () => {
    stopPlayback();
    if (stepIdx > 0) {
      stepIdx -= 1;
      renderStep();
    }
  });

  nextBtn.addEventListener('click', () => {
    stopPlayback();
    const tr = traces[activeTraceId];
    if (tr && stepIdx < tr.steps.length - 1) {
      stepIdx += 1;
      renderStep();
    }
  });

  playBtn.addEventListener('click', () => {
    if (playTimer) {
      stopPlayback();
    } else {
      const tr = traces[activeTraceId];
      if (tr && stepIdx >= tr.steps.length - 1) {
        stepIdx = 0;
        renderStep();
      }
      startPlayback();
    }
  });

  speedBtns.forEach((btn) => {
    btn.addEventListener('click', () => {
      speed = Number(btn.getAttribute('data-trace-speed')) || 1;
      speedBtns.forEach((b) => b.setAttribute('aria-pressed', String(b === btn)));
      if (playTimer) startPlayback();
    });
  });

  if (tracePanel) {
    tracePanel.addEventListener('keydown', (e) => {
      if (e.key === 'ArrowLeft') prevBtn.click();
      if (e.key === 'ArrowRight') nextBtn.click();
    });
  }

  window.addEventListener('rustdb:motion-change', () => renderStep());
  selectTrace('create');
})();
