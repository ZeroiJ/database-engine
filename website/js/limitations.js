/**
 * Renders and filters the editable Limitations Matrix on /limitations/.
 */
(function () {
  const items = window.RUSTDB_LIMITATIONS || [];
  const tbody = document.getElementById('limits-tbody');
  const filterBar = document.getElementById('limits-filters');
  const countsEl = document.getElementById('limits-counts');
  if (!tbody || !filterBar) return;

  const STATUS_META = {
    works: { label: 'Works', cls: 'status-works', icon: '<path d="M20 6L9 17l-5-5"></path>' },
    partial: { label: 'Partial', cls: 'status-partial', icon: '<circle cx="12" cy="12" r="9"></circle><path d="M12 7v5l3 2"></path>' },
    verify: { label: 'Verify', cls: 'status-verify', icon: '<circle cx="11" cy="11" r="7"></circle><line x1="21" y1="21" x2="16.65" y2="16.65"></line>' },
    missing: { label: 'Missing', cls: 'status-missing', icon: '<line x1="18" y1="6" x2="6" y2="18"></line><line x1="6" y1="6" x2="18" y2="18"></line>' },
    planned: { label: 'Planned', cls: 'status-planned', icon: '<polygon points="12 2 19 21 12 17 5 21 12 2"></polygon>' }
  };

  function badgeHtml(status) {
    const m = STATUS_META[status] || STATUS_META.verify;
    return `
      <span class="status-badge ${m.cls}">
        <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${m.icon}</svg>
        <span>${m.label}</span>
      </span>
    `;
  }

  let activeFilter = 'all';

  function renderTable() {
    const filtered = activeFilter === 'all' ? items : items.filter((it) => it.status === activeFilter);
    tbody.innerHTML = '';
    filtered.forEach((it) => {
      const tr = document.createElement('tr');
      tr.innerHTML = `
        <td data-label="Area"><strong>${window.rustdbApp.escapeHtml(it.area)}</strong></td>
        <td data-label="Status">${badgeHtml(it.status)}</td>
        <td data-label="Current Reality">${window.rustdbApp.escapeHtml(it.message)}</td>
        <td data-label="Source / Evidence"><span class="file-pill">${window.rustdbApp.escapeHtml(it.evidence)}</span></td>
      `;
      tbody.appendChild(tr);
    });
    if (countsEl) {
      countsEl.textContent = `Showing ${filtered.length} of ${items.length} tracked areas`;
    }
  }

  const filterDefs = [
    { key: 'all', label: `All (${items.length})` },
    { key: 'works', label: `Works (${items.filter((i) => i.status === 'works').length})` },
    { key: 'partial', label: `Partial (${items.filter((i) => i.status === 'partial').length})` },
    { key: 'missing', label: `Missing (${items.filter((i) => i.status === 'missing').length})` },
    { key: 'planned', label: `Planned (${items.filter((i) => i.status === 'planned').length})` }
  ];

  filterDefs.forEach((f) => {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'pill-btn';
    btn.setAttribute('aria-pressed', String(f.key === 'all'));
    btn.textContent = f.label;
    btn.addEventListener('click', () => {
      activeFilter = f.key;
      filterBar.querySelectorAll('button').forEach((b) => b.setAttribute('aria-pressed', String(b === btn)));
      renderTable();
    });
    filterBar.appendChild(btn);
  });

  renderTable();
})();
