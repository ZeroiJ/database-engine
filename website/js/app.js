/**
 * Shared client utilities: theme toggle (dark default / light),
 * reduced-motion override, mobile nav drawer, and copy buttons.
 */
(function () {
  const THEME_KEY = 'rustdb_theme';
  const MOTION_KEY = 'rustdb_reduced_motion';

  const root = document.documentElement;
  const announcer = document.getElementById('live-announcer');

  function announce(msg) {
    if (!announcer) return;
    announcer.textContent = '';
    window.setTimeout(() => {
      announcer.textContent = msg;
    }, 20);
  }

  function applyTheme(theme) {
    root.setAttribute('data-theme', theme);
    try {
      localStorage.setItem(THEME_KEY, theme);
    } catch (_) {}
    document.querySelectorAll('[data-theme-toggle]').forEach((btn) => {
      const isLight = theme === 'light';
      btn.setAttribute('aria-pressed', String(isLight));
      const label = btn.querySelector('[data-theme-label]');
      if (label) {
        label.textContent = isLight ? 'Light' : 'Dark';
      }
      btn.setAttribute('aria-label', isLight ? 'Switch to dark mode' : 'Switch to light mode');
    });
  }

  function applyReducedMotion(reduced) {
    root.setAttribute('data-reduced-motion', String(reduced));
    try {
      localStorage.setItem(MOTION_KEY, String(reduced));
    } catch (_) {}
    document.querySelectorAll('[data-motion-toggle]').forEach((btn) => {
      btn.setAttribute('aria-pressed', String(reduced));
      const label = btn.querySelector('[data-motion-label]');
      if (label) {
        label.textContent = reduced ? 'Motion Off' : 'Motion On';
      }
      btn.setAttribute('aria-label', reduced ? 'Enable animations' : 'Reduce animations');
    });
    window.dispatchEvent(new CustomEvent('rustdb:motion-change', { detail: { reduced } }));
  }

  function isMotionReduced() {
    if (root.getAttribute('data-reduced-motion') === 'true') return true;
    return window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  }

  window.rustdbApp = {
    announce,
    isMotionReduced,
    escapeHtml(str) {
      return String(str)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
    }
  };

  // Initialize saved theme (dark default)
  let savedTheme = 'dark';
  try {
    const t = localStorage.getItem(THEME_KEY);
    if (t === 'light' || t === 'dark') savedTheme = t;
  } catch (_) {}
  applyTheme(savedTheme);

  // Initialize reduced motion
  const osReduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  let savedMotion = osReduced;
  try {
    const m = localStorage.getItem(MOTION_KEY);
    if (m === 'true') savedMotion = true;
    if (m === 'false') savedMotion = false;
  } catch (_) {}
  applyReducedMotion(savedMotion);

  document.querySelectorAll('[data-theme-toggle]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const next = root.getAttribute('data-theme') === 'light' ? 'dark' : 'light';
      applyTheme(next);
      announce(`Switched to ${next} theme.`);
    });
  });

  document.querySelectorAll('[data-motion-toggle]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const next = root.getAttribute('data-reduced-motion') !== 'true';
      applyReducedMotion(next);
      announce(next ? 'Reduced motion enabled.' : 'Animations enabled.');
    });
  });

  // Mobile Nav Drawer
  const menuBtn = document.getElementById('mobile-menu-toggle');
  const drawer = document.getElementById('mobile-nav-drawer');
  if (menuBtn && drawer) {
    const closeDrawer = (restoreFocus) => {
      drawer.hidden = true;
      menuBtn.setAttribute('aria-expanded', 'false');
      if (restoreFocus) menuBtn.focus();
    };

    menuBtn.addEventListener('click', () => {
      const opening = drawer.hidden;
      drawer.hidden = !opening;
      menuBtn.setAttribute('aria-expanded', String(opening));
      if (opening) {
        const firstLink = drawer.querySelector('a');
        if (firstLink) firstLink.focus();
      }
    });

    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape' && !drawer.hidden) {
        closeDrawer(true);
      }
    });

    drawer.querySelectorAll('a').forEach((link) => {
      link.addEventListener('click', () => closeDrawer(false));
    });
  }

  // Global Copy-to-Clipboard handlers
  document.addEventListener('click', async (e) => {
    const btn = e.target.closest('[data-copy-target], [data-copy-text]');
    if (!btn) return;

    let text = btn.getAttribute('data-copy-text') || '';
    const targetId = btn.getAttribute('data-copy-target');
    if (!text && targetId) {
      const el = document.getElementById(targetId);
      if (el) text = el.textContent.trim();
    }
    if (!text) return;

    try {
      await navigator.clipboard.writeText(text);
    } catch (_) {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      try {
        document.execCommand('copy');
      } catch (__) {}
      document.body.removeChild(ta);
    }

    const labelEl = btn.querySelector('[data-copy-label]') || btn;
    const prev = labelEl.textContent;
    btn.setAttribute('data-copied', 'true');
    labelEl.textContent = 'Copied';
    announce('Copied command to clipboard.');
    window.setTimeout(() => {
      btn.removeAttribute('data-copied');
      labelEl.textContent = prev;
    }, 1700);
  });

  // Smooth scroll entrance via WAAPI (elements remain visible by default)
  const revealCards = document.querySelectorAll('.reveal-card');
  if (revealCards.length && !isMotionReduced() && 'IntersectionObserver' in window && Element.prototype.animate) {
    const obs = new IntersectionObserver(
      (entries) => {
        entries.forEach((entry) => {
          if (entry.isIntersecting) {
            entry.target.animate(
              [
                { opacity: 0.15, transform: 'translateY(14px)' },
                { opacity: 1, transform: 'translateY(0)' }
              ],
              { duration: 320, easing: 'cubic-bezier(0.16, 1, 0.3, 1)' }
            );
            obs.unobserve(entry.target);
          }
        });
      },
      { threshold: 0.12 }
    );
    revealCards.forEach((el) => obs.observe(el));
  }
})();
