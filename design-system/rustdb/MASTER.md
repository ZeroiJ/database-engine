# Design System Master File — `rustdb` (Swiss Architectural Edition)

> **Global Source of Truth** inspired by the crisp editorial minimalism and `#1612F8` electric-cobalt architectural grid of `drayhq.com`, tailored for `rustdb` (`database-engine` v0.4.1).

---

**Project:** `rustdb` (`database-engine` v0.4.1)  
**Design Dials:** Variance 7/10 (Swiss Hairline Grid + Centered App Window) | Motion 5/10 (Crisp Mechanical Transitions) | Density 5/10 (Editorial Air + Dense Schematics)

---

## 1. Color Tokens

### Dark Default ("Obsidian Ink")

| Token | Hex | Role |
|-------|-----|------|
| `--bg-canvas` | `#0A0A0A` | Primary page canvas (true deep obsidian) |
| `--bg-surface` | `#111113` | Grid cells, panels, app-window body |
| `--bg-elevated` | `#18181B` | Hover surfaces, active cells, control bars |
| `--bg-inset` | `#0E0E10` | Recessed diagram cavities, sidebar panes |
| `--bg-terminal` | `#070709` | Terminal & SQL code cavities |
| `--border-subtle` | `#242429` | 1px architectural hairline grid dividers |
| `--border-strong` | `#3B3B44` | Active module outlines, segmented borders |
| `--text-primary` | `#FAFAFA` | Headlines, active labels, terminal text |
| `--text-secondary` | `#B4B4BE` | Body copy, muted editorial sub-clauses |
| `--text-muted` | `#80808C` | Monospace metadata, captions, source tags |
| `--brand-cobalt` | `#1612F8` | Signature electric cobalt (pixel ribbon, closing band, active step highlight) |
| `--brand-cobalt-fg` | `#818CF8` | High-contrast cobalt-indigo text/links on dark surfaces |
| `--brand-rust` | `#F97316` | Restrained Rust oxide highlight (CLI/WAL active packet) |
| `--cta-primary-bg` | `#FAFAFA` | Crisp primary button fill on dark |
| `--cta-primary-fg` | `#0A0A0A` | Crisp primary button text on dark |

### Light Mode ("Drafting Paper")

| Token | Hex | Role |
|-------|-----|------|
| `--bg-canvas` | `#FFFFFF` | Crisp white Swiss canvas |
| `--bg-surface` | `#F7F7F8` | Subtle neutral grid cells (`#F5F5F5`–`#F7F7F8`) |
| `--bg-elevated` | `#EFEFF2` | Active tabs, hover surfaces |
| `--bg-inset` | `#F2F2F4` | Window sidebars & schematic wells |
| `--bg-terminal` | `#0B0C10` | High-contrast dark terminal frame |
| `--border-subtle` | `#E4E4E7` | Crisp 1px architectural grid lines |
| `--border-strong` | `#A1A1AA` | Active outlines |
| `--text-primary` | `#0A0A0A` | Sharp black headings & UI text |
| `--text-secondary` | `#44444D` | Editorial body copy |
| `--text-muted` | `#686873` | Monospace tags & secondary labels |
| `--brand-cobalt` | `#1612F8` | Signature electric cobalt (pixel strips, closing section, primary accent) |
| `--brand-cobalt-fg` | `#1612F8` | Cobalt links/accents on white (`~8.2:1` contrast) |
| `--brand-rust` | `#C2410C` | Restrained Rust oxide highlight |
| `--cta-primary-bg` | `#0A0A0A` | Signature black button (`6px` radius) |
| `--cta-primary-fg` | `#FFFFFF` | White button label |

### Restrained Subsystem Accents (Diagrams, Tags & Trace Steps Only)

Used solely on `1px`-bordered diagram nodes, `[TAG]` chips, and trace markers — keeping the surrounding page typography & grids crisp monochrome + `#1612F8`.

| Subsystem | Dark Accent | Light Accent | Source |
|-----------|-------------|--------------|--------|
| Lexer & Parser | `#38BDF8` | `#0369A1` | `src/lexer.rs`, `src/parser.rs` |
| Catalog (Page 0) | `#A78BFA` | `#6D28D9` | `src/catalog.rs` |
| WAL (`RUSTDBWL`) | `#FBBF24` | `#B45309` | `src/wal.rs`, `src/lib.rs` |
| Buffer Pool (`1024`) | `#34D399` | `#047857` | `src/buffer.rs` |
| Table Heap / Pages | `#FB7185` | `#BE123C` | `src/table_heap.rs`, `src/table_page.rs` |
| Disk B-Tree (`MAX_KEYS=100`) | `#60A5FA` | `#1D4ED8` | `src/disk_btree.rs` |
| Executor & Planner | `#2DD4BF` | `#0F766E` | `src/main.rs`, `src/planner.rs` |

---

## 2. Typography Pairing (`Geist` + `JetBrains Mono`)

- **Display & UI Font:** `Geist` (weights `400`, `500`, `600`, `700`; tight tracking `-0.03em` and regular/medium `400–500` weight on editorial headings like `drayhq.com`)
- **Monospace / Code / Nav:** `JetBrains Mono` (weights `400`, `500`, `600`, `700`; SQL queries, ASCII tables, hex offsets, `src/*.rs` pills, and uppercase tracked `0.7rem` header cells)

```css
@import url('https://fonts.googleapis.com/css2?family=Geist:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600;700&display=swap');
```

---

## 3. Structural Rules

- **Header:** Full-width `56px` bar, `1px` bottom border, right-aligned cells separated by vertical `1px` hairline borders (`Theme | Motion | Learn | Internals | Playground | Limits | GitHub`).
- **Grid Philosophy:** Prefer contiguous `1px` hairline-bordered bento grids (`gap: 1px; background: var(--border-subtle)`) over floating drop-shadowed cards.
- **Radius Discipline:** `0px` on outer architectural grids/header cells; `6px` on primary CTA buttons (matching `drayhq.com`); `10px` on the centerpiece interactive app-window mockup & terminals.
- **Accessibility & Motion:** High-contrast text (`>= 4.5:1`), `2px` `#1612F8` / `#38BDF8` keyboard focus rings, `44px` minimum interactive hit targets, icons paired with text labels, and full static fallback under `@media (prefers-reduced-motion: reduce)` and `data-reduced-motion="true"`.
