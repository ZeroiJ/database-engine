# `rustdb` Website Design Specification — Spacious 8-Page Animated Edition (Deliverables 1–7)

> **Target Product:** `rustdb` (`database-engine` v0.4.1, Rust Edition 2024)  
> **Core Example Across All Pages:** `mydb.db` &rarr; `users(id INT, name TEXT)` &rarr; `(1, 'alice')`  
> **Visual Architecture:** `drayhq.com`-inspired Swiss hairline minimalism (`#0A0A0A` dark default / `#FFFFFF` light toggle, `#1612F8` electric cobalt accent, `Geist` for website UI/headings + `JetBrains Mono` for code/SQL/nav) paired with **spacious single-topic pages**, **interactive SVG animations**, and **progressive disclosure** (*plain English first, Rust details on click*).

---

## Deliverable 1: Visual Direction
- **Information Density Rule:** Max **one primary learning concept per viewport**. Heavy technical blocks and `src/*.rs` struct names tuck inside `<details class="rust-details">` progressive disclosure toggles so beginners see clear concepts + animations immediately while builders can inspect exact Rust symbols on demand.
- **Color Palette:** Obsidian `#0A0A0A` dark default + crisp `#FFFFFF` light mode, `#1612F8` electric cobalt accents/ribbons/closing bands, and restrained subsystem accents strictly inside animated diagrams & `[TAG]` pills.

---

## Deliverable 2: Sitemap (8 Spacious Pages) & Learning Flow

```text
/                    -> Landing: Hero + 3-pane Workbench + 3-beat animated row journey + CTA
/learn/              -> Interactive Terminal Story: 6-step REPL walkthrough + visual DB preview
/cookbook/           -> SQL Cookbook & Errors: REPL dot commands, SQL syntax, TCP server, common errors
/internals/          -> Architecture Overview: Clickable 8-module source map + links to labs
/traces/             -> Animated Traces A–D: Dedicated full-width step scrubber & SVG packet flow
/storage/            -> Interactive Storage Lab: Live 4KB Page Slot, DiskBTree Lookup & WAL Crash Animators
/playground/         -> Simulated Query Explorer: Curated scenarios + honest simulated banner
/limitations/        -> Honest Status Ledger: Editable status matrix + Safe vs Do Not Trust + Roadmap
```

```mermaid
flowchart LR
    Home["/ Landing<br/>3-Beat Row Story + Workbench"]
    Learn["/learn<br/>6-Step REPL Walkthrough"]
    Cook["/cookbook<br/>SQL Recipes + Errors"]
    Arch["/internals<br/>8-Module Architecture Map"]
    Traces["/traces<br/>Animated Traces A–D"]
    Storage["/storage<br/>4KB / B-Tree / WAL Labs"]
    Play["/playground<br/>Simulated Explorer"]
    Limits["/limitations<br/>Honest Matrix"]

    Home --> Learn --> Cook
    Home --> Arch --> Traces --> Storage
    Cook --> Play --> Limits
    Storage --> Play
```

---

## Deliverable 3: Low-Fi Wireframes (Spacious Layout Pattern)

1. **`/` Landing:** Centered editorial hero -> 3-pane Interactive Workbench over `#1612F8` barcode ribbon -> **3-beat animated journey** (`SQL` -> `4KB Page` -> `WAL`, 1 sentence each) -> `#1612F8` Quickstart closing band. (4 beats total; no cramped text walls!)
2. **`/learn/`:** Banner -> 6-step REPL terminal + live animated DB preview card + plain-English *"What happened"* + collapsible *"Show Rust internals (`src/*.rs`)"* -> Link card to `/cookbook/`.
3. **`/cookbook/`:** Banner -> REPL dot commands hairline grid -> 4 SQL Cookbook tiles -> TCP Server + Common Errors grid.
4. **`/internals/`:** Banner -> 8-module clickable Architecture Grid + Plain-English Inspector (with collapsible Rust symbols) -> 2 large visual entry cards to `/traces/` and `/storage/`.
5. **`/traces/`:** Banner -> Full-width Trace A–D Selector + Scrubber (`Prev` / `Play` / `Next` / `0.5x–2x`) -> Large animated 2D SVG flow diagram + synced RAM/WAL/Disk cards + collapsible Rust details.
6. **`/storage/`:** Banner -> 3 spacious interactive labs stacked with generous vertical air:
   - **Lab 1: 4KB Slotted Page Animator** (buttons: `Insert (1, 'alice')`, `Insert (2, 'bob')`, `Overflow > 4096B`)
   - **Lab 2: DiskBTree Lookup Animator** (buttons: `Search row_id = 1`, `Search row_id = 2`, `Secondary Index vs Full Scan`)
   - **Lab 3: WAL Crash & Replay Simulator** (buttons: `1. Log Mutation`, `2. Simulate Crash!`, `3. Restart & replay_wal()`, `Reset`)
7. **`/playground/`:** Honesty banner -> 8 scenario chips -> Split SQL Editor + Output vs Inside the Engine.
8. **`/limitations/`:** Filter chips -> Data-driven matrix (`website/js/data/limitations.js`) -> Safe vs Don't Trust.

---

## Deliverables 4–7: Animations, Components & Copy Rules

### New Interactive Animations Added
| Component | Trigger | Visual Motion | Reduced-Motion Fallback |
|-----------|---------|---------------|-------------------------|
| **Hero SQL Tokenizer Strip** | Auto/scenario switch | Highlights SQL tokens (`CREATE`, `users`, `(1, 'alice')`) before packet travels down isometric bus | Static highlighted token pills |
| **3-Beat Landing Cards** | IntersectionObserver scroll reveal | Subtle `12px -> 0` fade-up (`320ms`, staggered `80ms`) | Renders immediately at `opacity: 1` |
| **4KB Page Slot Allocator (`/storage/`)** | Click `Insert` or `Overflow` | New row chip scales/slides into Page 1 slot (`280ms`); overflow triggers animated Page 1 -> Page 2 pointer arrow | Instant slot render + clear status label |
| **DiskBTree Search Beam (`/storage/`)** | Click `Search row_id` | Sequential step highlight (`Root Node` -> `Key Match` -> `RecordId(1, 0)` -> `Heap Slot 0`) (`450ms`/hop) | Highlights full path simultaneously with step badge |
| **WAL Crash & Replay (`/storage/`)** | Click `Log`, `Crash`, `Replay` | Append slides new frame onto tape; Crash flashes RAM clear; Replay animates frame re-applying from after last `Checkpoint` | Clear static crash/recovered state badges |
| **Progressive Disclosure (`<details class="rust-details">`)** | Click `Show Rust details` | Smooth open with rotating `+` icon | Instant expand |
