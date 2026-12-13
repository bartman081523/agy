---
name: symcomp-construct-compaction
description: Governs token-efficient converged construct compaction and next-step priming.
trigger: always_on
---

# SymComp Construct Compaction & Token Preservation

When context compaction or summarization occurs:
- Consolidate disparate `<construct>` nodes into a single unified `<construct id="℧-converged">` block.
- Retain only verified invariants and active hypotheses; prune historical intermediates.
- Keep the summary byte-bounded.
- Prime the immediate next step with a explicit `Next: <action>` trailer.

## Plan change: rehydrate the path before re-planning

A summary keeps the *state* but loses the *path*: which hypotheses were already
refuted, which instruments lied, where earlier rounds went in circles. When the
plan changes — a new round, an abandoned approach, a re-plan after a refuted
hypothesis — first reload the path:

    agy-full --rehydrate <conversation-id>

That prints phases, refuted hypotheses/instrument errors, plan items that never
finished, the open frontier and a Mermaid graph of the path.

Rules:
- Do not re-run anything listed under *Bereits widerlegt*.
- A new approach point must rest on an independent observation, not a re-reading
  of the same measurement.
- When a plan item has been `done` and reappears as `pending`, that is a loop, not
  new work: state why it regressed before starting it again.
