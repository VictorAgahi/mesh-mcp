# Review checklist: recurring defect classes

Seen repeatedly during 9.0 reviews. Check a diff against each before delivering it.

1. Secrets: placeholder defaults (`${K:default}`), credential-shaped names (hunter2-prod, Bearer_, postgres://u:pw@, tokens, `?token=`)
   must not reach graph, tool output, cache db/-wal/-shm, audit db. Use mesh_core member_consts::constant_is_a_name /
   name_is_printable and mask_placeholder_defaults. Key facts by RAW value, redact only at render. Grep CASE-INSENSITIVELY.
2. A bound or cap (depth, fan_out, per-file cap, time budget, 20k sites) must never present as a real result ("cut", "0 cycles",
   "no producer"): count it and say "not compared / search incomplete" in the output.
3. Brokers never join (FlowIndex::crosses_brokers); keep the broker qualifier on every row; unknown broker = heuristic.
4. "Not statically resolved" is not absence; dynamic/placeholder topics go to an unresolved class.
5. Paging/rendering: always at least one row per page, next offset from rows actually shown, never a pointer that does not advance.
6. Docs claims must match code (`python3 -I scripts/dev/drift.py` covers tool counts, paths, targets and limits). No "bounded by X" claim without a test.
7. Tests: expected values as literals, not derived from the constant under test; no `||` weak assertions; fixtures hand-written
   (never generated from tool output); negative decoys for every rule.
8. Heuristic extractors (decorator-only matches like `@task`) need an import/scope gate; same-name shadowing hides the client.
9. Extraction or shared-engine change: `make verify TARGET=<name> EXPECT=<hash>` (hash and totals in
   `scripts/golden/REFERENCE.md`); explain any delta item by item.
