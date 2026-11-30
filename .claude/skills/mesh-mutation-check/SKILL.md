---
name: mesh-mutation-check
description: Prove a new test guards its rule by breaking the rule with make mutate (KILLED or SURVIVED, file always restored). Use for security, extraction and reload rules, 3-5 mutants per ticket.
---

# mesh-mutation-check

A test that still passes when its rule is switched off guards nothing. `make mutate` switches the rule off, runs the targeted
test in the dev profile (4-30 s, not a 3-minute release rebuild) and says KILLED (test failed: good) or SURVIVED (add or fix the test).

## Command
```
make mutate FILE=crates/mesh-core/src/crawler.rs SED='s/follow_links\(false\)/follow_links(true)/' \
  CRATE=mesh-core TEST=lib FILTER=crawler
```
- `FILE` must be committed and clean (the script refuses a dirty file, so the restore is exact): commit the test and the rule first.
- `SED` is a `sed -E` script; on macOS use `\(` `\)` for literal parentheses, `[0-9]+` not `\d`. Escape `/`, `*`, `|`.
- `TEST` = integration binary name, or `lib` (default) for unit tests; `FILTER` = test name substring.
- Exit codes: 0 KILLED, 1 SURVIVED, 2 refused or the sed changed nothing, 3 BROKEN (the mutant does not compile: pick another).
- The file is restored on every exit path, including Ctrl-C. `git -C <wt> status -s` must be clean afterwards: check it.

## How many and where
- 3-5 mutants per ticket, no more: only for security rules (jail, secrets, redaction), extraction gates (import/scope gate, literal-only names),
  caps and reload rules. Not for formatting, docs or plumbing.
- Typical mutants: delete a guard (`s/if !is_safe\(x\)/if is_safe(x)/`), flip a comparison, widen a cap, drop the broker qualifier,
  remove a negative-decoy exclusion, turn a literal-only match into any-name.
- SURVIVED is a finding: write the missing assertion (expected value as a literal, plus a decoy), rerun until KILLED.
- Report the count: "mutants: 4 applied, 4 KILLED" (list file and sed, one line each).
