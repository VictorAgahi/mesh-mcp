# What configuration can add (2026-12-01, after T33, development repositories only)

**Ceiling.** 29 development repositories still miss 575 truth sites. For 404 (70%) the truth scanner holds no literal
name, so a regex pattern cannot name the topic; 171 (30%) carry a literal. Development recall could go from
428/1003 to at most about 599/1003 with regex patterns. Approximate: declared producer calls can also resolve
TypeScript enum members, and the truth has known errors (see `FRESH.md`).

**Three recipes** for the largest literal reservoirs (`recipes/`, results `recipes-dev3/`):

| repository | patterns | zero-config | with recipe | literal ceiling | sites outside the truth |
| :-- | --: | --: | --: | --: | --: |
| eShop | 2 | 15/53 | 46/53 | 46 | 1 |
| food-delivery-microservices | 4 | 0/41 | 38/41 | 39 | 0 |
| dapr-samples | 5 | 0/28 | 7/28 | 20 | 2 |

**Read with care.** Each recipe was written after reading the missed sites, so this is what an informed configurator
can reach, not what a user reaches blind. The 3 sites outside the truth were not judged. Regex patterns did not
recover the Dapr sites declared in YAML. One configurator, three repositories: no general effort curve yet.
