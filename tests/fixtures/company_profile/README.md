# Company profile review owner hint fixtures

These gzip JSON files are **derived regression inputs from real 6.GU originals**,
not authoritative execution records, new semantic results, or replacements for
the original failure scores. A's unique authority archive remains authoritative.
The embedded original runtime paths identify the derivation source only; tests
never open them and must pass after that temporary runtime is removed.

Each fixture contains only its real `review_seed`, original response envelope(s)
with unchanged `choices[0].message.content` bytes when encoded as UTF-8, the frozen
expected quality review/findings, and the other original runtime record metadata
needed by the existing persistence test. The reviewed workpaper body and receipt
copies are omitted. No PDF, database, request/source corpus, or other company is
copied. Evidence inside the seed is the source packet required by the full review
owner's citation checks, not an additional copy of the full report.

| Fixture | Original responses | Gzip bytes | SHA-256 |
| --- | --- | ---: | --- |
| `review_owner_hint_jinhua_6gu.json.gz` | 锦华 003 | 64,078 | `14b1ca7e2e7e9e387a81af5e06328b526fa02206193f179bfc777d1dd7948cd9` |
| `review_owner_hint_tielong_6gu.json.gz` | 铁龙 003/004/005 | 84,376 | `2ca6b3b219b802f9e9c527d4957f1094646f8ee2b708f26e6920da05490d28b7` |

Embedded provenance records the original task/work IDs, checkpoint/record/receipt
file SHA-256 hashes and each original response content hash. The test pins the gzip
hashes, checks all content hashes against the saved review calls, and replays the
original full review owner without rewriting the source bytes or expected findings.
Compression uses compact UTF-8 JSON, gzip level 9 and `mtime=0`.

Only these test inputs are portable derivatives. In particular, there is still no
real 锦华 repair/final response or real repair of 铁龙 R32–R37 in the fixture;
controlled verdicts in the tests remain explicitly synthetic engineering checks.
