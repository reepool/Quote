## 1. Canonical Summary Maintenance

- [x] 1.1 Add dry-run and apply database operations that recompute canonical scalar/report summaries from normalized decisions and instrument statuses while proving factor rows are unchanged
- [x] 1.2 Expose `refresh_summaries` through canonical storage maintenance and make normalized decision migration invoke the shared refresh path
- [x] 1.3 Add focused tests for complete, low-confidence, blocked, dry-run, and factor-preservation summary behavior

## 2. BSE Official Recent Evidence

- [x] 2.1 Extend the official exchange announcement provider and configuration for bounded BSE recent-market scans with nested-response normalization and local filters
- [x] 2.2 Add deterministic parsing for standard BSE equity-distribution implementation PDFs with source-isolated provenance and partial diagnostics
- [x] 2.3 Persist accepted BSE observations through the generic corporate-action storage boundary without modifying CNInfo, TDX, Sina/AkShare, or canonical factor rows
- [x] 2.4 Add provider, boundary-stop, filtering, parser, and source-isolation tests

## 3. Daily Orchestration

- [x] 3.1 Add a single bounded BSE official stage to the A-share corporate-action daily workflow with independent failure containment and explicit recent-window coverage reporting
- [x] 3.2 Preserve CNInfo SSE/SZSE routing, TDX all-market routing, and completed-session watermark semantics on non-trading-day runs
- [x] 3.3 Add orchestration tests for BSE success, failure, no-op, and non-trading-day watermark behavior

## 4. Validation And Delivery

- [x] 4.1 Validate canonical summary repair against a database copy and confirm canonical factor row identities and values do not change
- [x] 4.2 Run focused and regression tests plus strict OpenSpec validation
- [x] 4.3 Run `codex review --uncommitted`, assess findings for real bugs versus over-strict or unrelated suggestions, and resolve all confirmed issues
- [x] 4.4 Commit and push only this change's files and report the remaining next-trading-day production observation
