## 1. Business Integration

- [x] 1.1 Add a focused DataManager helper that persists source-neutral announcement scan state and selected audit rows through existing ResearchStorage APIs.
- [x] 1.2 Integrate write-mode special-action discovery with generic scan-state and selected-announcement audit persistence while keeping dry runs side-effect free.
- [x] 1.3 Surface governance persistence errors in workflow diagnostics without changing existing command parameters or domain-table contracts.

## 2. Verification

- [x] 2.1 Add tests for audit identity, selection reasons, ingestion lineage, scan diagnostics, and idempotent persistence calls.
- [x] 2.2 Add tests proving dry runs do not persist and incomplete scans do not imply a successful governed result.
- [x] 2.3 Run focused announcement and corporate-action tests plus the legacy-residue gate.
- [x] 2.4 Review the final diff for unrelated changes, duplicated business persistence, and compatibility regressions.
