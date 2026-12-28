## 1. BaoStock Factor Semantics

- [x] 1.1 Add full-history BaoStock cumulative-factor normalization and derive single-event factors from adjacent cumulative values.
- [x] 1.2 Add focused BaoStock tests for baselines, multiple events, bounded windows, invalid values, and protocol field semantics.

## 2. Trading-Session Reconciliation

- [x] 2.1 Refactor XDXR completeness reconciliation to derive comparable reference event factors from cumulative history.
- [x] 2.2 Implement deterministic exact-date and bounded trading-session one-to-one matching with factor tolerance and conflict classification.
- [x] 2.3 Preserve compatibility aliases while returning precise counters and bounded evidence samples.

## 3. Scheduler Reporting

- [x] 3.1 Update completeness gates so explained shifted matches do not cause partial status and unresolved reference evidence or factor conflicts do.
- [x] 3.2 Update manual-task and Telegram diagnostics to distinguish reference factor changes from corporate-action events.

## 4. Verification

- [x] 4.1 Add or update focused reconciliation and scheduler tests covering exact, shifted, conflicting, unmatched, and unavailable evidence.
- [x] 4.2 Run focused tests, compile checks, diff checks, and strict OpenSpec validation.
- [x] 4.3 Run a read-only full-market audit against the current database and document how the previous 605/4,128 mismatches are reclassified.
