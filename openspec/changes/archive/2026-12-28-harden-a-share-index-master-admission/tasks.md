## 1. Admission Model And Fixtures

- [x] 1.1 Add focused fixtures for CNIndex rows with valid `szse_quote_code`, missing quote code, invalid quote code, duplicate internal identities, and stock/index collision candidates.
- [x] 1.2 Add focused fixtures for CSIndex full-list rows covering existing local quote identities, new quote-evidenced rows, and reference-only rows.
- [x] 1.3 Implement or extract reusable A-share index admission helpers for quote-capable, metadata-only, reference-only, evidence-only, handled-ambiguous, and unhandled-ambiguous outcomes.
- [x] 1.4 Add unit tests for CNIndex admission outcomes and CSIndex admission-gated outcomes.

## 2. Namespace And Write Protection

- [x] 2.1 Enforce stock `instrument_id` ownership protection when index governance prepares or saves instrument rows.
- [x] 2.2 Route CNIndex rows without valid SZSE quote codes to `.CNI` metadata-only or evidence-only identities.
- [x] 2.3 Ensure non-6-digit `.SZ` legacy index keys and same-code metadata-only legacy keys are deactivated from `tradable_only` daily universes.
- [x] 2.4 Add regression tests proving `000001.SZ` stock rows cannot be overwritten by index governance.

## 3. CSIndex Reference-Only Governance

- [x] 3.1 Replace the hard-coded `CSIndex full-list endpoint is not enabled; SSE/CSI master refresh is diagnostic-only` warning with CSIndex reference/admission-gated summary output.
- [x] 3.2 Use CSIndex full-list snapshots to enrich or verify existing SSE/CSI index identities without unconditional active-universe expansion.
- [x] 3.3 Add active admission only for CSIndex rows with local quote evidence, official recent quote evidence, configured whitelist admission, or trusted fallback quote evidence.
- [x] 3.4 Add tests proving CSIndex reference-only rows do not enter active/tradable daily quote universes.

## 4. Warning Classification And Reports

- [x] 4.1 Split index governance output into actionable warnings and normal governance summaries.
- [x] 4.2 Move handled ambiguous groups, metadata-only exclusions, invalid quote-code cleanup, and terminated/series-inferred skips out of warning text.
- [x] 4.3 Keep warnings for source failures, failed writes, unhandled ambiguous groups, and invalid/metadata-only/terminated rows that remain active after governance.
- [x] 4.4 Update structured JSON report and Telegram summary rendering with concise handled counts and samples.
- [x] 4.5 Add tests for daily report status when only handled index governance outcomes occur.

## 5. Documentation And Validation

- [x] 5.1 Update `docs/development/index_master_governance.md` with CSIndex reference-only semantics, namespace rules, warning classification, and stock protection.
- [x] 5.2 Update `docs/configuration/config_file.md` for any new or clarified index admission/report fields.
- [x] 5.3 Run focused unit tests for index governance, report rendering, and instrument write protection.
- [x] 5.4 Run OpenSpec validation for this change and capture any unrelated existing validation failures separately.
- [x] 5.5 Run a dry-run or local-data audit of current A-share index governance to confirm recurring daily warnings are downgraded only when outcomes are handled and excluded from the tradable universe.
