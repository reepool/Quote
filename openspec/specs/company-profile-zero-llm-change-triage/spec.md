# company-profile-zero-llm-change-triage Specification

## Purpose
TBD - created by archiving change add-company-profile-pit-reads-lifecycle-and-triage. Update Purpose after archive.
## Requirements
### Requirement: Deterministic 0-LLM multi-source change triage engine (`ChangeTriageEngine`)
The system SHALL provide a deterministic, read-only, 0-LLM `ChangeTriageEngine` (`research/company_profile/change_triage.py`, policy `annual_change_triage.v1`) that evaluates six local signal dimensions (`identity_and_industry`, `control_changes`, `financial_mutations`, `periodic_asset_events`, `pdf_structure_diff`, and `baseline_health`) from `quotes.db`, `research.db`, `financials.db`, local PDF artifacts, and the read index, outputting an auditable `ChangeTriageReport` that routes each company to `Mode R0 / R1 / I1 / F1 / F2 / L0` with zero underestimation bias.

#### Scenario: Restructuring and shell-swap signals route to Tier 3 (`Mode F2`) without underestimation
- **WHEN** a company exhibits Shenwan Level-1 industry change, control change combined with industry/revenue jump, extreme revenue/asset structural reset (`rev_yoy >= 150%` or `<= -60%` with asset doubling/halving), revenue table overlap `< 0.35`, or non-negated restructuring disclosures ("重大资产重组" / "重大资产置换" / "借壳" / "反向收购")
- **THEN** `ChangeTriageEngine` assigns `change_tier="tier_3_regime_reset"` and `planned_update_mode="F2"` with explicit signal evidence and NEVER routes the company to `I1`

#### Scenario: Structural business changes route to Tier 2 (`Mode F1`)
- **WHEN** a company exhibits Shenwan Level-2/3 industry change, control change without full industry switch, significant financial mutation (`|rev_yoy| >= 50%`, asset/intangible growth `>= 40%`, or gross margin shift `>= 10pp`), PDF TOC Jaccard `< 0.70`, revenue table overlap `< 0.75`, non-negated M&A/divestiture phrases, or ≥2 open core gaps on its prior baseline
- **THEN** `ChangeTriageEngine` assigns `change_tier="tier_2_structural"` and `planned_update_mode="F1"`

#### Scenario: Boilerplate "不适用" negation guard suppresses false-positive restructuring/M&A alerts
- **WHEN** a company's annual report PDF contains standard template headings such as "重大资产和股权出售 □适用 ☑不适用" or "报告期内重大资产重组情况：不适用" while all other dimensions are routine
- **THEN** `ChangeTriageEngine` detects the adjacent negation marker, suppresses the false trigger (recording `negated_boilerplate_hits`), and keeps the company in `tier_1_routine` (`Mode I1`)

#### Scenario: Async financial-lag degradation never treats missing financials as calm
- **WHEN** `financials.db` has not yet ingested the target fiscal year's annual row for a company
- **THEN** `ChangeTriageEngine` records `financial_mutations` with `status="unavailable"` (never raising a hard error and never treating missing financials as zero YoY change), relies on PDF structure diff when available, and conservatively escalates to `Mode F1` if PDF structure diff is also unavailable

#### Scenario: Same-year revisions, missing/unhealthy baselines, and delisted/ambiguous/missing assets route accurately
- **WHEN** evaluating companies with: (a) same-year `variant='correction'` / `replacement` vs existing reviewed snapshot, (b) missing prior baseline (new IPO or unprofiled) or unhealthy prior baseline (`review_status` incomplete or `core_complete=False`), or (c) delisted / missing PDF / `decision_state='ambiguous'` / `withdrawn_without_replacement`
- **THEN** `ChangeTriageEngine` routes (a) to `tier_4_revision` (`R0`/`R1`/`F1`), (b) to `initial`/`tier_3_regime_reset` (`F2`), and (c) to `lifecycle_only` (`L0`)

### Requirement: Batch `triage_only` 0-LLM distribution reporting and delisted-backfill parameter
The system SHALL extend `run_company_profile_annual_batch` (`research/company_profile/batch_runner.py` / `batch_candidates.py` / `batch_service.py`) to accept `update_strategy` (`"auto"` [default] | `"triage_only"`) and `include_delisted_backfill` (`False` [default] | `True`), keeping `manual_only=true` and zero automatic scheduled LLM triggers.

#### Scenario: Full-market or subset `triage_only` run produces 0-LLM distribution report and Telegram-safe card
- **WHEN** `run_company_profile_annual_batch(fiscal_year=2025, update_strategy="triage_only", dry_run=True)` is invoked
- **THEN** the service executes zero LLM calls, mutates zero V3 JSON files, evaluates `ChangeTriageEngine` across the target universe, writes `triage_summary` (counts by `planned_update_mode` `R0/R1/I1/F1/F2/L0`, counts by `change_tier`, non-ST vs ST breakdown, and `degraded_financial_count`) into `batch_progress.json` and the return payload, and formats a Telegram legacy-Markdown-safe summary card (with `` `ST/*ST` `` and snake_case identifiers inside backticks)

#### Scenario: Explicit `include_delisted_backfill=True` includes delisted stocks with valid local PDFs
- **WHEN** `discover_batch_candidates(fiscal_year=2025, include_delisted_backfill=True)` is called
- **THEN** officially delisted A-share stocks that have a valid local full annual report PDF are included alongside active candidates (while `include_delisted_backfill=False` preserves the default active-only exclusion)

