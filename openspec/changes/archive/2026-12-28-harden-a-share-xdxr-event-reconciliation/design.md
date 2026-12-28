## Context

The manual A-share historical backfill persists raw TDX category-1 XDXR events in `adjustment_factors_tdx` and audits them against production adjustment factors, normally sourced from BaoStock or AkShare. The first completeness implementation compared dates exactly and treated every unmatched production factor date as a reference corporate-action event.

BaoStock's `query_adjust_factor` result is a sparse sequence keyed by `dividOperateDate` with `foreAdjustFactor`, `backAdjustFactor`, and `adjustFactor`. Local package inspection and real samples show that `backAdjustFactor`/`adjustFactor` behave as cumulative adjustment factors. This differs from the project's provider protocol, where `factor` is the single-event multiplier and `cumulative_factor` is the cumulative product. Provider date conventions can also differ by one or more trading sessions, so exact-date set subtraction overstates missing events.

The change must remain additive: no database schema migration, no automatic rewrite of production rows, no promotion of TDX audit factors into the production table, and no change to daily job registration or routing.

## Goals / Non-Goals

**Goals:**

- Normalize BaoStock sparse factor history to the project's single-event/cumulative-factor contract.
- Match TDX events and independent factor changes one-to-one using trading-session distance and factor similarity.
- Distinguish exact matches, explained date shifts, factor conflicts, reference-only factor changes, and TDX-only events.
- Make completeness status and operator reports reflect unresolved evidence instead of provider date conventions.
- Retain compatibility with existing persisted BaoStock rows and existing task consumers.

**Non-Goals:**

- Do not claim that a BaoStock factor change contains cash-dividend, bonus-share, or rights-issue details.
- Do not merge or overwrite raw TDX company-action fields with reference factor rows.
- Do not automatically update historical production adjustment-factor rows as part of reconciliation.
- Do not add a permanent reconciliation table or a new external dependency.
- Do not make shifted-date matching proof that either provider's date is the legally authoritative ex-date.

## Decisions

### Normalize BaoStock from a full-history cumulative sequence

The BaoStock provider will request a sufficiently early history anchor, sort rows by `dividOperateDate`, use `backAdjustFactor` as `cumulative_factor`, and derive each non-baseline `factor` as the current cumulative factor divided by the prior valid cumulative factor. Filtering to the caller's requested window happens only after normalization.

This avoids treating the first row in a short query window as a single-event factor. A unit baseline row is retained internally as an anchor but is not emitted as a corporate-action event. Falling back to `adjustFactor` is allowed only when `backAdjustFactor` is absent or invalid and is covered by tests.

The alternative of preserving `adjustFactor` directly as `factor` was rejected because real BaoStock samples show cumulative behavior and violate the local protocol. Querying only the requested short window was rejected because it cannot derive the first event ratio without the previous event.

### Reconciliation derives comparable event factors from cumulative values

Reference rows may already exist in the database with legacy `factor` semantics. Reconciliation will therefore use ordered `cumulative_factor` ratios when possible and only use a stored single-event factor when cumulative evidence is unavailable. This keeps the audit compatible with historical rows while future provider writes adopt corrected semantics.

TDX factor comparison uses its computed single-event factor when valid. Pending TDX rows remain pending evidence and are excluded from factor-similarity matching while still contributing to the existing pending-factor gate.

### Match exact dates first, then a bounded trading-session window

For each instrument, matching is one-to-one. Candidate pairs must satisfy a relative factor tolerance of 5 percent. Exact-date candidates are selected first. Remaining candidates within three trading sessions are sorted deterministically by absolute trading-session distance, relative factor difference, absolute calendar-day distance, and dates; each event can be consumed once.

Trading-session distance uses the governed exchange calendar rather than natural days. A date outside the available calendar is not silently treated as adjacent. This handles weekends and holidays without widening the economic matching window.

The tolerance and session window are internal named constants in this change, leaving room for later configuration only if operational evidence justifies it. A larger natural-day window was rejected because it increases false pairings around multiple nearby actions.

### Classify evidence instead of declaring every row an event

The result uses these primary counters:

- `exact_factor_matches`
- `shifted_factor_matches`
- `factor_conflicts`
- `reference_factor_change_only`
- `tdx_event_only`

Matched shifted dates are reported as explained convention differences and do not make completeness partial. Same-date or nearby rows that cannot satisfy factor tolerance are factor conflicts. Unconsumed reference rows are reference factor changes, not inferred dividends. Unconsumed TDX rows retain their raw event classifications.

Legacy `reference_only_events` and `tdx_only_events` may be returned as compatibility aliases for one transition period, mapped to unresolved reference changes and TDX-only events respectively. Operator-facing text uses the new names.

### Gate completeness on unresolved evidence

The completeness stage remains `partial` for pending factors, unresolved lifecycle boundaries, degraded lifecycle fallbacks, provider errors/timeouts, unavailable reference evidence, factor conflicts, or `reference_factor_change_only > 0`. `tdx_event_only` remains diagnostic because an independent factor source can legitimately omit or aggregate events. Exact and shifted matches do not make the result partial.

## Risks / Trade-offs

- [A 5 percent tolerance can pair unrelated nearby events] -> Require the same instrument, a maximum three-session window, deterministic one-to-one consumption, and expose match samples for review.
- [BaoStock date meaning may vary across historical periods] -> Label shifted matches as convention differences rather than authoritative date corrections and preserve both dates.
- [Legacy production rows have inconsistent `factor` values] -> Derive comparable factors from cumulative history during reconciliation and avoid a bulk database rewrite.
- [Missing or incomplete trading calendars can suppress valid matches] -> Report calendar-unavailable candidates as unresolved evidence and retain partial status.
- [A cumulative-factor reset can look like a large corporate action] -> Reject invalid/non-positive ratios and classify unexplained changes or conflicts rather than forcing a match.

## Migration Plan

1. Add BaoStock normalization helpers and focused fixtures covering full-history anchoring, unit baselines, and short-window filtering.
2. Replace exact-date set reconciliation with deterministic one-to-one trading-session matching while preserving compatibility counters.
3. Update scheduler completeness gates and Telegram labels.
4. Run focused unit tests, compile checks, strict OpenSpec validation, and a read-only full-market audit against the current database.
5. Deploy code without running a production backfill; corrected BaoStock `factor` values enter through later normal idempotent upserts.

Rollback is code-only. Existing schemas and cumulative factors remain compatible, and reverting restores exact-date diagnostics without requiring data restoration.

## Open Questions

- Whether the three-session/five-percent thresholds should become operator parameters after more full-market evidence is collected.
- Whether an official corporate-action source should later be added to adjudicate unresolved TDX/reference differences rather than relying on factor evidence alone.

## Verification Notes

- BaoStock package source confirms `query_adjust_factor` filters by the start and end ex-dividend dates. BaoStock's official `factorInfo.md` and adjustment-factor PDF describe a return-change adjustment method based on the previous trading-day close and the ex-date trading day's `preclose`, rather than investor cash-flow participation.
- A read-only audit over 5,864 A-share stocks and the current database classified 59,198 TDX events and 55,682 reference factor changes as 54,764 exact factor matches, 110 shifted-date factor matches, 314 factor conflicts, 494 unmatched reference factor changes, and 4,010 unmatched TDX events.
- The previous exact-date counters of 605 reference-only and 4,128 TDX-only rows therefore included 110 confirmed shifted-date matches plus eight shifted-date factor conflicts. Another 306 same-date rows are now explicitly identified as factor conflicts instead of being counted as overlap.
- All 314 remaining factor conflicts use BaoStock evidence: 173 bonus-only, 74 mixed, 59 rights-only, and eight cash-only TDX events. This concentration supports preserving factor conflicts as method/evidence differences rather than treating them as missing cash-dividend records.
