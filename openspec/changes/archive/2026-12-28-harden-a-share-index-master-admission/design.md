## Context

A-share index governance already runs before normal daily quote updates and uses CNIndex/CSIndex as official sources. Recent daily reports still show recurring warnings:

- CSIndex full-list is reported as diagnostic-only.
- CNIndex ambiguous duplicate groups are skipped and surfaced as warnings.
- `calculation_terminated` / `series_inferred` lifecycle examples appear in warning context even though they indicate successful skip governance.

The current behavior is operationally noisy. It also leaves the key design boundary implicit: official index lists are not all active quote universes. CNIndex and CSIndex publish metadata identities, internal index codes, and inactive or low-value series that should not automatically become daily quote targets. Stock `instrument_id` ownership must also remain protected; an index identity must never overwrite a stock row such as `000001.SZ`.

## Goals / Non-Goals

**Goals:**

- Preserve CSIndex as an official SSE/CSI source while making its full-list snapshot reference/admission-gated instead of unconditional active-universe expansion.
- Make index `instrument_id` generation explicit and source-aware.
- Ensure stock master rows always win when an index candidate collides with an existing stock `instrument_id`.
- Turn successfully handled ambiguous, metadata-only, and terminated-index outcomes into governance summaries instead of daily warnings.
- Keep warning status reserved for unhandled ambiguity, source failures that affect eligibility, write failures, and active-universe contamination.

**Non-Goals:**

- Do not bulk-import all CSIndex indexes as active instruments.
- Do not change stock `instrument_id` naming.
- Do not delete historical index quotes.
- Do not add a new database schema unless implementation proves current metadata/evidence fields are insufficient.
- Do not disable fallback quote sources for active indexes.

## Decisions

### Decision 1: CSIndex full-list is reference/admission-gated

CSIndex snapshot rows are official evidence, but they are not an active-universe source by themselves. A CSIndex row can update or enrich an existing SSE/CSI index, or admit a new active quote identity only when it passes at least one quote-admission rule:

- the index already exists locally with quote history or active quote identity;
- the official CSIndex daily endpoint returns recent valid quote data;
- the code is explicitly configured as a core/whitelisted index;
- another trusted fallback source has recent valid quote data.

Rows that do not pass active admission can be kept as metadata/reference evidence, but they must not enter `tradable_only` daily quote selection.

Alternative considered: import all CSIndex rows as active. Rejected because CSIndex contains many inactive, low-value, metadata-only, or no-quote identities and would increase empty daily requests.

### Decision 2: Index identities use explicit namespaces

`.SH` and `.SZ` are quote-capable exchange namespaces. They are allowed for index rows only when the row has official exchange quote-code evidence or existing local quote evidence. CNIndex internal identities without valid `szse_quote_code` use `.CNI` metadata-only identities. CSIndex reference identities that do not pass quote admission remain metadata/reference-only and must not masquerade as active `.SH` / `.SZ` quote instruments.

Alternative considered: keep using normalized `instrument_id` for all official rows. Rejected because CNIndex code fields and exchange quote-code fields are not equivalent.

### Decision 2a: CNIndex quote-code variants are deterministic handled ambiguity

CNIndex can publish multiple official identities under the same `szse_quote_code`, especially price-return, total-return, and HKD total-return variants. These rows share one exchange quote namespace but differ by `source_symbol`, full name, and `price_return_type`. Governance chooses one active quote identity deterministically: prefer the price-return row; if no price-return row exists, prefer the non-HKD/CNY row; keep the selected row's `source_symbol` because the CNIndex daily endpoint may require the internal code rather than the exchange quote code. Classified variants are reported as handled ambiguous groups, not warnings.

### Decision 3: Stock rows are protected at write time

Index governance must not overwrite an existing `type=stock` row with the same `instrument_id`. If a candidate index identity collides with a stock row, the index row is diverted to a source namespace or evidence-only path and recorded as handled governance. A-share stock governance remains responsible for repairing stock rows previously polluted by index metadata.

Alternative considered: rely only on upstream admission to prevent collisions. Rejected because write-layer protection is needed as a final guard.

### Decision 4: Report warnings classify operator actionability

Expected governance outcomes are summaries, not warnings:

- handled duplicate/ambiguous groups;
- metadata-only identities excluded from quote universe;
- invalid quote-code legacy rows deactivated;
- terminated indexes skipped through direct or series-inferred evidence;
- CSIndex reference-only mode.

Warnings remain only for cases that require attention or may degrade data quality:

- official source fetch failures that block required governance;
- unclassified ambiguous groups;
- failed writes;
- active `tradable_only` universe still containing invalid/metadata-only/terminated identities;
- fallback continuation after governance failure.

## Risks / Trade-offs

- [Risk] CSIndex reference-only admission could miss useful long-tail indexes. → Mitigation: allow explicit whitelist/core-index admission and quote-evidence admission.
- [Risk] Metadata-only identities may duplicate a human-readable index name with an active quote identity. → Mitigation: preserve official source metadata and evidence links so identity relationships are auditable.
- [Risk] Downgrading warnings could hide real regressions. → Mitigation: warnings are only downgraded when the outcome is deterministic and verified not to enter the active quote universe; unknown cases remain warnings.
- [Risk] Existing polluted rows may remain in the database. → Mitigation: include focused cleanup logic and tests for stock collision, non-6-digit `.SZ` rows, and metadata-only legacy rows.

## Migration Plan

1. Add deterministic admission helpers and tests without changing daily report status.
2. Add write-layer stock collision protection and focused regression tests.
3. Apply report classification changes after governance output can distinguish handled vs unhandled outcomes.
4. Run a dry-run governance report against current local data and compare active/tradable universe before enabling warning downgrades in daily reports.
5. Rollback by disabling the new report classification and reverting to existing skip/warning behavior; no destructive schema migration is expected.

## Open Questions

- Whether CSIndex reference-only rows should be persisted as `.CSI` / `.CSINDEX` metadata-only instruments or retained only in lifecycle evidence for the first implementation.
- Which core SSE/CSI indexes should be whitelisted for active admission beyond local quote evidence.
