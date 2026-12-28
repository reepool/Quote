## Context

The common announcement layer deliberately performs source-neutral discovery and attachment retrieval without owning business persistence. Corporate-action consumers now call that layer correctly, but unlike shareholder and disclosure consumers they do not call the existing generic storage methods after acquisition. Domain evidence therefore remains available, while project-wide purpose audit and scan diagnostics are absent.

The implementation must preserve bounded manual-task behavior, avoid changing corporate-action tables, and coexist with unrelated work in `data_manager.py` and the research documentation tree.

## Goals / Non-Goals

**Goals:**

- Persist one generic scan-state row for each concrete corporate-action announcement query that is executed in write mode.
- Persist each announcement accepted by a corporate-action business rule as an idempotent generic audit row.
- Preserve source-qualified identity, instrument linkage, selection reasons, raw provider payload, route attempts, and ingestion lineage.
- Keep cursor commits conservative by delegating the decision to `ResearchStorage.upsert_announcement_scan_state`.
- Make audit persistence observable and covered by focused tests.

**Non-Goals:**

- Changing provider routing, CNInfo transport, announcement schemas, or attachment retrieval.
- Copying PDF bytes, parsed pages, LLM output, reviews, or derived corporate-action terms into generic announcement tables.
- Introducing automatic incremental cursors for fixed historical windows that do not currently resume by provider cursor.
- Changing existing task commands or public result payloads except for additive audit counters where useful.

## Decisions

1. **Persistence remains caller-owned.** Corporate-action workflows will call existing `ResearchStorage` methods after acquisition. Moving persistence into `AnnouncementAcquisitionService` would make dry-run and transaction policy implicit and would duplicate caller-specific instrument and ingestion context.

2. **Use a small DataManager helper for repeated governance writes.** The helper will accept a route result, write mode, instrument identity, and ingestion run id; it will persist scan state and selected audit records through the existing storage object. This keeps validation and special-action workflows consistent without changing the common service.

3. **Selectors define audit eligibility.** Special-action discovery will audit `selected_records`, whose normalized records already contain explicit selection reasons. Read-only corporate-action validation remains side-effect free, and announcement consumers owned by other business domains are outside this change.

4. **Dry runs remain side-effect free.** The helper will skip both generic tables when the caller is in dry-run mode. Read-only validation scans that have no write-mode contract will remain non-persistent unless explicitly invoked from a write workflow.

5. **Scan state records diagnostics, not a second business checkpoint.** Fixed-window scans will persist status, completeness, attempts, counts, and observed publication time. Provider cursors are committed only when already supplied by a complete successful scan; no synthetic cursor will be created.

## Risks / Trade-offs

- **Generic and domain rows can be written in separate transactions** -> Generic persistence is metadata governance, while domain writes remain authoritative. Failures will be surfaced in task diagnostics and must not be reported as full success.
- **Historical reruns create repeated writes** -> Existing unique keys and upserts make both scan state and audit rows idempotent.
- **Adding persistence to validation dry runs could surprise operators** -> Preserve current read-only behavior and only persist when the workflow has an explicit write mode.

## Migration Plan

1. Deploy code and tests; no schema migration is required.
2. New write-mode runs populate generic state and audit rows idempotently.
3. Do not backfill generic audit from domain tables in this change because normalized provider records and route diagnostics cannot be reconstructed completely from every historical row.
4. Rollback consists of reverting the caller integration; existing generic rows are harmless lineage records and need not be deleted.

## Open Questions

None. Historical generic audit backfill can be evaluated separately if operational reporting requires it.
