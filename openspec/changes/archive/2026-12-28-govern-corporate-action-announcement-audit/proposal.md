## Why

Corporate-action workflows already use the source-neutral official announcement acquisition and attachment retrieval services, but they do not persist the corresponding source-neutral scan diagnostics and purpose-specific announcement audit rows. This leaves a governance gap between successful business processing and the project-wide announcement lineage contract.

## What Changes

- Persist corporate-action announcement scan diagnostics through the existing `announcement_scan_state` interface without inventing a second checkpoint model.
- Idempotently persist announcements selected by corporate-action workflows in `announcement_audit`, including purpose, source-qualified identity, instrument linkage, selection reasons, raw payload, and ingestion lineage.
- Keep corporate-action candidate evidence, documents, LLM analyses, reviews, and derived facts in their existing domain tables; the generic audit remains metadata lineage rather than a duplicate business archive.
- Ensure dry-run workflows do not write generic audit or scan state, and incomplete or failed scans cannot advance committed provider cursors.
- Cover write-mode corporate-action special-action discovery while preserving read-only validation behavior.
- Preserve existing task commands, public result schemas, and production business-table behavior.

## Capabilities

### New Capabilities
- `corporate-action-announcement-governance`: Governs source-neutral scan state and purpose-specific official-announcement audit persistence for corporate-action business consumers.

### Modified Capabilities

None.

## Impact

- Affected code: `data_manager.py` and focused corporate-action special-discovery tests.
- Reused infrastructure: `ResearchStorage.upsert_announcement_scan_state` and `ResearchStorage.store_announcement_audit`.
- Data impact: new idempotent rows in existing generic announcement tables; no schema change and no migration of corporate-action business tables.
- API and scheduler impact: no command, parameter, or response-schema breaking change.
