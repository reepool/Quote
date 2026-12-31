# data-manager-domain-decomposition Specification

## Purpose
TBD - created by archiving change decompose-data-manager-into-domain-services. Update Purpose after archive.
## Requirements
### Requirement: All research read queries SHALL bypass `DataManager` and route directly to domain `ReadService` / `ResearchQueryService`
All read-only research queries previously proxied through `data_manager.py` (`get_research_*` and related read wrappers) MUST be owned directly by `research/query_service.py` and domain-specific `ReadService` modules wired via `runtime/bootstrap.py`. Direct read paths MUST execute strictly locally with zero implicit network requests and zero production writes.

#### Scenario: Research API and query consumers execute identically without traversing `DataManager` business logic
- **WHEN** financial PIT, valuation/DCF, industry membership, shareholder, futures, FX, special-commodity, and announcement-asset read queries run against temporary/fixture databases under `data/QuoteBak`
- **THEN** responses from direct `ResearchQueryService` / domain `ReadService` invocations are 100% identical in schema, fields, sorting, and financial point-in-time cutoff semantics to pre-refactoring `DataManager` calls

### Requirement: Remaining research domain orchestration SHALL move into narrow domain application services without bloating oversized vertical files
Financial, valuation/DCF (including `_dcf_run_cache` ownership), industry, shareholder, broker risk-control, futures, FX, special-commodity, and announcement-asset orchestration loops MUST be extracted out of `data_manager.py` into dedicated domain application service modules obeying the 1,500-line ceiling (using companion orchestration modules rather than growing any existing >4,000-line file scheduled for Stage 3A). Extracted services MUST receive dependencies via explicit injection and MUST NOT import global `data_manager`.

#### Scenario: Extracted domain services pass temporary-DB write and report equivalence
- **WHEN** migrated orchestration services for financial sync, valuation/DCF refresh, industry sync, shareholder sync, and market-data domains execute against controlled fixtures
- **THEN** database rows, watermarks, DCF calculation outputs, and `ExecutionResult` summaries match legacy `DataManager` execution 100% with zero global `data_manager` dependency

### Requirement: `DataManager` SHALL shrink by at least 80% net business lines into a documented thin forwarding facade
Upon completion of Stage 2B, `data_manager.py` MUST reduce its net business code by at least 80% relative to the `HEAD=b9365521` baseline (38,776 lines), retaining only documented thin forwarding methods (≤15 lines each) with explicit replacement service mapping, caller inventory, and Stage 4B removal criteria, permanently locked via the lowered CI line ratchet.

#### Scenario: `data_manager.py` passes lowered ratchet ceiling and thin-facade AST audit
- **WHEN** the architecture fitness suite inspects `data_manager.py` after Stage 2B
- **THEN** `data_manager.py` satisfies the ≥80% net business line reduction threshold, contains zero business loops outside thin forwarding shells, and records every transitional wrapper in the compatibility sunset inventory

