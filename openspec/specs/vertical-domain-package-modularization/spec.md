# vertical-domain-package-modularization Specification

## Purpose
TBD - created by archiving change modularize-oversized-vertical-domain-modules. Update Purpose after archive.
## Requirements
### Requirement: Six >4,000-line vertical domain monoliths and `source_factory.py` SHALL be decomposed into cohesive domain packages under 1,500 lines per module
The following oversized vertical domain files MUST be decomposed following the standard domain package skeleton (`models`, `policies`, `repository`, `providers`, `read_service`, `service`) with every resulting production module ≤1,500 lines (target ≤800 lines) while preserving backwards-compatible public symbol re-exports during transition:
1. `research/special_commodity_market_data.py` (10,969 lines);
2. `research/futures_market_data.py` (10,098 lines);
3. `research/announcement_assets/repository.py` (5,329 lines);
4. `research/providers/official_futures.py` (4,499 lines);
5. `research/professional_dcf.py` (4,142 lines);
6. `research/fx_market_data.py` (4,011 lines);
7. `data_sources/source_factory.py` (2,652 lines, extracting routing/circuit-breaker diagnostics and lazy registry modules).

#### Scenario: Decomposed vertical domain packages preserve 100% behavioral and numerical parity
- **WHEN** the offline test suites for special commodities, futures (`official_futures` + `futures_market_data`), announcement assets, professional DCF (`test_professional_dcf*.py`), FX, and `DataSourceFactory` routing execute after modularization
- **THEN** all existing public imports resolve without `ImportError`, every decomposed production file passes the ≤1,500-line fitness gate without requiring an exception entry, and all calculation/storage/routing outputs match pre-split golden results identically

