## ADDED Requirements

### Requirement: A-Share Daily Update Uses Forced Current Master Refresh

The A-share `daily_data_update` job SHALL force-refresh the current A-share
instrument master before it reads the active/tradable universe for quote
updates.

#### Scenario: Daily quote update resolves a fresh tradable universe

- **WHEN** `daily_data_update` starts for current `SSE`, `SZSE`, or `BSE`
  exchanges
- **THEN** shared instrument-master governance SHALL run with a force-refresh
  policy for this job
- **AND** quote updates SHALL read active/tradable instruments after that
  governance step completes or records its configured failure diagnostics.

### Requirement: Industry Standard Sync Uses Fresh Current Master Before Coverage Checks

`industry_standard_sync` SHALL refresh the current A-share instrument master
before resolving the research target universe, even when the local instrument
master is still inside the normal freshness window.

#### Scenario: Current universe is refreshed for Shenwan sync

- **WHEN** `industry_standard_sync` starts for current A-share exchanges
- **THEN** shared instrument-master governance SHALL run with a force-refresh
  policy for this job
- **AND** the Shenwan coverage target SHALL be resolved after that governance
  step completes or records its configured failure diagnostics.

### Requirement: Unchanged Shenwan Source Files Repair Missing Current Memberships

When Shenwan official source files are unchanged, the sync SHALL still repair
missing authoritative current memberships from cached official classification
history when the cache contains enough information.

#### Scenario: Cached official history covers a missing instrument

- **WHEN** Shenwan source files are unchanged
- **AND** an exchange has fewer authoritative memberships than current target
  instruments
- **AND** cached `industry_classification_history` contains a latest official
  code for a missing instrument
- **AND** cached `industry_taxonomy` contains the official code and parent links
- **THEN** the sync SHALL write the missing current `industry_memberships` row
- **AND** it SHALL write or refresh the corresponding
  `industry_official_classifications` row
- **AND** the exchange result SHALL be success when authoritative coverage then
  reaches the current target count.

#### Scenario: Cached official history does not cover a missing instrument

- **WHEN** Shenwan source files are unchanged
- **AND** an exchange has fewer authoritative memberships than current target
  instruments
- **AND** cached official classification history cannot resolve one or more
  missing instruments
- **THEN** the sync SHALL keep the exchange degraded
- **AND** diagnostics SHALL expose that cached-history repair was attempted.
