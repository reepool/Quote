## Why

The first full-market CNInfo corporate-action backfill left 1,140 endpoint
results indeterminate. Direct retries recovered representative SSE and SZSE
failures, showing that missing `records` keys and non-JSON responses are
transient source responses that the current AkShare wrapper exposes without
retry or useful diagnostics.

## What Changes

- Add bounded sequential retries around the CNInfo dividend and allotment
  loaders for transient network, JSON, and missing-records failures.
- Add conservative backoff without concurrency or a higher request rate.
- Preserve confirmed-empty, partial-field, and source-data semantics without
  retrying deterministic business-quality failures.
- Return diagnostic errors containing response result codes, messages, and
  payload keys instead of the opaque `KeyError: 'records'`.
- Preserve the existing checkpoint identity and source isolation so the
  unfinished full-market run can resume without rewriting completed stocks.
- Do not copy TDX data into CNInfo observations and do not change canonical
  source-selection behavior.

## Capabilities

### New Capabilities
- `cninfo-corporate-action-reliability`: Bounded retry, response diagnostics,
  and fail-closed coverage semantics for CNInfo corporate-action endpoints.

### Modified Capabilities

## Impact

- Affects `data_sources/cninfo_corporate_actions.py` and focused provider tests.
- Does not change database schemas, task parameters, checkpoint hashes,
  scheduler cadence, production factor reads, or source provenance.
