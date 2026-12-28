## Why

`cn_coal_bspi` currently treats CCTDA’s reprint catalog as the research-primary Bohai-Rim steam-coal weekly index. That catalog can lag or skip compiler weeks without a pause notice, so the domestic spot job reports BSPI as stale while 秦皇岛煤炭网 is still publishing. The compiler is now the authoritative public source and must become the research primary; CCTDA remains an independently stored reprint comparison.

## What Changes

- Add a CQCOAL venue, commodity, series, source profile, and provider that collect weekly BSPI facts from the public 秦皇岛煤炭网 weekly-review catalog and article pages.
- **BREAKING** for scope-based consumers: remap `cn_coal_bspi` from `CN.COAL.PORT_PRICE.BSPI.CCTDA` to `CN.COAL.PORT_PRICE.BSPI.CQCOAL`. Explicit CCTDA `series_id` / `commodity_id` queries stay on the reprint series.
- Keep the existing CCTDA series, provider, history, and `association_public_price` governance unchanged as comparison-only identity `cn_coal_bspi_cctda`.
- Remap the company-profile thermal-coal special-commodity candidate to CQCOAL and keep CCTDA as a lower-priority `candidate_only` reprint target, only at the same cutover that remaps `cn_coal_bspi`. Commodity `dcf_role` is metadata hygiene only; live DCF reads approved company exposure series, not `dcf_role`. Do not remap TTCI, Bohai port inventory, or other non-BSPI CCTDA identities.
- Collect both series through the existing `special_commodity_domestic_spot_price_sync` / `special_commodity_observation_backfill` executor. Do not add a parallel sync path or merge the two series through `ConfiguredSourceChainProvider`.
- Isolate comparison diagnostics so a CCTDA reprint lag, listing failure, or parse failure cannot, by itself, mark the aggregated domestic spot job stale or blocked when the CQCOAL primary series succeeded.
- Persist only price, report period, publication date, and source URL. Do not store article text, invent skipped Tuesdays, write CQCOAL rows onto the CCTDA series, mix CCTD daily spot, or call the robots-disallowed CCTDA `/api`.

## Capabilities

### New Capabilities

- None. This is a source-authority change inside the existing special-commodity layer.

### Modified Capabilities

- `special-commodity-market-data`: BSPI research-primary identity, compiler-source provider contract, comparison-only CCTDA role, comparison-diagnostic isolation, and consumer remapping.

## Impact

- Configuration: `config/11_futures.json` (venue, source profile, commodity, series, download scopes), `config/05_scheduler.json` (same job id; add comparison scope and update description), `config/business_profile_product_catalog.json` (special-commodity target priority).
- Code: `research/special_commodity_market_data.py` (new provider, shared period/value parser, comparison-diagnostic isolation). No new task owner, no writes into `data_manager.py`, `research/storage.py`, `scheduler/tasks.py`, or `api/routes.py` beyond existing thin task/API parameter plumbing if tests require it.
- Storage: existing `commodity_*` tables only. New CQCOAL rows; CCTDA history stays on its current series. No schema migration.
- API / CLI / Telegram: same job and backfill commands. Scope `cn_coal_bspi` resolves the new series; callers that hardcode the CCTDA series id remain valid for comparison reads.
- Tests and current docs: special-commodity unit tests, API workload tests that pair `cn_coal_bspi` with the CCTDA series, and the current special-commodity requirement docs.
- Production invariants: job id, schedule, lookback, dry-run/write executor, observation contract, and CCTDA series id do not change.
- Sibling change: `establish-temporal-data-availability-governance` also modifies this capability. This change does not add a BSPI release plan or a second `available_at` rule; CQCOAL reuses the CCTDA source-observed calendar contract that is live at implementation time.
