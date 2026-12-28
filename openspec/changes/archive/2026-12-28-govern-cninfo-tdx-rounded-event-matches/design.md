## Context

The reconciler compares normalized per-share CNInfo event economics with TDX XDXR events. TDX stores cash, bonus/capitalization, and rights quantities per 10 shares, while its values are exposed through floating-point database fields. After normalization, a shared `field_tolerance=0.0001` is too strict for some legitimate source rounding, especially cash amounts, but increasing it globally would hide genuine disagreements in other fields.

## Goals / Non-Goals

**Goals:**

- Classify only same-source-date, source-precision-compatible events as `rounded_match`.
- Keep exact matching and shifted-date matching semantics observable and unchanged.
- Apply field-specific allowances derived from stable observed decimals after removing float32 noise, bounded by conservative field caps.
- Apply an independent event-factor relative-error gate.
- Preserve original differences and the rule version for audit and report consumers.

**Non-Goals:**

- Do not infer that different dates are equivalent because economics are close.
- Do not replace CNInfo or TDX raw event data.
- Do not change the production adjustment-factor table or add a new database table.
- Do not add stock-specific exceptions or silently widen the existing exact tolerance.

## Decisions

### Use a versioned precision policy

The reconciler will expose a versioned policy for normalized cash, bonus shares, rights shares, rights price, and rights proceeds. Because pytdx returns float32 without an explicit decimal scale, each nonzero TDX field is first normalized to seven stable significant digits. Half of the resulting observed decimal quantum is used as the allowance, subject to a conservative field-specific cap. Rights-proceeds allowance is derived from the ratio and price allowances. Callers may provide explicit diagnostic overrides.

### Require same source date and factor agreement

Rounded matching is considered only in the exact source-date pass. The event factor is compared using a relative-error threshold with a denominator guard. A field-compatible event whose factor error exceeds the threshold remains `same_date_economic_conflict`.

### Keep raw evidence in the result

The reconciliation result retains the precision policy once at the top level. Rounded and same-date conflict details retain normalized field differences, actual per-event allowances, CNInfo and TDX factors, and absolute and relative factor error. Exact and shifted details do not duplicate the policy dictionary. The report shows exact, rounded, shifted, and conflict counts separately.

### Treat rounded matches as reconciliation-successful

Rounded matches are compatible evidence, so they do not make reconciliation partial. Genuine conflicts, CNInfo-only events, and TDX-only events continue to make the event reconciliation gate fail.

### Merge segmented source-coverage intervals

Historical backfills and rolling daily syncs persist separate endpoint-status rows. Completeness evaluation will load every status interval that overlaps the requested range and merge accepted, contiguous intervals per instrument and source profile. No single row is required to span the full request. Successful prior coverage remains valid when a later attempt is indeterminate; an unresolved partial interval is accepted only when factor derivation has no corresponding pending event. Explicit gaps remain incomplete and are reported with their uncovered dates.

## Risks / Trade-offs

- [A source may publish more precision than the current default policy assumes] -> Keep policy versioned and configurable; conflicts remain visible and can be re-evaluated with an explicit policy.
- [Independent factor errors can be masked by coincidental field rounding] -> Require both all field allowances and the factor relative-error gate.
- [Existing consumers expect only exact and shifted totals] -> Additive totals and report fields preserve existing keys and semantics.
- [Segmented status rows can overlap or contain failed retries] -> Merge only accepted intervals and retain uncovered-gap diagnostics instead of trusting row presence.

## Migration Plan

1. Deploy code and tests; no schema migration is needed.
2. Run the existing dry-run rebuild to regenerate reconciliation statistics.
3. Review rounded-match samples and factor error distributions before any later source-selection decision.

## Open Questions

None for this implementation. The default policy remains conservative and can be tightened or revised as more TDX precision evidence is collected.
