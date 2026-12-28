## Context

CNInfo resolution schema v2 separates LLM primitive extraction from deterministic formulas, but its validator still uses `_DATE_ROLE_PATTERNS`, `_PRIMITIVE_TYPE_PATTERNS`, and `_SCOPE_PATTERNS` to decide whether an official quote semantically supports a model fact. The `600108.SH` phrase `并派现金 1,768.1397 万元` demonstrated that valid official wording can fail solely because a synonym is absent from deterministic code. The result JSON is already schema-versioned and can store additional lineage without a database migration.

## Goals / Non-Goals

**Goals:**

- make the LLM responsible for interpreting date roles, action relations, and beneficiary scope;
- require the extraction response to identify exact semantic spans for every date and economic fact;
- use a second bounded LLM request to independently verify that each typed assertion matches its cited official text;
- keep deterministic code responsible for exact-text existence, numeric/date parsing, unit conversion, bounded span association, formula recomputation, conflicts, and lineage;
- fail closed when extraction evidence or semantic verification is unavailable or contradictory;
- retain v1/v2 read and review compatibility.

**Non-Goals:**

- do not allow LLM-authored arithmetic or arbitrary formulas;
- do not infer missing facts from TDX, prices, trading calendars, or non-official sources;
- do not auto-write production factors or bypass explicit review boundaries;
- do not rewrite existing analysis rows or alter raw CNInfo observations;
- do not create a general Chinese semantic parser in Python.

## Decisions

### 1. Introduce schema v3 and preserve v1/v2 validators

New extraction runs use `cninfo_corporate_action_resolution.v3`. Each date fact gains a stable `fact_id` and `semantic_evidence` containing exact `role_text` and `date_text`. Each economic primitive gains semantic evidence containing exact `subject_text`, `relation_text`, `value_text`, `unit_text`, and optional `basis_text`.

The v1 and v2 schemas and validators remain available for historical review. A new version is preferred over silently changing v2 because review reproducibility depends on stored schema and parser semantics.

### 2. Deterministic validation verifies structure, not Chinese meaning

For v3, program code SHALL verify that every semantic span is a literal substring of its cited archived quote, that the value/date span parses to the declared value/date, that unit and basis spans map to the declared canonical unit, and that the bound span remains within a configured character window. It SHALL NOT decide fact type, date role, or beneficiary scope through action/scope keyword lists.

Finite numeric and unit normalization remains deterministic because `万元`, `万股`, per-share, and per-ten-share conversion are data-type operations rather than open-ended semantic interpretation.

### 3. Use a second independent semantic-verification request

After extraction, the resolver builds a compact verifier payload containing only event identity, typed assertions, semantic spans, and their exact official quotes. A second request through the common LLM gateway returns one decision per assertion: identity, kind, type/role support, scope support, supported flag, and concise reason.

The second request uses a separate schema, idempotency key, prompt version, and response hash. It may use the same configured model, but it receives a different task and bounded context. Automatic validation requires complete, unique, positive decisions for all accepted assertions.

Alternative considered: trust one extraction response. Rejected because exact numbers can be attached to the wrong action or shareholder scope while still passing arithmetic checks.

Alternative considered: retain a small synonym list as a fallback. Rejected for the v3 automatic path because it recreates the same maintenance problem and gives wording coverage an undocumented effect on acceptance.

### 4. Semantic verification failure becomes auditable manual work

If the verifier request returns a classified gateway error after extraction succeeded, the resolver keeps the extraction result, records safe verifier error lineage, marks the semantic gates false, and returns `manual_required`. It does not discard the downloaded document or pretend that extraction failed.

### 5. Formula derivation remains deterministic and unchanged

Only structurally and semantically verified primitives enter the existing Decimal formula catalog. Scope equality remains a deterministic relation between canonical enum values; the meaning of each scope value is established by the LLM evidence and verifier, not a Python keyword pattern.

### 6. Aggregate two-pass operational lineage

The persisted result records verifier request/model/hash/latency/usage/warnings separately. Top-level latency, attempts, token usage, and warnings aggregate extraction and verification so scheduler reports reflect actual external work.

## Risks / Trade-offs

- [Two LLM calls increase latency and token use] -> Keep the verifier payload compact, reuse exact evidence, and prioritize correctness as requested.
- [The same model can make correlated errors] -> Require exact spans plus deterministic date/value/unit/formula checks; retain explicit review before production promotion.
- [The extractor returns oversized or loosely associated spans] -> Bound each semantic binding by character distance and reject missing or reordered value/unit bindings.
- [Verifier outage blocks automatic validation] -> Persist extraction with classified verifier lineage and route the item to manual/machine retry rather than losing work.
- [Legacy reviews change behavior] -> Dispatch by stored schema version and keep v1/v2 tests unchanged.

## Migration Plan

1. Add v3 extraction and semantic-verification schemas plus version dispatch without changing database tables.
2. Implement v3 span validators and the two-pass resolver while retaining v1/v2 behavior.
3. Add regression tests for unseen action wording, incorrect fact typing, incorrect scope, altered numeric spans, verifier failure, lineage, and legacy review.
4. Restart the application and rerun the bounded `600108.SH` sample.
5. Confirm v3 persistence, all semantic/deterministic gates, derived cash amount, and review classification before expanding the sample.
6. Roll back by routing new runs to the v2 schema/parser; existing v3 rows remain auditable and are not rewritten.

## Open Questions

- A later rollout may use a different model for verification to reduce correlated errors; the common gateway contract keeps this option open without making it a prerequisite for this change.
