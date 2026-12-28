## ADDED Requirements

### Requirement: CNInfo-only asymmetric eligibility

The governance workflow SHALL classify an event as an asymmetric passthrough candidate only when persisted CNInfo data contains an implementation/completion-stage analysis with a valid effective date, a persisted announcement candidate/evidence link, an explicit limited-beneficiary marker, and a special-event marker.

#### Scenario: Eligible share-reform consideration

- **WHEN** the stored CNInfo analysis identifies an implemented share-reform event, the stored evidence contains “流通股股东” and “对价” or “股权分置”, and the effective date is present
- **THEN** the event is eligible for CNInfo asymmetric passthrough review

#### Scenario: Background keyword is insufficient

- **WHEN** an announcement mentions “股改” only as historical background and no limited-beneficiary marker is tied to the event evidence
- **THEN** the event remains blocked and is not approved by the passthrough scope

#### Scenario: Proposal announcement is not implementation evidence

- **WHEN** a proposal, negotiation, adjustment, opinion, or approval announcement contains a future date but a separate persisted implementation announcement exists
- **THEN** the proposal-stage announcement is not selected as the governed effective-date evidence

#### Scenario: All quotes from one announcement remain eligible

- **WHEN** one persisted announcement has multiple evidence quotes and any one of those quotes supports the effective date
- **THEN** a later quote for the same announcement does not overwrite or hide the date-supporting quote

#### Scenario: Markers from another announcement are insufficient

- **WHEN** the selected date announcement contains no limited-beneficiary evidence and those markers occur only in another candidate announcement
- **THEN** the event remains blocked unless a persisted event economic primitive or the CNInfo observation explicitly establishes the limited beneficiary

### Requirement: Reuse persisted CNInfo information without network work

The `asymmetric_review` governance scope SHALL read only persisted CNInfo observations, announcement evidence, document/analysis lineage, and existing review state. It MUST NOT download documents, run OCR, classify titles with an LLM, or invoke semantic extraction.

#### Scenario: Dry-run uses local state

- **WHEN** the operator runs `scopes=inventory,asymmetric_review` with `dry_run=true`
- **THEN** the workflow reports eligible, skipped, and blocked counts without creating a review, terms overlay, or evidence row and without making network or LLM calls

#### Scenario: Write run uses local state

- **WHEN** the operator runs the same scope with `dry_run=false` and an event is eligible
- **THEN** the workflow writes the governed review bundle from persisted CNInfo values without downloading or reanalyzing the event

### Requirement: Preserve CNInfo economics and lineage

An approved asymmetric passthrough SHALL copy the non-null economic fields from the current CNInfo observation into the active resolved-term overlay, leave the raw observation unchanged, and record the policy, beneficiary marker, source event key, analysis ID, and selected announcement evidence in review lineage.

#### Scenario: Non-standard capitalization is approved

- **WHEN** the current CNInfo observation contains a capitalization value and the LLM result has a conflicting all-shareholder interpretation, but asymmetric eligibility passes
- **THEN** the resolved-term overlay uses the CNInfo observation value and the review payload records `resolution_policy=cninfo_asymmetric_passthrough_v1`

#### Scenario: Raw observation remains immutable

- **WHEN** an asymmetric passthrough review is written
- **THEN** the current CNInfo observation row hash and raw payload remain unchanged

### Requirement: Do not bypass unresolved or conflicting dates

The passthrough scope SHALL leave an event pending when no persisted effective date is available, when the stored evidence link is missing, or when cancellation/correction/conflict markers are present.

#### Scenario: Missing date remains pending

- **WHEN** the event has a special-event marker but no persisted effective date supported by an existing CNInfo evidence row
- **THEN** the workflow reports the event as blocked with a reason and writes no resolved review

#### Scenario: Existing review is respected

- **WHEN** the event already has a terminal review and `exclude_reviewed_events=true`
- **THEN** the workflow skips the event without changing the existing review bundle

### Requirement: Idempotent and observable batch operation

The governance report SHALL expose the number of scanned, eligible, promoted, skipped, blocked, and failed events, with bounded samples including source event keys and reasons. Repeating a write run for the same event SHALL update or leave unchanged the same review bundle rather than creating duplicate active overlays.

#### Scenario: Repeated write is idempotent

- **WHEN** the operator reruns `asymmetric_review` for an already promoted event
- **THEN** the report marks the bundle unchanged or updated and the event has one active resolved-term overlay

#### Scenario: Write pagination does not skip shifted rows

- **WHEN** a bounded write batch promotes some events and leaves other scanned events actionable
- **THEN** the continuation offset compensates for the promoted rows so the next batch starts at the first previously unscanned actionable event

#### Scenario: Operator report exposes asymmetric results

- **WHEN** an asymmetric review stage runs
- **THEN** the task report shows its batch size, outcome counters, blocked-reason counts, and continuation offset rather than reporting only the ordinary resolution batch
