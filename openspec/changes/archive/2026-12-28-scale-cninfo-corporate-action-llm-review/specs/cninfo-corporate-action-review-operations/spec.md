## ADDED Requirements

### Requirement: Structured company-action output SHALL be bounded and canonical

The CNInfo company-action schema SHALL bound output arrays and text lengths, SHALL restrict economic units and currencies to canonical enums, and SHALL represent related or alternative dates with explicit date types. Schema or representation failures SHALL enter machine rework rather than human review.

#### Scenario: Model returns a non-canonical unit

- **WHEN** a model returns an unsupported economic unit that cannot be deterministically normalized
- **THEN** schema validation or bounded repair fails and the event is classified for machine rework without creating a human review item

#### Scenario: Model returns many verbose conflicts

- **WHEN** output exceeds the configured evidence, alternative-date, conflict, or text bounds
- **THEN** the response fails structured validation or is repaired within the bounded attempt budget and cannot silently create an oversized analysis

### Requirement: Gate failures SHALL be triaged deterministically

The system SHALL derive `machine_rework`, `quick_review`, or `deep_review` from the complete gate result, event stage, evidence quality, and date-conflict semantics. Representation-only failures SHALL not be sent to humans. Missing exact date evidence, same-role conflicting dates, uncertain/cancelled language, truncated context, or low-quality OCR SHALL require deep review or rejection.

#### Scenario: Only canonical representation gates fail

- **WHEN** exact official evidence is complete and the only failures are safe unit, event alias, or compatible date-type representation issues
- **THEN** the analysis is classified as `machine_rework` and excluded from the default human queue

#### Scenario: One supported date needs confirmation

- **WHEN** one effective date appears in exact official evidence with no same-role conflict and all hard evidence gates pass
- **THEN** the analysis is classified as `quick_review` when explicit reviewer confirmation is still required

#### Scenario: Same semantic date conflicts

- **WHEN** two different dates compete for the same effective-date role or the announcement is corrected, cancelled, or ambiguous
- **THEN** the analysis is classified as `deep_review` and cannot be bulk resolved

#### Scenario: Related dates are not false conflicts

- **WHEN** an announcement contains record, payment, arrival, listing, or resumption dates with distinct semantic types
- **THEN** those related dates do not fail `no_conflict` merely because they coexist, while the selected effective date must still pass type and exact-quote gates

### Requirement: Legitimate special-action mappings SHALL remain compatible without weakening evidence

The business validator SHALL accept a share-reform event that carries mixed cash, bonus, or capitalization terms when official candidate metadata and exact page evidence identify the share-reform implementation. It SHALL continue to reject incompatible date roles or unsupported event relationships.

#### Scenario: Share reform contains mixed distribution terms

- **WHEN** a CNInfo mixed-distribution observation is linked to an official share-reform implementation announcement and the model returns `event_type=share_reform`
- **THEN** event-type compatibility passes while date type, date quote, economic values, and conflicts remain independently validated

#### Scenario: Ordinary distribution is mislabeled as share reform

- **WHEN** official metadata and cited text do not identify a share reform
- **THEN** a model-proposed `share_reform` type remains incompatible and cannot become a validated candidate

### Requirement: Review queue queries SHALL return compact actionable cards

The system SHALL expose a paginated read-only review queue with filters for instrument, validation status, review tier, failed gate or gate signature, source profile, action/event type, and reviewed state. Each item SHALL include source fields, proposed fields, exact evidence snippets with page/hash and announcement identity, usage/latency/version lineage, prior reviews, and a risk tier without returning unnecessary full-document text.

#### Scenario: Reviewer requests quick-review work

- **WHEN** the queue is filtered by `review_tier=quick_review` and unreviewed state
- **THEN** it returns the oldest matching compact cards with evidence links and does not mutate analysis or review rows

#### Scenario: Machine-rework items are hidden by default

- **WHEN** a reviewer requests the default human queue without an explicit machine-rework filter
- **THEN** representation-only machine-rework items are excluded from the returned workload

### Requirement: Human corrections SHALL rerun deterministic evidence validation

The explicit review operation SHALL allow an authorized reviewer to submit bounded corrections to event type, effective date/type, date basis, economic terms, and selected official evidence for a stored analysis. The system MUST validate the corrected object against the current schema and archived page text and MUST rerun all deterministic gates. A resolved decision SHALL be accepted only when the corrected result becomes fully validated.

#### Scenario: Reviewer corrects a manual-required candidate

- **WHEN** a reviewer supplies a corrected date/type/unit and selects an archived exact quote that supports every corrected field
- **THEN** the system reruns validation, stores pre/post gate lineage, and writes resolved evidence only when every required gate passes

#### Scenario: Correction is unsupported by the quote

- **WHEN** a corrected date or economic value does not occur in the selected archived quote
- **THEN** the review request is rejected, no resolved evidence is written, and the original analysis remains unchanged

#### Scenario: Correction cites another event's announcement

- **WHEN** corrected evidence references an archived announcement that is not linked to the requested source event
- **THEN** the review request is rejected before page validation and no review, overlay, or resolved evidence is written

#### Scenario: Review preserves source facts

- **WHEN** any corrected review is accepted
- **THEN** the correction is stored in review lineage and optional resolved overlay while `corporate_action_observations` remains unchanged

### Requirement: Batch review SHALL be bounded and item-isolated

The system SHALL expose an explicit batch review operation accepting at most 100 items. Every item SHALL execute the same validation as a single review and SHALL return its own success or classified failure. Bulk resolved decisions SHALL be limited to quick-review items; deep-review items SHALL require individual submission.

#### Scenario: Batch resolves valid quick-review items

- **WHEN** a batch contains supported quick-review corrections with valid reviewer identity and evidence
- **THEN** each valid item is resolved independently and the response reports per-item review and evidence identifiers

#### Scenario: One batch item is invalid

- **WHEN** one item lacks evidence or fails corrected gates while other items are valid
- **THEN** the invalid item is rejected without rolling back or bypassing validation for the valid items

#### Scenario: One review bundle fails during persistence

- **WHEN** review, resolved-term overlay, or effective-date evidence persistence fails for one item
- **THEN** all writes for that item are rolled back together and the item cannot leave an active partial resolution behind

#### Scenario: Batch attempts deep-review resolution

- **WHEN** a batch resolved action targets a deep-review item
- **THEN** that item is rejected with a deep-review classification and requires an individual review request

### Requirement: Operations SHALL report cost, latency, and review workload

The scheduler and review APIs SHALL report analysis counts by review tier, top gate signatures, model attempts, token usage, provider-budget overruns, latency, reviewed/unreviewed counts, and item failures. Reports and logs MUST remain redacted and SHALL not include API keys, complete prompts, complete documents, or raw model responses.

#### Scenario: Historical batch finishes

- **WHEN** a bounded analysis batch completes
- **THEN** its report includes tier counts, gate-signature samples, token totals, latency statistics, budget-overrun count, continuation offset, and classified failures

#### Scenario: Review batch finishes

- **WHEN** a bounded review batch completes
- **THEN** the response reports requested, resolved, rejected, conflict, failed, and remaining queue counts with per-item diagnostics
