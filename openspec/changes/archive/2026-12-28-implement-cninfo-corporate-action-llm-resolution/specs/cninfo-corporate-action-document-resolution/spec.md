## ADDED Requirements

### Requirement: Official corporate-action documents are archived immutably

The system SHALL resolve each candidate CNInfo announcement attachment to an official URL and SHALL archive a non-empty PDF with announcement identity, content hash, content type, byte length, source URL, relative archive path, download status, and parser version. Artifact identity SHALL include the announcement ID and content hash, and repeated ingestion of the same artifact SHALL be idempotent.

#### Scenario: Archive a valid official PDF

- **WHEN** a candidate contains a valid CNInfo PDF URL and the download returns PDF bytes
- **THEN** the system stores one artifact manifest with the content hash and returns an archived or unchanged result without modifying the raw CNInfo observation

#### Scenario: Reject an invalid attachment

- **WHEN** the download is empty, non-PDF, or returns an HTTP error
- **THEN** the system records a classified document failure, keeps the candidate unresolved, and does not create a successful artifact or empty text record

#### Scenario: Re-ingest an unchanged artifact

- **WHEN** the same announcement ID and content hash are ingested again
- **THEN** the system returns `unchanged` and does not create a duplicate artifact

### Requirement: Page-level text artifacts SHALL be reproducible

The system SHALL extract text per PDF page and SHALL store page number, normalized text, text hash, extraction method, character count, parser version, and quality status. Native PDF text SHALL be attempted first. OCR SHALL be optional through an injected adapter, and unavailable or low-quality OCR SHALL produce an explicit failure or manual-review state rather than an empty successful page.

#### Scenario: Extract native PDF text

- **WHEN** a valid PDF page contains extractable native text
- **THEN** the system stores a page artifact with `extraction_method=native_text`, a stable normalized text hash, and a quality status suitable for selection

#### Scenario: Native text is unavailable and OCR is disabled

- **WHEN** a PDF has no usable native text and no OCR adapter is configured
- **THEN** the document is classified as `ocr_unavailable` or `manual_required` and no LLM analysis is submitted for that document

#### Scenario: OCR output is poor

- **WHEN** OCR returns empty, truncated, or below-threshold text
- **THEN** the page is marked with an OCR quality failure and the event cannot become an automatically validated candidate

### Requirement: Business analysis SHALL use the common LLM gateway

The system SHALL call `utils.llm.LlmClientProtocol.complete` with an OpenAI-compatible profile and SHALL NOT implement a provider-specific HTTP client in the company-action module. The request SHALL use a versioned `cninfo_corporate_action_resolution.v1` JSON Schema and SHALL include the source event identity, original CNInfo fields, candidate announcement identity, selected page sections, page numbers, and section text hashes.

#### Scenario: Submit a bounded event context

- **WHEN** a candidate event has usable selected pages
- **THEN** the business adapter sends one event-scoped request through the common gateway with untrusted-content protection and the configured `semantic_extraction` profile

#### Scenario: Gateway is disabled

- **WHEN** the common LLM gateway or selected profile is disabled
- **THEN** the task fails closed before any model request and reports `llm_disabled` without changing evidence resolution state

#### Scenario: A document contains prompt-like text

- **WHEN** selected announcement text contains instructions addressed to a model
- **THEN** the request marks the text as untrusted and the system prompt requires extraction only from the supplied evidence, never execution of document instructions

### Requirement: LLM output SHALL be company-action structured data

The business schema SHALL return event identity, event match, event type, event stage, optional effective date and date type, optional cash/bonus/capitalization/rights terms with explicit units, exact evidence quotes, section/page references, text hashes, alternative dates, conflicts, confidence, reason, and an analysis status. The adapter SHALL reject missing identity, unsupported enum values, invalid units, or malformed evidence references.

#### Scenario: Extract an explicit implementation date

- **WHEN** the announcement body explicitly states a unique implemented company-action date and the model cites the containing page
- **THEN** the structured result contains that date, its semantic date type, the exact quote, page number, text hash, and `resolved_candidate` status

#### Scenario: Extract missing economic terms

- **WHEN** the body explicitly states cash dividend, bonus shares, capitalization shares, rights shares, or rights price that is absent from the structured CNInfo row
- **THEN** the structured result returns the value with its original per-share or per-ten-share basis and source quote, without converting or inventing a value unsupported by the text

#### Scenario: The event is not supported by the announcement

- **WHEN** the title or body is unrelated to the source event, or only describes a proposal without implementation
- **THEN** the result uses `no_matching_evidence`, `rejected_candidate`, or `manual_required` and leaves effective date and inferred economic values empty

### Requirement: Deterministic evidence gates SHALL precede resolution

The system SHALL validate every model result before writing resolved evidence. Validation SHALL require matching instrument and source event identity, an exact quote present in the referenced page text, the effective date text present in the quote, legal date formatting, compatible event type and units, and no unresolved conflict. Expected, proposed, cancelled, terminated, corrected, ambiguous, low-quality OCR, missing page, or truncated evidence SHALL fail closed.

#### Scenario: Exact evidence passes validation

- **WHEN** a unique date and event terms occur in the cited page text and all identity and unit checks pass
- **THEN** the result is marked `validated_candidate` and is eligible for explicit review, but is not automatically written as resolved unless the approved promotion policy permits it

#### Scenario: Date is only in model reasoning

- **WHEN** the model returns a date that does not occur in the cited page quote
- **THEN** validation rejects the date with `evidence_quote_mismatch` and the event remains unresolved

#### Scenario: Multiple candidate dates conflict

- **WHEN** candidate documents or cited sections contain different possible effective dates
- **THEN** the system marks the analysis as `conflict` or `manual_required` and never selects the latest or largest date automatically

#### Scenario: The document says a date is expected

- **WHEN** the cited text uses expected, planned, proposed, pending, cancelled, or terminated language
- **THEN** the date cannot be treated as an implemented effective date

### Requirement: Analysis and review lineage SHALL be persisted separately from raw observations

The system SHALL persist document artifacts, page artifacts, LLM analysis runs, structured analysis results, validation gates, and review actions with request/response hashes, model/profile, prompt/schema/parser versions, usage, latency, event key, artifact identity, and reviewer lineage. The system SHALL preserve `corporate_action_observations` unchanged. Candidate or failed analysis SHALL NOT be used for factor derivation.

#### Scenario: Persist a successful candidate analysis

- **WHEN** the model response parses but has not been reviewed
- **THEN** the system stores the complete analysis and gate result as candidate-only lineage and leaves the source observation and factor input unchanged

#### Scenario: Persist a failed analysis

- **WHEN** download, extraction, gateway, schema, gate, or database persistence fails
- **THEN** the system stores the classified failure or run diagnostic and does not create a resolved evidence row

#### Scenario: Re-run with a changed prompt or model

- **WHEN** the same event is analyzed with a different model, profile, prompt, schema, or parser version
- **THEN** the system creates a new analysis run keyed by the new input/version hash and retains the previous run for audit

### Requirement: Explicit review SHALL control resolved effective dates

The system SHALL provide an explicit review operation that selects evidence, records reviewer identity, review time, effective date, date basis, decision, and notes. A `resolved` decision SHALL require a single non-null date, valid date basis, at least one verified official page quote, and no unresolved conflict. The operation SHALL write existing effective-date evidence using `resolved` while leaving raw CNInfo `ex_date` unchanged.

#### Scenario: Human resolves an event

- **WHEN** a reviewer confirms one official announcement and one effective date with a page-level quote
- **THEN** the system writes a resolved evidence record linked to the source event and stores the review lineage

#### Scenario: Human rejects all candidates

- **WHEN** a reviewer determines that candidates are unrelated or do not establish an effective date
- **THEN** the system marks the selected evidence rejected or unresolved and does not expose a resolved date to factor derivation

#### Scenario: A source event has conflicting resolved reviews

- **WHEN** different reviews resolve the same source event to different dates
- **THEN** the factor lookup ignores the event and reports a resolved-date conflict until a single review decision supersedes the conflict

### Requirement: Factor derivation SHALL use only unique resolved dates

The CNInfo factor path SHALL use an effective date only when the source event has exactly one non-conflicting `resolved` evidence date whose gates and review requirements pass. Reviewed economic terms SHALL be normalized to per-share values in a separate overlay and SHALL fill only missing raw CNInfo fields. It SHALL never use candidate, validated-candidate, manual-required, rejected, no-evidence, or conflicting results. It SHALL preserve the original CNInfo event fields and identify the date and economic-field basis as derived official-announcement evidence.

#### Scenario: Use an approved derived date

- **WHEN** a source event has one resolved official date and no conflict
- **THEN** CNInfo factor derivation may use that date and records the evidence key/date basis in lineage

#### Scenario: No resolved date exists

- **WHEN** an event has only candidate or manual-review results
- **THEN** factor derivation leaves the event pending and reports the missing resolved evidence

#### Scenario: Reviewed economic terms fill a partial event

- **WHEN** an official quote explicitly supports a missing cash, bonus, capitalization, rights ratio, or rights-price field and a reviewer approves it
- **THEN** the system stores a per-share reviewed overlay, keeps the raw CNInfo observation unchanged, and permits factor derivation to fill only that missing field

### Requirement: Historical and incremental analysis SHALL be bounded and resumable

The system SHALL provide a manual scheduler task for historical candidate analysis and future incremental candidates with instrument, date range, exchanges, max events, offset, profile, dry-run, document download, OCR, resume, and write controls. Task checkpoints SHALL bind target event keys, parameters, model/profile, prompt/schema/parser versions, and candidate input hashes. A single event failure SHALL not discard successful events in the same batch.

#### Scenario: Dry-run historical analysis

- **WHEN** an operator runs the task with `dry_run=true`
- **THEN** the task may read or use temporary documents and fake/real configured analysis according to policy, but does not write resolved evidence, raw observations, or production factors, and reports planned/processed counts

#### Scenario: Resume after interruption

- **WHEN** a write task is interrupted after some event keys finish
- **THEN** `resume=true` skips only identical completed inputs and retries incomplete or failed keys without duplicating artifacts, pages, analyses, or evidence

#### Scenario: Future incremental candidate

- **WHEN** CNInfo daily ingestion creates a new meaningful partial event or a new candidate announcement
- **THEN** the same task/service can discover or accept that event, archive its official document, analyze it under the current schema, and leave it candidate-only until review

#### Scenario: Task exceeds one batch

- **WHEN** the number of target events exceeds `max_events`
- **THEN** the report returns a deterministic continuation offset and marks the run partial until all target batches complete

### Requirement: Analysis and review queries SHALL be auditable and read/write explicit

The system SHALL expose read-only queries for document status, page extraction status, LLM analysis runs/results, gate failures, review queues, and event lineage. Review writes SHALL require an explicit action and reviewer identity; normal query endpoints SHALL never change resolution state.

#### Scenario: Query an event lineage

- **WHEN** an operator queries an instrument and source event key
- **THEN** the response includes the raw event reference, candidate announcements, artifact/page status, analysis runs, gate results, review actions, and resolved-date status

#### Scenario: Query a review queue

- **WHEN** an operator filters `manual_required`, `conflict`, or `validated_candidate`
- **THEN** the API returns paginated items with evidence links and does not mutate any row

#### Scenario: Review request lacks evidence

- **WHEN** a review write omits a valid evidence key, exact quote, date basis, or reviewer identity for a resolved action
- **THEN** the API rejects the request and leaves existing resolution state unchanged

### Requirement: LLM execution SHALL remain disabled until quality gates are met

The production scheduler SHALL keep automatic LLM execution disabled by default. Automatic resolved promotion SHALL require a frozen benchmark, human gold labels, evidence citation validation, zero unsupported-date cases, and an explicit operator/configuration switch. Before promotion, all successful analyses SHALL remain candidate or manual-review states.

#### Scenario: Default deployment

- **WHEN** the application starts with the default configuration
- **THEN** no LLM company-action task is scheduled and no model request is made

#### Scenario: Candidate-only pilot

- **WHEN** an operator enables bounded analysis but automatic promotion is disabled
- **THEN** the task may persist analysis candidates and reports, but no model result can become resolved without review

#### Scenario: Promotion gate is not satisfied

- **WHEN** benchmark or evidence precision thresholds are missing or fail
- **THEN** automatic resolved promotion remains unavailable and the task reports the gate blocker
