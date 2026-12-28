## Why

CNInfo title classification currently submits bounded LLM chunks sequentially. A
10-event dry run required three independent Grok requests and about nine minutes,
although the common gateway and upstream CDN can support controlled concurrency.

## What Changes

- Add deterministic bounded concurrency to CNInfo announcement-title classification.
- Use a dedicated title-classification LLM profile so higher concurrency does not
  change full-document semantic extraction limits.
- Preserve exact event and announcement identity validation, item-isolated errors,
  deterministic merge order, request lineage, and retry governance.
- Expose configured concurrency and request metrics in scheduler parameters and reports.
- Validate with a five-request live dry run before considering a higher limit.

## Impact

Affected areas are the CNInfo title classifier, DataManager and scheduler parameter
plumbing, LLM profile configuration, reporting, and focused tests. Raw observations,
resolved evidence, production factors, and full-document LLM concurrency are unchanged.
