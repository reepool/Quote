## Context

CNInfo loaders are imported from AkShare and execute synchronous POST requests.
AkShare assumes every successful-looking response contains a `records` key and
does not retry missing-key or JSON failures. The project already clones these
loaders to enforce timeouts and captures the last decoded payload, providing a
local boundary where reliability can be added without changing AkShare.

## Goals / Non-Goals

**Goals:**

- Recover transient CNInfo responses through bounded sequential retries.
- Keep request concurrency at one and preserve the outer task throttle.
- Produce actionable final errors while retaining fail-closed coverage states.
- Keep the existing checkpoint parameters and source-specific storage intact.

**Non-Goals:**

- Do not repair deterministic missing CNInfo business fields.
- Do not add BSE, TDX, Eastmoney, or announcement fallback data to CNInfo rows.
- Do not change factor construction, source selection, or production reads.

## Decisions

- Retry only loader execution failures before normalization. This covers
  missing `records`, JSON decode, timeout, and transport errors while avoiding
  repeated requests for deterministic column or field-quality failures.
- Use three total attempts with bounded exponential backoff. Calls remain
  synchronous inside the existing worker thread, so no new concurrency is
  introduced.
- Treat a confirmed successful empty payload as a valid empty result without
  retrying it.
- On exhaustion, include exception type, result code, result message, and
  payload keys in the endpoint error. Raw payload data is not copied into logs.
- Keep retry settings internal to the provider in this bug-fix change so the
  historical checkpoint parameter hash remains compatible with the completed
  full-market run.

## Risks / Trade-offs

- [Retries increase latency during source degradation] -> Cap attempts and
  backoff; do not retry deterministic post-load validation failures.
- [CNInfo may remain unavailable for a long period] -> Preserve indeterminate
  status and checkpoint retry semantics after attempts are exhausted.
- [An empty response could be mistaken for transient failure] -> Retain the
  existing confirmed-empty detection based on successful result metadata.

