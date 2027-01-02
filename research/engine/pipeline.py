"""Declarative DAG orchestrator for multi-module Research Engine v2 pipelines."""

from __future__ import annotations

import copy
import heapq
import time
from datetime import date
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field

from .contracts import (
    ModuleExecutionResult,
    ResearchExecutionContext,
    stable_payload_hash,
)
from .registry import ResearchModuleRegistry


class PipelineValidationError(ValueError):
    """Raised when a ResearchPipelineSpec fails structural/DAG validation."""


class BindingResolutionError(ValueError):
    """Raised when a dot-path input binding cannot be resolved from upstream results."""


class PipelineStepSpec(BaseModel):
    """Declarative specification for one step inside a research pipeline DAG."""

    model_config = ConfigDict(extra="forbid")

    step_id: str = Field(min_length=1)
    module_id: str = Field(min_length=1)
    depends_on: List[str] = Field(default_factory=list)
    inputs: Dict[str, Any] = Field(default_factory=dict)
    config: Dict[str, Any] = Field(default_factory=dict)
    input_bindings: Dict[str, str] = Field(default_factory=dict)
    optional: bool = False


class ResearchPipelineSpec(BaseModel):
    """Declarative multi-module DAG specification executed by ``ResearchPipelineRunner``."""

    model_config = ConfigDict(extra="forbid")

    pipeline_id: str = Field(default="research_pipeline", min_length=1)
    name: str = ""
    as_of_date: Optional[str] = None
    instrument_id: Optional[str] = None
    research_mode: bool = False
    fail_fast: bool = True
    steps: List[PipelineStepSpec] = Field(min_length=1)


class PipelineStepResult(BaseModel):
    """Execution summary and module envelope for one pipeline step."""

    model_config = ConfigDict(extra="allow")

    step_id: str
    module_id: str
    status: str
    result: Optional[ModuleExecutionResult] = None
    resolved_bindings: Dict[str, Any] = Field(default_factory=dict)
    error: Optional[str] = None
    elapsed_ms: float = 0.0


class PipelineExecutionResult(BaseModel):
    """Aggregate result envelope returned after running a ``ResearchPipelineSpec``."""

    model_config = ConfigDict(extra="allow")

    pipeline_id: str
    status: str
    as_of_date: str
    execution_order: List[str]
    steps: Dict[str, PipelineStepResult]
    pipeline_hash: str
    data_available_cutoff: Optional[str] = None
    warnings: List[str] = Field(default_factory=list)
    blockers: List[str] = Field(default_factory=list)
    elapsed_ms: float = 0.0


def _unwrap_value(obj: Any) -> Any:
    if isinstance(obj, BaseModel):
        return obj.model_dump(mode="json")
    return obj


def resolve_binding_path(
    path: str,
    step_results: Dict[str, ModuleExecutionResult],
) -> Any:
    """Resolve dot-path like ``steps.<step_id>.data.scenarios.1.upside`` cleanly."""
    parts = [segment for segment in str(path).split(".") if segment != ""]
    if len(parts) < 2 or parts[0] != "steps":
        raise BindingResolutionError(
            f"binding_resolution_failed: path '{path}' must start with 'steps.<step_id>'"
        )
    step_id = parts[1]
    if step_id not in step_results:
        raise BindingResolutionError(
            f"binding_resolution_failed: upstream step '{step_id}' has no result for '{path}'"
        )
    current: Any = step_results[step_id].model_dump(mode="json")
    for token in parts[2:]:
        current = _unwrap_value(current)
        if isinstance(current, dict):
            if token not in current:
                raise BindingResolutionError(
                    f"binding_resolution_failed: key '{token}' not found in '{path}'"
                )
            current = current[token]
        elif isinstance(current, list):
            try:
                idx = int(token)
            except ValueError as exc:
                raise BindingResolutionError(
                    f"binding_resolution_failed: list index '{token}' is not an integer in '{path}'"
                ) from exc
            if idx < 0 or idx >= len(current):
                raise BindingResolutionError(
                    f"binding_resolution_failed: index {idx} out of range in '{path}'"
                )
            current = current[idx]
        else:
            raise BindingResolutionError(
                f"binding_resolution_failed: cannot traverse '{token}' on scalar in '{path}'"
            )
    return copy.deepcopy(current)


def _set_nested_target(target: Dict[str, Any], target_path: str, value: Any) -> None:
    """Inject value at top-level or nested dot target (supporting list integer indices)."""
    parts = [segment for segment in str(target_path).split(".") if segment != ""]
    if not parts:
        raise BindingResolutionError("binding_resolution_failed: empty target key")
    if len(parts) == 1:
        target[parts[0]] = value
        return
    cursor: Any = target
    for pos, token in enumerate(parts[:-1]):
        next_is_index = parts[pos + 1].isdigit()
        if isinstance(cursor, dict):
            if token not in cursor or cursor[token] is None:
                cursor[token] = [] if next_is_index else {}
            cursor = cursor[token]
        elif isinstance(cursor, list):
            try:
                idx = int(token)
            except ValueError as exc:
                raise BindingResolutionError(
                    f"binding_resolution_failed: invalid list target index '{token}' in '{target_path}'"
                ) from exc
            while len(cursor) <= idx:
                cursor.append([] if next_is_index else {})
            cursor = cursor[idx]
        else:
            raise BindingResolutionError(
                f"binding_resolution_failed: cannot assign nested target '{target_path}'"
            )
    last = parts[-1]
    if isinstance(cursor, dict):
        cursor[last] = value
    elif isinstance(cursor, list):
        try:
            idx = int(last)
        except ValueError as exc:
            raise BindingResolutionError(
                f"binding_resolution_failed: invalid final list index '{last}' in '{target_path}'"
            ) from exc
        while len(cursor) <= idx:
            cursor.append(None)
        cursor[idx] = value
    else:
        raise BindingResolutionError(
            f"binding_resolution_failed: cannot set leaf '{last}' in '{target_path}'"
        )


def validate_and_sort_pipeline(
    spec: ResearchPipelineSpec,
    registry: ResearchModuleRegistry,
) -> List[PipelineStepSpec]:
    """Validate DAG uniqueness, module registry membership, and return Kahn topo order."""
    step_map: Dict[str, PipelineStepSpec] = {}
    decl_order: Dict[str, int] = {}
    for idx, step in enumerate(spec.steps):
        if step.step_id in step_map:
            raise PipelineValidationError(f"duplicate step_id: {step.step_id}")
        if not registry.has(step.module_id):
            raise PipelineValidationError(
                f"unknown module_id '{step.module_id}' in step '{step.step_id}'"
            )
        step_map[step.step_id] = step
        decl_order[step.step_id] = idx

    indegree: Dict[str, int] = {sid: 0 for sid in step_map}
    dependents: Dict[str, List[str]] = {sid: [] for sid in step_map}
    for step in spec.steps:
        seen_deps = set()
        for dep in step.depends_on:
            if dep == step.step_id:
                raise PipelineValidationError(f"dependency cycle: step '{dep}' depends on itself")
            if dep not in step_map:
                raise PipelineValidationError(
                    f"unknown depends_on '{dep}' referenced by step '{step.step_id}'"
                )
            if dep not in seen_deps:
                seen_deps.add(dep)
                indegree[step.step_id] += 1
                dependents[dep].append(step.step_id)

    heap: List[tuple[int, str]] = [
        (decl_order[sid], sid) for sid, deg in indegree.items() if deg == 0
    ]
    heapq.heapify(heap)
    ordered: List[PipelineStepSpec] = []
    while heap:
        _, current_id = heapq.heappop(heap)
        ordered.append(step_map[current_id])
        for nxt_id in dependents[current_id]:
            indegree[nxt_id] -= 1
            if indegree[nxt_id] == 0:
                heapq.heappush(heap, (decl_order[nxt_id], nxt_id))

    if len(ordered) != len(step_map):
        remaining = sorted(sid for sid, deg in indegree.items() if deg > 0)
        raise PipelineValidationError(
            f"dependency cycle detected among steps: {', '.join(remaining)}"
        )
    return ordered


def _is_step_failure(result: ModuleExecutionResult) -> bool:
    if result.status not in {"success", "partial"}:
        return True
    if result.readiness.status in {"unavailable", "not_ready", "anomalous"}:
        return True
    if not result.readiness.ready:
        return True
    return False


class ResearchPipelineRunner:
    """Executes declarative multi-module DAG specs over ``ResearchModuleRegistry``."""

    def __init__(self, registry: ResearchModuleRegistry) -> None:
        self.registry = registry

    async def run(
        self,
        spec: ResearchPipelineSpec,
        *,
        services: Optional[Dict[str, Any]] = None,
        caller: str = "api",
    ) -> PipelineExecutionResult:
        started_all = time.perf_counter()
        ordered_steps = validate_and_sort_pipeline(spec, self.registry)
        as_of = str(spec.as_of_date or date.today().isoformat())[:10]

        module_results: Dict[str, ModuleExecutionResult] = {}
        step_outputs: Dict[str, PipelineStepResult] = {}
        failed_steps: set[str] = set()
        warnings: List[str] = []
        blockers: List[str] = []
        strictest_cutoff: Optional[str] = None
        halted = False

        for step in ordered_steps:
            if halted:
                step_outputs[step.step_id] = PipelineStepResult(
                    step_id=step.step_id,
                    module_id=step.module_id,
                    status="skipped",
                    error="pipeline_halted_fail_fast",
                )
                continue

            upstream_failed = [d for d in step.depends_on if d in failed_steps]
            if upstream_failed:
                failed_steps.add(step.step_id)
                msg = f"blocked_by_failed_dependencies:{','.join(upstream_failed)}"
                step_outputs[step.step_id] = PipelineStepResult(
                    step_id=step.step_id,
                    module_id=step.module_id,
                    status="skipped",
                    error=msg,
                )
                if not step.optional:
                    blockers.append(f"{step.step_id}:{msg}")
                continue

            step_started = time.perf_counter()
            step_inputs = copy.deepcopy(step.inputs)
            resolved_bindings: Dict[str, Any] = {}
            try:
                for target_key, source_path in step.input_bindings.items():
                    val = resolve_binding_path(source_path, module_results)
                    _set_nested_target(step_inputs, target_key, val)
                    resolved_bindings[target_key] = val
            except BindingResolutionError as exc:
                failed_steps.add(step.step_id)
                err_msg = str(exc)
                step_outputs[step.step_id] = PipelineStepResult(
                    step_id=step.step_id,
                    module_id=step.module_id,
                    status="failed",
                    resolved_bindings=resolved_bindings,
                    error=err_msg,
                    elapsed_ms=round((time.perf_counter() - step_started) * 1000.0, 3),
                )
                if not step.optional:
                    blockers.append(f"{step.step_id}:{err_msg}")
                    if spec.fail_fast:
                        halted = True
                else:
                    warnings.append(f"optional_step_failed:{step.step_id}:{err_msg}")
                continue

            context = ResearchExecutionContext(
                as_of_date=as_of,
                instrument_id=step_inputs.get("instrument_id") or spec.instrument_id,
                research_mode=spec.research_mode,
                caller=caller,
            )
            try:
                mod_result = await self.registry.execute(
                    step.module_id,
                    context=context,
                    inputs=step_inputs,
                    config=step.config,
                    services=services,
                )
            except Exception as exc:
                failed_steps.add(step.step_id)
                err_msg = f"{type(exc).__name__}: {exc}"
                step_outputs[step.step_id] = PipelineStepResult(
                    step_id=step.step_id,
                    module_id=step.module_id,
                    status="failed",
                    resolved_bindings=resolved_bindings,
                    error=err_msg,
                    elapsed_ms=round((time.perf_counter() - step_started) * 1000.0, 3),
                )
                if not step.optional:
                    blockers.append(f"{step.step_id}:{err_msg}")
                    if spec.fail_fast:
                        halted = True
                else:
                    warnings.append(f"optional_step_failed:{step.step_id}:{err_msg}")
                continue

            if mod_result.data_available_cutoff:
                step_cutoff = str(mod_result.data_available_cutoff)[:10]
                if step_cutoff > as_of:
                    pit_err = f"{step.step_id}:pit_cutoff_exceeded:{step_cutoff}>{as_of}"
                    failed_steps.add(step.step_id)
                    step_outputs[step.step_id] = PipelineStepResult(
                        step_id=step.step_id,
                        module_id=step.module_id,
                        status="failed",
                        result=mod_result,
                        resolved_bindings=resolved_bindings,
                        error=pit_err,
                        elapsed_ms=round((time.perf_counter() - step_started) * 1000.0, 3),
                    )
                    if not step.optional:
                        blockers.append(pit_err)
                        if spec.fail_fast:
                            halted = True
                    else:
                        warnings.append(f"optional_step_pit_violation:{pit_err}")
                    continue
                if strictest_cutoff is None or step_cutoff < strictest_cutoff:
                    strictest_cutoff = step_cutoff

            if isinstance(mod_result.data, dict) and mod_result.data.get("valuation_date"):
                vdate = str(mod_result.data["valuation_date"])[:10]
                if vdate > as_of:
                    vdate_err = f"{step.step_id}:pit_valuation_date_exceeded:{vdate}>{as_of}"
                    failed_steps.add(step.step_id)
                    step_outputs[step.step_id] = PipelineStepResult(
                        step_id=step.step_id,
                        module_id=step.module_id,
                        status="failed",
                        result=mod_result,
                        resolved_bindings=resolved_bindings,
                        error=vdate_err,
                        elapsed_ms=round((time.perf_counter() - step_started) * 1000.0, 3),
                    )
                    if not step.optional:
                        blockers.append(vdate_err)
                        if spec.fail_fast:
                            halted = True
                    else:
                        warnings.append(f"optional_step_pit_violation:{vdate_err}")
                    continue

            module_results[step.step_id] = mod_result
            step_failed = _is_step_failure(mod_result)
            step_error: Optional[str] = None
            if step_failed:
                failed_steps.add(step.step_id)
                step_error = f"status={mod_result.status};readiness={mod_result.readiness.status}"
                anomaly_flags = (
                    mod_result.data.get("anomaly_flags")
                    if isinstance(mod_result.data, dict)
                    else None
                )
                if anomaly_flags:
                    step_error += f";anomalies={','.join(str(a) for a in anomaly_flags)}"
                if mod_result.blockers:
                    step_error += f";blockers={','.join(str(b) for b in mod_result.blockers)}"
                if not step.optional:
                    blockers.append(
                        f"{step.step_id}:{step_error}"
                    )
                    if spec.fail_fast:
                        halted = True
                else:
                    warnings.append(
                        f"optional_step_status:{step.step_id}:{mod_result.status}"
                    )

            step_outputs[step.step_id] = PipelineStepResult(
                step_id=step.step_id,
                module_id=step.module_id,
                status=mod_result.status,
                result=mod_result,
                resolved_bindings=resolved_bindings,
                error=step_error,
                elapsed_ms=round((time.perf_counter() - step_started) * 1000.0, 3),
            )

        required_failures = [
            s.step_id
            for s in ordered_steps
            if not s.optional
            and (
                step_outputs[s.step_id].status not in {"success", "partial"}
                or s.step_id in failed_steps
            )
        ]
        any_success = any(
            step_outputs[s.step_id].status in {"success", "partial"}
            and s.step_id not in failed_steps
            for s in ordered_steps
        )
        if not required_failures:
            overall_status = "success"
        elif any_success:
            overall_status = "partial"
        else:
            overall_status = "failed"

        pipeline_hash = stable_payload_hash(
            {
                "spec": spec.model_dump(mode="json"),
                "as_of_date": as_of,
                "execution_order": [s.step_id for s in ordered_steps],
                "step_hashes": {
                    sid: {
                        "input_hash": r.input_hash,
                        "parameter_hash": r.parameter_hash,
                        "status": r.status,
                    }
                    for sid, r in sorted(module_results.items())
                },
            }
        )

        return PipelineExecutionResult(
            pipeline_id=spec.pipeline_id,
            status=overall_status,
            as_of_date=as_of,
            execution_order=[s.step_id for s in ordered_steps],
            steps=step_outputs,
            pipeline_hash=pipeline_hash,
            data_available_cutoff=strictest_cutoff or as_of,
            warnings=warnings,
            blockers=blockers,
            elapsed_ms=round((time.perf_counter() - started_all) * 1000.0, 3),
        )


__all__ = [
    "BindingResolutionError",
    "PipelineExecutionResult",
    "PipelineStepResult",
    "PipelineStepSpec",
    "PipelineValidationError",
    "ResearchPipelineRunner",
    "ResearchPipelineSpec",
    "resolve_binding_path",
    "validate_and_sort_pipeline",
]
