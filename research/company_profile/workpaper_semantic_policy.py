"""Opt-in semantic guidance; no programmatic judgment of open language."""
from __future__ import annotations

SEMANTIC_BOUNDARY_FLAG = "workpaper_semantic_boundary_policy"
SEMANTIC_BOUNDARY_POLICY = "company_profile_semantic_boundary.v2"
PRIOR_READING_SCOPES_FLAG = "workpaper_prior_reading_scopes"

SEMANTIC_BOUNDARY_INSTRUCTIONS = """Semantic boundary policy: company_profile_semantic_boundary.v2.
In this contract, business_segment and 'industry row' mean THIS company's own business,
product or industry-classified operating/revenue row, never external industry-wide totals,
market statistics or another actor's business. Keep useful source-supported industry context
and autonomous company features with their actual external actor stated in the narrative.
When the existing subject enums cannot express that actor faithfully, use unclear with a
specific reason; independently mark EACH affected metric unclear with uncertainty_reason
and its own source scope, unsuitable for company aggregation/comparison. Do not turn
industry context into a company segment, delete useful context merely for lack of an enum,
or use unclear to excuse wrong text, numbers, period or citations.
Not found in selected/read/checked material is NOT 'the annual report does not disclose'.
State the actual checked scope and remaining uncertainty. A whole-report absence claim
requires evidence establishing that scope; neither missing local evidence nor a section's
silence establishes it. In source review independently check both boundaries, including
negative assertions in facts AND limitations. Use existing findings/local subject or metric
limits, or narrowly repair requested targets, preserving supported narrative and other facts.
Apply the same meanings in extraction, initial review, repair and own final verification;
do not infer missing answers, add review rounds or relax any source/number/period checks.
"""

COMPLEMENTARY_READING_INSTRUCTIONS = """For targeted_reading, use its concrete questions and
prior_reading_scopes as navigation context, NOT as evidence or previous answers. Seek
report-local complementary evidence that can resolve what was not obtained in those scopes.
An already-read business overview, performance table, amount, project progress or list of
services does not by itself answer an unresolved earning-mechanism question. Consider compact
income policies, specific income-item notes, segment definitions or other relevant passages
when the heading tree suggests they add evidence; no chapter family, payer, rate or supply
chain detail is mandatory. Do not mechanically repeat the same overview. Re-reading or an
overlapping subsection is allowed when it supplies necessary context or actually answers the
question; explain the choice and any remaining gap. Keep the existing selection/character
and task budgets; no forced financial-note selection, all-field completion or extra loop.
"""


def resolve_semantic_boundary_policy(selected, saved=None, *, retained=False):
    """Keep retained review stages on their original prompt contract."""
    for value in (selected, saved):
        if value not in (None, SEMANTIC_BOUNDARY_POLICY):
            raise ValueError("unsupported workpaper semantic boundary policy")
    if retained and selected is not None and selected != saved:
        raise ValueError("retained review semantic boundary policy differs from its original contract")
    return saved if selected is None else selected


def semantic_boundary_wire_schema(schema: dict) -> dict:
    """Clarify subject descriptions in this request only; keep validation identical."""
    from copy import deepcopy
    from .workpaper import SUBJECT_SCOPE_DESCRIPTION

    result = deepcopy(schema)
    description = SUBJECT_SCOPE_DESCRIPTION.replace(
        "the specified business, product or industry row.",
        "THIS company's own specified business, product or industry-classified operating row, "
        "never external industry-wide totals, market statistics or another actor's business.",
    ) + " Check each metric's own actor independently; unclear cannot be used for company aggregation/comparison."

    def clarify(node):
        if isinstance(node, dict):
            subject = node.get("properties", {}).get("subject_scope")
            if isinstance(subject, dict):
                subject["description"] = description
            for value in node.values():
                clarify(value)
        elif isinstance(node, list):
            for value in node:
                clarify(value)
    clarify(result)
    return result
