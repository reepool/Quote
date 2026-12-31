"""Schemas, constants, prompt payloads, and result dataclasses for CNInfo LLM resolution."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Mapping, Optional, Sequence

from utils.llm import stable_hash
from .cninfo_corporate_action_documents import CorporateActionPageText

LEGACY_SCHEMA_VERSION = "cninfo_corporate_action_resolution.v1"
FACT_SCHEMA_VERSION = "cninfo_corporate_action_resolution.v2"
SCHEMA_VERSION = "cninfo_corporate_action_resolution.v3"
SEMANTIC_VERIFICATION_SCHEMA_VERSION = (
    "cninfo_corporate_action_semantic_verification.v1"
)
PROMPT_VERSION = "cninfo_corporate_action_resolution_prompt.v5"
SEMANTIC_VERIFICATION_PROMPT_VERSION = (
    "cninfo_corporate_action_semantic_verification_prompt.v2"
)
PARSER_VERSION = "cninfo_corporate_action_resolution_validator.v10"
REVALIDATABLE_PARSER_VERSIONS = frozenset({
    PARSER_VERSION,
    "cninfo_corporate_action_resolution_validator.v9",
    "cninfo_corporate_action_resolution_validator.v8",
})
AUTO_PROMOTION_POLICY_VERSION = "cninfo_corporate_action_auto_promotion.v1"
AUTO_PROMOTION_REVIEWER = "system:cninfo_auto_promotion.v1"
AUTO_PROMOTION_MIN_CONFIDENCE = Decimal("0.90")
DETERMINISTIC_ANALYSIS_DIAGNOSTIC_FIELDS = frozenset({
    "economic_primitive_validation_warnings",
})
MAX_EVENT_PAGES = 40
MAX_EVENT_CHARACTERS = 60000
MAX_EVENT_PROMPT_CHARACTERS = 75000
MAX_EVENT_CANDIDATES = 25
MAX_ANALYSIS_OUTPUT_TOKENS = 16384
MAX_EVIDENCE_ITEMS = 12
MAX_ALTERNATIVE_DATES = 12
MAX_DATE_FACTS = 24
MAX_ECONOMIC_PRIMITIVES = 32
MAX_ECONOMIC_DERIVATIONS = 64
MAX_CONFLICTS = 12
MAX_SEMANTIC_BINDINGS = 4
MAX_SEMANTIC_ASSERTIONS = MAX_DATE_FACTS + MAX_ECONOMIC_PRIMITIVES
MAX_SEMANTIC_BINDING_CHARACTERS = 320
MAX_SEMANTIC_VERIFICATION_OUTPUT_TOKENS = 8192
DERIVATION_TOLERANCE = Decimal("1e-8")

_DATE_TYPES = (
    "ex_date",
    "ex_dividend_date",
    "implementation_date",
    "record_date",
    "payment_date",
    "share_arrival_date",
    "listing_date",
    "resumption_date",
    "consideration_payment_date",
    "unknown",
)
_SUPPORT_FIELDS = (
    "effective_date",
    "effective_date_type",
    "date_basis",
    "event_type",
    "event_stage",
    "cash_dividend",
    "bonus_shares",
    "capitalization_shares",
    "rights_shares",
    "rights_price",
)
_SHARE_UNIT_ALIASES = {
    "per_share": "per_share",
    "per share": "per_share",
    "每股": "per_share",
    "每1股": "per_share",
    "每一股": "per_share",
    "per_10_shares": "per_10_shares",
    "per 10 shares": "per_10_shares",
    "per10shares": "per_10_shares",
    "每10股": "per_10_shares",
    "每十股": "per_10_shares",
}
_RIGHTS_PRICE_UNIT_ALIASES = {
    "currency_per_share": "currency_per_share",
    "currency per share": "currency_per_share",
    "元/股": "currency_per_share",
    "元每股": "currency_per_share",
    "每股元": "currency_per_share",
    "每股": "currency_per_share",
}
_CURRENCY_ALIASES = {
    "CNY": "CNY",
    "RMB": "CNY",
    "人民币": "CNY",
    "人民币元": "CNY",
    "元": "CNY",
}
_EVENT_TYPE_ALIASES = {
    "cash_dividend": "dividend",
    "bonus_shares": "bonus_issue",
    "capitalization_issue": "capitalization",
    "rights": "rights_issue",
    "mixed_distribution": "mixed",
}

_ECONOMIC_TERM_FIELDS = (
    "cash_dividend",
    "bonus_shares",
    "capitalization_shares",
    "rights_shares",
    "rights_price",
)
_ECONOMIC_FIELD_ALIASES = {
    "cash_dividend": {"cash_dividend", "cash_dividend_per_share"},
    "bonus_shares": {"bonus_shares", "bonus_shares_per_share"},
    "capitalization_shares": {
        "capitalization_shares",
        "capitalization_shares_per_share",
    },
    "rights_shares": {"rights_shares", "rights_shares_per_share"},
    "rights_price": {"rights_price"},
}
# Legacy v1 direct-term validation only. The v3 path validates typed spans.
_ECONOMIC_VALUE_PATTERNS = {
    "cash_dividend": (
        r"(?:派(?:发)?(?:现金)?(?:红利|股利)?|现金(?:红利|股利)|股息)"
        r"[^。；;\n]{0,40}?(\d+(?:\.\d+)?)",
    ),
    "bonus_shares": (
        r"送(?:红)?股?[^。；;\n]{0,20}?(\d+(?:\.\d+)?)",
    ),
    "capitalization_shares": (
        r"转(?:增)?[^。；;\n]{0,20}?(\d+(?:\.\d+)?)",
    ),
    "rights_shares": (
        r"配(?:售)?(?:股)?[^。；;\n]{0,24}?(\d+(?:\.\d+)?)\s*股",
        r"配股比例[^。；;\n]{0,20}?(\d+(?:\.\d+)?)",
    ),
    "rights_price": (
        r"配股(?:价|价格)[^。；;\n]{0,20}?(\d+(?:\.\d+)?)",
        r"每股配股价[^。；;\n]{0,20}?(\d+(?:\.\d+)?)",
    ),
}
_PRIMITIVE_FACT_TYPES = (
    "cash_total",
    "cash_ratio",
    "bonus_share_total",
    "bonus_ratio",
    "capitalization_share_total",
    "capitalization_ratio",
    "rights_share_total",
    "rights_ratio",
    "rights_price",
    "base_share_count",
)
_PRIMITIVE_UNITS = (
    "CNY",
    "10k_CNY",
    "shares",
    "10k_shares",
    "per_share",
    "per_10_shares",
    "CNY_per_share",
    "CNY_per_10_shares",
)
_BENEFICIARY_SCOPES = (
    "all_shareholders",
    "circulating_shareholders",
    "eligible_shareholders",
    "rights_eligible_shareholders",
    "restructuring_recipients",
    "unknown",
)

LEGACY_ANALYSIS_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": [
        "schema_version", "instrument_id", "source_event_key", "event_match",
        "analysis_status", "event_type", "event_stage", "effective_date",
        "effective_date_type", "date_basis", "economic_terms", "evidence",
        "alternative_dates", "conflicts", "confidence", "reason",
    ],
    "properties": {
        "schema_version": {"type": "string", "enum": [LEGACY_SCHEMA_VERSION]},
        "instrument_id": {"type": "string", "minLength": 1, "maxLength": 32},
        "source_event_key": {"type": "string", "minLength": 1, "maxLength": 64},
        "event_match": {"type": "boolean"},
        "analysis_status": {"type": "string", "enum": [
            "resolved_candidate", "manual_required", "no_matching_evidence", "rejected_candidate",
        ]},
        "event_type": {"type": "string", "enum": [
            "dividend", "bonus_issue", "capitalization", "rights_issue",
            "share_reform", "restructuring_capitalization", "mixed", "unknown",
        ]},
        "event_stage": {"type": "string", "enum": [
            "proposal", "approved", "expected", "implemented", "completed",
            "cancelled", "corrected", "ambiguous",
        ]},
        "effective_date": {
            "type": ["string", "null"],
            "pattern": r"^\d{4}-\d{2}-\d{2}$",
        },
        "effective_date_type": {"type": "string", "enum": list(_DATE_TYPES)},
        "date_basis": {
            "type": ["string", "null"],
            "maxLength": 160,
        },
        "economic_terms": {
            "type": "object",
            "required": [
                "cash_dividend", "bonus_shares", "capitalization_shares",
                "rights_shares", "rights_price",
            ],
            "properties": {
                name: {
                    "anyOf": [
                        {"type": "null"},
                        {
                            "type": "object",
                            "required": ["value", "unit", "currency"],
                            "properties": {
                                "value": {
                                    "type": "number",
                                    "minimum": 0,
                                    "maximum": 1000000,
                                },
                                "unit": {
                                    "type": "string",
                                    "enum": (
                                        ["currency_per_share"]
                                        if name == "rights_price"
                                        else ["per_share", "per_10_shares"]
                                    ),
                                },
                                "currency": {
                                    "type": ["string", "null"],
                                    "enum": ["CNY", None],
                                },
                            },
                            "additionalProperties": False,
                        },
                    ]
                }
                for name in (
                    "cash_dividend", "bonus_shares", "capitalization_shares",
                    "rights_shares", "rights_price",
                )
            },
            "additionalProperties": False,
        },
        "evidence": {
            "type": "array",
            "maxItems": MAX_EVIDENCE_ITEMS,
            "items": {
                "type": "object",
                "required": [
                    "announcement_id", "section_id", "page_number", "text_hash",
                    "exact_quote", "supports_fields",
                ],
                "properties": {
                    "announcement_id": {
                        "type": "string", "minLength": 1, "maxLength": 128,
                    },
                    "section_id": {
                        "type": "string", "minLength": 1, "maxLength": 180,
                    },
                    "page_number": {"type": "integer", "minimum": 1},
                    "text_hash": {
                        "type": "string", "minLength": 32, "maxLength": 128,
                    },
                    "exact_quote": {
                        "type": "string", "minLength": 1, "maxLength": 1600,
                    },
                    "supports_fields": {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": len(_SUPPORT_FIELDS),
                        "uniqueItems": True,
                        "items": {"type": "string", "enum": list(_SUPPORT_FIELDS)},
                    },
                },
                "additionalProperties": False,
            },
        },
        "alternative_dates": {
            "type": "array",
            "maxItems": MAX_ALTERNATIVE_DATES,
            "items": {
                "type": "object",
                "required": ["date", "date_type", "date_basis", "reason"],
                "properties": {
                    "date": {
                        "type": "string",
                        "pattern": r"^\d{4}-\d{2}-\d{2}$",
                    },
                    "date_type": {"type": "string", "enum": list(_DATE_TYPES)},
                    "date_basis": {"type": ["string", "null"], "maxLength": 160},
                    "reason": {"type": "string", "maxLength": 500},
                },
                "additionalProperties": False,
            },
        },
        "conflicts": {
            "type": "array",
            "maxItems": MAX_CONFLICTS,
            "items": {"type": "string", "minLength": 1, "maxLength": 500},
        },
        "confidence": {"type": "number", "minimum": 0, "maximum": 1},
        "reason": {"type": "string", "maxLength": 1000},
    },
    "additionalProperties": False,
}

FACT_ANALYSIS_SCHEMA: dict[str, Any] = deepcopy(LEGACY_ANALYSIS_SCHEMA)
FACT_ANALYSIS_SCHEMA["required"] = [
    *FACT_ANALYSIS_SCHEMA["required"],
    "date_facts",
    "economic_primitives",
]
FACT_ANALYSIS_SCHEMA["properties"]["schema_version"] = {
    "type": "string",
    "enum": [FACT_SCHEMA_VERSION],
}
FACT_ANALYSIS_SCHEMA["properties"]["alternative_dates"]["maxItems"] = MAX_DATE_FACTS
evidence_schema = FACT_ANALYSIS_SCHEMA["properties"]["evidence"]["items"]
evidence_schema["required"] = ["evidence_id", *evidence_schema["required"]]
evidence_schema["properties"]["evidence_id"] = {
    "type": "string",
    "minLength": 1,
    "maxLength": 64,
}
FACT_ANALYSIS_SCHEMA["properties"]["date_facts"] = {
    "type": "array",
    "maxItems": MAX_DATE_FACTS,
    "items": {
        "type": "object",
        "required": ["date", "date_type", "date_basis", "evidence_ids"],
        "properties": {
            "date": {"type": "string", "pattern": r"^\d{4}-\d{2}-\d{2}$"},
            "date_type": {"type": "string", "enum": list(_DATE_TYPES)},
            "date_basis": {"type": "string", "minLength": 1, "maxLength": 160},
            "evidence_ids": {
                "type": "array",
                "minItems": 1,
                "maxItems": MAX_EVIDENCE_ITEMS,
                "uniqueItems": True,
                "items": {"type": "string", "minLength": 1, "maxLength": 64},
            },
        },
        "additionalProperties": False,
    },
}
FACT_ANALYSIS_SCHEMA["properties"]["economic_primitives"] = {
    "type": "array",
    "maxItems": MAX_ECONOMIC_PRIMITIVES,
    "items": {
        "type": "object",
        "required": [
            "fact_id", "fact_type", "value", "unit", "beneficiary_scope",
            "evidence_ids",
        ],
        "properties": {
            "fact_id": {"type": "string", "minLength": 1, "maxLength": 64},
            "fact_type": {"type": "string", "enum": list(_PRIMITIVE_FACT_TYPES)},
            "value": {"type": "number", "minimum": 0, "maximum": 1e16},
            "unit": {"type": "string", "enum": list(_PRIMITIVE_UNITS)},
            "beneficiary_scope": {
                "type": "string", "enum": list(_BENEFICIARY_SCOPES),
            },
            "evidence_ids": {
                "type": "array",
                "minItems": 1,
                "maxItems": MAX_EVIDENCE_ITEMS,
                "uniqueItems": True,
                "items": {"type": "string", "minLength": 1, "maxLength": 64},
            },
        },
        "additionalProperties": False,
    },
}
FACT_ANALYSIS_SCHEMA["properties"]["economic_derivations"] = {
    "type": "array",
    "maxItems": MAX_ECONOMIC_DERIVATIONS,
    "items": {
        "type": "object",
        "required": [
            "formula_id", "input_fact_ids", "normalized_inputs", "output_field",
            "output_value", "output_unit", "tolerance", "evidence_ids",
        ],
        "properties": {
            "formula_id": {"type": "string", "minLength": 1, "maxLength": 96},
            "input_fact_ids": {
                "type": "array", "minItems": 1, "uniqueItems": True,
                "items": {"type": "string"},
            },
            "normalized_inputs": {"type": "object"},
            "output_field": {
                "type": "string", "enum": [*_ECONOMIC_TERM_FIELDS, "base_shares"],
            },
            "output_value": {"type": "string", "minLength": 1, "maxLength": 64},
            "output_unit": {
                "type": "string", "enum": ["per_share", "currency_per_share", "shares"],
            },
            "tolerance": {"type": "string", "minLength": 1, "maxLength": 32},
            "evidence_ids": {
                "type": "array", "minItems": 1, "uniqueItems": True,
                "items": {"type": "string"},
            },
        },
        "additionalProperties": False,
    },
}
FACT_ANALYSIS_SCHEMA["properties"]["economic_derivation_conflicts"] = {
    "type": "array",
    "maxItems": MAX_CONFLICTS,
    "items": {"type": "string", "minLength": 1, "maxLength": 500},
}

_DATE_SEMANTIC_BINDING_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["evidence_id", "role_text", "date_text"],
    "properties": {
        "evidence_id": {"type": "string", "minLength": 1, "maxLength": 64},
        "role_text": {"type": "string", "minLength": 1, "maxLength": 160},
        "date_text": {"type": "string", "minLength": 1, "maxLength": 80},
    },
    "additionalProperties": False,
}

_ECONOMIC_SEMANTIC_BINDING_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": [
        "evidence_id", "subject_text", "relation_text", "value_text",
        "unit_text", "basis_text",
    ],
    "properties": {
        "evidence_id": {"type": "string", "minLength": 1, "maxLength": 64},
        "subject_text": {"type": "string", "minLength": 1, "maxLength": 240},
        "relation_text": {"type": "string", "minLength": 1, "maxLength": 160},
        "value_text": {"type": "string", "minLength": 1, "maxLength": 80},
        "unit_text": {"type": "string", "minLength": 1, "maxLength": 80},
        "basis_text": {"type": ["string", "null"], "maxLength": 120},
    },
    "additionalProperties": False,
}

ANALYSIS_SCHEMA: dict[str, Any] = deepcopy(FACT_ANALYSIS_SCHEMA)
ANALYSIS_SCHEMA["properties"]["schema_version"] = {
    "type": "string",
    "enum": [SCHEMA_VERSION],
}
date_fact_schema = ANALYSIS_SCHEMA["properties"]["date_facts"]["items"]
date_fact_schema["required"] = [
    "fact_id", *date_fact_schema["required"], "semantic_evidence",
]
date_fact_schema["properties"]["fact_id"] = {
    "type": "string", "minLength": 1, "maxLength": 64,
}
date_fact_schema["properties"]["semantic_evidence"] = {
    "type": "array",
    "minItems": 1,
    "maxItems": MAX_SEMANTIC_BINDINGS,
    "items": deepcopy(_DATE_SEMANTIC_BINDING_SCHEMA),
}
economic_primitive_schema = ANALYSIS_SCHEMA["properties"][
    "economic_primitives"
]["items"]
economic_primitive_schema["required"] = [
    *economic_primitive_schema["required"], "semantic_evidence",
]
economic_primitive_schema["properties"]["semantic_evidence"] = {
    "type": "array",
    "minItems": 1,
    "maxItems": MAX_SEMANTIC_BINDINGS,
    "items": deepcopy(_ECONOMIC_SEMANTIC_BINDING_SCHEMA),
}
ANALYSIS_SCHEMA["properties"]["semantic_verifications"] = {
    "type": "array",
    "maxItems": MAX_SEMANTIC_ASSERTIONS,
    "items": {
        "type": "object",
        "required": [
            "assertion_id", "assertion_kind", "assertion_hash", "semantic_supported",
            "type_or_role_supported", "scope_supported", "reason",
        ],
        "properties": {
            "assertion_id": {"type": "string", "minLength": 1, "maxLength": 64},
            "assertion_kind": {
                "type": "string", "enum": ["date_fact", "economic_primitive"],
            },
            "assertion_hash": {
                "type": "string", "minLength": 64, "maxLength": 64,
            },
            "semantic_supported": {"type": "boolean"},
            "type_or_role_supported": {"type": "boolean"},
            "scope_supported": {"type": "boolean"},
            "reason": {"type": "string", "minLength": 1, "maxLength": 500},
        },
        "additionalProperties": False,
    },
}
ANALYSIS_SCHEMA["properties"]["semantic_verifier_conflicts"] = {
    "type": "array",
    "maxItems": MAX_CONFLICTS,
    "items": {"type": "string", "minLength": 1, "maxLength": 500},
}
ANALYSIS_SCHEMA["properties"]["semantic_event_verification"] = {
    "type": "object",
    "required": [
        "schema_version", "instrument_id", "source_event_key",
        "event_claim_hash",
        "event_match_supported", "event_type_supported",
        "event_stage_supported", "unresolved_language",
    ],
    "properties": {
        "schema_version": {
            "type": "string", "enum": [SEMANTIC_VERIFICATION_SCHEMA_VERSION],
        },
        "instrument_id": {"type": "string", "minLength": 1, "maxLength": 32},
        "source_event_key": {"type": "string", "minLength": 1, "maxLength": 64},
        "event_claim_hash": {
            "type": "string", "minLength": 64, "maxLength": 64,
        },
        "event_match_supported": {"type": "boolean"},
        "event_type_supported": {"type": "boolean"},
        "event_stage_supported": {"type": "boolean"},
        "unresolved_language": {"type": "boolean"},
    },
    "additionalProperties": False,
}

SEMANTIC_VERIFICATION_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": [
        "schema_version", "instrument_id", "source_event_key",
        "event_claim_hash",
        "event_match_supported", "event_type_supported",
        "event_stage_supported", "unresolved_language", "decisions",
        "conflicts",
    ],
    "properties": {
        "schema_version": {
            "type": "string", "enum": [SEMANTIC_VERIFICATION_SCHEMA_VERSION],
        },
        "instrument_id": {"type": "string", "minLength": 1, "maxLength": 32},
        "source_event_key": {"type": "string", "minLength": 1, "maxLength": 64},
        "event_claim_hash": {
            "type": "string", "minLength": 64, "maxLength": 64,
        },
        "event_match_supported": {"type": "boolean"},
        "event_type_supported": {"type": "boolean"},
        "event_stage_supported": {"type": "boolean"},
        "unresolved_language": {"type": "boolean"},
        "decisions": deepcopy(
            ANALYSIS_SCHEMA["properties"]["semantic_verifications"]
        ),
        "conflicts": deepcopy(
            ANALYSIS_SCHEMA["properties"]["semantic_verifier_conflicts"]
        ),
    },
    "additionalProperties": False,
}


def analysis_schema_for_version(schema_version: Any) -> dict[str, Any]:
    """Return the immutable response contract matching a stored analysis."""
    version = str(schema_version or "").strip()
    if version == LEGACY_SCHEMA_VERSION:
        return LEGACY_ANALYSIS_SCHEMA
    if version == FACT_SCHEMA_VERSION:
        return FACT_ANALYSIS_SCHEMA
    if version == SCHEMA_VERSION:
        return ANALYSIS_SCHEMA
    raise ValueError(f"unsupported corporate-action analysis schema: {version or '<missing>'}")


def analysis_result_for_schema_validation(
    result: Mapping[str, Any],
) -> dict[str, Any]:
    """Return strict response fields while rejecting unknown public data."""
    schema = analysis_schema_for_version(result.get("schema_version"))
    schema_fields = set(schema.get("properties") or {})
    public_fields = {
        str(key) for key in result
        if not str(key).startswith("_")
    }
    unsupported_fields = sorted(
        public_fields
        - schema_fields
        - DETERMINISTIC_ANALYSIS_DIAGNOSTIC_FIELDS
    )
    if unsupported_fields:
        raise ValueError(
            "stored analysis contains unsupported public fields: "
            + ", ".join(unsupported_fields)
        )
    return {
        key: value for key, value in result.items()
        if str(key) in schema_fields
    }


@dataclass(frozen=True)
class CorporateActionAnalysis:
    result: dict[str, Any]
    validation_status: str
    gate_results: dict[str, Any]
    input_hash: str
    response_hash: Optional[str]
    request_id: Optional[str]
    model: Optional[str]
    latency_ms: Optional[int]
    attempt_count: int
    usage: Optional[dict[str, Any]]
    warnings: tuple[str, ...] = ()
    source_label: Optional[str] = None
    logical_profile: Optional[str] = None
    selected_profile: Optional[str] = None
    route_fingerprint: Optional[str] = None
    failover_count: int = 0
    attempts: tuple[Mapping[str, Any], ...] = ()
    verifier_source_label: Optional[str] = None
    verifier_selected_profile: Optional[str] = None
    verifier_route_fingerprint: Optional[str] = None


def _semantic_event_claim(result: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "event_match": result.get("event_match"),
        "event_type": result.get("event_type"),
        "event_stage": result.get("event_stage"),
    }


def _semantic_assertion_claim(
    item: Mapping[str, Any], *, assertion_kind: str,
) -> dict[str, Any]:
    if assertion_kind == "date_fact":
        fields = (
            "fact_id", "date", "date_type", "date_basis", "semantic_evidence",
        )
    elif assertion_kind == "economic_primitive":
        fields = (
            "fact_id", "fact_type", "value", "unit", "beneficiary_scope",
            "semantic_evidence",
        )
    else:
        raise ValueError(f"unsupported semantic assertion kind: {assertion_kind}")
    return {
        "assertion_id": item.get("fact_id"),
        "assertion_kind": assertion_kind,
        **{field: item.get(field) for field in fields if field != "fact_id"},
    }


def _bound_event_pages(
    pages: Sequence[CorporateActionPageText],
    *,
    max_pages: int = MAX_EVENT_PAGES,
    max_characters: int = MAX_EVENT_CHARACTERS,
) -> tuple[list[CorporateActionPageText], dict[str, Any]]:
    """Apply one deterministic page and character budget to an event prompt."""
    normalized_page_limit = max(1, int(max_pages))
    normalized_character_limit = max(1000, int(max_characters))
    unique_pages: list[CorporateActionPageText] = []
    seen = set()
    for page in pages:
        identity = (page.announcement_id, page.page_number, page.text_hash)
        if identity in seen:
            continue
        seen.add(identity)
        unique_pages.append(page)

    selected: list[CorporateActionPageText] = []
    omitted_sections: list[str] = []
    truncated_sections: list[str] = []
    character_count = 0
    for page in unique_pages:
        section_id = f"{page.announcement_id}:p{page.page_number}"
        if len(selected) >= normalized_page_limit:
            omitted_sections.append(section_id)
            continue
        remaining = normalized_character_limit - character_count
        if remaining <= 0:
            omitted_sections.append(section_id)
            continue
        text = page.text
        if len(text) > remaining:
            text = text[:remaining]
            truncated_sections.append(section_id)
        selected.append(CorporateActionPageText(
            page_number=page.page_number,
            text=text,
            text_hash=page.text_hash,
            announcement_id=page.announcement_id,
            extraction_method=page.extraction_method,
            quality_status=page.quality_status,
        ))
        character_count += len(text)

    context = {
        "max_pages": normalized_page_limit,
        "max_characters": normalized_character_limit,
        "pages_available": len(unique_pages),
        "pages_included": len(selected),
        "characters_included": character_count,
        "omitted_sections": omitted_sections,
        "truncated_sections": truncated_sections,
        "context_complete": not omitted_sections and not truncated_sections,
    }
    return selected, context


def _event_prompt_payload(
    event: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    field_names = (
        "instrument_id",
        "source_event_key",
        "source_profile",
        "action_type",
        "fiscal_period",
        "announcement_date",
        "record_date",
        "ex_date",
        "pay_date",
        "share_arrival_date",
        "cash_dividend_per_share",
        "bonus_shares_per_share",
        "capitalization_shares_per_share",
        "rights_shares_per_share",
        "rights_price",
    )
    payload = {name: event.get(name) for name in field_names}
    payload["description"] = str(event.get("description") or "")[:2000]
    candidates = event.get("candidates")
    candidate_rows = candidates if isinstance(candidates, list) else []
    bounded_candidates = []
    for candidate in candidate_rows[:MAX_EVENT_CANDIDATES]:
        if not isinstance(candidate, Mapping):
            continue
        bounded_candidates.append({
            "announcement_id": candidate.get("announcement_id"),
            "announcement_title": str(
                candidate.get("announcement_title") or ""
            )[:300],
            "announcement_time": candidate.get("announcement_time"),
        })
    payload["candidates"] = bounded_candidates
    context = {
        "candidates_available": len(candidate_rows),
        "candidates_included": len(bounded_candidates),
        "candidate_metadata_omitted": max(
            0, len(candidate_rows) - len(bounded_candidates)
        ),
    }
    repair_context = event.get("_document_context_repair")
    if isinstance(repair_context, Mapping):
        context["document_context_repair"] = {
            "attempted": bool(repair_context.get("attempted")),
            "source_analysis_id": repair_context.get("source_analysis_id"),
            "source_input_hash": repair_context.get("source_input_hash"),
            "archive_pages_available": int(
                repair_context.get("archive_pages_available") or 0
            ),
            "archive_pages_selected": int(
                repair_context.get("archive_pages_selected") or 0
            ),
            "archive_pages_omitted": int(
                repair_context.get("archive_pages_omitted") or 0
            ),
            "archive_context_complete": bool(
                repair_context.get("archive_context_complete")
            ),
            "selected_sections": list(
                repair_context.get("selected_sections") or []
            ),
        }
    return payload, context


def _semantic_verification_payload(result: Mapping[str, Any]) -> dict[str, Any]:
    evidence = [
        {
            "evidence_id": item.get("evidence_id"),
            "announcement_id": item.get("announcement_id"),
            "section_id": item.get("section_id"),
            "exact_quote": item.get("exact_quote"),
        }
        for item in (result.get("evidence") or [])
        if isinstance(item, Mapping)
    ]
    assertions: list[dict[str, Any]] = []
    for item in result.get("date_facts") or []:
        if not isinstance(item, Mapping):
            continue
        claim = _semantic_assertion_claim(item, assertion_kind="date_fact")
        assertions.append({**claim, "assertion_hash": stable_hash(claim)})
    for item in result.get("economic_primitives") or []:
        if not isinstance(item, Mapping):
            continue
        claim = _semantic_assertion_claim(
            item, assertion_kind="economic_primitive"
        )
        assertions.append({**claim, "assertion_hash": stable_hash(claim)})
    event_claim = _semantic_event_claim(result)
    return {
        "schema_version": SEMANTIC_VERIFICATION_SCHEMA_VERSION,
        "instrument_id": result.get("instrument_id"),
        "source_event_key": result.get("source_event_key"),
        "event_claim": event_claim,
        "event_claim_hash": stable_hash(event_claim),
        "evidence": evidence[:MAX_EVIDENCE_ITEMS],
        "assertions": assertions[:MAX_SEMANTIC_ASSERTIONS],
    }
