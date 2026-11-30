"""Read-only GF wire/schema and current source-footprint inventory, not a quality scorer."""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path


MODULES = (
    "research/company_profile/workpaper.py",
    "research/company_profile/workpaper_llm.py",
    "research/company_profile/workpaper_review.py",
    "research/company_profile/workpaper_metric_format.py",
    "research/company_profile/workpaper_sections.py",
)


def schema_stats(schema):
    """Count declarations once per schema path, not as independent business rules."""
    counters = Counter()
    enum_options = 0

    def visit(value):
        nonlocal enum_options
        if isinstance(value, dict):
            if "properties" in value:
                counters["object_definitions"] += 1
                counters["property_declarations"] += len(value["properties"])
                counters["required_declarations"] += len(value.get("required", ()))
            if "enum" in value:
                counters["enum_declarations"] += 1
                enum_options += len(value["enum"])
            for name in ("pattern", "minLength", "maxLength", "minItems", "maxItems", "minimum", "maximum", "exclusiveMinimum", "const"):
                if name in value:
                    counters[name] += 1
            for item in value.values():
                visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)

    visit(schema)
    return {
        "root_fields": len(schema.get("properties", {})),
        "root_required": len(schema.get("required", ())),
        **dict(counters),
        "enum_options": enum_options,
    }


def inventory(source_root, gf_root):
    footprint = {}
    for relative in MODULES:
        raw = (source_root / relative).read_bytes()
        tree = ast.parse(raw)
        footprint[relative] = {
            "sha256": hashlib.sha256(raw).hexdigest(),
            "lines": len(raw.splitlines()),
            "if_nodes_including_legacy_and_lifecycle": sum(isinstance(n, ast.If) for n in ast.walk(tree)),
            "raise_sites_including_legacy_and_lifecycle": sum(isinstance(n, ast.Raise) for n in ast.walk(tree)),
            "model_validator_methods_including_persisted_models": sum(
                isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                    isinstance(d, ast.Call) and isinstance(d.func, ast.Name)
                    and d.func.id == "model_validator" for d in n.decorator_list
                ) for n in ast.walk(tree)
            ),
        }
    stages = defaultdict(list)
    for path in sorted((gf_root / "execution").glob("*/run/wires/*.json")):
        wire = json.loads(path.read_text())
        messages = wire["request"]["messages"]
        systems = [m["content"] for m in messages if m["role"] == "system"]
        if not systems or "Schema: " not in systems[0]:
            continue
        schema_text = systems[0].split("Schema: ", 1)[1]
        schema, end = json.JSONDecoder().raw_decode(schema_text)
        # DeepSeek merges system instructions; Grok keeps a second system item.
        tail = schema_text[end:]
        instructions = "\n".join(part for part in (tail.strip(), *systems[1:]) if part)
        stages[schema["title"]].append({
            "path": str(path.relative_to(gf_root)),
            "instruction_characters": len(instructions),
            "schema_instruction_characters": len(systems[0]) - len(tail),
            "schema": schema_stats(schema),
            "legacy_role_blocks": {marker: instructions.count(marker) for marker in (
                "[source_business_roles.v1]", "[source_business_roles.v2.qualitative-core]",
                "[source_business_roles.v3.independent-narratives]",
            )},
        })
    return {
        "scope": "five source modules; actual GF outgoing wires only; no new model execution",
        "count_caveat": "fields/schema paths/AST sites are engineering footprint, not independent business conditions; stages share definitions and must not be summed as unique rules",
        "source_footprint": footprint,
        "actual_gf_stages": {title: {
            "physical_wires": len(rows),
            "instruction_characters_min": min(r["instruction_characters"] for r in rows),
            "instruction_characters_max": max(r["instruction_characters"] for r in rows),
            "representative": rows[0],
        } for title, rows in stages.items()},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, required=True)
    parser.add_argument("--gf-root", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(inventory(args.source_root, args.gf_root), ensure_ascii=False, indent=2))
