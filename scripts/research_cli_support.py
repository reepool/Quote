#!/usr/bin/env python
"""Shared helpers for repository-level research CLI scripts."""

from __future__ import annotations

import inspect
from typing import Any

from research.financial_cli_helpers import json_ready, parse_exchanges


__all__ = [
    "initialize_manager_for_research_cli",
    "json_ready",
    "parse_exchanges",
]


async def initialize_manager_for_research_cli(manager: Any) -> None:
    """Initialize DataManager in lightweight research-only mode when supported."""
    initialize = getattr(manager, "initialize")
    try:
        parameters = inspect.signature(initialize).parameters
    except (TypeError, ValueError):
        parameters = {}

    supports_kwargs = any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD
        for parameter in parameters.values()
    )
    if (
        "include_data_sources" in parameters
        or "load_progress" in parameters
        or supports_kwargs
    ):
        await initialize(
            include_data_sources=False,
            load_progress=False,
        )
        return

    await initialize()
