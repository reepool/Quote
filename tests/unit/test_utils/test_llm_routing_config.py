import copy
import json
from pathlib import Path

import pytest

from utils.config_manager import ConfigurationError, UnifiedConfigManager
from utils.llm import (
    LlmConfig,
    LlmFailureEnvelope,
    LlmResponse,
)


def _profile(source_label: str, key_env: str, model: str, resource: str):
    return {
        "enabled": True,
        "provider": "openai_compatible",
        "provider_resource": resource,
        "source_label": source_label,
        "base_url": "https://pipio.example/v1",
        "endpoint": "/v1/chat/completions",
        "api_key_env": key_env,
        "model": model,
        "structured_output_mode": "auto",
        "supported_structured_output_modes": ["json_object"],
        "allow_prompt_only": False,
        "timeout_seconds": 60,
        "queue_timeout_seconds": 30,
        "attempt_timeout_seconds": 20,
        "max_retries": 1,
        "max_schema_repair_attempts": 1,
        "max_concurrency": 4,
        "requests_per_minute": 0,
        "temperature": 0.0,
        "max_output_tokens_field": "max_completion_tokens",
        "stream": True,
        "stream_include_usage": True,
        "max_retry_after_seconds": 5,
        "retry_backoff_seconds": 0,
        "retry_jitter_ratio": 0,
        "idempotency_header": "Idempotency-Key",
    }


def _routed_config(*, shared_resource: bool = False):
    grok_resource = "pipio:shared" if shared_resource else "pipio:grok"
    luna_resource = "pipio:shared" if shared_resource else "pipio:luna"
    resources = {
        "pipio:shared": {
            "provider": "openai_compatible",
            "quota_bucket": "pipio:shared-account",
            "hard_max_concurrency": 8,
            "default_bulk_concurrency": 8,
            "reserved_concurrency": 0,
            "http_max_connections": 8,
            "http_max_keepalive_connections": 8,
            "requests_per_minute": 20,
        }
    } if shared_resource else {
        "pipio:grok": {
            "provider": "openai_compatible",
            "quota_bucket": "pipio:grok-key",
            "hard_max_concurrency": 4,
            "default_bulk_concurrency": 4,
            "reserved_concurrency": 0,
            "http_max_connections": 4,
            "http_max_keepalive_connections": 4,
            "requests_per_minute": 10,
        },
        "pipio:luna": {
            "provider": "openai_compatible",
            "quota_bucket": "pipio:luna-key",
            "hard_max_concurrency": 4,
            "default_bulk_concurrency": 4,
            "reserved_concurrency": 0,
            "http_max_connections": 4,
            "http_max_keepalive_connections": 4,
            "requests_per_minute": 10,
        },
    }
    return {
        "enabled": True,
        "provider_resources": resources,
        "profiles": {
            "semantic__grok": _profile(
                "pipio:grok-4.5",
                "QUOTE_LLM_PIPIO_GROK_API_KEY",
                "grok-4.5",
                grok_resource,
            ),
            "semantic__luna": _profile(
                "pipio:gpt-5.6-luna",
                "QUOTE_LLM_PIPIO_LUNA_API_KEY",
                "gpt-5.6-luna",
                luna_resource,
            ),
        },
        "pools": {
            "semantic_pool": {
                "enabled": True,
                "total_concurrency": 6,
                "queue_size": 20,
                "strategy": "weighted_fair",
                "borrow_idle_capacity": True,
                "members": [
                    {
                        "source_label": "pipio:grok-4.5",
                        "weight": 3,
                        "profiles": {"semantic": "semantic__grok"},
                    },
                    {
                        "source_label": "pipio:gpt-5.6-luna",
                        "weight": 1,
                        "profiles": {"semantic": "semantic__luna"},
                    },
                ],
                "failover": {
                    "max_hops": 1,
                    "failure_threshold": 2,
                    "open_seconds": 30,
                    "half_open_max_probes": 1,
                    "min_attempt_seconds": 1,
                },
            }
        },
        "routes": {
            "semantic": {
                "pool": "semantic_pool",
                "required_structured_output_modes": ["json_object"],
                "revision": "v1",
            }
        },
    }


def test_routed_profiles_support_two_keys_same_url_and_independent_resources():
    config = LlmConfig.from_mapping(_routed_config())
    profiles = config.concrete_profiles_for("semantic")
    assert [profile.api_key_env for profile in profiles] == [
        "QUOTE_LLM_PIPIO_GROK_API_KEY",
        "QUOTE_LLM_PIPIO_LUNA_API_KEY",
    ]
    assert {profile.base_url for profile in profiles} == {
        "https://pipio.example/v1"
    }
    assert {profile.model for profile in profiles} == {
        "grok-4.5",
        "gpt-5.6-luna",
    }
    assert len({profile.provider_resource for profile in profiles}) == 2


def test_shared_quota_uses_one_resource_and_facade_hides_concrete_profiles():
    config = LlmConfig.from_mapping(_routed_config(shared_resource=True))
    description = config.describe_logical_profile("semantic")
    assert description.enabled is True
    assert description.routed is True
    assert description.pool == "semantic_pool"
    assert description.effective_max_concurrency == 6
    assert description.effective_requests_per_minute == 20
    assert description.supported_structured_output_modes == ("json_object",)
    safe = description.safe_dict()
    assert "concrete_profiles" not in safe
    assert "api_key_env" not in json.dumps(safe)
    assert config.effective_route_limits("semantic") == {
        "max_concurrency": 6,
        "requests_per_minute": 20,
    }


def test_facade_exposes_independent_source_resources_and_weights():
    description = LlmConfig.from_mapping(
        _routed_config(shared_resource=False)
    ).describe_logical_profile("semantic")

    assert dict(description.source_resources) == {
        "pipio:grok-4.5": "pipio:grok",
        "pipio:gpt-5.6-luna": "pipio:luna",
    }
    assert dict(description.source_weights) == {
        "pipio:grok-4.5": 3,
        "pipio:gpt-5.6-luna": 1,
    }
    assert description.provider_resource_limits["pipio:grok"][
        "hard_max_concurrency"
    ] == 4


def test_controlled_source_config_keeps_concrete_selection_inside_facade():
    config = LlmConfig.from_mapping(_routed_config())
    controlled = config.controlled_source_config("semantic", "pipio:gpt-5.6-luna")
    assert controlled.enabled is True
    assert controlled.pools["semantic_pool"].total_concurrency == 1
    assert [item.source_label for item in controlled.pools["semantic_pool"].members] == [
        "pipio:gpt-5.6-luna"
    ]
    assert controlled.is_logical_profile_enabled("semantic") is True
    assert config.pools["semantic_pool"].total_concurrency == 6


def test_controlled_source_config_rejects_unrouted_or_unknown_source():
    config = LlmConfig.from_mapping(_routed_config())
    with pytest.raises(ValueError, match="unknown or duplicate"):
        config.controlled_source_config("semantic", "missing")
    direct = LlmConfig.from_mapping(
        {"enabled": True, "profiles": {"legacy": {"enabled": True}}}
    )
    with pytest.raises(ValueError, match="routed logical profile"):
        direct.controlled_source_config("legacy", "legacy")


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("total_concurrency", True),
        ("total_concurrency", 0),
        ("total_concurrency", 1.5),
        ("queue_size", False),
        ("queue_size", -1),
        ("queue_size", 2.5),
    ],
)
def test_pool_integer_limits_reject_boolean_non_positive_and_fraction(field, value):
    raw = _routed_config()
    raw["pools"]["semantic_pool"][field] = value
    with pytest.raises(ValueError, match=field):
        LlmConfig.from_mapping(raw)


@pytest.mark.parametrize("value", [True, 0, -1, 1.5])
def test_member_weight_rejects_invalid_values(value):
    raw = _routed_config()
    raw["pools"]["semantic_pool"]["members"][0]["weight"] = value
    with pytest.raises(ValueError, match="weight"):
        LlmConfig.from_mapping(raw)


def test_pool_rejects_unknown_strategy_and_project_hard_limit():
    raw = _routed_config()
    raw["pools"]["semantic_pool"]["strategy"] = "random"
    with pytest.raises(ValueError, match="strategy"):
        LlmConfig.from_mapping(raw)
    raw = _routed_config()
    raw["pools"]["semantic_pool"]["total_concurrency"] = 61
    with pytest.raises(ValueError, match="total_concurrency"):
        LlmConfig.from_mapping(raw)


@pytest.mark.parametrize(
    ("mutator", "message"),
    [
        (lambda raw: raw["routes"]["semantic"].update(pool="missing"), "unknown pool"),
        (
            lambda raw: raw["pools"]["semantic_pool"].update(enabled=False),
            "disabled pool",
        ),
        (
            lambda raw: raw["pools"]["semantic_pool"]["members"][0]["profiles"].clear(),
            "profiles must not be empty",
        ),
        (
            lambda raw: raw["pools"]["semantic_pool"]["members"][0]["profiles"].update(
                semantic="missing"
            ),
            "unknown concrete profile",
        ),
        (
            lambda raw: raw["profiles"]["semantic__grok"].update(enabled=False),
            "disabled concrete profile",
        ),
        (
            lambda raw: raw["profiles"]["semantic__grok"].update(
                source_label="pipio:wrong"
            ),
            "source label mismatch",
        ),
        (
            lambda raw: raw["profiles"]["semantic__grok"].update(
                supported_structured_output_modes=["json_schema"]
            ),
            "structured output capability",
        ),
    ],
)
def test_route_reference_and_capability_validation(mutator, message):
    raw = _routed_config()
    mutator(raw)
    with pytest.raises(ValueError, match=message):
        LlmConfig.from_mapping(raw)


def test_route_profile_collision_duplicate_labels_and_sensitive_labels_fail():
    raw = _routed_config()
    raw["profiles"]["semantic"] = copy.deepcopy(raw["profiles"]["semantic__grok"])
    with pytest.raises(ValueError, match="conflicts"):
        LlmConfig.from_mapping(raw)

    raw = _routed_config()
    raw["pools"]["semantic_pool"]["members"][1]["source_label"] = (
        "pipio:grok-4.5"
    )
    with pytest.raises(ValueError, match="source labels must be unique"):
        LlmConfig.from_mapping(raw)

    raw = _routed_config()
    raw["pools"]["semantic_pool"]["members"][0]["source_label"] = (
        "secret-token-value"
    )
    with pytest.raises(ValueError, match="sensitive"):
        LlmConfig.from_mapping(raw)


def test_routed_profile_requires_explicit_contract_fields():
    raw = _routed_config()
    raw["profiles"]["semantic__grok"].pop("stream")
    with pytest.raises(ValueError, match="explicitly declare"):
        LlmConfig.from_mapping(raw)


def test_shared_quota_bucket_cannot_be_split_across_resources():
    raw = _routed_config()
    raw["provider_resources"]["pipio:luna"]["quota_bucket"] = "pipio:grok-key"
    with pytest.raises(ValueError, match="split shared quota bucket"):
        LlmConfig.from_mapping(raw)


def test_route_fingerprint_is_stable_secret_free_and_changes_with_revision():
    raw = _routed_config()
    first = LlmConfig.from_mapping(raw).route_fingerprint("semantic")
    reordered = copy.deepcopy(raw)
    reordered["profiles"] = dict(reversed(list(reordered["profiles"].items())))
    assert LlmConfig.from_mapping(reordered).route_fingerprint("semantic") == first

    changed_key_name = copy.deepcopy(raw)
    changed_key_name["profiles"]["semantic__grok"]["api_key_env"] = "ANOTHER_KEY"
    assert LlmConfig.from_mapping(changed_key_name).route_fingerprint("semantic") == first

    changed_revision = copy.deepcopy(raw)
    changed_revision["routes"]["semantic"]["revision"] = "v2"
    assert LlmConfig.from_mapping(changed_revision).route_fingerprint("semantic") != first
    assert "QUOTE_LLM" not in first


def test_unrouted_profile_facade_and_response_defaults_remain_compatible():
    direct = LlmConfig.from_mapping({
        "enabled": True,
        "profiles": {"legacy": {"enabled": True, "model": "legacy-model"}},
    })
    description = direct.describe_logical_profile("legacy")
    assert description.routed is False
    assert description.enabled is True
    assert direct.is_logical_profile_enabled("missing") is False
    assert len(description.route_fingerprint) == 64

    response = LlmResponse(
        status="success",
        data={},
        raw_content="{}",
        provider="openai_compatible",
        model="legacy-model",
        finish_reason="stop",
        usage=None,
        request_id="request-1",
        provider_request_id=None,
        request_hash="request-hash",
        response_hash="response-hash",
        schema_name=None,
        schema_version=None,
        structured_output_mode="json_object",
        latency_ms=1,
        attempt_count=1,
    )
    assert response.source_label is None
    assert response.failover_count == 0
    assert response.attempts == ()

    failure = LlmFailureEnvelope(
        status="failed",
        error={"code": "provider_error"},
        request_id="request-1",
        request_hash=None,
        attempt_count=1,
    )
    assert failure.lineage == {}
    assert failure.route_fingerprint is None


def test_config_manager_rejects_duplicate_top_level_llm_owners(tmp_path):
    (tmp_path / "01_first.json").write_text(
        json.dumps({"llm": {"enabled": False}}), encoding="utf-8"
    )
    (tmp_path / "02_second.json").write_text(
        json.dumps({"llm": {"enabled": True}}), encoding="utf-8"
    )
    with pytest.raises(ConfigurationError, match="multiple owners"):
        UnifiedConfigManager(str(tmp_path))


def test_repository_llm_config_is_enabled_non_secret_and_has_one_owner():
    manager = UnifiedConfigManager("config")
    config = manager.get_llm_config()
    assert config.enabled is True
    assert set(config.routes) == {
        "corporate_action_semantic_verification",
        "corporate_action_title_classification",
        "semantic_extraction",
        "workpaper_review",
    }
    assert config.orchestration.default_queue_size == 500
    assert config.pools["shared_semantic"].enabled is True
    assert config.pools["shared_semantic"].total_concurrency == 60
    assert config.pools["shared_semantic"].queue_size == 500
    assert config.pools["shared_semantic"].failover.max_hops == 2
    assert "response_truncated" in config.pools["shared_semantic"].failover.on
    assert config.is_logical_profile_enabled("semantic_extraction") is True
    members = config.pools["shared_semantic"].members
    assert [member.source_label for member in members] == [
        "scorpio:deepseek-flash",
        "zai:glm-5.3-flash",
        "deepseek:deepseek-flash",
    ]
    assert [member.weight for member in members] == [6, 1, 1]
    assert [member.fallback_only for member in members] == [False, False, True]
    assert config.pools["shared_semantic"].failover.enabled is True

    review_pool = config.pools["workpaper_review"]
    assert review_pool.enabled is True
    assert review_pool.total_concurrency == 20
    assert review_pool.queue_size == 300
    assert review_pool.failover.enabled is True
    assert review_pool.failover.max_hops == 2
    assert "response_truncated" in review_pool.failover.on
    assert config.is_logical_profile_enabled("workpaper_review") is True
    assert config.is_logical_profile_enabled(
        "corporate_action_semantic_verification"
    ) is True
    assert [member.source_label for member in review_pool.members] == [
        "scorpio:grok-4.7",
        "scorpio:chatgpt-sol",
        "scorpio:deepseek-flash",
        "deepseek:deepseek-flash",
    ]
    assert [member.weight for member in review_pool.members] == [5, 5, 2, 1]
    assert [member.fallback_only for member in review_pool.members] == [
        False,
        False,
        True,
        True,
    ]
    for resource in config.provider_resources.values():
        assert resource.workload_weights["cninfo_announcement_only_xdxr_triage"] == 1

    profiles = config.profiles
    assert profiles["semantic_extraction__scorpio_grok"].enabled is True
    assert profiles["semantic_extraction__scorpio_grok"].attempt_timeout_seconds == 540
    assert profiles["semantic_extraction__scorpio_grok"].timeout_seconds == 1800
    assert (
        profiles["corporate_action_title_classification__scorpio_grok"].enabled
        is True
    )
    assert profiles["semantic_extraction__scorpio_chatgpt_sol"].enabled is True
    assert (
        profiles["corporate_action_title_classification__scorpio_chatgpt_sol"].enabled
        is False
    )
    assert profiles["semantic_extraction__scorpio_chatgpt_sol"].source_label == (
        "scorpio:chatgpt-sol"
    )
    assert profiles["semantic_extraction__scorpio_chatgpt_sol"].model == "gpt-6.2-sol"
    assert (
        profiles["semantic_extraction__scorpio_chatgpt_sol"].reasoning_effort == "xhigh"
    )
    assert profiles[
        "corporate_action_title_classification__scorpio_chatgpt_sol"
    ].source_label == "scorpio:chatgpt-sol"
    assert profiles[
        "corporate_action_title_classification__scorpio_chatgpt_sol"
    ].model == "gpt-6.2-sol"
    assert profiles[
        "corporate_action_title_classification__scorpio_chatgpt_sol"
    ].reasoning_effort == "xhigh"
    assert "scorpio:chatgpt" in config.provider_resources
    assert "scorpio:luna" not in config.provider_resources
    assert profiles["semantic_extraction__scorpio_deepseek"].enabled is True
    assert profiles["semantic_extraction__scorpio_deepseek"].max_concurrency == 60
    assert profiles["semantic_extraction__scorpio_deepseek"].attempt_timeout_seconds == 600
    assert profiles["semantic_extraction__scorpio_deepseek"].timeout_seconds == 1800
    assert profiles["semantic_extraction__scorpio_deepseek"].queue_timeout_seconds == 900
    assert profiles["semantic_extraction__scorpio_deepseek"].max_retries == 2
    assert profiles["semantic_extraction__scorpio_deepseek"].min_output_tokens == 32768
    assert profiles["semantic_extraction__scorpio_deepseek"].max_output_tokens_cap == 65536
    assert config.provider_resources["scorpio:deepseek"].hard_max_concurrency == 60
    assert config.provider_resources["scorpio:deepseek"].default_bulk_concurrency == 54
    assert config.provider_resources["scorpio:deepseek"].reserved_concurrency == 6
    assert config.provider_resources["scorpio:deepseek"].requests_per_minute == 30
    assert (
        profiles["corporate_action_title_classification__scorpio_deepseek"].enabled
        is True
    )
    assert (
        profiles["corporate_action_title_classification__scorpio_deepseek"].min_output_tokens
        == 32768
    )
    assert profiles["semantic_extraction__scorpio_gemini"].enabled is False
    assert profiles["semantic_extraction__scorpio_gemini"].max_concurrency == 20
    assert config.provider_resources["scorpio:gemini"].hard_max_concurrency == 20
    assert config.provider_resources["scorpio:gemini"].default_bulk_concurrency == 18
    assert (
        profiles["corporate_action_title_classification__scorpio_gemini"].enabled
        is False
    )
    assert profiles["semantic_extraction__scorpio_grok"].api_key_env == (
        "QUOTE_LLM_SCORPIO_GROK_API_KEY"
    )
    assert profiles["semantic_extraction__scorpio_chatgpt_sol"].api_key_env == (
        "QUOTE_LLM_SCORPIO_GPT_API_KEY"
    )
    assert profiles["semantic_extraction__scorpio_deepseek"].api_key_env == (
        "QUOTE_LLM_SCORPIO_DEEPSEEK_API_KEY"
    )
    assert profiles["semantic_extraction__scorpio_deepseek"].model == (
        "deepseek-v4-flash"
    )
    assert profiles[
        "corporate_action_title_classification__scorpio_deepseek"
    ].model == "deepseek-v4-flash"
    assert profiles["semantic_extraction__scorpio_deepseek"].source_label == (
        "scorpio:deepseek-flash"
    )
    assert profiles["semantic_extraction__zai"].enabled is True
    assert profiles["semantic_extraction__zai"].reasoning_effort == "high"
    assert profiles["semantic_extraction__zai"].attempt_timeout_seconds == 900
    assert profiles["semantic_extraction__zai"].timeout_seconds == 2700
    assert profiles["semantic_extraction__zai"].queue_timeout_seconds == 1200
    assert profiles["semantic_extraction__zai"].min_output_tokens == 32768
    assert profiles["semantic_extraction__zai"].max_output_tokens_cap == 65536
    assert profiles["corporate_action_title_classification__zai"].enabled is True
    assert profiles["corporate_action_title_classification__zai"].reasoning_effort == "high"
    assert profiles["corporate_action_title_classification__zai"].attempt_timeout_seconds == 540
    assert profiles["corporate_action_title_classification__zai"].timeout_seconds == 1800
    assert profiles["corporate_action_title_classification__zai"].max_concurrency == 20
    assert profiles["semantic_extraction__zai"].api_key_env == (
        "QUOTE_LLM_ZAI_API_KEY"
    )
    assert profiles["semantic_extraction__zai"].model == "glm-5.3-flash"
    assert profiles["semantic_extraction__zai"].source_label == (
        "zai:glm-5.3-flash"
    )
    assert profiles["semantic_extraction__zai"].base_url == (
        "https://open.bigmodel.cn/api/coding/paas/v4"
    )
    assert profiles["semantic_extraction__zai"].endpoint == "/chat/completions"
    assert config.provider_resources["zai"].hard_max_concurrency == 20
    assert config.provider_resources["zai"].requests_per_minute == 15
    assert profiles["semantic_extraction__deepseek"].enabled is True
    assert profiles["semantic_extraction__deepseek"].attempt_timeout_seconds == 600
    assert profiles["semantic_extraction__deepseek"].timeout_seconds == 1800
    assert profiles["semantic_extraction__deepseek"].min_output_tokens == 32768
    assert profiles["semantic_extraction__deepseek"].max_output_tokens_cap == 65536
    assert (
        profiles["corporate_action_title_classification__deepseek"].enabled
        is True
    )
    assert profiles["semantic_extraction__deepseek"].api_key_env == (
        "QUOTE_LLM_DEEPSEEK_API_KEY"
    )
    assert profiles["semantic_extraction__deepseek"].model == (
        "deepseek-flash"
    )
    assert profiles["semantic_extraction__deepseek"].source_label == (
        "deepseek:deepseek-flash"
    )
    assert profiles["semantic_extraction__deepseek"].base_url == (
        "https://api.deepseek.com"
    )
    assert profiles["semantic_extraction__deepseek"].endpoint == (
        "/v1/chat/completions"
    )
    assert config.provider_resources["deepseek"].hard_max_concurrency == 20
    assert config.provider_resources["deepseek"].requests_per_minute == 20
    assert profiles["workpaper_review__scorpio_grok"].enabled is True
    assert profiles["workpaper_review__scorpio_grok"].reasoning_effort == "high"
    assert profiles["workpaper_review__scorpio_grok"].attempt_timeout_seconds == 900
    assert profiles["workpaper_review__scorpio_grok"].timeout_seconds == 2700
    assert profiles["workpaper_review__scorpio_grok"].max_retries == 0
    assert profiles["workpaper_review__scorpio_grok"].min_output_tokens == 16384
    assert profiles["workpaper_review__scorpio_grok"].max_output_tokens_cap == 65536
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].enabled is True
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].model == "gpt-6.2-sol"
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].source_label == (
        "scorpio:chatgpt-sol"
    )
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].api_key_env == (
        "QUOTE_LLM_SCORPIO_GPT_API_KEY"
    )
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].reasoning_effort == "xhigh"
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].attempt_timeout_seconds == 900
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].timeout_seconds == 2700
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].max_retries == 0
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].min_output_tokens == 16384
    assert profiles["workpaper_review__scorpio_chatgpt_sol"].max_output_tokens_cap == 65536
    assert profiles["workpaper_review__deepseek"].enabled is True
    assert profiles["workpaper_review__deepseek"].attempt_timeout_seconds == 600
    assert profiles["workpaper_review__deepseek"].timeout_seconds == 2700
    assert profiles["workpaper_review__deepseek"].min_output_tokens == 32768
    assert profiles["workpaper_review__deepseek"].max_output_tokens_cap == 65536
    assert profiles["workpaper_review__scorpio_deepseek"].enabled is True
    assert profiles["workpaper_review__scorpio_deepseek"].attempt_timeout_seconds == 600
    assert profiles["workpaper_review__scorpio_deepseek"].timeout_seconds == 2700
    assert profiles["workpaper_review__scorpio_deepseek"].max_retries == 1
    assert profiles["workpaper_review__scorpio_deepseek"].min_output_tokens == 32768
    assert profiles["workpaper_review__scorpio_deepseek"].max_output_tokens_cap == 65536
    assert profiles["semantic_extraction__scorpio_gemini"].api_key_env == (
        "QUOTE_LLM_SCORPIO_GEMINI_API_KEY"
    )
    assert profiles["semantic_extraction__scorpio_gemini"].model == (
        "gemini-3.8-flash-high"
    )
    assert profiles["semantic_extraction__scorpio_gemini"].source_label == (
        "scorpio:gemini-3.8-flash-high"
    )
    assert profiles["semantic_extraction__scorpio_gemini"].base_url == (
        "https://scorpio.reepool.com"
    )
    serialized = json.dumps(
        {name: profile.safe_dict() for name, profile in profiles.items()}
    )
    assert "Bearer " not in serialized
    assert "unit-test-key" not in serialized


def test_repository_llm_config_routes_dual_pools_with_coherent_timeouts_and_transport_sum():
    raw = json.loads(Path("config/13_llm.json").read_text(encoding="utf-8"))["llm"]
    config = LlmConfig.from_mapping(raw)

    assert config.is_logical_profile_enabled("semantic_extraction") is True
    assert config.is_logical_profile_enabled("workpaper_review") is True
    assert [
        profile.name for profile in config.concrete_profiles_for("semantic_extraction")
    ] == [
        "semantic_extraction__scorpio_deepseek",
        "semantic_extraction__zai",
        "semantic_extraction__deepseek",
    ]
    assert [member.weight for member in config.pools["shared_semantic"].members] == [
        6,
        1,
        1,
    ]
    assert [
        member.fallback_only for member in config.pools["shared_semantic"].members
    ] == [False, False, True]
    assert [
        profile.name for profile in config.concrete_profiles_for("workpaper_review")
    ] == [
        "workpaper_review__scorpio_grok",
        "workpaper_review__scorpio_chatgpt_sol",
        "workpaper_review__scorpio_deepseek",
        "workpaper_review__deepseek",
    ]
    assert [member.weight for member in config.pools["workpaper_review"].members] == [
        5,
        5,
        2,
        1,
    ]
    assert [
        member.fallback_only for member in config.pools["workpaper_review"].members
    ] == [False, False, True, True]

    # Verify aggregated transport connections across distinct resources (sum, not max).
    sem_desc = config.describe_logical_profile("semantic_extraction")
    assert sem_desc.transport_max_connections == 70 + 24 + 24
    assert sem_desc.transport_max_keepalive_connections == 60 + 20 + 20
    rev_desc = config.describe_logical_profile("workpaper_review")
    assert rev_desc.transport_max_connections == 12 + 22 + 70 + 24
    assert rev_desc.transport_max_keepalive_connections == 10 + 20 + 60 + 20

    # Verify hop-1 timeout division never starves any routed profile's attempt_timeout_seconds.
    for route_name in config.routes:
        pool = config.pool_for_profile(route_name)
        assert pool is not None
        eligible_hops = min(len(pool.members), pool.failover.max_hops + 1)
        for profile in config.concrete_profiles_for(route_name):
            assert profile.timeout_seconds / eligible_hops >= profile.attempt_timeout_seconds

    # Verify corporate_action_semantic_verification shares workpaper_review without zai.
    verify_profiles = config.concrete_profiles_for(
        "corporate_action_semantic_verification"
    )
    assert [profile.name for profile in verify_profiles] == [
        "corporate_action_semantic_verification__scorpio_grok",
        "corporate_action_semantic_verification__scorpio_chatgpt_sol",
        "corporate_action_semantic_verification__scorpio_deepseek",
        "corporate_action_semantic_verification__deepseek",
    ]
    assert [profile.max_concurrency for profile in verify_profiles] == [10, 20, 60, 20]
    assert all(
        profile.default_workload == "corporate_action_semantic_verification"
        and profile.reasoning_effort in {"high", "xhigh"}
        for profile in verify_profiles
    )
    assert config.describe_logical_profile(
        "corporate_action_semantic_verification"
    ).effective_max_concurrency == 20

    # Verify title classification aligns concurrency (60/20/20) and stays quality-first ("high").
    title_desc = config.describe_logical_profile(
        "corporate_action_title_classification"
    )
    assert title_desc.effective_max_concurrency == 60
    title_profiles = config.concrete_profiles_for(
        "corporate_action_title_classification"
    )
    assert [profile.max_concurrency for profile in title_profiles] == [60, 20, 20]
    assert all(profile.reasoning_effort == "high" for profile in title_profiles)
    zai_title = config.profiles["corporate_action_title_classification__zai"]
    assert zai_title.attempt_timeout_seconds == 540
    assert zai_title.timeout_seconds == 1800

    # Adding a second route mapping on workpaper_review members must not alter workpaper_review's fingerprint.
    without_cninfo_verify = copy.deepcopy(raw)
    without_cninfo_verify["routes"].pop("corporate_action_semantic_verification")
    for member in without_cninfo_verify["pools"]["workpaper_review"]["members"]:
        member["profiles"].pop("corporate_action_semantic_verification")
    baseline_cfg = LlmConfig.from_mapping(without_cninfo_verify)
    assert config.route_fingerprint("workpaper_review") == baseline_cfg.route_fingerprint(
        "workpaper_review"
    )


def test_profile_min_output_tokens_and_disable_thinking_from_mapping_and_fingerprint():
    raw = _routed_config()
    base_fp = LlmConfig.from_mapping(raw).route_fingerprint("semantic")

    with_floor = copy.deepcopy(raw)
    with_floor["profiles"]["semantic__grok"]["min_output_tokens"] = 32768
    with_floor["profiles"]["semantic__grok"]["disable_thinking"] = True
    cfg = LlmConfig.from_mapping(with_floor)
    profile = cfg.profiles["semantic__grok"]
    assert profile.min_output_tokens == 32768
    assert profile.disable_thinking is True
    assert profile.safe_dict()["min_output_tokens"] == 32768
    assert profile.safe_dict()["disable_thinking"] is True
    assert cfg.route_fingerprint("semantic") != base_fp

    bad_floor = copy.deepcopy(raw)
    bad_floor["profiles"]["semantic__grok"]["min_output_tokens"] = True
    with pytest.raises(ValueError, match="min_output_tokens"):
        LlmConfig.from_mapping(bad_floor)

    bad_thinking = copy.deepcopy(raw)
    bad_thinking["profiles"]["semantic__grok"]["disable_thinking"] = "yes"
    with pytest.raises(ValueError, match="disable_thinking"):
        LlmConfig.from_mapping(bad_thinking)


def test_pool_member_fallback_only_validation_and_fingerprint():
    raw = _routed_config()
    base_cfg = LlmConfig.from_mapping(raw)
    base_fp = base_cfg.route_fingerprint("semantic")
    assert all(
        "fallback_only" not in member.safe_dict()
        for member in base_cfg.pools["semantic_pool"].members
    )

    with_fallback = copy.deepcopy(raw)
    with_fallback["pools"]["semantic_pool"]["members"][1]["fallback_only"] = True
    fallback_cfg = LlmConfig.from_mapping(with_fallback)
    assert [m.fallback_only for m in fallback_cfg.pools["semantic_pool"].members] == [
        False,
        True,
    ]
    assert (
        fallback_cfg.pools["semantic_pool"].members[1].safe_dict()["fallback_only"]
        is True
    )
    assert fallback_cfg.route_fingerprint("semantic") != base_fp

    bad_type = copy.deepcopy(raw)
    bad_type["pools"]["semantic_pool"]["members"][1]["fallback_only"] = "yes"
    with pytest.raises(ValueError, match="fallback_only"):
        LlmConfig.from_mapping(bad_type)

    all_fallback = copy.deepcopy(raw)
    for member in all_fallback["pools"]["semantic_pool"]["members"]:
        member["fallback_only"] = True
    with pytest.raises(ValueError, match="non-fallback member"):
        LlmConfig.from_mapping(all_fallback)


def test_profile_reasoning_effort_supports_xhigh_and_updates_fingerprint():
    raw = _routed_config()
    base_fp = LlmConfig.from_mapping(raw).route_fingerprint("semantic")

    with_xhigh = copy.deepcopy(raw)
    with_xhigh["profiles"]["semantic__grok"]["reasoning_effort"] = "xhigh"
    cfg = LlmConfig.from_mapping(with_xhigh)
    assert cfg.profiles["semantic__grok"].reasoning_effort == "xhigh"
    assert cfg.profiles["semantic__grok"].safe_dict()["reasoning_effort"] == "xhigh"
    assert cfg.route_fingerprint("semantic") != base_fp
