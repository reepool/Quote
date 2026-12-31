"""Offline contracts for directory-based configuration and typed settings."""

import json

import pytest

from config.schemas import ConfigValidationError
from utils.config_manager import ConfigurationError, ErrorCodes, UnifiedConfigManager


@pytest.fixture
def config_dir(tmp_path, monkeypatch):
    for env_key in (
        "QUOTE_API_HOST",
        "QUOTE_API_PORT",
        "QUOTE_DATABASE_FINANCIALS_DB_PATH",
        "API_HOST",
        "API_PORT",
    ):
        monkeypatch.delenv(env_key, raising=False)
    (tmp_path / "01_api.json").write_text(
        json.dumps({"api_config": {"host": "127.0.0.1", "port": 8012}}),
        encoding="utf-8",
    )
    (tmp_path / "02_database.json").write_text(
        json.dumps({"database_config": {"financials_db_path": "local/finance.db"}}),
        encoding="utf-8",
    )
    return tmp_path


def test_config_manager_merges_files_and_supports_nested_access(config_dir):
    manager = UnifiedConfigManager(str(config_dir))
    assert manager.get("api_config") == {"host": "127.0.0.1", "port": 8012}
    assert manager["api_config"] == manager.get("api_config")
    assert "database_config" in manager
    assert manager.get_nested("database_config.financials_db_path") == "local/finance.db"
    assert manager.get("api_config.port", "absent") == "absent"
    assert manager.get_nested("api_config.port.subfield", "absent") == "absent"
    assert manager.get_nested("api_config.port") == 8012
    with pytest.raises(KeyError):
        manager["missing"]

    snapshot = manager.get_all()
    snapshot["api_config"]["port"] = 9000
    assert manager.get_nested("api_config.port") == 8012


def test_config_manager_validates_and_refreshes_typed_settings(config_dir):
    manager = UnifiedConfigManager(str(config_dir))
    initial = manager.get_settings()
    assert initial is manager.get_settings()
    assert initial.api.host == "127.0.0.1"
    assert initial.api.port == 8012
    assert manager.get_database_path("financials") == "local/finance.db"
    with pytest.raises(KeyError, match="Unknown database domain"):
        manager.get_database_path("missing")

    manager.set_nested("api_config.port", "8022")
    assert manager.get_nested("api_config.port") == "8022"
    assert manager.get_settings().api.port == 8022
    assert initial.api.port == 8012
    manager["api_config"] = {"host": "localhost", "port": 8033}
    assert manager.validate_settings().api.port == 8033

    manager.set_nested("api_config.port", 0)
    with pytest.raises(ConfigValidationError, match="api_config.port"):
        manager.validate_settings()
    assert manager.validate_settings(strict=False).api.port == 8000
    assert manager.get_warnings()


def test_config_manager_loads_environment_overrides_into_typed_snapshot_only(config_dir, monkeypatch):
    monkeypatch.setenv("QUOTE_API_PORT", "9010")
    manager = UnifiedConfigManager(str(config_dir))
    assert manager.get_settings().api.port == 9010
    assert manager.get_nested("api_config.port") == 8012

    monkeypatch.delenv("QUOTE_API_PORT")
    manager.reload_config()
    assert manager.get_settings().api.port == 8012


def test_config_manager_reloads_changed_directory_files(config_dir):
    manager = UnifiedConfigManager(str(config_dir))
    (config_dir / "01_api.json").write_text(
        json.dumps({"api_config": {"host": "localhost", "port": 8055}}),
        encoding="utf-8",
    )
    assert manager.get_settings().api.port == 8012
    manager.reload_config()
    assert manager.get_nested("api_config.host") == "localhost"
    assert manager.get_settings().api.port == 8055


def test_config_manager_rejects_missing_empty_and_malformed_directories(tmp_path):
    with pytest.raises(ConfigurationError, match="not a directory") as missing:
        UnifiedConfigManager(str(tmp_path / "missing"))
    assert missing.value.args[1] == ErrorCodes.CONFIG_FILE_NOT_FOUND
    with pytest.raises(ConfigurationError, match="No configuration files") as empty:
        UnifiedConfigManager(str(tmp_path))
    assert empty.value.args[1] == ErrorCodes.CONFIG_FILE_NOT_FOUND

    invalid = tmp_path / "broken.json"
    invalid.write_text("{not JSON", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="broken.json.*Invalid JSON") as malformed:
        UnifiedConfigManager(str(tmp_path))
    assert malformed.value.args[1] == ErrorCodes.CONFIG_INVALID_FORMAT
    invalid.write_text("[]", encoding="utf-8")
    with pytest.raises(ConfigurationError, match="broken.json.*Expected top-level JSON object"):
        UnifiedConfigManager(str(tmp_path))
