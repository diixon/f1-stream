from __future__ import annotations

import textwrap
from pathlib import Path

import pytest

from f1stream.config import ConfigError, dsn_from_env, load_config


def _write(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(textwrap.dedent(body), encoding="utf-8")
    return path


def test_repo_config_loads_and_carries_no_secret(config):
    assert config.source.base_url.startswith("https://api.openf1.org")
    assert config.stream.window_size_s > 0
    assert config.sink.dsn_env == "F1STREAM_PG_DSN"
    raw = (Path(config.path)).read_text(encoding="utf-8")
    assert "postgresql://" not in raw
    assert "password" not in raw.lower()


def test_unknown_key_is_rejected(tmp_path, config):
    body = (Path(config.path)).read_text(encoding="utf-8") + "\nretries_everything: true\n"
    path = _write(tmp_path, body)
    with pytest.raises(ConfigError, match="keys nobody reads"):
        load_config(path)


def test_missing_required_key_names_it(tmp_path, config):
    body = (Path(config.path)).read_text(encoding="utf-8").replace(
        "  window_size_s: 300\n", ""
    )
    path = _write(tmp_path, body)
    with pytest.raises(ConfigError, match="stream.window_size_s"):
        load_config(path)


def test_missing_dsn_env_var_says_what_to_do(config, monkeypatch):
    monkeypatch.delenv(config.sink.dsn_env, raising=False)
    with pytest.raises(ConfigError, match="F1STREAM_PG_DSN"):
        dsn_from_env(config.sink)
