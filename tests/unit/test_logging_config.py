from __future__ import annotations

from pathlib import Path

from utils.logging_config import configurar_logging


def test_logging_config_creates_log_file(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)

    configurar_logging()

    assert (tmp_path / "dataeng-pyspark-poo.log").exists()
