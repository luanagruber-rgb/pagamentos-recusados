from __future__ import annotations

from pathlib import Path

import yaml

from config.settings import Settings
from session.spark_session_manager import SparkSessionManager


def test_spark_session_manager_creates_and_stops_session(
    sample_settings_dict: dict,
    tmp_path: Path,
) -> None:
    settings_path = tmp_path / "settings.yaml"

    settings_path.write_text(
        yaml.safe_dump(sample_settings_dict),
        encoding="utf-8",
    )

    settings = Settings(settings_path)

    manager = SparkSessionManager(settings)

    session = manager.get_session()

    assert session is not None

    assert session.sparkContext is not None

    manager.stop_session()

    assert manager._session is None
