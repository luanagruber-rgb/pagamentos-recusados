from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from config.settings import Settings


def test_settings_loads_typed_properties(sample_settings_dict: dict, tmp_path: Path) -> None:
    settings_path = tmp_path / "settings.yaml"
    settings_path.write_text(yaml.safe_dump(sample_settings_dict), encoding="utf-8")

    settings = Settings(settings_path)

    assert settings.spark.app_name == "relatorio-pagamentos-recusados-tests"
    assert settings.catalog["pagamentos_bronze"].format == "json"
    assert settings.output["relatorio_pagamentos_recusados"].mode == "overwrite"
    assert settings.filters.ano_referencia == 2025
    assert settings.columns.join_key == "ID_PEDIDO"
    assert settings.valor_total_columns.column_b == "QUANTIDADE"


def test_settings_raises_when_required_section_is_missing(tmp_path: Path) -> None:
    settings_path = tmp_path / "settings.yaml"
    settings_path.write_text(yaml.safe_dump({"spark": {}}), encoding="utf-8")

    with pytest.raises(ValueError, match="Secao obrigatoria ausente"):
        Settings(settings_path)
