from __future__ import annotations

from pathlib import Path

import yaml

from config.settings import Settings
from data_io.json_reader import JsonReader
from tests.conftest import write_gzip_json
from config.schemas.pagamentos import PAGAMENTOS_SCHEMA


def test_json_reader_reads_gzip_and_applies_schema(
    spark,
    sample_settings_dict: dict,
    tmp_path: Path,
) -> None:
    write_gzip_json(
        tmp_path / "pagamentos" / "part-000.json.gz",
        [
            {
                "id_pedido": "1",
                "forma_pagamento": "CARTAO",
                "valor_pagamento": 10.0,
                "status": False,
                "data_processamento": "2025-01-01T10:00:00",
                "avaliacao_fraude": {
                    "fraude": False,
                    "score": 0.1,
                },
            }
        ],
    )

    settings_path = tmp_path / "settings.yaml"
    settings_path.write_text(
        yaml.safe_dump(sample_settings_dict),
        encoding="utf-8",
    )

    settings = Settings(settings_path)

    reader = JsonReader(
        spark,
        PAGAMENTOS_SCHEMA,
    )

    dataframe = reader.read(settings.catalog["pagamentos_bronze"])

    assert dataframe.count() == 1

    assert dataframe.schema == PAGAMENTOS_SCHEMA

    assert dataframe.first()["avaliacao_fraude"]["fraude"] is False
