from __future__ import annotations

from pathlib import Path

import yaml

from config.settings import Settings
from data_io.csv_reader import CsvReader
from tests.conftest import write_gzip_csv
from config.schemas.pedidos import PEDIDOS_SCHEMA


def test_csv_reader_reads_gzip_and_applies_schema(
    spark,
    sample_settings_dict: dict,
    tmp_path: Path,
) -> None:
    write_gzip_csv(
        tmp_path / "pedidos" / "part-000.csv.gz",
        "ID_PEDIDO,PRODUTO,VALOR_UNITARIO,QUANTIDADE,DATA_CRIACAO,UF,ID_CLIENTE",
        ["1,Produto A,5.0,2,2025-01-10 10:00:00,SP,100"],
    )
    settings_path = tmp_path / "settings.yaml"
    settings_path.write_text(yaml.safe_dump(sample_settings_dict), encoding="utf-8")
    settings = Settings(settings_path)
    reader = CsvReader(spark, PEDIDOS_SCHEMA)

    dataframe = reader.read(settings.catalog["pedidos_bronze"])

    assert dataframe.count() == 1
    assert dataframe.schema == PEDIDOS_SCHEMA
    assert dataframe.first()["quantidade"] == 2
