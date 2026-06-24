from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from config.settings import Settings
from data_io.csv_reader import CsvReader
from data_io.data_io_manager import DataIOManager
from data_io.json_reader import JsonReader
from pipeline.pedidos_pipeline import PedidosPipeline
from processing.pedidos_report_service import PedidosReportService
from tests.conftest import write_gzip_csv, write_gzip_json
from writers.parquet_writer import ParquetWriter
from config.schemas.pagamentos import PAGAMENTOS_SCHEMA
from config.schemas.pedidos import PEDIDOS_SCHEMA


def _settings_with_files(
    sample_settings_dict: dict,
    tmp_path: Path,
) -> Settings:
    write_gzip_json(
        tmp_path / "pagamentos" / "part-000.json.gz",
        [
            {
                "id_pedido": "1",
                "forma_pagamento": "PIX",
                "valor_pagamento": 20.0,
                "status": False,
                "data_processamento": "2025-01-01T10:00:00",
                "avaliacao_fraude": {
                    "fraude": False,
                    "score": 0.1,
                },
            }
        ],
    )

    write_gzip_csv(
        tmp_path / "pedidos" / "part-000.csv.gz",
        "ID_PEDIDO,PRODUTO,VALOR_UNITARIO,QUANTIDADE,DATA_CRIACAO,UF,ID_CLIENTE",
        [
            "1,Produto A,10.0,2,2025-01-10 10:00:00,SP,100",
        ],
    )

    settings_path = tmp_path / "settings.yaml"

    settings_path.write_text(
        yaml.safe_dump(sample_settings_dict),
        encoding="utf-8",
    )

    return Settings(settings_path)


def test_pipeline_runs_end_to_end_in_memory(
    spark,
    sample_settings_dict: dict,
    tmp_path: Path,
) -> None:
    settings = _settings_with_files(
        sample_settings_dict,
        tmp_path,
    )

    manager = DataIOManager(
        [
            JsonReader(
                spark,
                PAGAMENTOS_SCHEMA,
            ),
            CsvReader(
                spark,
                PEDIDOS_SCHEMA,
            ),
        ]
    )

    pipeline = PedidosPipeline(
        manager,
        ParquetWriter(),
        PedidosReportService(settings),
        settings,
    )

    dataframe = pipeline.run()

    assert dataframe.count() == 1

    assert list(Path(settings.output["relatorio_pagamentos_recusados"].path).glob("part-*.parquet"))


def test_pipeline_raises_for_unsupported_format(
    sample_settings_dict: dict,
    tmp_path: Path,
) -> None:
    sample_settings_dict["catalog"]["pagamentos_bronze"]["format"] = "parquet"

    settings_path = tmp_path / "settings.yaml"

    settings_path.write_text(
        yaml.safe_dump(sample_settings_dict),
        encoding="utf-8",
    )

    settings = Settings(settings_path)

    pipeline = PedidosPipeline(
        DataIOManager([]),
        ParquetWriter(),
        PedidosReportService(settings),
        settings,
    )

    with pytest.raises(
        ValueError,
        match="Reader nao configurado",
    ):
        pipeline.run()
