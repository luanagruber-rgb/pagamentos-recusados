from __future__ import annotations

from pathlib import Path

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


def test_e2e_pipeline_generates_expected_report(
    spark, sample_settings_dict: dict, tmp_path: Path
) -> None:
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
            },
            {
                "id_pedido": "2",
                "forma_pagamento": "CARTAO",
                "valor_pagamento": 100.0,
                "status": True,
                "data_processamento": "2025-01-01T10:00:00",
                "avaliacao_fraude": {
                    "fraude": False,
                    "score": 0.2,
                },
            },
        ],
    )
    write_gzip_csv(
        tmp_path / "pedidos" / "part-000.csv.gz",
        "ID_PEDIDO,PRODUTO,VALOR_UNITARIO,QUANTIDADE,DATA_CRIACAO,UF,ID_CLIENTE",
        [
            "1,Produto A,10.0,2,2025-01-10 10:00:00,SP,100",
            "2,Produto B,50.0,2,2025-01-10 10:00:00,RJ,101",
            "3,Produto C,40.0,2,2024-01-10 10:00:00,MG,102",
        ],
    )
    settings_path = tmp_path / "settings.yaml"
    settings_path.write_text(yaml.safe_dump(sample_settings_dict), encoding="utf-8")
    settings = Settings(settings_path)
    pipeline = PedidosPipeline(
        DataIOManager([JsonReader(spark, PAGAMENTOS_SCHEMA), CsvReader(spark, PEDIDOS_SCHEMA)]),
        ParquetWriter(),
        PedidosReportService(settings),
        settings,
    )

    report_df = pipeline.run()
    rows = report_df.collect()
    output_path = Path(settings.output["relatorio_pagamentos_recusados"].path)

    assert len(rows) == 1
    assert rows[0]["ID_PEDIDO"] == "1"
    assert rows[0]["UF"] == "SP"
    assert rows[0]["FORMA_PAGAMENTO"] == "PIX"
    assert rows[0]["VALOR_TOTAL"] == 20.0
    assert output_path.exists()
    assert list(output_path.glob("part-*.parquet"))
