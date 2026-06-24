from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pyspark.sql import Row

from config.settings import Settings
from processing.pedidos_report_service import PedidosReportService
from config.schemas.pagamentos import PAGAMENTOS_SCHEMA
from config.schemas.pedidos import PEDIDOS_SCHEMA


def _build_settings(sample_settings_dict: dict, tmp_path: Path) -> Settings:
    settings_path = tmp_path / "settings.yaml"
    settings_path.write_text(
        yaml.safe_dump(sample_settings_dict),
        encoding="utf-8",
    )
    return Settings(settings_path)


def test_report_service_filters_and_calculates_correctly(
    spark,
    sample_settings_dict: dict,
    tmp_path: Path,
) -> None:
    settings = _build_settings(sample_settings_dict, tmp_path)

    pagamentos_df = spark.createDataFrame(
        [
            Row(
                id_pedido="1",
                forma_pagamento="PIX",
                valor_pagamento=99.0,
                status=False,
                data_processamento=None,
                avaliacao_fraude=Row(
                    fraude=False,
                    score=0.1,
                ),
            ),
            Row(
                id_pedido="5",
                forma_pagamento="BOLETO",
                valor_pagamento=15.0,
                status=False,
                data_processamento=None,
                avaliacao_fraude=Row(
                    fraude=False,
                    score=0.3,
                ),
            ),
            Row(
                id_pedido="2",
                forma_pagamento="CARTAO",
                valor_pagamento=50.0,
                status=True,
                data_processamento=None,
                avaliacao_fraude=Row(
                    fraude=False,
                    score=0.2,
                ),
            ),
            Row(
                id_pedido="3",
                forma_pagamento="BOLETO",
                valor_pagamento=70.0,
                status=False,
                data_processamento=None,
                avaliacao_fraude=Row(
                    fraude=True,
                    score=0.9,
                ),
            ),
        ],
        schema=PAGAMENTOS_SCHEMA,
    )

    pedidos_df = spark.createDataFrame(
        [
            Row(
                ID_PEDIDO="1",
                PRODUTO="Produto A",
                VALOR_UNITARIO=10.0,
                QUANTIDADE=3,
                DATA_CRIACAO="2025-03-10 10:00:00",
                UF="SP",
                ID_CLIENTE=1,
            ),
            Row(
                ID_PEDIDO="5",
                PRODUTO="Produto E",
                VALOR_UNITARIO=5.0,
                QUANTIDADE=2,
                DATA_CRIACAO="2025-01-10 09:00:00",
                UF="AC",
                ID_CLIENTE=5,
            ),
            Row(
                ID_PEDIDO="2",
                PRODUTO="Produto B",
                VALOR_UNITARIO=20.0,
                QUANTIDADE=1,
                DATA_CRIACAO="2025-03-10 10:00:00",
                UF="RJ",
                ID_CLIENTE=2,
            ),
            Row(
                ID_PEDIDO="3",
                PRODUTO="Produto C",
                VALOR_UNITARIO=30.0,
                QUANTIDADE=1,
                DATA_CRIACAO="2025-03-10 10:00:00",
                UF="MG",
                ID_CLIENTE=3,
            ),
            Row(
                ID_PEDIDO="4",
                PRODUTO="Produto D",
                VALOR_UNITARIO=40.0,
                QUANTIDADE=1,
                DATA_CRIACAO="2024-03-10 10:00:00",
                UF="BA",
                ID_CLIENTE=4,
            ),
        ],
        schema=PEDIDOS_SCHEMA,
    )

    report_df = PedidosReportService(settings).generate(
        pagamentos_df,
        pedidos_df,
    )

    rows = report_df.collect()

    assert len(rows) == 2

    assert rows[0]["UF"] == "AC"
    assert rows[0]["FORMA_PAGAMENTO"] == "BOLETO"
    assert rows[0]["VALOR_TOTAL"] == pytest.approx(10.0)
    assert rows[0]["ID_PEDIDO"] == "5"
    assert rows[1]["UF"] == "SP"
    assert rows[1]["FORMA_PAGAMENTO"] == "PIX"
    assert rows[1]["VALOR_TOTAL"] == pytest.approx(30.0)
    assert rows[1]["ID_PEDIDO"] == "1"
    assert report_df.columns == ["ID_PEDIDO", "UF", "FORMA_PAGAMENTO", "VALOR_TOTAL", "DATA_PEDIDO"]


def test_report_service_returns_empty_dataframe_when_no_match(
    spark,
    sample_settings_dict: dict,
    tmp_path: Path,
) -> None:
    settings = _build_settings(
        sample_settings_dict,
        tmp_path,
    )

    pagamentos_df = spark.createDataFrame(
        [],
        schema=PAGAMENTOS_SCHEMA,
    )

    pedidos_df = spark.createDataFrame(
        [],
        schema=PEDIDOS_SCHEMA,
    )

    report_df = PedidosReportService(settings).generate(
        pagamentos_df,
        pedidos_df,
    )
    assert report_df.count() == 0
    assert report_df.columns == [
        "ID_PEDIDO",
        "UF",
        "FORMA_PAGAMENTO",
        "VALOR_TOTAL",
        "DATA_PEDIDO",
    ]


def test_report_service_logs_and_raises_on_error(
    spark,
    sample_settings_dict: dict,
    tmp_path: Path,
    caplog,
) -> None:
    settings = _build_settings(
        sample_settings_dict,
        tmp_path,
    )

    pagamentos_df = spark.createDataFrame(
        [],
        schema=PAGAMENTOS_SCHEMA,
    )

    pedidos_df = spark.createDataFrame(
        [
            Row(OTHER="x"),
        ]
    )

    with caplog.at_level("ERROR"):
        with pytest.raises(Exception):
            PedidosReportService(settings).generate(
                pagamentos_df,
                pedidos_df,
            )

    assert "Erro durante processamento" in caplog.text
