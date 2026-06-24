from __future__ import annotations

import gzip
import json
import os
from pathlib import Path
import shutil
from typing import Any

import pytest
from pyspark.sql import SparkSession


def java_available() -> bool:
    return bool(os.environ.get("JAVA_HOME") or shutil.which("java"))


def pytest_collection_modifyitems(config, items) -> None:  # type: ignore[no-untyped-def]
    if java_available():
        return

    skip_marker = pytest.mark.skip(
        reason="Java/JAVA_HOME nao configurado para executar testes Spark."
    )
    for item in items:
        if "spark" in getattr(item, "fixturenames", []):
            item.add_marker(skip_marker)
        if item.nodeid.endswith(
            "tests/unit/test_spark_session_manager.py::test_spark_session_manager_creates_and_stops_session"
        ):
            item.add_marker(skip_marker)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[2]")
        .appName("tests-relatorio-pagamentos-recusados")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture()
def sample_settings_dict(tmp_path: Path) -> dict[str, Any]:
    return {
        "spark": {
            "app_name": "relatorio-pagamentos-recusados-tests",
            "master": "local[2]",
            "config": {"spark.sql.shuffle.partitions": "1"},
        },
        "catalog": {
            "pagamentos_bronze": {
                "path": str(tmp_path / "pagamentos"),
                "format": "json",
                "compression": "gzip",
            },
            "pedidos_bronze": {
                "path": str(tmp_path / "pedidos"),
                "format": "csv",
                "compression": "gzip",
                "options": {"sep": ",", "header": "true"},
            },
        },
        "output": {
            "relatorio_pagamentos_recusados": {
                "path": str(tmp_path / "output"),
                "format": "parquet",
                "mode": "overwrite",
            }
        },
        "business": {
            "filters": {
                "ano_referencia": 2025,
                "status_recusado": False,
                "fraude_legitima": False,
            },
            "columns": {
                "join_key": "ID_PEDIDO",
                "data_pedido": "DATA_CRIACAO",
                "forma_pagamento": "FORMA_PAGAMENTO",
                "uf": "UF",
            },
            "calculations": {
                "valor_total": {"column_a": "VALOR_UNITARIO", "column_b": "QUANTIDADE"}
            },
        },
    }


def write_gzip_json(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as file:
        for row in rows:
            file.write(json.dumps(row) + "\n")


def write_gzip_csv(path: Path, header: str, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8", newline="") as file:
        file.write(header + "\n")
        for row in rows:
            file.write(row + "\n")
