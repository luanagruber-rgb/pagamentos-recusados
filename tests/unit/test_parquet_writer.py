from __future__ import annotations

from pathlib import Path

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from config.settings import OutputEntry
from writers.parquet_writer import ParquetWriter


def test_parquet_writer_writes_output(spark, tmp_path: Path) -> None:
    schema = StructType(
        [
            StructField("UF", StringType(), True),
            StructField("FORMA_PAGAMENTO", StringType(), True),
            StructField("VALOR_TOTAL", DoubleType(), True),
            StructField("DATA_PEDIDO", TimestampType(), True),
        ]
    )

    dataframe = spark.createDataFrame(
        [
            (
                "SP",
                "PIX",
                30.0,
                None,
            )
        ],
        schema,
    )

    output = OutputEntry(
        path=str(tmp_path / "writer-output"),
        format="parquet",
        mode="overwrite",
    )

    ParquetWriter().write(
        dataframe,
        output,
    )

    generated_files = list((tmp_path / "writer-output").glob("part-*.parquet"))

    assert generated_files
