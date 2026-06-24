from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    StructType,
)

from config.settings import CatalogEntry
from data_io.base import DataReader

logger = logging.getLogger(__name__)


class JsonReader(DataReader):
    def __init__(self, spark: SparkSession, schema: StructType) -> None:
        self._spark = spark
        self._schema = schema

    @property
    def format_name(self) -> str:
        return "json"

    @property
    def file_extension(self) -> str:
        return "json"

    def read(self, source: CatalogEntry) -> DataFrame:
        try:
            logger.info("Iniciando leitura dos pagamentos")
            reader = self._configure_reader(
                self._spark.read.format(self.format_name).schema(self._schema),
                source,
            )
            return reader.load(source.path)
        except Exception as ex:
            logger.error(f"Erro durante processamento: {str(ex)}", exc_info=True)
            raise
