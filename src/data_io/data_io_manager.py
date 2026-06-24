from __future__ import annotations

import logging

from pyspark.sql import DataFrame

from config.settings import CatalogEntry
from data_io.base import DataReader

logger = logging.getLogger(__name__)


class DataIOManager:
    def __init__(self, readers: list[DataReader]) -> None:
        self._readers = {reader.format_name: reader for reader in readers}

    def read(self, source: CatalogEntry) -> DataFrame:
        try:
            reader = self._readers[source.format]
        except KeyError as ex:
            message = f"Reader nao configurado para o formato: {source.format}"
            logger.error(message, exc_info=True)
            raise ValueError(message) from ex

        return reader.read(source)
