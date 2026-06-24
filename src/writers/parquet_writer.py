from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame

from config.settings import OutputEntry

logger = logging.getLogger(__name__)


class ParquetWriter:
    def write(self, dataframe: DataFrame, output: OutputEntry) -> None:
        try:
            logger.info("Salvando resultado")
            Path(output.path).mkdir(parents=True, exist_ok=True)
            writer = dataframe.write.mode(output.mode).format(output.format)
            if output.options:
                writer = writer.options(**output.options)
            writer.save(output.path)
        except Exception as ex:
            logger.error(f"Erro durante processamento: {str(ex)}", exc_info=True)
            raise
