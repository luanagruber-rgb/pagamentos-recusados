from __future__ import annotations

import logging

from pyspark.sql import DataFrame

from config.settings import Settings
from data_io.data_io_manager import DataIOManager
from processing.pedidos_report_service import PedidosReportService
from writers.parquet_writer import ParquetWriter

logger = logging.getLogger(__name__)


class PedidosPipeline:
    def __init__(
        self,
        data_io_manager: DataIOManager,
        writer: ParquetWriter,
        service: PedidosReportService,
        settings: Settings,
    ) -> None:
        self._data_io_manager = data_io_manager
        self._writer = writer
        self._service = service
        self._settings = settings

    def run(self) -> DataFrame:
        try:
            pagamentos_df = self._data_io_manager.read(self._settings.catalog["pagamentos_bronze"])
            pedidos_df = self._data_io_manager.read(self._settings.catalog["pedidos_bronze"])
            report_df = self._service.generate(pagamentos_df, pedidos_df)

            self._writer.write(report_df, self._settings.output["relatorio_pagamentos_recusados"])
            return report_df
        except Exception as ex:
            logger.error(f"Erro durante processamento: {str(ex)}", exc_info=True)
            raise
