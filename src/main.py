from __future__ import annotations

import logging
from pathlib import Path

from config.settings import Settings
from data_io.csv_reader import CsvReader
from data_io.data_io_manager import DataIOManager
from data_io.json_reader import JsonReader
from pipeline.pedidos_pipeline import PedidosPipeline
from processing.pedidos_report_service import PedidosReportService
from session.spark_session_manager import SparkSessionManager
from config.schemas.pagamentos import PAGAMENTOS_SCHEMA
from config.schemas.pedidos import PEDIDOS_SCHEMA
from utils.logging_config import configurar_logging
from writers.parquet_writer import ParquetWriter

logger = logging.getLogger(__name__)


def main() -> None:
    configurar_logging()
    root_path = Path(__file__).resolve().parent.parent
    settings = Settings(root_path / "config" / "settings.yaml")
    spark_manager = SparkSessionManager(settings)

    try:
        spark = spark_manager.get_session()
        pagamentos_reader = JsonReader(spark, PAGAMENTOS_SCHEMA)
        pedidos_reader = CsvReader(spark, PEDIDOS_SCHEMA)
        data_io_manager = DataIOManager([pagamentos_reader, pedidos_reader])
        writer = ParquetWriter()
        service = PedidosReportService(settings)
        pipeline = PedidosPipeline(data_io_manager, writer, service, settings)
        pipeline.run()
    except Exception as ex:
        logger.error(f"Erro durante processamento: {str(ex)}", exc_info=True)
        raise
    finally:
        spark_manager.stop_session()


if __name__ == "__main__":
    main()
