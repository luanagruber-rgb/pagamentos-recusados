from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_timestamp, year

from config.settings import Settings

logger = logging.getLogger(__name__)


class PedidosReportService:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def generate(self, pagamentos_df: DataFrame, pedidos_df: DataFrame) -> DataFrame:
        try:
            logger.info("Aplicando filtros")

            pagamentos_filtrados_df = pagamentos_df.filter(
                (col("STATUS") == self._settings.filters.status_recusado)
                & (col("AVALIACAO_FRAUDE.FRAUDE") == self._settings.filters.fraude_legitima)
            )

            pedidos_preparados_df = (
                pedidos_df.withColumn(
                    self._settings.columns.data_pedido,
                    to_timestamp(col(self._settings.columns.data_pedido)),
                )
                .filter(
                    year(col(self._settings.columns.data_pedido))
                    == self._settings.filters.ano_referencia
                )
                .withColumn(
                    "VALOR_TOTAL",
                    col(self._settings.valor_total_columns.column_a)
                    * col(self._settings.valor_total_columns.column_b),
                )
            )

            logger.info("Realizando join")
            joined_df = pagamentos_filtrados_df.alias("pagamentos").join(
                pedidos_preparados_df.alias("pedidos"),
                on=col(f"pagamentos.{self._settings.columns.join_key}")
                == col(f"pedidos.{self._settings.columns.join_key}"),
                how="inner",
            )
            logger.info("Gerando relatório")
            report_df = joined_df.select(
                col("pedidos.id_pedido").alias("ID_PEDIDO"),
                col(f"pedidos.{self._settings.columns.uf}").alias("UF"),
                col(f"pagamentos.{self._settings.columns.forma_pagamento}").alias(
                    "FORMA_PAGAMENTO"
                ),
                col("VALOR_TOTAL"),
                col(f"pedidos.{self._settings.columns.data_pedido}").alias("DATA_PEDIDO"),
            )
            return report_df.orderBy(col("UF"), col("FORMA_PAGAMENTO"), col("DATA_PEDIDO"))
        except Exception as ex:
            logger.error(f"Erro durante processamento: {str(ex)}", exc_info=True)
            raise
