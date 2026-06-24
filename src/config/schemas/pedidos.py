from pyspark.sql.types import (
    LongType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    IntegerType,
)

PEDIDOS_SCHEMA = StructType(
    [
        StructField("id_pedido", StringType(), True),
        StructField("produto", StringType(), True),
        StructField("valor_unitario", DoubleType(), True),
        StructField("quantidade", IntegerType(), True),
        StructField("data_criacao", StringType(), True),
        StructField("uf", StringType(), True),
        StructField("id_cliente", LongType(), True),
    ]
)
