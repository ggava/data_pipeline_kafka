import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")

JDBC_URL = "jdbc:postgresql://postgres:5432/vendas"
JDBC_PROPERTIES = {
    "user": "admin",
    "password": "admin",
    "driver": "org.postgresql.Driver"
}

spark = (
    SparkSession.builder
    .appName("PedidosKafka")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema_pedidos = StructType([
    StructField("pedido_id", LongType(), True),
    StructField("produto_id", IntegerType(), True),
    StructField("produto", StringType(), True),
    StructField("quantidade", IntegerType(), True),
    StructField("valor_total", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "pedidos")
    .option("startingOffsets", "earliest")
    .load()
)

df_json = df_kafka.select(
    from_json(
        col("value").cast("string"),\
        schema_pedidos
    ).alias("pedido")
)

df_pedidos = df_json.select("pedido.*")

motivos_invalidade = concat_ws(
    "; ",

    when(
        col("pedido_id").isNull(),
        lit("pedido_id ausente")
    ),

    when(
        col("produto_id").isNull(),
        lit("produto_id ausente")
    ),

    when(
        col("produto_id") <= 0,
        lit("produto_id deve ser maior que zero")
    ),

    when(
        col("produto").isNull() | (trim(col("produto")) == ""),
        lit("produto ausente")
    ),

    when(
        col("quantidade").isNull(),
        lit("quantidade ausente")
    ),

    when(
        col("quantidade") <= 0,
        lit("quantidade deve ser maior que zero")
    ),

    when(
        col("quantidade") > 10,
        lit("quantidade excede o limite permitido")
    ),

    when(
        col("valor_total").isNull(),
        lit("valor_total ausente")
    ),

    when(
        col("valor_total") <= 0,
        lit("valor_total deve ser maior que zero")
    ),

    when(
        col("timestamp").isNull() | (trim(col("timestamp")) == ""),
        lit("timestamp ausente")
    )
)

def gravar_postgres(batch_df, batch_id):

    print(f"\nProcessando micro-batch: {batch_id}")

    df_classificado = (
        batch_df
        .withColumn(
            "motivos_invalidade",
            motivos_invalidade
        )
        .withColumn(
            "status",
            when(
                col("motivos_invalidade") == "",
                lit("VALIDO")
            ).otherwise(lit("INVALIDO"))
        )
    )

    df_gravar = (
        df_classificado
        .withColumnRenamed("timestamp", "data_pedido")
        .select(
            "pedido_id",
            "produto_id",
            "produto",
            "quantidade",
            "valor_total",
            "data_pedido",
            "motivos_invalidade",
            "status"
        )
        .persist()
    )

    try:

        df_validos = df_gravar.filter(
            col("status") == "VALIDO"
        )

        df_invalidos = df_gravar.filter(
            col("status") == "INVALIDO"
        )

        df_validos.write.jdbc(
            url=JDBC_URL,
            table="pedidos_validos",
            mode="append",
            properties=JDBC_PROPERTIES
        )

        df_invalidos.write.jdbc(
            url=JDBC_URL,
            table="pedidos_invalidos",
            mode="append",
            properties=JDBC_PROPERTIES
        )

        print(
            f"Micro-batch {batch_id} processado gravado nos PostgreSQL."
        )

    finally:

        df_gravar.unpersist()

query = (
    df_pedidos.writeStream
    .queryName("pedidos_postgres")
    .foreachBatch(gravar_postgres)
    .outputMode("append")
    .option("checkpointLocation", "checkpoints/pedidos_postgres")
    .start()
)

query.awaitTermination()

