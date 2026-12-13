import os
import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")

# ============================================================
# CONFIGURAÇÕES DO POSTGRESQL
# ============================================================
DB_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "dbname": "vendas",
    "user": "admin",
    "password": "admin"
}

JDBC_URL = "jdbc:postgresql://postgres:5432/vendas"

JDBC_PROPERTIES = {
    "user": "admin",
    "password": "admin",
    "driver": "org.postgresql.Driver"
}

# ============================================================
# CRIANDO A SESSAO SPARK
# ============================================================
spark = (
    SparkSession.builder
    .appName("PedidosKafka")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ============================================================
# DEFININDO O SCHEMA DOS PEDIDOS
# ============================================================
schema_pedidos = StructType([
    StructField("pedido_id", LongType(), True),
    StructField("produto_id", IntegerType(), True),
    StructField("produto", StringType(), True),
    StructField("quantidade", IntegerType(), True),
    StructField("valor_total", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# ============================================================
# CONSUMINDO OS DADOS DO KAFKA
# ============================================================
df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "pedidos")
    .option("startingOffsets", "earliest")
    .load()
)

# ============================================================
# PRESERVANDO A IDENTIFICAÇÃO DA MENSAGEM KAFKA
# ============================================================
df_json = df_kafka.select(
    col("topic").alias("kafka_topic"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),

    from_json(
        col("value").cast("string"),\
        schema_pedidos
    ).alias("pedido")
)

# ============================================================
# TRANSFORMANDO OS CAMPOS EM COLUNAS
# ============================================================
df_pedidos = df_json.select(
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "pedido.*"
)

# ============================================================
# DEFININDO AS REGRAS DE QUALIDADE
# ============================================================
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


# ============================================================
# FUNCAO PARA CONSOLIDAR OS DADOS DO POSTGRESQL
# ============================================================

def consolidar_lote(batch_id):

    connection = psycopg2.connect(**DB_CONFIG)

    try:

        # Iniciando um transacao no PostgreSQL
        with connection:

            with connection.cursor() as cursor:

                # PEDIDOS VALIDOS
                cursor.execute("""
                    INSERT INTO pedidos_validos(
                        pedido_id,
                        produto_id,
                        produto,
                        quantidade,
                        valor_total,
                        data_pedido,
                        motivos_invalidade,
                        status,
                        kafka_topic,
                        kafka_partition,
                        kafka_offset
                    )

                    SELECT DISTINCT ON (
                        kafka_topic,
                        kafka_partition,
                        kafka_offset
                    )
                        pedido_id,
                        produto_id,
                        produto,
                        quantidade,
                        valor_total,
                        data_pedido,
                        motivos_invalidade,
                        status,
                        kafka_topic,
                        kafka_partition,
                        kafka_offset

                    from pedidos_stage

                    where batch_id = %s
                    and status = 'VALIDO'

                        order by 
                        kafka_topic,
                        kafka_partition,
                        kafka_offset,
                        stage_id

                    on conflict (
                        kafka_topic, 
                        kafka_partition, 
                        kafka_offset
                    )
                    do nothing
                """, (batch_id,))

                # PEDIDOS INVALIDOS
                cursor.execute("""
                    INSERT INTO pedidos_invalidos (
                        pedido_id,
                        produto_id,
                        produto,
                        quantidade,
                        valor_total,
                        data_pedido,
                        motivos_invalidade,
                        status,
                        kafka_topic,
                        kafka_partition,
                        kafka_offset
                    )

                    SELECT DISTINCT ON (
                        kafka_topic,
                        kafka_partition,
                        kafka_offset
                    )
                        pedido_id,
                        produto_id,
                        produto,
                        quantidade,
                        valor_total,
                        data_pedido,
                        motivos_invalidade,
                        status,
                        kafka_topic,
                        kafka_partition,
                        kafka_offset

                    FROM pedidos_stage

                    WHERE batch_id = %s
                    AND status = 'INVALIDO'

                    ORDER BY
                        kafka_topic,
                        kafka_partition,
                        kafka_offset,
                        stage_id

                    ON CONFLICT (
                        kafka_topic,
                        kafka_partition,
                        kafka_offset
                    )
                    DO NOTHING;
                """, (batch_id,))

                # REMOVENDO OS REGISTROS DA SATAGING
                cursor.execute("""
                    DELETE FROM pedidos_stage
                    WHERE batch_id = %s
                """, (batch_id,))

        print(f"Micro-batch {batch_id} consolidado com sucesso.")

    finally:
        
        connection.close()

# ============================================================
# PROCESSANDO CADA MICRO-BATCH
# ============================================================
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
        .withColumn(
            "batch_id",
            lit(batch_id).cast("long")
        )
        .select(
            "pedido_id",
            "produto_id",
            "produto",
            "quantidade",
            "valor_total",
            "data_pedido",
            "motivos_invalidade",
            "status",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "batch_id"
        )
        .persist()
    )

    df_gravar.write.jdbc(
        url=JDBC_URL,
        table="pedidos_stage",
        mode="append",
        properties=JDBC_PROPERTIES
    )

    consolidar_lote(batch_id)
   

query = (
    df_pedidos.writeStream
    .queryName("pedidos_postgres")
    .foreachBatch(gravar_postgres)
    .outputMode("append")
    .option("checkpointLocation", "checkpoints/pedidos_postgres")
    .start()
)

query.awaitTermination()