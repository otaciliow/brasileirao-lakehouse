from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Variável obrigatória ausente: {name}")
    return value

def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("brasileirao-smoke-silver")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", required_env("S3_ENDPOINT"))
        .config("spark.hadoop.fs.s3a.endpoint.region", os.getenv("S3_REGION", "garage"))
        .config("spark.hadoop.fs.s3a.access.key", required_env("AWS_ACCESS_KEY_ID"))
        .config("spark.hadoop.fs.s3a.secret.key", required_env("AWS_SECRET_ACCESS_KEY"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

def main() -> None:
    ingestion_date = sys.argv[1] if len(sys.argv) > 1 else "2026-12-17"
    bucket = required_env("S3_BUCKET")

    bronze_path = (
        f"s3a://{bucket}/bronze/brasileirao/"
        f"ingestion_date={ingestion_date}/campeonato-brasileiro-full.csv"
    )

    silver_path = f"s3a://{bucket}/silver/smoke/partidas"

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Spark: {spark.version}")
    print(f"Lendo Bronze: {bronze_path}")

    partidas = (
        spark.read.option("header", "true")
        .option("encoding", "UTF-8")
        .csv(bronze_path)
    )

    print(f"Linhas na Bronze: {partidas.count()}")
    partidas.printSchema()

    smoke = partidas.select(
        F.col("ID").cast("int").alias("partida_id"),
        F.col("rodata").cast("int").alias("rodada"),
        F.to_date(F.col("data"), "dd/MM/yyyy").alias("data_partida"),
        F.trim(F.col("mandante")).alias("mandante"),
        F.trim(F.col("visitante")).alias("visitante"),
        F.col("mandante_Placar").cast("int").alias("gols_mandante"),
        F.col("visitante_Placar").cast("int").alias("gols_visitante"),
    )

    print(f"Gravando Delta em: {silver_path}")
    smoke.write.format("delta").mode("overwrite").save(silver_path)

    lido = spark.read.format("delta").load(silver_path)
    print(f"Linhas lidas da Delta: {lido.count()}")
    lido.orderBy("data_partida", "partida_id").show(5, truncate=False)

    print("Histórico Delta:")
    spark.sql(f"DESCRIBE HISTORY delta. `{silver_path}`").select(
        "version", "timestamp", "operation"
    ).show(truncate=False)

    spark.stop()
    print("Smoke test Spark + Delta concluído")

if __name__ == "__main__":
    main()