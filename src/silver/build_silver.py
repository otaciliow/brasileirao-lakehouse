from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from smoke_silver import build_spark, required_env

def schema(*columns: str) -> StructType:
    return StructType([StructField(column, StringType(), True) for column in columns])

SCHEMAS = {
    "partidas": schema(
        "ID", "rodata", "data", "hora", "mandante", "visitante",
        "formacao_mandante", "formacao_visitante",
        "tecnico_mandante", "tecnico_visitante", "vencedor", "arena",
        "mandante_Placar", "visitante_Placar",
        "mandante_Estado", "visitante_Estado",
    ),
    "estatisticas": schema(
        "partida_id", "rodata", "clube", "chutes", "chutes_no_alvo",
        "posse_de_bola", "passes", "precisao_passes", "faltas",
        "cartao_amarelo", "cartao_vermelho", "impedimentos", "escanteios",
    ),
    "gols": schema(
        "partida_id", "rodata", "clube", "atleta", "minuto", "tipo_de_gol"
    ),
    "cartoes": schema(
        "partida_id", "rodata", "clube", "cartao", "atleta",
        "num_camisa", "posicao", "minuto",
    ),
}

FILES = {
    "partidas": "campeonato-brasileiro-full.csv",
    "estatisticas": "campeonato-brasileiro-estatisticas-full.csv",
    "gols": "campeonato-brasileiro-gols.csv",
    "cartoes": "campeonato-brasileiro-cartoes.csv",
}

def read_bronze(spark: SparkSession, base: str, table: str) -> DataFrame:
    return (
        spark.read.schema(SCHEMAS[table])
        .option("header", "true")
        .option("encoding", "UTF-8")
        .option("nullValue", "NULL")
        .option("emptyValue", "")
        .csv(f"{base}/{FILES[table]}")
    )

def clean_text(column: str):
    value = F.trim(F.col(column))
    return F.when(value.isin("", "NULL"), None).otherwise(value)

def clean_int(column: str):
    return F.regexp_replace(F.trim(F.col(column)), r"[^0-9-]", "").cast("int")

def clean_percent(column: str):
    number = F.regexp_extract(
        F.regexp_replace(F.col(column), ",", "."),
        r"([0-9]+(?:\.[0-9]+)?)",
        1,
    ).cast("double")
    return F.when(number <= 1, number * 100).otherwise(number)

def minute_columns():
    parts = F.split(F.trim(F.col("minuto")), r"\+")
    base = parts.getItem(0).cast("int")
    extra = F.coalesce(parts.getItem(1).cast("int"), F.lit(0))
    return base, extra

def add_audit(df: DataFrame, ingestion_date: str) -> DataFrame:
    return (
        df.withColumn("ingestion_date", F.to_date(F.lit(ingestion_date)))
        .withColumn("processed_at", F.current_timestamp())
    )

def transform_partidas(df: DataFrame, ingestion_date: str) -> DataFrame:
    vencedor = clean_text("vencedor")
    gols_mandante = clean_int("mandante_Placar")
    gols_visitante = clean_int("visitante_Placar")

    result = df.select(
        clean_int("ID").alias("partida_id"),
        clean_int("rodata").alias("rodada"),
        F.to_date(F.col("data"), "dd/MM/yyyy").alias("data_partida"),
        F.to_timestamp(
            F.concat_ws(" ", F.col("data"), F.col("hora")),
            "dd/MM/yyyy HH:mm",
        ).alias("data_hora_partida"),
        clean_text("hora").alias("hora_partida"),
        clean_text("mandante").alias("mandante"),
        clean_text("visitante").alias("visitante"),
        clean_text("formacao_mandante").alias("formacao_mandante"),
        clean_text("formacao_visitante").alias("formacao_visitante"),
        clean_text("tecnico_mandante").alias("tecnico_mandante"),
        clean_text("tecnico_visitante").alias("tecnico_visitante"),
        F.when(vencedor == "-", None).otherwise(vencedor).alias("vencedor"),
        F.when(gols_mandante > gols_visitante, F.lit("mandante"))
        .when(gols_visitante > gols_mandante, F.lit("visitante"))
        .otherwise(F.lit("empate"))
        .alias("resultado"),
        clean_text("arena").alias("arena"),
        gols_mandante.alias("gols_mandante"),
        gols_visitante.alias("gols_visitante"),
        clean_text("mandante_Estado").alias("mandante_estado"),
        clean_text("visitante_Estado").alias("visitante_estado"),
    )

    return add_audit(
        result.withColumn("temporada", F.year("data_partida")),
        ingestion_date
    )

def transform_estatisticas(df: DataFrame, partidas: DataFrame, ingestion_date: str) -> DataFrame:
    result = df.select(
        clean_int("partida_id").alias("partida_id"),
        clean_int("rodata").alias("rodada"),
        clean_text("clube").alias("clube"),
        clean_int("chutes").alias("chutes"),
        clean_int("chutes_no_alvo").alias("chutes_no_alvo"),
        clean_percent("posse_de_bola").alias("posse_de_bola_pct"),
        clean_int("passes").alias("passes"),
        clean_percent("precisao_passes").alias("precisao_passes_pct"),
        clean_int("faltas").alias("faltas"),
        clean_int("cartao_amarelo").alias("cartoes_amarelos"),
        clean_int("cartao_vermelho").alias("cartoes_vermelhos"),
        clean_int("impedimentos").alias("impedimentos"),
        clean_int("escanteios").alias("escanteios"),
    ).withColumn(
        "estatisticas_disponiveis",
        F.col("posse_de_bola_pct").isNotNull() | F.col("precisao_passes_pct").isNotNull(),
    )

    result = result.join(
        partidas.select("partida_id", "temporada"),
        on="partida_id",
        how="left",
    )
    return add_audit(result, ingestion_date)

def transform_gols(df: DataFrame, partidas: DataFrame, ingestion_date: str) -> DataFrame:
    minuto_base, minuto_acrescimo = minute_columns()

    result = df.select(
        clean_int("partida_id").alias("partida_id"),
        clean_int("rodata").alias("rodada"),
        clean_text("clube").alias("clube"),
        clean_text("atleta").alias("atleta"),
        clean_text("minuto").alias("minuto_texto"),
        minuto_base.alias("minuto_base"),
        minuto_acrescimo.alias("minuto_acrescimo"),
        clean_text("tipo_de_gol").alias("tipo_de_gol"),
    ).join(
        partidas.select("partida_id", "temporada"),
        on="partida_id",
        how="left",
    )

    return add_audit(result, ingestion_date)

def transform_cartoes(df: DataFrame, partidas: DataFrame, ingestion_date: str) -> DataFrame:
    minuto_base, minuto_acrescimo = minute_columns()
    posicao = clean_text("posicao")

    result = df.select(
        clean_int("partida_id").alias("partida_id"),
        clean_int("rodata").alias("rodada"),
        clean_text("clube").alias("clube"),
        F.initcap(clean_text("cartao")).alias("cartao"),
        clean_text("atleta").alias("atleta"),
        clean_int("num_camisa").alias("num_camisa"),
        F.when(posicao == "Zagueira", F.lit("Zagueiro")).otherwise(posicao).alias("posicao"),
        clean_text("minuto").alias("minuto_texto"),
        minuto_base.alias("minuto_base"),
        minuto_acrescimo.alias("minuto_acrescimo"),
    ).join(
        partidas.select("partida_id", "temporada"),
        on="partida_id",
        how="left",
    )

    return add_audit(result, ingestion_date)

def validate_unique(df: DataFrame, keys: list[str], table: str) -> None:
    null_keys = df.filter(
        F.expr(" OR ".join(f"{key} IS NULL" for key in keys))
    ).count()
    duplicates = (
        df.groupBy(*keys).count().filter(F.col("count") > 1).count()
    )
    print(f"{table}: chaves nulas={null_keys}, chaves duplicadas={duplicates}")
    if null_keys or duplicates:
        raise ValueError(f"Validação de chave falhou em {table}")

def write_delta(df: DataFrame, path: str, table: str) -> int:
    before = df.count()
    deduped = df.dropDuplicates()
    after = deduped.count()

    print(f"{table}: linhas antes={before}, depois dedupe exato={after}")
    (
        deduped.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("temporada")
        .save(path)
    )
    return after

def main() -> None:
    # ingestion_date = sys.argv[1] if len(sys.argv) > 1 else "2026-12-17"
    bucket = required_env("S3_BUCKET")
    # bronze_base = (f"s3a://{bucket}/bronze/brasileirao/ingestion_date={ingestion_date}")
    # silver_base = (f"s3a://{bucket}/silver/brasileirao")

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "America/Bahia")

    manifest = (spark.read.option("multiLine", "true").json(f"s3a://{bucket}/bronze/_manifests/latest.json").first())
    ingestion_date = manifest["ingestion_date"]

    bronze_base = (f"s3a://{bucket}/bronze/brasileirao/ingestion_date={ingestion_date}")
    silver_base = (f"s3a://{bucket}/silver/brasileirao")

    raw = {table: read_bronze(spark, bronze_base, table) for table in FILES}
    for table, df in raw.items():
        print(f"Bronze {table}: {df.count()} linhas")

    partidas = transform_partidas(raw["partidas"], ingestion_date)
    estatisticas = transform_estatisticas(raw["estatisticas"], partidas, ingestion_date)
    gols = transform_gols(raw["gols"], partidas, ingestion_date)
    cartoes = transform_cartoes(raw["cartoes"], partidas, ingestion_date)

    validate_unique(partidas, ["partida_id"], "partidas")
    validate_unique(estatisticas, ["partida_id", "clube"], "estatisticas")

    for name, df in [
        ("estatisticas", estatisticas),
        ("gols", gols),
        ("cartoes", cartoes),
    ]:
        orphans = df.filter(F.col("temporada").isNull()).count()
        print(f"{name}: registros sem partida correspondente={orphans}")

    tables = {
        "partidas": partidas,
        "estatisticas": estatisticas,
        "gols": gols,
        "cartoes": cartoes,
    }

    for table, df in tables.items():
        path = f"{silver_base}/{table}"
        written = write_delta(df, path, table)
        read_back = spark.read.format("delta").load(path).count()
        print(f"Silver {table}: gravadas={written}, relidas={read_back}")
        if written != read_back:
            raise ValueError(f"Contagem divergente em {table}")

        spark.sql(f"DESCRIBE HISTORY delta. `{path}`").select(
            "version", "timestamp", "operation"
        ).show(3, truncate=False)

    spark.stop()
    print("Etapa 3B concluída: Silver gravada em Delta.")

if __name__ == "__main__":
    main()
