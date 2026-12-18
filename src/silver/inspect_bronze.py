from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import functions as F
from smoke_silver import build_spark, required_env

FILES = {
    "partidas": "campeonato-brasileiro-full.csv",
    "estatisticas": "campeonato-brasileiro-estatisticas-full.csv",
    "gols": "campeonato-brasileiro-gols.csv",
    "cartoes": "campeonato-brasileiro-cartoes.csv",
}

def main() -> None:
    ingestion_date = sys.argv[1] if len(sys.argv) > 1 else "2026-12-17"
    bucket = required_env("S3_BUCKET")
    base = f"s3a://{bucket}/bronze/brasileirao/ingestion_date={ingestion_date}"

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    for name, filename in FILES.items():
        path = f"{base}/{filename}"
        df = (
            spark.read.option("header", "true")
            .option("encoding", "UTF-8")
            .csv(path)
        )

        print("\n" + "=" * 80)
        print(f"{name}: {filename}")
        print(f"Linhas: {df.count()}")
        print(f"Colunas: {df.columns}")
        df.printSchema()
        df.show(3, truncate=False)

        null_exprs = [
            F.sum(
                F.when(
                    F.col(column).isNull() | (F.trim(F.col(column)) == ""),
                    1,
                ).otherwise(0)
            ).alias(column)
            for column in df.columns
        ]

        print("Nulos ou vazios por coluna:")
        df.agg(*null_exprs).show(truncate=False)

        for column in ["Cartao", "cartao", "Minuto", "minuto", "Posicao", "posicao"]:
            if column in df.columns:
                print(f"Valores distintos de {column}:")
                (
                    df.groupBy(column)
                    .count()
                    .orderBy(F.desc("count"))
                    .show(30, truncate=False)
                )

    spark.stop()
    print("Inspeção da Bronze concluída.")

if __name__ == "__main__":
    main()