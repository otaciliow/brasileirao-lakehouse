from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "silver"))

from smoke_silver import build_spark, required_env

TABLES = ["partidas", "estatisticas", "gols", "cartoes"]

def main() -> None:
    bucket = required_env("S3_BUCKET")
    silver_base = f"s3a://{bucket}/silver/brasileirao"

    postgres_host = os.getenv("POSTGRES_HOST", "postgres")
    postgres_port = os.getenv("POSTGRES_INTERNAL_PORT", "5432")
    postgres_db = os.getenv("POSTGRES_DB")
    postgres_user = os.getenv("POSTGRES_USER")
    postgres_password = os.getenv("POSTGRES_PASSWORD")

    jdbc_url = (
        f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}"
    )
    jdbc_properties = {
        "user": postgres_user,
        "password": postgres_password,
        "driver": "org.postgresql.Driver",
    }

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "America/Bahia")

    for table in TABLES:
        delta_path = f"{silver_base}/{table}"
        postgres_table = f"silver.{table}"

        df = spark.read.format("delta").load(delta_path)
        delta_count = df.count()
        print(f"{table}: Delta={delta_count} linhas")

        (
            df.write.mode("overwrite")
            .option("truncate", "true")
            .option("batchsize", "1000")
            .jdbc(
                url=jdbc_url,
                table=postgres_table,
                properties=jdbc_properties,
            )
        )

        postgres_count = spark.read.jdbc(
            url=jdbc_url,
            table=postgres_table,
            properties=jdbc_properties,
        ).count()

        print(f"{table}: Postgres={postgres_count} linhas")
        if delta_count != postgres_count:
            raise ValueError(
                f"Contagem divergente em {table}: "
                f"Delta={delta_count}, Postgres={postgres_count}"
            )

    spark.stop()
    print("Etapa 4A concluída: Silver carregada no Postgres")

if __name__ == "__main__":
    main()