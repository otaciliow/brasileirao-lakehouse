from __future__ import annotations

import csv
import hashlib
import io
import sys
import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone, date
from pathlib import Path

import requests
import s3fs
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DATASET_COMMIT = "15f027c3be337bb130d6ae94436b5cdca737377c"
BASE_URL = (
    "https://raw.githubusercontent.com/adaoduque/Brasileirao_Dataset/"
    f"{DATASET_COMMIT}"
)

@dataclass(frozen=True)
class SourceFile:
    name: str
    expected_columns: set[str]

FILES = [
    SourceFile(
        "campeonato-brasileiro-full.csv",
        {"id", "rodata", "data", "mandante", "visitante", "vencedor"},
    ),
    SourceFile(
        "campeonato-brasileiro-estatisticas-full.csv",
        {"partida_id", "rodata", "clube", "chutes", "faltas", "escanteios"},
    ),
    SourceFile(
        "campeonato-brasileiro-gols.csv",
        {"partida_id", "rodata", "clube", "atleta", "minuto"},
    ),
    SourceFile(
        "campeonato-brasileiro-cartoes.csv",
        {"partida_id", "rodata", "clube", "cartao", "atleta", "minuto"},
    ),
]

def required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Variável obrigatória ausente no .env: {name}")
    return value

def build_session() -> requests.Session:
    retry = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session

def download(session: requests.Session, filename: str) -> bytes:
    url = f"{BASE_URL}/{filename}"
    response = session.get(url, timeout=(10,60))
    response.raise_for_status()
    if not response.content:
        raise RuntimeError(f"Arquivo vazio: {filename}")
    return response.content

def inspect_csv(content: bytes, expected_columns: set[str]) -> tuple[list[str], int]:
    text = content.decode("utf-8-sig")
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header:
        raise RuntimeError("CSV sem cabeçalho")

    normalized = {column.strip().lower() for column in header}
    missing = expected_columns - normalized
    if missing:
        raise RuntimeError(f"Colunas esperadas ausentes: {sorted(missing)}")

    rows = sum(1 for row in reader if any(cell.strip() for cell in row))
    return header, rows

def main() -> None:
    load_dotenv(Path(".env"))

    bucket = required_env("S3_BUCKET")
    endpoint = required_env("S3_ENDPOINT")
    region = os.getenv("S3_REGION", "garage")

    fs = s3fs.S3FileSystem(
        key=required_env("AWS_ACCESS_KEY_ID"),
        secret=required_env("AWS_SECRET_ACCESS_KEY"),
        client_kwargs={"endpoint_url": endpoint, "region_name": region},
        config_kwargs={"s3": {"addressing_style": "path"}},
    )

    session = build_session()
    now = datetime.now(timezone.utc)
    ingestion_date = sys.argv[1] if len(sys.argv) > 1 else date.today().isoformat()
    manifest_path = f"{bucket}/bronze/_manifests/latest.json"

    previous_by_name: dict[str, str] = {}
    if fs.exists(manifest_path):
        with fs.open(manifest_path, "rb") as file:
            previous = json.loads(file.read().decode("utf-8"))
        previous_by_name = {
            item["filename"]: item for item in previous.get("files", [])
        }
    previous_hashes = {
        filename: item["sha256"] for filename, item in previous_by_name.items()
    }

    downloaded = []
    for source in FILES:
        content = download(session, source.name)
        header, rows = inspect_csv(content, source.expected_columns)
        sha256 = hashlib.sha256(content).hexdigest()
        downloaded.append(
            {
                "filename": source.name,
                "source_url": f"{BASE_URL}/{source.name}",
                "size_bytes": len(content),
                "rows": rows,
                "columns": header,
                "sha256": sha256,
                "_content": content,
            }
        )
        print(f"{source.name}: {rows} linhas, {len(content)} bytes, sha256={sha256[:12]}...")

    current_hashes= {item["filename"]: item["sha256"] for item in downloaded}
    if current_hashes == previous_hashes:
        metadata_ok = all(
            previous_by_name[item["filename"]].get("rows") == item["rows"]
            and previous_by_name[item["filename"]].get("size_bytes") == item["size_bytes"]
            and previous_by_name[item["filename"]].get("columns") == item["columns"]
            for item in downloaded
        )
        if metadata_ok:
            print("Bronze sem alterações: hashes e metadados iguais. Nada gravado.")
            return

        print("Hashes iguais, mas metadados do manifesto estavam desatualizados. Atualizando manifesto...")
        manifest_files = []
        for item in downloaded:
            item.pop("_content")
            item["s3_key"] = previous_by_name[item["filename"]]["s3_key"]
            manifest_files.append(item)

        manifest = {
            "dataset": "adaoduque/Brasileirao_Dataset",
            "dataset_commit": DATASET_COMMIT,
            "ingested_at_utc": now.isoformat(),
            "ingestion_date": ingestion_date,
            "files": manifest_files,
        }
        dated_manifest = (
            f"{bucket}/bronze/_manifests/ingestion_date={ingestion_date}/manifest.json"
        )
        payload = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
        for path in (dated_manifest, manifest_path):
            with fs.open(path, "wb") as file:
                file.write(payload)
        print(f"Manifesto atualizado: s3://{dated_manifest}")
        return

    manifest_files = []
    for item in downloaded:
        key = (
            f"{bucket}/bronze/brasileirao/ingestion_date={ingestion_date}/"
            f"{item['filename']}"
        )
        with fs.open(key, "wb") as file:
            file.write(item.pop("_content"))

        item["s3_key"] = key.removeprefix(f"{bucket}/")
        manifest_files.append(item)
        print(f"Gravado: s3://{key}")

    manifest = {
        "dataset": "adaoduque/Brasileirao_Dataset",
        "dataset_commit": DATASET_COMMIT,
        "ingested_at_utc": now.isoformat(),
        "ingestion_date": ingestion_date,
        "files": manifest_files,
    }

    dated_manifest = (
        f"{bucket}/bronze/_manifests/ingestion_date={ingestion_date}/mainfest.json"
    )
    payload = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")

    for path in (dated_manifest, manifest_path):
        with fs.open(path, "wb") as file:
            file.write(payload)

    print(f"Manifesto gravado: s3://{dated_manifest}")
    print("Etapa 2 concluída: Bronze gravada no Garage")

if __name__ == "__main__":
    main()