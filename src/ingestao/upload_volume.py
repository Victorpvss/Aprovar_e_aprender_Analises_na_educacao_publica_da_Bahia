"""Fase 1 — Upload controlado dos dados brutos selecionados para o Volume landing."""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from databricks.sdk import WorkspaceClient

BASE_DIR = Path(__file__).resolve().parents[2]
RAW_INEP_DIR = BASE_DIR / "data" / "raw" / "inep"
EXTRACTED_DIR = RAW_INEP_DIR / "extraidos"
RAW_APIS_DIR = BASE_DIR / "data" / "raw" / "apis"

VOLUME_ROOT = "/Volumes/workspace/edu_ba_bronze/landing"

ARQUIVOS_INEP = [
    (
        EXTRACTED_DIR / "ideb_anos_iniciais_2025" / "divulgacao_anos_iniciais_escolas_2025.xlsx",
        f"{VOLUME_ROOT}/inep/ideb_anos_iniciais_2025/divulgacao_anos_iniciais_escolas_2025.xlsx",
    ),
    (
        EXTRACTED_DIR / "ideb_anos_finais_2025" / "divulgacao_anos_finais_escolas_2025.xlsx",
        f"{VOLUME_ROOT}/inep/ideb_anos_finais_2025/divulgacao_anos_finais_escolas_2025.xlsx",
    ),
    (
        EXTRACTED_DIR / "ideb_ensino_medio_2025" / "divulgacao_ensino_medio_escolas_2025.xlsx",
        f"{VOLUME_ROOT}/inep/ideb_ensino_medio_2025/divulgacao_ensino_medio_escolas_2025.xlsx",
    ),
    (
        EXTRACTED_DIR / "tx_rend_escolas_2025" / "tx_rend_escolas_2025.xlsx",
        f"{VOLUME_ROOT}/inep/tx_rend_escolas_2025/tx_rend_escolas_2025.xlsx",
    ),
    (
        RAW_INEP_DIR / "INSE_2023_escolas.xlsx",
        f"{VOLUME_ROOT}/inep/inse_2023/INSE_2023_escolas.xlsx",
    ),
    (
        EXTRACTED_DIR / "censo_escolar_2025" / "Tabela_Escola_2025_V2.csv",
        f"{VOLUME_ROOT}/inep/censo_escolar_2025/Tabela_Escola_2025_V2.csv",
    ),
    (
        EXTRACTED_DIR / "censo_escolar_2025" / "Tabela_Matricula_2025_V2.csv",
        f"{VOLUME_ROOT}/inep/censo_escolar_2025/Tabela_Matricula_2025_V2.csv",
    ),
]

ARQUIVOS_APIS = [
    (
        RAW_APIS_DIR / "ibge_municipios_ba.json",
        f"{VOLUME_ROOT}/apis/ibge_municipios_ba.json",
    ),
    (
        RAW_APIS_DIR / "ibge_renda_per_capita_ba.json",
        f"{VOLUME_ROOT}/apis/ibge_renda_per_capita_ba.json",
    ),
    (
        RAW_APIS_DIR / "ibge_esgotamento_sanitario_ba.json",
        f"{VOLUME_ROOT}/apis/ibge_esgotamento_sanitario_ba.json",
    ),
    (
        RAW_APIS_DIR / "ibge_sidra_urbano_rural_2022_ba.json",
        f"{VOLUME_ROOT}/apis/ibge_sidra_urbano_rural_2022_ba.json",
    ),
    (
        RAW_APIS_DIR / "siconfi_dca_anexo_ie_2024_ba.jsonl",
        f"{VOLUME_ROOT}/apis/siconfi_dca_anexo_ie_2024_ba.jsonl",
    ),
]


def listar_recursivo(w: WorkspaceClient, path: str) -> list[dict]:
    itens: list[dict] = []
    for entry in w.files.list_directory_contents(path):
        if entry.is_directory:
            itens.extend(listar_recursivo(w, entry.path))
        else:
            mod_iso = None
            if entry.last_modified:
                mod_iso = datetime.fromtimestamp(
                    entry.last_modified / 1000.0, tz=timezone.utc
                ).isoformat()
            itens.append(
                {
                    "path": entry.path,
                    "name": entry.name,
                    "file_size_bytes": entry.file_size,
                    "file_size_mb": round((entry.file_size or 0) / (1024 * 1024), 2),
                    "last_modified_utc": mod_iso,
                }
            )
    return itens


def subir_lista(w: WorkspaceClient, lista: list[tuple[Path, str]]) -> None:
    for local_path, remote_path in lista:
        if not local_path.exists():
            raise FileNotFoundError(f"Arquivo local não encontrado: {local_path}")
        size_mb = local_path.stat().st_size / (1024 * 1024)
        remote_dir = remote_path.rsplit("/", 1)[0]
        w.files.create_directory(remote_dir)
        print(f"[UPLOAD] {local_path.name} ({size_mb:.2f} MB) -> {remote_path}")
        inicio = time.time()
        w.files.upload_from(remote_path, str(local_path), overwrite=True, use_parallel=True)
        print(f"  -> Concluído em {time.time() - inicio:.1f}s")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--somente",
        choices=["todos", "inep", "apis", "listar"],
        default="todos",
        help="Define qual grupo subir ou apenas listar o Volume.",
    )
    args = parser.parse_args()

    profile = os.getenv("DATABRICKS_CONFIG_PROFILE", "lakehouse")
    w = WorkspaceClient(profile=profile)

    if args.somente in {"todos", "inep"}:
        subir_lista(w, ARQUIVOS_INEP)
    if args.somente in {"todos", "apis"}:
        subir_lista(w, ARQUIVOS_APIS)

    print(f"\n=== INVENTÁRIO ATUAL DO VOLUME {VOLUME_ROOT} ===")
    inventario = sorted(listar_recursivo(w, VOLUME_ROOT), key=lambda x: x["path"])
    total_bytes = sum(x["file_size_bytes"] or 0 for x in inventario)
    for item in inventario:
        print(
            f"  {item['file_size_mb']:8.2f} MB | {item['last_modified_utc']} | {item['path']}"
        )
    print(f"Total: {len(inventario)} arquivos ({total_bytes / (1024*1024):.2f} MB)")

    inv_path = BASE_DIR / "data" / "raw" / "inventario_volume_landing.json"
    inv_path.write_text(
        json.dumps(
            {
                "gerado_em_utc": datetime.now(timezone.utc).isoformat(),
                "volume": VOLUME_ROOT,
                "total_arquivos": len(inventario),
                "total_bytes": total_bytes,
                "arquivos": inventario,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
