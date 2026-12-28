"""Fase 1 — Download dos arquivos oficiais do INEP com truststore e extração controlada."""

from __future__ import annotations

import json
import os
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import requests
import truststore

# Usa o repositório oficial de certificados do Windows sem desativar verificação SSL
truststore.inject_into_ssl()

BASE_DIR = Path(__file__).resolve().parents[2]
RAW_INEP_DIR = BASE_DIR / "data" / "raw" / "inep"
EXTRACTED_DIR = RAW_INEP_DIR / "extraidos"

FONTES_INEP = [
    {
        "nome": "ideb_anos_iniciais_2025",
        "url": "https://download.inep.gov.br/ideb/resultados/divulgacao_anos_iniciais_escolas_2025.zip",
        "arquivo": "divulgacao_anos_iniciais_escolas_2025.zip",
    },
    {
        "nome": "ideb_anos_finais_2025",
        "url": "https://download.inep.gov.br/ideb/resultados/divulgacao_anos_finais_escolas_2025.zip",
        "arquivo": "divulgacao_anos_finais_escolas_2025.zip",
    },
    {
        "nome": "ideb_ensino_medio_2025",
        "url": "https://download.inep.gov.br/ideb/resultados/divulgacao_ensino_medio_escolas_2025.zip",
        "arquivo": "divulgacao_ensino_medio_escolas_2025.zip",
    },
    {
        "nome": "tx_rend_escolas_2025",
        "url": "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2025/tx_rend_escolas_2025.zip",
        "arquivo": "tx_rend_escolas_2025.zip",
    },
    {
        "nome": "censo_escolar_2025",
        "url": "https://download.inep.gov.br/dados_abertos/microdados_censo_escolar_2025_.zip",
        "arquivo": "microdados_censo_escolar_2025_.zip",
    },
    {
        "nome": "inse_2023",
        "url": "https://download.inep.gov.br/informacoes_estatisticas/indicadores_educacionais/2023/nivel_socioeconomico/INSE_2023_escolas.xlsx",
        "arquivo": "INSE_2023_escolas.xlsx",
    },
]


def criar_sessao() -> requests.Session:
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) educacao-bahia-pipeline/1.0"
        }
    )
    return session


def baixar_arquivo(session: requests.Session, url: str, destino: Path) -> dict:
    destino.parent.mkdir(parents=True, exist_ok=True)

    # Verifica tamanho remoto para evitar re-download desnecessário
    tamanho_remoto = None
    try:
        head = session.head(url, allow_redirects=True, timeout=30)
        if head.ok and head.headers.get("Content-Length"):
            tamanho_remoto = int(head.headers["Content-Length"])
    except requests.RequestException:
        pass

    if destino.exists() and destino.stat().st_size > 0:
        if tamanho_remoto is None or destino.stat().st_size == tamanho_remoto:
            print(f"[SKIP] {destino.name} já baixado ({destino.stat().st_size / (1024*1024):.2f} MB)")
            return {
                "arquivo": destino.name,
                "status": "ja_existente",
                "tamanho_bytes": destino.stat().st_size,
                "url": url,
            }

    temp_path = destino.with_suffix(destino.suffix + ".part")
    print(f"[DOWNLOAD] Iniciando {destino.name} de {url} ...")
    inicio = time.time()

    for tentativa in range(1, 4):
        try:
            with session.get(url, stream=True, timeout=(30, 300)) as resp:
                resp.raise_for_status()
                total = int(resp.headers.get("Content-Length", 0))
                baixado = 0
                with open(temp_path, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
                            baixado += len(chunk)
                if total and baixado != total:
                    raise IOError(f"Download incompleto: {baixado} de {total} bytes")
            os.replace(temp_path, destino)
            duracao = time.time() - inicio
            print(
                f"[OK] {destino.name}: {destino.stat().st_size / (1024*1024):.2f} MB em {duracao:.1f}s"
            )
            return {
                "arquivo": destino.name,
                "status": "baixado",
                "tamanho_bytes": destino.stat().st_size,
                "duracao_s": round(duracao, 2),
                "url": url,
            }
        except Exception as exc:
            print(f"[AVISO] Tentativa {tentativa}/3 falhou para {destino.name}: {exc}")
            if tentativa == 3:
                raise
            time.sleep(5 * tentativa)


def extrair_zip(zip_path: Path, pasta_destino: Path) -> list[dict]:
    pasta_destino.mkdir(parents=True, exist_ok=True)
    arquivos_info = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            nome_interno = info.filename
            # Evita lixo do macOS se houver
            if "__MACOSX" in nome_interno or Path(nome_interno).name.startswith("._"):
                continue
            arquivos_info.append(
                {
                    "nome_interno": nome_interno,
                    "tamanho_bytes": info.file_size,
                }
            )
        # Extrai apenas planilhas, CSVs e dicionários/leia-me (para consulta local)
        for info in zf.infolist():
            if info.is_dir():
                continue
            nome_interno = info.filename
            if "__MACOSX" in nome_interno or Path(nome_interno).name.startswith("._"):
                continue
            ext = Path(nome_interno).suffix.lower()
            if ext in {".csv", ".xlsx", ".xls", ".txt", ".pdf"}:
                destino_final = pasta_destino / Path(nome_interno).name
                if destino_final.exists() and destino_final.stat().st_size == info.file_size:
                    continue
                with zf.open(info) as src, open(destino_final, "wb") as dst:
                    while True:
                        buf = src.read(4 * 1024 * 1024)
                        if not buf:
                            break
                        dst.write(buf)
    return arquivos_info


def main() -> None:
    session = criar_sessao()
    manifesto = {
        "executado_em_utc": datetime.now(timezone.utc).isoformat(),
        "fontes": [],
    }

    for fonte in FONTES_INEP:
        destino = RAW_INEP_DIR / fonte["arquivo"]
        resultado = baixar_arquivo(session, fonte["url"], destino)
        resultado["nome"] = fonte["nome"]

        if destino.suffix.lower() == ".zip":
            pasta_ext = EXTRACTED_DIR / fonte["nome"]
            conteudo_zip = extrair_zip(destino, pasta_ext)
            resultado["conteudo_zip"] = conteudo_zip
            print(f"  -> Extraído {fonte['nome']} ({len(conteudo_zip)} arquivos no ZIP):")
            for item in conteudo_zip:
                print(
                    f"     - {item['nome_interno']} ({item['tamanho_bytes'] / (1024*1024):.2f} MB)"
                )

        manifesto["fontes"].append(resultado)

    manifesto_path = RAW_INEP_DIR / "manifesto_inep.json"
    manifesto_path.write_text(json.dumps(manifesto, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[CONCLUIDO] Manifesto salvo em {manifesto_path}")


if __name__ == "__main__":
    main()
