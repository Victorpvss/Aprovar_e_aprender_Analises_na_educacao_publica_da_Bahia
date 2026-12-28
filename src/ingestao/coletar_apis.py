"""Fase 1 — Coleta das APIs municipais (IBGE e SICONFI) para a Bahia com cache incremental."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
import truststore

truststore.inject_into_ssl()

BASE_DIR = Path(__file__).resolve().parents[2]
RAW_APIS_DIR = BASE_DIR / "data" / "raw" / "apis"
SICONFI_CACHE_DIR = RAW_APIS_DIR / "siconfi_cache"

URL_IBGE_MUNICIPIOS = "https://servicodados.ibge.gov.br/api/v1/localidades/estados/29/municipios"
URL_IBGE_RENDA = (
    "https://servicodados.ibge.gov.br/api/v1/pesquisas/10105/indicadores/293433/resultados/{cods}"
)
URL_IBGE_ESGOTO = (
    "https://servicodados.ibge.gov.br/api/v1/pesquisas/10058/indicadores/60030/resultados/{cods}"
)
URL_IBGE_SIDRA = (
    "https://apisidra.ibge.gov.br/values/t/9923/n6/in%20n3%2029/v/1000093/p/2022/c1/all"
)
URL_SICONFI_DCA = (
    "https://apidatalake.tesouro.gov.br/ords/siconfi/tt/dca"
    "?an_exercicio=2024&no_anexo=DCA-Anexo%20I-E&id_ente={cod_ibge_7}"
)


def criar_sessao() -> requests.Session:
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": "educacao-bahia-pipeline/1.0",
            "Accept": "application/json",
        }
    )
    return session


def get_json_com_retry(
    session: requests.Session,
    url: str,
    max_tentativas: int = 5,
    timeout: int = 60,
) -> dict | list:
    for tentativa in range(1, max_tentativas + 1):
        try:
            resp = session.get(url, timeout=timeout)
            if resp.status_code == 429:
                retry_after = float(resp.headers.get("Retry-After", 5 * tentativa))
                print(f"  [429] Rate limit em {url}. Aguardando {retry_after:.1f}s...")
                time.sleep(retry_after)
                continue
            if resp.status_code >= 500:
                espera = 3 * tentativa
                print(
                    f"  [HTTP {resp.status_code}] Tentativa {tentativa}/{max_tentativas}. "
                    f"Aguardando {espera}s..."
                )
                time.sleep(espera)
                continue
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            if tentativa == max_tentativas:
                raise
            espera = 3 * tentativa
            print(f"  [ERRO] Tentativa {tentativa}/{max_tentativas} ({exc}). Aguardando {espera}s...")
            time.sleep(espera)
    raise RuntimeError(f"Falha ao obter JSON de {url}")


def dividir_lotes(lista: list[str], tamanho: int = 100) -> list[list[str]]:
    return [lista[i : i + tamanho] for i in range(0, len(lista), tamanho)]


def coletar_ibge_municipios(session: requests.Session) -> list[dict]:
    print("[1/5] Coletando IBGE Localidades (municípios da Bahia)...")
    dados = get_json_com_retry(session, URL_IBGE_MUNICIPIOS)
    destino = RAW_APIS_DIR / "ibge_municipios_ba.json"
    destino.write_text(json.dumps(dados, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"  -> {len(dados)} municípios salvos em {destino.name}")
    return dados


def coletar_ibge_pesquisa_em_lotes(
    session: requests.Session,
    url_template: str,
    codigos_6: list[str],
    nome_arquivo: str,
    rotulo: str,
) -> dict:
    print(f"Coletando {rotulo} em lotes de até 100 municípios...")
    lotes = dividir_lotes(codigos_6, 100)
    todos_resultados = []
    for idx, lote in enumerate(lotes, start=1):
        cods_str = "|".join(lote)
        url = url_template.format(cods=cods_str)
        payload = get_json_com_retry(session, url)
        # API IBGE Pesquisas retorna lista de indicadores; cada indicador tem "res" (lista por localidade)
        if isinstance(payload, list) and payload:
            res_lote = payload[0].get("res", [])
            todos_resultados.extend(res_lote)
            print(f"  -> Lote {idx}/{len(lotes)}: {len(res_lote)} municípios")
        time.sleep(0.3)

    saida = {
        "coletado_em_utc": datetime.now(timezone.utc).isoformat(),
        "total_localidades": len(todos_resultados),
        "resultados": todos_resultados,
    }
    destino = RAW_APIS_DIR / nome_arquivo
    destino.write_text(json.dumps(saida, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"  -> Total salvo em {destino.name}: {len(todos_resultados)} localidades")
    return saida


def coletar_ibge_sidra(session: requests.Session) -> list[dict]:
    print("[4/5] Coletando IBGE SIDRA Tabela 9923 (população urbana/rural 2022)...")
    dados = get_json_com_retry(session, URL_IBGE_SIDRA, timeout=120)
    destino = RAW_APIS_DIR / "ibge_sidra_urbano_rural_2022_ba.json"
    destino.write_text(json.dumps(dados, ensure_ascii=False, indent=2), encoding="utf-8")
    # Primeira linha da SIDRA é o cabeçalho descritivo
    print(f"  -> {len(dados) - 1} registros (+1 cabeçalho) salvos em {destino.name}")
    return dados


def coletar_siconfi(session: requests.Session, municipios: list[dict]) -> dict:
    print(f"[5/5] Coletando SICONFI DCA Anexo I-E 2024 para {len(municipios)} municípios...")
    SICONFI_CACHE_DIR.mkdir(parents=True, exist_ok=True)

    com_dados = 0
    sem_dados = 0
    com_educacao = 0
    erros: list[dict] = []

    consolidado_path = RAW_APIS_DIR / "siconfi_dca_anexo_ie_2024_ba.jsonl"

    total = len(municipios)
    for idx, mun in enumerate(municipios, start=1):
        cod7 = str(mun["id"])
        nome_mun = mun["nome"]
        cache_file = SICONFI_CACHE_DIR / f"{cod7}.json"

        if cache_file.exists():
            payload = json.loads(cache_file.read_text(encoding="utf-8"))
        else:
            url = URL_SICONFI_DCA.format(cod_ibge_7=cod7)
            try:
                payload = get_json_com_retry(session, url, max_tentativas=5, timeout=60)
                cache_file.write_text(
                    json.dumps(payload, ensure_ascii=False), encoding="utf-8"
                )
            except Exception as exc:
                print(f"  [ERRO] Município {cod7} ({nome_mun}): {exc}")
                erros.append({"cod_municipio": cod7, "municipio": nome_mun, "erro": str(exc)})
                continue
            time.sleep(0.75)

        items = payload.get("items", []) if isinstance(payload, dict) else []
        if items:
            com_dados += 1
            if any("12 - Educação" in str(it.get("conta", "")) or str(it.get("cod_conta", "")) == "12" for it in items):
                com_educacao += 1
        else:
            sem_dados += 1

        if idx % 50 == 0 or idx == total:
            print(
                f"  -> Progresso SICONFI: {idx}/{total} | com_dados={com_dados} | "
                f"sem_dados={sem_dados} | erros={len(erros)}"
            )

    # Gera arquivo consolidado JSONL a partir do cache completo
    total_linhas_jsonl = 0
    with open(consolidado_path, "w", encoding="utf-8") as out:
        for mun in municipios:
            cod7 = str(mun["id"])
            cache_file = SICONFI_CACHE_DIR / f"{cod7}.json"
            if not cache_file.exists():
                continue
            payload = json.loads(cache_file.read_text(encoding="utf-8"))
            items = payload.get("items", []) if isinstance(payload, dict) else []
            for item in items:
                item_enriquecido = dict(item)
                item_enriquecido["cod_ibge_consultado"] = cod7
                out.write(json.dumps(item_enriquecido, ensure_ascii=False) + "\n")
                total_linhas_jsonl += 1

    print(
        f"  -> SICONFI consolidado em {consolidado_path.name}: {total_linhas_jsonl} linhas | "
        f"{com_dados}/{total} municípios com retorno ({com_educacao} com função 12 - Educação), "
        f"{sem_dados} sem declaração, {len(erros)} erros."
    )
    return {
        "total_municipios_ba": total,
        "municipios_com_dados": com_dados,
        "municipios_com_funcao_12_educacao": com_educacao,
        "municipios_sem_dados": sem_dados,
        "erros": erros,
        "total_linhas_jsonl": total_linhas_jsonl,
    }


def main() -> None:
    RAW_APIS_DIR.mkdir(parents=True, exist_ok=True)
    session = criar_sessao()

    municipios = coletar_ibge_municipios(session)
    codigos_6 = [str(m["id"])[:6] for m in municipios]

    print("[2/5] IBGE Renda domiciliar per capita (Censo 2022)...")
    renda = coletar_ibge_pesquisa_em_lotes(
        session,
        URL_IBGE_RENDA,
        codigos_6,
        "ibge_renda_per_capita_ba.json",
        "IBGE Renda per capita (pesquisa 10105 / indicador 293433)",
    )

    print("[3/5] IBGE Esgotamento sanitário adequado...")
    esgoto = coletar_ibge_pesquisa_em_lotes(
        session,
        URL_IBGE_ESGOTO,
        codigos_6,
        "ibge_esgotamento_sanitario_ba.json",
        "IBGE Esgotamento sanitário (pesquisa 10058 / indicador 60030)",
    )

    sidra = coletar_ibge_sidra(session)
    siconfi = coletar_siconfi(session, municipios)

    # Calcula municípios únicos no SIDRA (ignorando cabeçalho linha 0)
    sidra_municipios = {row.get("D1C") for row in sidra[1:] if row.get("D1C")}

    resumo = {
        "executado_em_utc": datetime.now(timezone.utc).isoformat(),
        "ibge_municipios_ba": len(municipios),
        "ibge_renda_per_capita_ba": renda["total_localidades"],
        "ibge_esgotamento_sanitario_ba": esgoto["total_localidades"],
        "ibge_sidra_municipios_unicos": len(sidra_municipios),
        "ibge_sidra_total_linhas": len(sidra) - 1,
        "siconfi_2024": siconfi,
    }
    resumo_path = RAW_APIS_DIR / "resumo_coleta_apis.json"
    resumo_path.write_text(json.dumps(resumo, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[CONCLUIDO] Resumo salvo em {resumo_path}")


if __name__ == "__main__":
    main()
