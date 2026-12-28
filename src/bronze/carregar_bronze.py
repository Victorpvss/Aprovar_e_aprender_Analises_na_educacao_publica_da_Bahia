"""Fase 2 — Carga da camada Bronze (12 tabelas Delta brutas) em workspace.edu_ba_bronze."""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# Garante import de src.common tanto rodando local quanto em Databricks Serverless Jobs (onde __file__ pode não existir)
def _resolver_repo_root() -> Path:
    if "__file__" in globals():
        return Path(__file__).resolve().parents[2]
    cwd = Path.cwd().resolve()
    for candidato in (cwd, *cwd.parents):
        if (candidato / "src").is_dir():
            return candidato
    return cwd


REPO_ROOT = _resolver_repo_root()
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.common.spark_session import get_spark  # noqa: E402


def sanitizar_nome_coluna(nome: str, idx: int, usados: set[str]) -> str:
    limpo = (nome or "").strip().replace("\n", " ").replace("\r", " ")
    if not limpo:
        limpo = f"_col_{idx}"
    # Substitui caracteres inválidos para Delta mantendo o nome técnico fiel
    for ch in (" ", ",", ";", "{", "}", "(", ")", "\t", "="):
        limpo = limpo.replace(ch, "_")
    candidato = limpo
    seq = 1
    while candidato in usados:
        seq += 1
        candidato = f"{limpo}_{seq}"
    usados.add(candidato)
    return candidato


def localizar_linha_cabecalho(amostra: list, marcadores_obrigatorios: list[str]) -> int:
    """Encontra o índice (0-based) da linha de cabeçalho técnico nas primeiras linhas da planilha."""
    for idx, row in enumerate(amostra):
        valores = {str(v).strip() for v in row if v is not None}
        if all(m in valores for m in marcadores_obrigatorios):
            return idx
    raise ValueError(
        f"Cabeçalho técnico com marcadores {marcadores_obrigatorios} não encontrado nas primeiras {len(amostra)} linhas."
    )


def ler_excel_bruto(
    spark: SparkSession,
    path: str,
    marcadores_cabecalho: list[str],
    max_linhas_busca: int = 25,
) -> tuple[DataFrame, int]:
    """Lê planilha Excel no Volume sem inferir tipos, promove o cabeçalho técnico e mantém todas as linhas de dados/rodapé."""
    df_raw = (
        spark.read.format("excel")
        .option("headerRows", 0)
        .option("inferSchema", "false")
        .load(path)
    )

    amostra = df_raw.limit(max_linhas_busca).collect()
    header_idx = localizar_linha_cabecalho(amostra, marcadores_cabecalho)
    header_row = amostra[header_idx]

    # Seleciona somente colunas que possuem nome no cabeçalho técnico
    colunas_originais = df_raw.columns
    colunas_selecionadas = []
    usados: set[str] = set()
    for idx, (col_orig, valor_hdr) in enumerate(zip(colunas_originais, header_row)):
        if valor_hdr is not None and str(valor_hdr).strip() != "":
            novo_nome = sanitizar_nome_coluna(str(valor_hdr), idx, usados)
            colunas_selecionadas.append((col_orig, novo_nome))

    # Preserva a ordem exata das linhas do arquivo Excel (lido sequencialmente)
    w = Window.orderBy(F.monotonically_increasing_id())
    df_indexed = df_raw.withColumn("_row_num_excel", F.row_number().over(w))

    # Mantém tudo estritamente abaixo da linha do cabeçalho técnico (incluindo eventuais rodapés)
    df_dados = df_indexed.filter(F.col("_row_num_excel") > (header_idx + 1)).select(
        *[F.col(orig).cast("string").alias(novo) for orig, novo in colunas_selecionadas]
    )
    return df_dados, header_idx + 1


def adicionar_metadados_bronze(df: DataFrame, arquivo_origem: str, data_carga_utc: str) -> DataFrame:
    return df.withColumn("_arquivo_origem", F.lit(arquivo_origem)).withColumn(
        "_data_carga_utc", F.lit(data_carga_utc)
    )


def salvar_tabela_bronze(df: DataFrame, tabela_completa: str, usar_column_mapping: bool = False) -> int:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if usar_column_mapping:
        writer = writer.option("delta.columnMapping.mode", "name")
    writer.saveAsTable(tabela_completa)
    return df.sparkSession.table(tabela_completa).count()


def executar_bronze(catalog: str, schema_bronze: str, volume_root: str) -> list[dict]:
    spark = get_spark()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_bronze}")

    data_carga_utc = datetime.now(timezone.utc).isoformat()
    resultados: list[dict] = []

    # 1 a 5 — Planilhas Excel do INEP
    planilhas_excel = [
        (
            "ideb_anos_iniciais_2025",
            f"{volume_root}/inep/ideb_anos_iniciais_2025/divulgacao_anos_iniciais_escolas_2025.xlsx",
            ["SG_UF", "CO_MUNICIPIO", "VL_OBSERVADO_2025"],
        ),
        (
            "ideb_anos_finais_2025",
            f"{volume_root}/inep/ideb_anos_finais_2025/divulgacao_anos_finais_escolas_2025.xlsx",
            ["SG_UF", "CO_MUNICIPIO", "VL_OBSERVADO_2025"],
        ),
        (
            "ideb_ensino_medio_2025",
            f"{volume_root}/inep/ideb_ensino_medio_2025/divulgacao_ensino_medio_escolas_2025.xlsx",
            ["SG_UF", "CO_MUNICIPIO", "VL_OBSERVADO_2025"],
        ),
        (
            "tx_rend_escolas_2025",
            f"{volume_root}/inep/tx_rend_escolas_2025/tx_rend_escolas_2025.xlsx",
            ["SG_UF", "CO_MUNICIPIO", "CO_ENTIDADE"],
        ),
        (
            "inse_2023_escolas",
            f"{volume_root}/inep/inse_2023/INSE_2023_escolas.xlsx",
            ["SG_UF", "CO_MUNICIPIO", "ID_ESCOLA"],
        ),
    ]

    for tabela, path, marcadores in planilhas_excel:
        t0 = time.time()
        full_name = f"{catalog}.{schema_bronze}.{tabela}"
        print(f"[BRONZE] Carregando Excel -> {full_name} ...")
        df, linha_hdr = ler_excel_bruto(spark, path, marcadores)
        df = adicionar_metadados_bronze(df, path, data_carga_utc)
        n_linhas = salvar_tabela_bronze(df, full_name)
        dur = round(time.time() - t0, 1)
        print(f"  -> OK: {n_linhas} linhas | {len(df.columns)} colunas | cabeçalho L{linha_hdr} | {dur}s")
        resultados.append(
            {
                "tabela": full_name,
                "arquivo": path,
                "linhas_bronze": n_linhas,
                "colunas": len(df.columns),
                "linha_cabecalho": linha_hdr,
                "duracao_s": dur,
            }
        )

    # 6 e 7 — CSVs do Censo Escolar 2025 (ISO-8859-1, sep=';', tudo como string na Bronze)
    csvs_censo = [
        (
            "censo_escola_2025",
            f"{volume_root}/inep/censo_escolar_2025/Tabela_Escola_2025_V2.csv",
        ),
        (
            "censo_matricula_2025",
            f"{volume_root}/inep/censo_escolar_2025/Tabela_Matricula_2025_V2.csv",
        ),
    ]

    for tabela, path in csvs_censo:
        t0 = time.time()
        full_name = f"{catalog}.{schema_bronze}.{tabela}"
        print(f"[BRONZE] Carregando CSV -> {full_name} ...")
        df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("sep", ";")
            .option("encoding", "ISO-8859-1")
            .option("inferSchema", "false")
            .load(path)
        )
        df = adicionar_metadados_bronze(df, path, data_carga_utc)
        n_linhas = salvar_tabela_bronze(df, full_name)
        dur = round(time.time() - t0, 1)
        print(f"  -> OK: {n_linhas} linhas | {len(df.columns)} colunas | {dur}s")
        resultados.append(
            {
                "tabela": full_name,
                "arquivo": path,
                "linhas_bronze": n_linhas,
                "colunas": len(df.columns),
                "duracao_s": dur,
            }
        )

    # 8 — IBGE Municípios BA (array JSON multiLine)
    t0 = time.time()
    path = f"{volume_root}/apis/ibge_municipios_ba.json"
    full_name = f"{catalog}.{schema_bronze}.ibge_municipios_ba"
    print(f"[BRONZE] Carregando JSON -> {full_name} ...")
    df_mun = spark.read.option("multiLine", "true").json(path)
    df_mun = adicionar_metadados_bronze(df_mun, path, data_carga_utc)
    n_linhas = salvar_tabela_bronze(df_mun, full_name, usar_column_mapping=True)
    dur = round(time.time() - t0, 1)
    print(f"  -> OK: {n_linhas} linhas | {len(df_mun.columns)} colunas | {dur}s")
    resultados.append(
        {"tabela": full_name, "arquivo": path, "linhas_bronze": n_linhas, "colunas": len(df_mun.columns), "duracao_s": dur}
    )

    # 9 e 10 — IBGE Pesquisas (Renda e Esgotamento: objeto com lista "resultados")
    for tabela, nome_arq in [
        ("ibge_renda_per_capita_ba", "ibge_renda_per_capita_ba.json"),
        ("ibge_esgotamento_sanitario_ba", "ibge_esgotamento_sanitario_ba.json"),
    ]:
        t0 = time.time()
        path = f"{volume_root}/apis/{nome_arq}"
        full_name = f"{catalog}.{schema_bronze}.{tabela}"
        print(f"[BRONZE] Carregando JSON -> {full_name} ...")
        df_doc = spark.read.option("multiLine", "true").json(path)
        df_exp = df_doc.select(
            F.col("coletado_em_utc"),
            F.explode("resultados").alias("item"),
        ).select(
            F.col("coletado_em_utc"),
            F.col("item.localidade").alias("localidade"),
            F.to_json(F.col("item.res")).alias("res_json"),
            F.to_json(F.col("item.notas")).alias("notas_json"),
        )
        df_exp = adicionar_metadados_bronze(df_exp, path, data_carga_utc)
        n_linhas = salvar_tabela_bronze(df_exp, full_name)
        dur = round(time.time() - t0, 1)
        print(f"  -> OK: {n_linhas} linhas | {len(df_exp.columns)} colunas | {dur}s")
        resultados.append(
            {"tabela": full_name, "arquivo": path, "linhas_bronze": n_linhas, "colunas": len(df_exp.columns), "duracao_s": dur}
        )

    # 11 — IBGE SIDRA Tabela 9923 (array JSON multiLine)
    t0 = time.time()
    path = f"{volume_root}/apis/ibge_sidra_urbano_rural_2022_ba.json"
    full_name = f"{catalog}.{schema_bronze}.ibge_sidra_urbano_rural_2022_ba"
    print(f"[BRONZE] Carregando JSON -> {full_name} ...")
    df_sidra = spark.read.option("multiLine", "true").json(path)
    df_sidra = adicionar_metadados_bronze(df_sidra, path, data_carga_utc)
    n_linhas = salvar_tabela_bronze(df_sidra, full_name)
    dur = round(time.time() - t0, 1)
    print(f"  -> OK: {n_linhas} linhas | {len(df_sidra.columns)} colunas | {dur}s")
    resultados.append(
        {"tabela": full_name, "arquivo": path, "linhas_bronze": n_linhas, "colunas": len(df_sidra.columns), "duracao_s": dur}
    )

    # 12 — SICONFI DCA Anexo I-E 2024 (JSON Lines)
    t0 = time.time()
    path = f"{volume_root}/apis/siconfi_dca_anexo_ie_2024_ba.jsonl"
    full_name = f"{catalog}.{schema_bronze}.siconfi_dca_anexo_ie_2024_ba"
    print(f"[BRONZE] Carregando JSONL -> {full_name} ...")
    df_siconfi = spark.read.json(path)
    df_siconfi = adicionar_metadados_bronze(df_siconfi, path, data_carga_utc)
    n_linhas = salvar_tabela_bronze(df_siconfi, full_name)
    dur = round(time.time() - t0, 1)
    print(f"  -> OK: {n_linhas} linhas | {len(df_siconfi.columns)} colunas | {dur}s")
    resultados.append(
        {"tabela": full_name, "arquivo": path, "linhas_bronze": n_linhas, "colunas": len(df_siconfi.columns), "duracao_s": dur}
    )

    print("\n=== RESUMO FINAL CAMADA BRONZE ===")
    for r in resultados:
        print(f"  {r['tabela']:58s} | {r['linhas_bronze']:8d} linhas | {r['colunas']:3d} cols | {r['duracao_s']:5.1f}s")

    return resultados


def main() -> None:
    parser = argparse.ArgumentParser(description="Carga da camada Bronze no Databricks.")
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--schema-bronze", default="edu_ba_bronze")
    parser.add_argument("--volume-root", default="/Volumes/workspace/edu_ba_bronze/landing")
    args, _ = parser.parse_known_args()

    resultados = executar_bronze(args.catalog, args.schema_bronze, args.volume_root)

    # Salva resumo local apenas se a pasta data/raw existir (execução local)
    resumo_dir = REPO_ROOT / "data" / "raw"
    if resumo_dir.exists():
        (resumo_dir / "resumo_bronze.json").write_text(
            json.dumps(resultados, ensure_ascii=False, indent=2), encoding="utf-8"
        )


if __name__ == "__main__":
    main()
