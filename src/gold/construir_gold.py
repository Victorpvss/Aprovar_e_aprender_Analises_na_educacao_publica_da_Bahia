"""Fase 4 — Camada Gold: dim_municipio, dim_escola, fato_desempenho, agg_regiao e auditoria de cobertura."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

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
from src.silver.transformacoes import calcular_investimento_municipal_spark  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402


def salvar_gold(df: DataFrame, tabela: str) -> int:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tabela)
    )
    return df.sparkSession.table(tabela).count()


def construir_dim_municipio(spark: SparkSession, catalog: str, schema_silver: str, schema_gold: str) -> int:
    mun = spark.table(f"{catalog}.{schema_silver}.ibge_municipios_ba")
    ind = spark.table(f"{catalog}.{schema_silver}.ibge_indicadores_municipais_ba")
    sic = spark.table(f"{catalog}.{schema_silver}.siconfi_educacao_2024_ba")
    mat = spark.table(f"{catalog}.{schema_silver}.censo_matricula_2025_ba")
    esc = spark.table(f"{catalog}.{schema_silver}.censo_escola_2025_ba")

    esc_ativas = esc.filter(F.col("tp_situacao_funcionamento") == "1").groupBy("cod_municipio").agg(
        F.count("*").alias("qtd_escolas_publicas_ativas"),
        F.sum(F.when(F.col("tp_dependencia") == "3", F.lit(1)).otherwise(F.lit(0))).alias(
            "qtd_escolas_municipais_ativas"
        ),
    )

    df_mun_base = (
        mun.join(ind, on="cod_municipio", how="left")
        .join(sic, on="cod_municipio", how="left")
        .join(esc_ativas, on="cod_municipio", how="left")
    )

    # Usa a função compartilhada e testada em src/silver/transformacoes.py (matrículas EXCLUSIVAMENTE municipais + flag de anomalia SICONFI)
    df_dim = (
        calcular_investimento_municipal_spark(df_mun_base, mat)
        .withColumn(
            "perfil_urbano_rural",
            F.when(F.col("pct_pop_urbana_2022") >= 70.0, F.lit("Predominantemente Urbano (>=70%)"))
            .when(F.col("pct_pop_urbana_2022") >= 40.0, F.lit("Intermediário (40% a 70% urbano)"))
            .when(F.col("pct_pop_urbana_2022").isNotNull(), F.lit("Predominantemente Rural (<40% urbano)"))
            .otherwise(F.lit(None).cast("string")),
        )
        .withColumn("tem_siconfi_2024", F.col("despesa_educacao_liquidada").isNotNull())
    )

    tabela = f"{catalog}.{schema_gold}.dim_municipio"
    n = salvar_gold(df_dim, tabela)
    print(f"[GOLD] {tabela}: {n} municípios")
    return n


def construir_dim_escola(spark: SparkSession, catalog: str, schema_silver: str, schema_gold: str) -> int:
    censo = spark.table(f"{catalog}.{schema_silver}.censo_escola_2025_ba")
    mat = spark.table(f"{catalog}.{schema_silver}.censo_matricula_2025_ba").select(
        "id_escola",
        "qt_mat_bas",
        "qt_mat_inf",
        "qt_mat_fund",
        "qt_mat_fund_ai",
        "qt_mat_fund_af",
        "qt_mat_med",
        "qt_mat_eja",
    )
    inse = spark.table(f"{catalog}.{schema_silver}.inse_2023_escolas_ba").select(
        "id_escola",
        "qtd_alunos_inse",
        "media_inse",
        "inse_classificacao",
        "pc_nivel_1",
        "pc_nivel_2",
        "pc_nivel_3",
        "pc_nivel_4",
        "pc_nivel_5",
        "pc_nivel_6",
        "pc_nivel_7",
        "pc_nivel_8",
    )
    tx = spark.table(f"{catalog}.{schema_silver}.tx_rend_escolas_2025_ba").select(
        "id_escola",
        "tx_aprov_fund",
        "tx_aprov_ai",
        "tx_aprov_af",
        "tx_aprov_em",
        "tx_reprov_fund",
        "tx_reprov_ai",
        "tx_reprov_af",
        "tx_reprov_em",
        "tx_abandono_fund",
        "tx_abandono_ai",
        "tx_abandono_af",
        "tx_abandono_em",
    )
    ideb = spark.table(f"{catalog}.{schema_silver}.ideb_escolas_ba")

    # Escolas presentes apenas no histórico do Ideb (2005-2023) e ausentes no Censo 2025 (ex: extintas em anos anteriores)
    w_ult = Window.partitionBy("id_escola").orderBy(F.col("ano").desc(), F.col("etapa").asc())
    ideb_ult = (
        ideb.withColumn("_rn", F.row_number().over(w_ult))
        .filter(F.col("_rn") == 1)
        .select(
            "id_escola",
            "cod_municipio",
            "sg_uf",
            "no_escola",
            "rede",
        )
    )

    escolas_somente_ideb = ideb_ult.join(censo.select("id_escola"), on="id_escola", how="left_anti")

    # Base Censo 2025 enriquecida com origem_cadastro = 'censo_2025'
    df_censo_base = censo.withColumn("origem_cadastro", F.lit("censo_2025")).withColumn(
        "tem_censo_2025", F.lit(True)
    )

    # Prepara escolas históricas com o mesmo schema de df_censo_base
    tp_dep_hist = (
        F.when(F.col("rede") == "Federal", F.lit("1"))
        .when(F.col("rede") == "Estadual", F.lit("2"))
        .when(F.col("rede") == "Municipal", F.lit("3"))
        .otherwise(F.lit(None).cast("string"))
    )
    df_hist_base = (
        escolas_somente_ideb.withColumn("tp_dependencia", tp_dep_hist)
        .withColumn("tp_localizacao", F.lit(None).cast("string"))
        .withColumn("localizacao", F.lit(None).cast("string"))
        .withColumn("tp_situacao_funcionamento", F.lit("4"))
        .withColumn("situacao_funcionamento", F.lit("Ausente no Censo 2025 (histórico Ideb)"))
        .withColumn("origem_cadastro", F.lit("somente_ideb_historico"))
        .withColumn("tem_censo_2025", F.lit(False))
    )
    # Adiciona colunas de infraestrutura como NULL para escolas apenas históricas
    cols_censo_existentes = set(df_hist_base.columns)
    for field in df_censo_base.schema.fields:
        if field.name not in cols_censo_existentes:
            df_hist_base = df_hist_base.withColumn(field.name, F.lit(None).cast(field.dataType))
    df_hist_base = df_hist_base.select(df_censo_base.columns)

    df_escolas_todas = df_censo_base.unionByName(df_hist_base)

    df_dim = (
        df_escolas_todas.join(mat, on="id_escola", how="left")
        .join(inse, on="id_escola", how="left")
        .join(tx, on="id_escola", how="left")
        .withColumn("tem_matricula_2025", F.col("qt_mat_bas").isNotNull())
        .withColumn("tem_inse_2023", F.col("media_inse").isNotNull())
        .withColumn(
            "tem_tx_rend_2025",
            F.col("tx_aprov_fund").isNotNull() | F.col("tx_aprov_em").isNotNull(),
        )
        .withColumn(
            "indice_infraestrutura_basica",
            F.when(
                F.col("tem_censo_2025"),
                F.coalesce(F.col("in_biblioteca"), F.lit(0))
                + F.coalesce(F.col("in_laboratorio_informatica"), F.lit(0))
                + F.coalesce(F.col("in_laboratorio_ciencias"), F.lit(0))
                + F.coalesce(F.col("in_quadra_esportes"), F.lit(0))
                + F.coalesce(F.col("in_internet"), F.lit(0)),
            ).otherwise(F.lit(None).cast("int")),
        )
        .withColumn(
            "in_agua_e_esgoto_adequado",
            F.when(
                (F.col("in_agua_potavel") == 1) & (F.col("in_esgoto_adequado_escola") == 1),
                F.lit(1),
            )
            .when(
                F.col("in_agua_potavel").isNotNull() & F.col("in_esgoto_adequado_escola").isNotNull(),
                F.lit(0),
            )
            .otherwise(F.lit(None).cast("int")),
        )
    )

    tabela = f"{catalog}.{schema_gold}.dim_escola"
    n = salvar_gold(df_dim, tabela)
    print(f"[GOLD] {tabela}: {n} escolas públicas (Censo 2025 + histórico Ideb)")
    return n


def construir_fato_desempenho(spark: SparkSession, catalog: str, schema_silver: str, schema_gold: str) -> int:
    ideb = spark.table(f"{catalog}.{schema_silver}.ideb_escolas_ba")

    df_fato = ideb.select(
        "id_escola",
        "cod_municipio",
        "sg_uf",
        "ano",
        "etapa",
        "rede",
        "taxa_aprovacao",
        "indicador_rendimento",
        "nota_matematica",
        "nota_portugues",
        "nota_saeb",
        "ideb",
        "projecao_ideb",
    )

    tabela = f"{catalog}.{schema_gold}.fato_desempenho"
    n = salvar_gold(df_fato, tabela)
    print(f"[GOLD] {tabela}: {n} registros (id_escola, ano, etapa)")
    return n


def construir_agg_regiao(spark: SparkSession, catalog: str, schema_gold: str) -> int:
    fato = spark.table(f"{catalog}.{schema_gold}.fato_desempenho")
    mun = spark.table(f"{catalog}.{schema_gold}.dim_municipio").select(
        "cod_municipio",
        "cod_regiao_intermediaria",
        "regiao_intermediaria",
        "cod_regiao_imediata",
        "regiao_imediata",
    )
    esc = spark.table(f"{catalog}.{schema_gold}.dim_escola").select(
        "id_escola",
        "media_inse",
        "in_agua_potavel",
        "in_esgoto_adequado_escola",
        "in_internet",
    )

    df_joined = fato.join(mun, on="cod_municipio", how="inner").join(esc, on="id_escola", how="inner")

    df_agg = df_joined.groupBy(
        "ano",
        "etapa",
        "cod_regiao_intermediaria",
        "regiao_intermediaria",
        "cod_regiao_imediata",
        "regiao_imediata",
        "rede",
    ).agg(
        F.count("*").alias("qtd_registros"),
        F.count("ideb").alias("qtd_escolas_com_ideb"),
        F.count("nota_saeb").alias("qtd_escolas_com_saeb"),
        F.round(F.avg("ideb"), 3).alias("media_ideb"),
        F.round(F.expr("percentile_approx(ideb, 0.5)"), 3).alias("mediana_ideb"),
        F.round(F.stddev("ideb"), 3).alias("desvio_padrao_ideb"),
        F.round(F.avg("nota_saeb"), 3).alias("media_saeb"),
        F.round(F.expr("percentile_approx(nota_saeb, 0.5)"), 3).alias("mediana_saeb"),
        F.round(F.avg("taxa_aprovacao"), 2).alias("media_aprovacao"),
        F.round(F.avg("media_inse"), 3).alias("media_inse"),
        F.round(F.avg("in_agua_potavel") * 100.0, 2).alias("pct_agua_potavel"),
        F.round(F.avg("in_esgoto_adequado_escola") * 100.0, 2).alias("pct_esgoto_adequado_escola"),
        F.round(F.avg("in_internet") * 100.0, 2).alias("pct_internet"),
    )

    tabela = f"{catalog}.{schema_gold}.agg_regiao"
    n = salvar_gold(df_agg, tabela)
    print(f"[GOLD] {tabela}: {n} grupos agregados")
    return n


def gerar_auditoria_cobertura(spark: SparkSession, catalog: str, schema_gold: str) -> list[dict]:
    fato = spark.table(f"{catalog}.{schema_gold}.fato_desempenho")
    esc = spark.table(f"{catalog}.{schema_gold}.dim_escola")
    mun = spark.table(f"{catalog}.{schema_gold}.dim_municipio")

    ideb_all = fato.select("id_escola").distinct().join(esc, on="id_escola", how="left")
    ideb_2025 = (
        fato.filter("ano = 2025 AND ideb IS NOT NULL")
        .select("id_escola")
        .distinct()
        .join(esc, on="id_escola", how="left")
    )

    n_ideb_all = ideb_all.count()
    n_ideb_all_censo = ideb_all.filter("tem_censo_2025 = true").count()
    n_ideb_2025 = ideb_2025.count()
    n_ideb_2025_censo = ideb_2025.filter("tem_censo_2025 = true").count()
    n_ideb_2025_inse = ideb_2025.filter("tem_inse_2023 = true").count()

    n_mun = mun.count()
    n_mun_siconfi = mun.filter("investimento_por_aluno_municipal IS NOT NULL").count()
    n_mun_ibge = mun.filter(
        "renda_per_capita_2022 IS NOT NULL AND esgotamento_adequado_pct_2022 IS NOT NULL AND pct_pop_urbana_2022 IS NOT NULL"
    ).count()

    linhas = [
        {
            "indicador": "Escolas com Ideb 2025 -> Censo Escolar 2025",
            "total_base": n_ideb_2025,
            "com_par": n_ideb_2025_censo,
            "sem_par": n_ideb_2025 - n_ideb_2025_censo,
            "cobertura_pct": round(100.0 * n_ideb_2025_censo / max(n_ideb_2025, 1), 2),
            "explicacao": "100% das escolas com Ideb 2025 divulgado têm par no Censo 2025",
        },
        {
            "indicador": "Escolas com Ideb 2025 -> INSE 2023",
            "total_base": n_ideb_2025,
            "com_par": n_ideb_2025_inse,
            "sem_par": n_ideb_2025 - n_ideb_2025_inse,
            "cobertura_pct": round(100.0 * n_ideb_2025_inse / max(n_ideb_2025, 1), 2),
            "explicacao": "Escolas sem INSE 2023 não atingiram mínimo de respondentes ou não participaram do Saeb 2023 (defasagem de 2 anos)",
        },
        {
            "indicador": "Escolas histórico Ideb (2005-2025) -> Censo Escolar 2025",
            "total_base": n_ideb_all,
            "com_par": n_ideb_all_censo,
            "sem_par": n_ideb_all - n_ideb_all_censo,
            "cobertura_pct": round(100.0 * n_ideb_all_censo / max(n_ideb_all, 1), 2),
            "explicacao": "Escolas sem par no Censo 2025 foram extintas/encerradas em anos anteriores e preservadas na dim_escola como somente_ideb_historico",
        },
        {
            "indicador": "Municípios BA -> Indicadores IBGE (Renda, Esgoto, Urbano/Rural)",
            "total_base": n_mun,
            "com_par": n_mun_ibge,
            "sem_par": n_mun - n_mun_ibge,
            "cobertura_pct": round(100.0 * n_mun_ibge / max(n_mun, 1), 2),
            "explicacao": "Cobertura total dos 417 municípios da Bahia no Censo 2022",
        },
        {
            "indicador": "Municípios BA -> Investimento/Aluno Municipal (SICONFI 2024)",
            "total_base": n_mun,
            "com_par": n_mun_siconfi,
            "sem_par": n_mun - n_mun_siconfi,
            "cobertura_pct": round(100.0 * n_mun_siconfi / max(n_mun, 1), 2),
            "explicacao": "4 ausentes: Caetité e Souto Soares (sem DCA 2024 na API) e Cachoeira e Manoel Vitorino (sem conta 12 - Educação)",
        },
    ]

    schema = T.StructType(
        [
            T.StructField("indicador", T.StringType(), False),
            T.StructField("total_base", T.LongType(), False),
            T.StructField("com_par", T.LongType(), False),
            T.StructField("sem_par", T.LongType(), False),
            T.StructField("cobertura_pct", T.DoubleType(), False),
            T.StructField("explicacao", T.StringType(), True),
        ]
    )
    df_aud = spark.createDataFrame(linhas, schema=schema)
    salvar_gold(df_aud, f"{catalog}.{schema_gold}.auditoria_cobertura_gold")
    print("\n=== COBERTURA DOS JOINS NA CAMADA GOLD ===")
    df_aud.show(truncate=False)
    return linhas


def construir_analise_residuos_2025(spark: SparkSession, catalog: str, schema_gold: str) -> int:
    """Ajusta regressão linear simples (nota_saeb ~ media_inse + is_urbana + rede) por etapa em 2025
    usando numpy.linalg.lstsq (sem dependências extras no Serverless) e grava analise_residuos_escolas_2025,
    garantindo que o Dashboard AI/BI funcione imediatamente após `bundle run`.
    """
    fato = spark.table(f"{catalog}.{schema_gold}.fato_desempenho").filter("ano = 2025 AND nota_saeb IS NOT NULL")
    esc = spark.table(f"{catalog}.{schema_gold}.dim_escola").select(
        "id_escola", "no_escola", "localizacao", "media_inse", "inse_classificacao"
    )
    mun = spark.table(f"{catalog}.{schema_gold}.dim_municipio").select(
        "cod_municipio",
        "nome_municipio",
        F.regexp_replace(F.col("regiao_intermediaria"), "¿", "-").alias("regiao_intermediaria"),
    )

    df_pd = (
        fato.join(esc, on="id_escola", how="inner")
        .join(mun, on="cod_municipio", how="inner")
        .filter(
            F.col("media_inse").isNotNull()
            & F.col("localizacao").isNotNull()
            & F.col("rede").isNotNull()
        )
        .select(
            "id_escola",
            "cod_municipio",
            "nome_municipio",
            "regiao_intermediaria",
            "no_escola",
            "etapa",
            "rede",
            "localizacao",
            "media_inse",
            "inse_classificacao",
            "nota_saeb",
            "ideb",
        )
        .toPandas()
    )

    partes = []
    for etapa in ["anos_iniciais", "anos_finais", "ensino_medio"]:
        sub = df_pd[df_pd["etapa"] == etapa].copy()
        if len(sub) < 10:
            continue
        sub["is_urbana"] = (sub["localizacao"] == "Urbana").astype(float)
        ref_rede = "Estadual" if etapa == "ensino_medio" else "Municipal"
        redes_extras = [r for r in sorted(sub["rede"].unique()) if r != ref_rede and (sub["rede"] == r).sum() >= 5]

        cols_x = [np.ones(len(sub)), sub["media_inse"].to_numpy(dtype=float), sub["is_urbana"].to_numpy(dtype=float)]
        for r in redes_extras:
            cols_x.append((sub["rede"] == r).to_numpy(dtype=float))
        X = np.column_stack(cols_x)
        y = sub["nota_saeb"].to_numpy(dtype=float)

        beta, _, _, _ = np.linalg.lstsq(X, y, rcond=None)
        y_pred = X @ beta

        sub["intercepto_ols"] = float(beta[0])
        sub["coef_media_inse_ols"] = float(beta[1])
        sub["nota_saeb_esperada"] = y_pred
        sub["residuo_saeb"] = y - y_pred
        partes.append(
            sub[
                [
                    "id_escola",
                    "cod_municipio",
                    "nome_municipio",
                    "regiao_intermediaria",
                    "no_escola",
                    "etapa",
                    "rede",
                    "localizacao",
                    "media_inse",
                    "inse_classificacao",
                    "nota_saeb",
                    "ideb",
                    "intercepto_ols",
                    "coef_media_inse_ols",
                    "nota_saeb_esperada",
                    "residuo_saeb",
                ]
            ]
        )

    df_res = pd.concat(partes, ignore_index=True)
    sdf = spark.createDataFrame(df_res)
    tabela = f"{catalog}.{schema_gold}.analise_residuos_escolas_2025"
    n = salvar_gold(sdf, tabela)
    print(f"[GOLD] {tabela}: {n} escolas-etapa com resíduos OLS 2025")
    return n


def executar_gold(catalog: str, schema_silver: str, schema_gold: str) -> dict:
    spark = get_spark()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_gold}")

    t0 = time.time()
    n_mun = construir_dim_municipio(spark, catalog, schema_silver, schema_gold)
    n_esc = construir_dim_escola(spark, catalog, schema_silver, schema_gold)
    n_fato = construir_fato_desempenho(spark, catalog, schema_silver, schema_gold)
    n_agg = construir_agg_regiao(spark, catalog, schema_gold)
    n_res = construir_analise_residuos_2025(spark, catalog, schema_gold)
    cobertura = gerar_auditoria_cobertura(spark, catalog, schema_gold)

    resumo = {
        "duracao_s": round(time.time() - t0, 1),
        "dim_municipio": n_mun,
        "dim_escola": n_esc,
        "fato_desempenho": n_fato,
        "agg_regiao": n_agg,
        "analise_residuos_escolas_2025": n_res,
        "cobertura": cobertura,
    }
    print(f"\n[GOLD CONCLUÍDA em {resumo['duracao_s']}s]")
    return resumo


def main() -> None:
    parser = argparse.ArgumentParser(description="Construção da camada Gold no Databricks.")
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--schema-silver", default="edu_ba_silver")
    parser.add_argument("--schema-gold", default="edu_ba_gold")
    args, _ = parser.parse_known_args()

    resumo = executar_gold(args.catalog, args.schema_silver, args.schema_gold)
    resumo_dir = REPO_ROOT / "data" / "raw"
    if resumo_dir.exists():
        (resumo_dir / "resumo_gold.json").write_text(
            json.dumps(resumo, ensure_ascii=False, indent=2), encoding="utf-8"
        )


if __name__ == "__main__":
    main()
