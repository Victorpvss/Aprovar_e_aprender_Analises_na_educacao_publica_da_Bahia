"""Fase 3 — Camada Silver: limpeza, tipagem, filtros (BA + rede pública), padronização de chaves e reconciliação."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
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
from src.silver.transformacoes import MARCADORES_AUSENTES  # noqa: E402

MARCADORES_LISTA = sorted(MARCADORES_AUSENTES)
REDES_PUBLICAS_TEXTO = ["Municipal", "Estadual", "Federal"]
DEPENDENCIAS_PUBLICAS_COD = ["1", "2", "3"]


def col_limpa_str(col_name: str) -> Column:
    """Converte marcadores ausentes ('-', '--', '...', '*', 'ND', '') em NULL e aplica trim."""
    c = F.trim(F.col(col_name).cast("string"))
    return F.when(c.isNull() | F.upper(c).isin(MARCADORES_LISTA), F.lit(None).cast("string")).otherwise(c)


def col_limpa_double(col_name: str) -> Column:
    """Converte coluna textual com marcadores ausentes e ponto/vírgula decimal para double (NULL se ausente)."""
    s = col_limpa_str(col_name)
    # Se tiver vírgula e ponto (ex: 1.234,56), remove separador de milhar antes de trocar vírgula por ponto
    normalizado = F.when(
        s.contains(",") & s.contains("."),
        F.regexp_replace(F.regexp_replace(s, r"\.", ""), ",", "."),
    ).otherwise(F.regexp_replace(s, ",", "."))
    return F.expr(f"try_cast({normalizado._jc.toString()} as double)") if False else normalizado.cast("double")


def col_limpa_double_expr(col_expr: Column) -> Column:
    """Versão para Column já construída (ex: get_json_object), compatível com Spark Connect."""
    c = F.trim(col_expr.cast("string"))
    s = F.when(c.isNull() | F.upper(c).isin(MARCADORES_LISTA), F.lit(None).cast("string")).otherwise(c)
    normalizado = F.when(
        s.contains(",") & s.contains("."),
        F.regexp_replace(F.regexp_replace(s, r"\.", ""), ",", "."),
    ).otherwise(F.regexp_replace(s, ",", "."))
    # Valida formato numérico antes do cast para evitar erro em Spark Connect ANSI mode
    eh_num = normalizado.rlike(r"^-?\d+(\.\d+)?$")
    return F.when(eh_num, normalizado.cast("double")).otherwise(F.lit(None).cast("double"))


def col_limpa_int(col_name: str) -> Column:
    """Converte coluna textual de inteiros tratando marcadores ausentes e sufixo '.0'."""
    s = col_limpa_str(col_name)
    sem_ponto_zero = F.regexp_replace(s, r"\.0+$", "")
    eh_int = sem_ponto_zero.rlike(r"^-?\d+$")
    return F.when(eh_int, sem_ponto_zero.cast("int")).otherwise(F.lit(None).cast("int"))


def col_padroniza_codigo(col_name: str, largura: int) -> Column:
    """Padroniza código identificador (ID_ESCOLA 8 dígitos / CO_MUNICIPIO 7 dígitos) preservando zeros à esquerda."""
    s = col_limpa_str(col_name)
    sem_ponto_zero = F.regexp_replace(s, r"\.0+$", "")
    return F.when(
        sem_ponto_zero.rlike(r"^\d+$"),
        F.lpad(sem_ponto_zero, largura, "0"),
    ).otherwise(sem_ponto_zero)


def salvar_silver(df: DataFrame, tabela: str) -> int:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tabela)
    )
    return df.sparkSession.table(tabela).count()


def processar_ideb(
    spark: SparkSession, catalog: str, schema_bronze: str, schema_silver: str, auditoria: list[dict]
) -> None:
    etapas_cfg = [
        ("ideb_anos_iniciais_2025", "anos_iniciais", [2005, 2007, 2009, 2011, 2013, 2015, 2017, 2019, 2021, 2023, 2025]),
        ("ideb_anos_finais_2025", "anos_finais", [2005, 2007, 2009, 2011, 2013, 2015, 2017, 2019, 2021, 2023, 2025]),
        ("ideb_ensino_medio_2025", "ensino_medio", [2017, 2019, 2021, 2023, 2025]),
    ]

    dfs_etapas: list[DataFrame] = []

    for tabela_b, etapa, anos in etapas_cfg:
        df_b = spark.table(f"{catalog}.{schema_bronze}.{tabela_b}")
        n_bronze = df_b.count()

        df_ba = df_b.filter(F.upper(F.trim(F.col("SG_UF"))) == "BA")
        n_ba = df_ba.count()
        desc_uf = n_bronze - n_ba

        df_pub = df_ba.filter(F.trim(F.col("REDE")).isin(REDES_PUBLICAS_TEXTO))
        n_pub = df_pub.count()
        desc_priv = n_ba - n_pub

        cols_set = set(df_pub.columns)
        structs_anos = []
        for ano in anos:
            c_aprov = f"VL_APROVACAO_{ano}_SI_4"
            c_rend = f"VL_INDICADOR_REND_{ano}"
            c_mat = f"VL_NOTA_MATEMATICA_{ano}"
            c_port = f"VL_NOTA_PORTUGUES_{ano}"
            c_media = f"VL_NOTA_MEDIA_{ano}"
            c_obs = f"VL_OBSERVADO_{ano}"
            c_proj = f"VL_PROJECAO_{ano}"

            structs_anos.append(
                F.struct(
                    F.lit(ano).alias("ano"),
                    (col_limpa_double_expr(F.col(c_aprov)) if c_aprov in cols_set else F.lit(None).cast("double")).alias("taxa_aprovacao"),
                    (col_limpa_double_expr(F.col(c_rend)) if c_rend in cols_set else F.lit(None).cast("double")).alias("indicador_rendimento"),
                    (col_limpa_double_expr(F.col(c_mat)) if c_mat in cols_set else F.lit(None).cast("double")).alias("nota_matematica"),
                    (col_limpa_double_expr(F.col(c_port)) if c_port in cols_set else F.lit(None).cast("double")).alias("nota_portugues"),
                    (col_limpa_double_expr(F.col(c_media)) if c_media in cols_set else F.lit(None).cast("double")).alias("nota_saeb"),
                    (col_limpa_double_expr(F.col(c_obs)) if c_obs in cols_set else F.lit(None).cast("double")).alias("ideb"),
                    (col_limpa_double_expr(F.col(c_proj)) if c_proj in cols_set else F.lit(None).cast("double")).alias("projecao_ideb"),
                )
            )

        df_long = (
            df_pub.select(
                col_padroniza_codigo("ID_ESCOLA", 8).alias("id_escola"),
                col_padroniza_codigo("CO_MUNICIPIO", 7).alias("cod_municipio"),
                F.lit("BA").alias("sg_uf"),
                col_limpa_str("NO_MUNICIPIO").alias("no_municipio"),
                col_limpa_str("NO_ESCOLA").alias("no_escola"),
                col_limpa_str("REDE").alias("rede"),
                F.lit(etapa).alias("etapa"),
                F.explode(F.array(*structs_anos)).alias("m"),
            )
            .select(
                "id_escola",
                "cod_municipio",
                "sg_uf",
                "no_municipio",
                "no_escola",
                "rede",
                "etapa",
                F.col("m.ano").alias("ano"),
                F.col("m.taxa_aprovacao").alias("taxa_aprovacao"),
                F.col("m.indicador_rendimento").alias("indicador_rendimento"),
                F.col("m.nota_matematica").alias("nota_matematica"),
                F.col("m.nota_portugues").alias("nota_portugues"),
                F.col("m.nota_saeb").alias("nota_saeb"),
                F.col("m.ideb").alias("ideb"),
                F.col("m.projecao_ideb").alias("projecao_ideb"),
            )
            # Mantém apenas (escola, ano, etapa) que possuem ao menos uma métrica divulgada
            .filter(
                F.col("taxa_aprovacao").isNotNull()
                | F.col("indicador_rendimento").isNotNull()
                | F.col("nota_saeb").isNotNull()
                | F.col("ideb").isNotNull()
            )
        )

        dfs_etapas.append(df_long)
        auditoria.append(
            {
                "fonte": tabela_b,
                "linhas_bronze": n_bronze,
                "descartadas_uf_ou_rodape": desc_uf,
                "descartadas_rede_privada": desc_priv,
                "linhas_silver": n_pub,
                "chaves_distintas_silver": df_pub.select(col_padroniza_codigo("ID_ESCOLA", 8)).distinct().count(),
                "observacao": f"Escolas públicas BA ({etapa}) antes do unpivot por ano",
            }
        )

    df_ideb_all = dfs_etapas[0].unionByName(dfs_etapas[1]).unionByName(dfs_etapas[2])
    tabela_destino = f"{catalog}.{schema_silver}.ideb_escolas_ba"
    n_total_long = salvar_silver(df_ideb_all, tabela_destino)
    n_chaves = (
        spark.table(tabela_destino)
        .select("id_escola", "ano", "etapa")
        .distinct()
        .count()
    )
    print(f"[SILVER] {tabela_destino}: {n_total_long} linhas (chaves únicas={n_chaves})")
    assert n_total_long == n_chaves, f"Chave duplicada em {tabela_destino}: {n_total_long} != {n_chaves}"


def processar_tx_rend(
    spark: SparkSession, catalog: str, schema_bronze: str, schema_silver: str, auditoria: list[dict]
) -> None:
    df_b = spark.table(f"{catalog}.{schema_bronze}.tx_rend_escolas_2025")
    n_bronze = df_b.count()

    df_ba = df_b.filter(F.upper(F.trim(F.col("SG_UF"))) == "BA")
    n_ba = df_ba.count()

    df_pub = df_ba.filter(F.trim(F.col("NO_DEPENDENCIA")).isin(REDES_PUBLICAS_TEXTO))

    df_silver = df_pub.select(
        col_limpa_int("NU_ANO_CENSO").alias("ano"),
        F.lit("BA").alias("sg_uf"),
        col_padroniza_codigo("CO_MUNICIPIO", 7).alias("cod_municipio"),
        col_limpa_str("NO_MUNICIPIO").alias("no_municipio"),
        col_padroniza_codigo("CO_ENTIDADE", 8).alias("id_escola"),
        col_limpa_str("NO_ENTIDADE").alias("no_escola"),
        col_limpa_str("NO_CATEGORIA").alias("localizacao"),
        col_limpa_str("NO_DEPENDENCIA").alias("rede"),
        col_limpa_double_expr(F.col("1_CAT_FUN")).alias("tx_aprov_fund"),
        col_limpa_double_expr(F.col("1_CAT_FUN_AI")).alias("tx_aprov_ai"),
        col_limpa_double_expr(F.col("1_CAT_FUN_AF")).alias("tx_aprov_af"),
        col_limpa_double_expr(F.col("1_CAT_MED")).alias("tx_aprov_em"),
        col_limpa_double_expr(F.col("2_CAT_FUN")).alias("tx_reprov_fund"),
        col_limpa_double_expr(F.col("2_CAT_FUN_AI")).alias("tx_reprov_ai"),
        col_limpa_double_expr(F.col("2_CAT_FUN_AF")).alias("tx_reprov_af"),
        col_limpa_double_expr(F.col("2_CAT_MED")).alias("tx_reprov_em"),
        col_limpa_double_expr(F.col("3_CAT_FUN")).alias("tx_abandono_fund"),
        col_limpa_double_expr(F.col("3_CAT_FUN_AI")).alias("tx_abandono_ai"),
        col_limpa_double_expr(F.col("3_CAT_FUN_AF")).alias("tx_abandono_af"),
        col_limpa_double_expr(F.col("3_CAT_MED")).alias("tx_abandono_em"),
    )

    tabela_destino = f"{catalog}.{schema_silver}.tx_rend_escolas_2025_ba"
    n_silver = salvar_silver(df_silver, tabela_destino)
    n_uniq = spark.table(tabela_destino).select("id_escola").distinct().count()
    print(f"[SILVER] {tabela_destino}: {n_silver} linhas (id_escola únicos={n_uniq})")
    assert n_silver == n_uniq

    auditoria.append(
        {
            "fonte": "tx_rend_escolas_2025",
            "linhas_bronze": n_bronze,
            "descartadas_uf_ou_rodape": n_bronze - n_ba,
            "descartadas_rede_privada": n_ba - n_silver,
            "linhas_silver": n_silver,
            "chaves_distintas_silver": n_uniq,
            "observacao": "Taxas de aprovação, reprovação e abandono 2025 (escolas públicas BA)",
        }
    )


def processar_censo_escola(
    spark: SparkSession, catalog: str, schema_bronze: str, schema_silver: str, auditoria: list[dict]
) -> None:
    df_b = spark.table(f"{catalog}.{schema_bronze}.censo_escola_2025")
    n_bronze = df_b.count()

    df_ba = df_b.filter(F.upper(F.trim(F.col("SG_UF"))) == "BA")
    n_ba = df_ba.count()

    df_pub = df_ba.filter(F.trim(F.col("TP_DEPENDENCIA")).isin(DEPENDENCIAS_PUBLICAS_COD))

    tp_dep = F.trim(F.col("TP_DEPENDENCIA"))
    rede_col = (
        F.when(tp_dep == "1", "Federal")
        .when(tp_dep == "2", "Estadual")
        .when(tp_dep == "3", "Municipal")
        .otherwise(F.lit(None).cast("string"))
    )

    tp_loc = F.trim(F.col("TP_LOCALIZACAO"))
    loc_col = (
        F.when(tp_loc == "1", "Urbana")
        .when(tp_loc == "2", "Rural")
        .otherwise(F.lit(None).cast("string"))
    )

    tp_sit = F.trim(F.col("TP_SITUACAO_FUNCIONAMENTO"))
    sit_col = (
        F.when(tp_sit == "1", "Em Atividade")
        .when(tp_sit == "2", "Paralisada")
        .when(tp_sit == "3", "Extinta (ano do Censo)")
        .when(tp_sit == "4", "Extinta em Anos Anteriores")
        .otherwise(F.lit(None).cast("string"))
    )

    in_esgoto_rede = col_limpa_int("IN_ESGOTO_REDE_PUBLICA")
    in_esgoto_septica = col_limpa_int("IN_ESGOTO_FOSSA_SEPTICA")

    df_silver = df_pub.select(
        col_padroniza_codigo("CO_ENTIDADE", 8).alias("id_escola"),
        col_padroniza_codigo("CO_MUNICIPIO", 7).alias("cod_municipio"),
        F.lit("BA").alias("sg_uf"),
        col_limpa_str("NO_ENTIDADE").alias("no_escola"),
        tp_dep.alias("tp_dependencia"),
        rede_col.alias("rede"),
        tp_loc.alias("tp_localizacao"),
        loc_col.alias("localizacao"),
        tp_sit.alias("tp_situacao_funcionamento"),
        sit_col.alias("situacao_funcionamento"),
        # Infraestrutura pedagógica e conectividade
        col_limpa_int("IN_BIBLIOTECA").alias("in_biblioteca"),
        col_limpa_int("IN_BIBLIOTECA_SALA_LEITURA").alias("in_biblioteca_sala_leitura"),
        col_limpa_int("IN_LABORATORIO_INFORMATICA").alias("in_laboratorio_informatica"),
        col_limpa_int("IN_LABORATORIO_CIENCIAS").alias("in_laboratorio_ciencias"),
        col_limpa_int("IN_QUADRA_ESPORTES").alias("in_quadra_esportes"),
        col_limpa_int("IN_INTERNET").alias("in_internet"),
        col_limpa_int("IN_INTERNET_ALUNOS").alias("in_internet_alunos"),
        col_limpa_int("IN_INTERNET_APRENDIZAGEM").alias("in_internet_aprendizagem"),
        col_limpa_int("IN_BANHEIRO").alias("in_banheiro"),
        # Água e saneamento do prédio escolar
        col_limpa_int("IN_AGUA_POTAVEL").alias("in_agua_potavel"),
        col_limpa_int("IN_AGUA_REDE_PUBLICA").alias("in_agua_rede_publica"),
        col_limpa_int("IN_AGUA_INEXISTENTE").alias("in_agua_inexistente"),
        in_esgoto_rede.alias("in_esgoto_rede_publica"),
        in_esgoto_septica.alias("in_esgoto_fossa_septica"),
        col_limpa_int("IN_ESGOTO_FOSSA_COMUM").alias("in_esgoto_fossa_comum"),
        col_limpa_int("IN_ESGOTO_INEXISTENTE").alias("in_esgoto_inexistente"),
        F.when((in_esgoto_rede == 1) | (in_esgoto_septica == 1), F.lit(1))
        .when(in_esgoto_rede.isNotNull() | in_esgoto_septica.isNotNull(), F.lit(0))
        .otherwise(F.lit(None).cast("int"))
        .alias("in_esgoto_adequado_escola"),
        # Energia elétrica e destinação do lixo
        col_limpa_int("IN_ENERGIA_REDE_PUBLICA").alias("in_energia_rede_publica"),
        col_limpa_int("IN_ENERGIA_INEXISTENTE").alias("in_energia_inexistente"),
        col_limpa_int("IN_LIXO_SERVICO_COLETA").alias("in_lixo_servico_coleta"),
        col_limpa_int("IN_LIXO_QUEIMA").alias("in_lixo_queima"),
        col_limpa_int("IN_LIXO_DESTINO_FINAL_PUBLICO").alias("in_lixo_destino_final_publico"),
    )

    tabela_destino = f"{catalog}.{schema_silver}.censo_escola_2025_ba"
    n_silver = salvar_silver(df_silver, tabela_destino)
    n_uniq = spark.table(tabela_destino).select("id_escola").distinct().count()
    print(f"[SILVER] {tabela_destino}: {n_silver} linhas (id_escola únicos={n_uniq})")
    assert n_silver == n_uniq

    auditoria.append(
        {
            "fonte": "censo_escola_2025",
            "linhas_bronze": n_bronze,
            "descartadas_uf_ou_rodape": n_bronze - n_ba,
            "descartadas_rede_privada": n_ba - n_silver,
            "linhas_silver": n_silver,
            "chaves_distintas_silver": n_uniq,
            "observacao": "Escolas públicas BA (Federal, Estadual, Municipal) com infraestrutura e saneamento",
        }
    )


def processar_censo_matricula(
    spark: SparkSession, catalog: str, schema_bronze: str, schema_silver: str, auditoria: list[dict]
) -> None:
    df_b = spark.table(f"{catalog}.{schema_bronze}.censo_matricula_2025")
    n_bronze = df_b.count()

    df_ba = df_b.filter(F.upper(F.trim(F.col("SG_UF"))) == "BA")
    n_ba = df_ba.count()

    df_pub = df_ba.filter(F.trim(F.col("TP_DEPENDENCIA")).isin(DEPENDENCIAS_PUBLICAS_COD))
    tp_dep = F.trim(F.col("TP_DEPENDENCIA"))
    rede_col = (
        F.when(tp_dep == "1", "Federal")
        .when(tp_dep == "2", "Estadual")
        .when(tp_dep == "3", "Municipal")
        .otherwise(F.lit(None).cast("string"))
    )

    df_silver = df_pub.select(
        col_padroniza_codigo("CO_ENTIDADE", 8).alias("id_escola"),
        col_padroniza_codigo("CO_MUNICIPIO", 7).alias("cod_municipio"),
        F.lit("BA").alias("sg_uf"),
        tp_dep.alias("tp_dependencia"),
        rede_col.alias("rede"),
        col_limpa_int("QT_MAT_BAS").alias("qt_mat_bas"),
        col_limpa_int("QT_MAT_INF").alias("qt_mat_inf"),
        col_limpa_int("QT_MAT_FUND").alias("qt_mat_fund"),
        col_limpa_int("QT_MAT_FUND_AI").alias("qt_mat_fund_ai"),
        col_limpa_int("QT_MAT_FUND_AF").alias("qt_mat_fund_af"),
        col_limpa_int("QT_MAT_MED").alias("qt_mat_med"),
        col_limpa_int("QT_MAT_EJA").alias("qt_mat_eja"),
    )

    tabela_destino = f"{catalog}.{schema_silver}.censo_matricula_2025_ba"
    n_silver = salvar_silver(df_silver, tabela_destino)
    n_uniq = spark.table(tabela_destino).select("id_escola").distinct().count()
    print(f"[SILVER] {tabela_destino}: {n_silver} linhas (id_escola únicos={n_uniq})")
    assert n_silver == n_uniq

    auditoria.append(
        {
            "fonte": "censo_matricula_2025",
            "linhas_bronze": n_bronze,
            "descartadas_uf_ou_rodape": n_bronze - n_ba,
            "descartadas_rede_privada": n_ba - n_silver,
            "linhas_silver": n_silver,
            "chaves_distintas_silver": n_uniq,
            "observacao": "Matrículas 2025 por escola pública BA (QT_MAT_BAS e por etapa)",
        }
    )


def processar_inse(
    spark: SparkSession, catalog: str, schema_bronze: str, schema_silver: str, auditoria: list[dict]
) -> None:
    df_b = spark.table(f"{catalog}.{schema_bronze}.inse_2023_escolas")
    n_bronze = df_b.count()

    df_ba = df_b.filter(F.upper(F.trim(F.col("SG_UF"))) == "BA")
    n_ba = df_ba.count()

    df_pub = df_ba.filter(F.trim(F.col("TP_TIPO_REDE")).isin(DEPENDENCIAS_PUBLICAS_COD))

    df_silver = df_pub.select(
        col_limpa_int("NU_ANO_SAEB").alias("ano_inse"),
        F.lit("BA").alias("sg_uf"),
        col_padroniza_codigo("CO_MUNICIPIO", 7).alias("cod_municipio"),
        col_padroniza_codigo("ID_ESCOLA", 8).alias("id_escola"),
        col_limpa_int("QTD_ALUNOS_INSE").alias("qtd_alunos_inse"),
        col_limpa_double_expr(F.col("MEDIA_INSE")).alias("media_inse"),
        col_limpa_str("INSE_CLASSIFICACAO").alias("inse_classificacao"),
        col_limpa_double_expr(F.col("PC_NIVEL_1")).alias("pc_nivel_1"),
        col_limpa_double_expr(F.col("PC_NIVEL_2")).alias("pc_nivel_2"),
        col_limpa_double_expr(F.col("PC_NIVEL_3")).alias("pc_nivel_3"),
        col_limpa_double_expr(F.col("PC_NIVEL_4")).alias("pc_nivel_4"),
        col_limpa_double_expr(F.col("PC_NIVEL_5")).alias("pc_nivel_5"),
        col_limpa_double_expr(F.col("PC_NIVEL_6")).alias("pc_nivel_6"),
        col_limpa_double_expr(F.col("PC_NIVEL_7")).alias("pc_nivel_7"),
        col_limpa_double_expr(F.col("PC_NIVEL_8")).alias("pc_nivel_8"),
    )

    tabela_destino = f"{catalog}.{schema_silver}.inse_2023_escolas_ba"
    n_silver = salvar_silver(df_silver, tabela_destino)
    n_uniq = spark.table(tabela_destino).select("id_escola").distinct().count()
    print(f"[SILVER] {tabela_destino}: {n_silver} linhas (id_escola únicos={n_uniq})")
    assert n_silver == n_uniq

    auditoria.append(
        {
            "fonte": "inse_2023_escolas",
            "linhas_bronze": n_bronze,
            "descartadas_uf_ou_rodape": n_bronze - n_ba,
            "descartadas_rede_privada": n_ba - n_silver,
            "linhas_silver": n_silver,
            "chaves_distintas_silver": n_uniq,
            "observacao": "INSE 2023 por escola pública BA",
        }
    )


def processar_ibge_municipios_e_indicadores(
    spark: SparkSession, catalog: str, schema_bronze: str, schema_silver: str, auditoria: list[dict]
) -> None:
    # 1. Municípios e regiões intermediária (10) / imediata (34)
    df_m_b = spark.table(f"{catalog}.{schema_bronze}.ibge_municipios_ba")
    n_m_bronze = df_m_b.count()

    df_m = df_m_b.select(
        F.lpad(F.col("id").cast("string"), 7, "0").alias("cod_municipio"),
        F.substring(F.lpad(F.col("id").cast("string"), 7, "0"), 1, 6).alias("cod_municipio_6"),
        F.trim(F.col("nome")).alias("nome_municipio"),
        F.lit("BA").alias("sg_uf"),
        F.col("`regiao-imediata`.`regiao-intermediaria`.id").cast("string").alias("cod_regiao_intermediaria"),
        F.trim(F.col("`regiao-imediata`.`regiao-intermediaria`.nome")).alias("regiao_intermediaria"),
        F.col("`regiao-imediata`.id").cast("string").alias("cod_regiao_imediata"),
        F.trim(F.col("`regiao-imediata`.nome")).alias("regiao_imediata"),
        F.trim(F.col("microrregiao.mesorregiao.nome")).alias("mesorregiao"),
        F.trim(F.col("microrregiao.nome")).alias("microrregiao"),
    )

    tab_mun = f"{catalog}.{schema_silver}.ibge_municipios_ba"
    n_m_silver = salvar_silver(df_m, tab_mun)
    n_m_uniq = spark.table(tab_mun).select("cod_municipio").distinct().count()
    print(f"[SILVER] {tab_mun}: {n_m_silver} linhas (cod_municipio únicos={n_m_uniq})")
    assert n_m_silver == 417 and n_m_uniq == 417

    auditoria.append(
        {
            "fonte": "ibge_municipios_ba",
            "linhas_bronze": n_m_bronze,
            "descartadas_uf_ou_rodape": 0,
            "descartadas_rede_privada": 0,
            "linhas_silver": n_m_silver,
            "chaves_distintas_silver": n_m_uniq,
            "observacao": "417 municípios da BA com regiões intermediária e imediata",
        }
    )

    # 2. Renda domiciliar per capita 2022 (6 -> 7 dígitos via ibge_municipios_ba)
    df_renda_b = spark.table(f"{catalog}.{schema_bronze}.ibge_renda_per_capita_ba")
    df_renda = df_renda_b.select(
        F.lpad(F.trim(F.col("localidade").cast("string")), 6, "0").alias("cod_municipio_6"),
        col_limpa_double_expr(F.get_json_object(F.col("res_json"), "$['2022']")).alias("renda_per_capita_2022"),
    )

    # 3. Esgotamento sanitário adequado 2022 e 2010 (6 -> 7 dígitos via ibge_municipios_ba)
    df_esg_b = spark.table(f"{catalog}.{schema_bronze}.ibge_esgotamento_sanitario_ba")
    df_esg = df_esg_b.select(
        F.lpad(F.trim(F.col("localidade").cast("string")), 6, "0").alias("cod_municipio_6"),
        col_limpa_double_expr(F.get_json_object(F.col("res_json"), "$['2022']")).alias("esgotamento_adequado_pct_2022"),
        col_limpa_double_expr(F.get_json_object(F.col("res_json"), "$['2010']")).alias("esgotamento_adequado_pct_2010"),
    )

    # 4. SIDRA Tabela 9923 (urbano/rural 2022 — já em 7 dígitos; descarta linha de cabeçalho)
    df_sidra_b = spark.table(f"{catalog}.{schema_bronze}.ibge_sidra_urbano_rural_2022_ba")
    n_sidra_b = df_sidra_b.count()
    df_sidra_dados = df_sidra_b.filter(F.col("D4C").isin("1", "2"))
    df_sidra = (
        df_sidra_dados.select(
            col_padroniza_codigo("D1C", 7).alias("cod_municipio"),
            F.col("D4C").alias("situacao_cod"),
            col_limpa_double_expr(F.col("V")).alias("pct"),
        )
        .groupBy("cod_municipio")
        .agg(
            F.max(F.when(F.col("situacao_cod") == "1", F.col("pct"))).alias("pct_pop_urbana_2022"),
            F.max(F.when(F.col("situacao_cod") == "2", F.col("pct"))).alias("pct_pop_rural_2022"),
        )
        # Convenção IBGE SIDRA: '-' indica zero absoluto quando a outra parcela já soma 100,0%
        # (casos reais na BA: Salvador, Madre de Deus e Itaparica são 100% urbanos -> rural = 0,0%).
        .withColumn(
            "pct_pop_rural_2022",
            F.when(
                F.col("pct_pop_rural_2022").isNull() & (F.col("pct_pop_urbana_2022") == 100.0),
                F.lit(0.0),
            ).otherwise(F.col("pct_pop_rural_2022")),
        )
        .withColumn(
            "pct_pop_urbana_2022",
            F.when(
                F.col("pct_pop_urbana_2022").isNull() & (F.col("pct_pop_rural_2022") == 100.0),
                F.lit(0.0),
            ).otherwise(F.col("pct_pop_urbana_2022")),
        )
    )

    df_mun_ref = spark.table(tab_mun).select("cod_municipio", "cod_municipio_6")
    df_ind = (
        df_mun_ref.join(df_renda, on="cod_municipio_6", how="left")
        .join(df_esg, on="cod_municipio_6", how="left")
        .join(df_sidra, on="cod_municipio", how="left")
        .drop("cod_municipio_6")
    )

    tab_ind = f"{catalog}.{schema_silver}.ibge_indicadores_municipais_ba"
    n_ind = salvar_silver(df_ind, tab_ind)
    n_ind_uniq = spark.table(tab_ind).select("cod_municipio").distinct().count()
    print(f"[SILVER] {tab_ind}: {n_ind} linhas (cod_municipio únicos={n_ind_uniq})")
    assert n_ind == 417 and n_ind_uniq == 417

    auditoria.append(
        {
            "fonte": "ibge_indicadores_municipais (renda+esgoto+sidra)",
            "linhas_bronze": df_renda_b.count() + df_esg_b.count() + n_sidra_b,
            "descartadas_uf_ou_rodape": 1,  # linha cabeçalho SIDRA (+ linhas Total 6795 pivotadas)
            "descartadas_rede_privada": 0,
            "linhas_silver": n_ind,
            "chaves_distintas_silver": n_ind_uniq,
            "observacao": "Consolidado 417 municípios BA (chaves 6->7 dígitos via ibge_municipios_ba)",
        }
    )


def processar_siconfi(
    spark: SparkSession, catalog: str, schema_bronze: str, schema_silver: str, auditoria: list[dict]
) -> None:
    df_b = spark.table(f"{catalog}.{schema_bronze}.siconfi_dca_anexo_ie_2024_ba")
    n_bronze = df_b.count()

    df_liq = df_b.filter(
        (F.upper(F.trim(F.col("uf"))) == "BA")
        & (F.trim(F.col("coluna")) == "Despesas Liquidadas")
    )

    df_silver = (
        df_liq.select(
            col_padroniza_codigo("cod_ibge", 7).alias("cod_municipio"),
            F.trim(F.col("conta")).alias("conta"),
            F.col("valor").cast("double").alias("valor"),
            F.col("populacao").cast("long").alias("populacao_siconfi"),
        )
        .groupBy("cod_municipio")
        .agg(
            F.max(F.when(F.col("conta") == "12 - Educação", F.col("valor"))).alias(
                "despesa_educacao_liquidada"
            ),
            F.max(F.when(F.col("conta") == "12.361 - Ensino Fundamental", F.col("valor"))).alias(
                "despesa_ensino_fundamental"
            ),
            F.max(F.when(F.col("conta") == "12.365 - Educação Infantil", F.col("valor"))).alias(
                "despesa_educacao_infantil"
            ),
            F.max(
                F.when(F.col("conta") == "12.366 - Educação de Jovens e Adultos", F.col("valor"))
            ).alias("despesa_eja"),
            F.max(F.when(F.col("conta") == "12.368 - Educação Básica", F.col("valor"))).alias(
                "despesa_educacao_basica"
            ),
            F.max("populacao_siconfi").alias("populacao_siconfi"),
        )
        .filter(F.col("despesa_educacao_liquidada").isNotNull())
    )

    tab_sic = f"{catalog}.{schema_silver}.siconfi_educacao_2024_ba"
    n_silver = salvar_silver(df_silver, tab_sic)
    n_uniq = spark.table(tab_sic).select("cod_municipio").distinct().count()
    print(f"[SILVER] {tab_sic}: {n_silver} linhas (cod_municipio únicos={n_uniq})")
    assert n_silver == n_uniq

    auditoria.append(
        {
            "fonte": "siconfi_dca_anexo_ie_2024_ba",
            "linhas_bronze": n_bronze,
            "descartadas_uf_ou_rodape": 0,
            "descartadas_rede_privada": 0,
            "linhas_silver": n_silver,
            "chaves_distintas_silver": n_uniq,
            "observacao": "Municípios BA com conta '12 - Educação' em 'Despesas Liquidadas' (DCA 2024)",
        }
    )


def executar_silver(catalog: str, schema_bronze: str, schema_silver: str) -> list[dict]:
    spark = get_spark()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_silver}")

    t0 = time.time()
    auditoria: list[dict] = []

    processar_ideb(spark, catalog, schema_bronze, schema_silver, auditoria)
    processar_tx_rend(spark, catalog, schema_bronze, schema_silver, auditoria)
    processar_censo_escola(spark, catalog, schema_bronze, schema_silver, auditoria)
    processar_censo_matricula(spark, catalog, schema_bronze, schema_silver, auditoria)
    processar_inse(spark, catalog, schema_bronze, schema_silver, auditoria)
    processar_ibge_municipios_e_indicadores(spark, catalog, schema_bronze, schema_silver, auditoria)
    processar_siconfi(spark, catalog, schema_bronze, schema_silver, auditoria)

    schema_aud = T.StructType(
        [
            T.StructField("fonte", T.StringType(), False),
            T.StructField("linhas_bronze", T.LongType(), False),
            T.StructField("descartadas_uf_ou_rodape", T.LongType(), False),
            T.StructField("descartadas_rede_privada", T.LongType(), False),
            T.StructField("linhas_silver", T.LongType(), False),
            T.StructField("chaves_distintas_silver", T.LongType(), False),
            T.StructField("observacao", T.StringType(), True),
        ]
    )
    df_aud = spark.createDataFrame(auditoria, schema=schema_aud)
    tab_aud = f"{catalog}.{schema_silver}.auditoria_reconciliacao"
    salvar_silver(df_aud, tab_aud)

    print(f"\n=== RECONCILIAÇÃO BRONZE -> SILVER ({time.time() - t0:.1f}s) ===")
    df_aud.show(truncate=False)
    return auditoria


def main() -> None:
    parser = argparse.ArgumentParser(description="Processamento da camada Silver no Databricks.")
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--schema-bronze", default="edu_ba_bronze")
    parser.add_argument("--schema-silver", default="edu_ba_silver")
    args, _ = parser.parse_known_args()

    auditoria = executar_silver(args.catalog, args.schema_bronze, args.schema_silver)

    resumo_dir = REPO_ROOT / "data" / "raw"
    if resumo_dir.exists():
        (resumo_dir / "resumo_silver.json").write_text(
            json.dumps(auditoria, ensure_ascii=False, indent=2), encoding="utf-8"
        )


if __name__ == "__main__":
    main()
