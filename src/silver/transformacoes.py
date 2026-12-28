"""Funções PySpark compartilhadas de limpeza, padronização de chaves e cálculos (Silver e Gold).

Este módulo concentra as regras reais executadas pelo pipeline no Databricks para que
os testes automatizados em `tests/test_transformacoes.py` validem exatamente o código
que roda em produção.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Marcadores oficiais de valor ausente encontrados nas bases do INEP e IBGE
MARCADORES_AUSENTES: frozenset[str] = frozenset(
    {"-", "--", "---", "...", "*", "**", "ND", "N/D", "NA", "N/A", ""}
)
MARCADORES_LISTA: list[str] = sorted(MARCADORES_AUSENTES)

UFS_VALIDAS: frozenset[str] = frozenset(
    {
        "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO",
        "MA", "MG", "MS", "MT", "PA", "PB", "PE", "PI", "PR",
        "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO",
    }
)

# Limiares de alerta para detecção de prováveis declarações incompletas/atípicas no SICONFI
LIMITE_MIN_INVESTIMENTO_ALUNO_BRL: float = 3000.0
LIMITE_MAX_INVESTIMENTO_ALUNO_BRL: float = 35000.0


def col_limpa_str(col_name: str) -> Column:
    """Converte marcadores ausentes ('-', '--', '...', '*', 'ND', '') em NULL e aplica trim."""
    c = F.trim(F.col(col_name).cast("string"))
    return F.when(c.isNull() | F.upper(c).isin(MARCADORES_LISTA), F.lit(None).cast("string")).otherwise(c)


def col_limpa_double_expr(col_expr: Column) -> Column:
    """Converte expressão textual com marcadores ausentes e ponto/vírgula decimal em double (NULL se ausente)."""
    c = F.trim(col_expr.cast("string"))
    s = F.when(c.isNull() | F.upper(c).isin(MARCADORES_LISTA), F.lit(None).cast("string")).otherwise(c)
    normalizado = F.when(
        s.contains(",") & s.contains("."),
        F.regexp_replace(F.regexp_replace(s, r"\.", ""), ",", "."),
    ).otherwise(F.regexp_replace(s, ",", "."))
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


def filtrar_uf_valida_spark(df: DataFrame, col_uf: str = "SG_UF", uf_alvo: str | None = None) -> DataFrame:
    """Descarta linhas de rodapé sem UF válida (27 UFs do Brasil) e opcionalmente filtra uma UF específica."""
    uf_norm = F.upper(F.trim(F.col(col_uf).cast("string")))
    if uf_alvo is not None:
        return df.filter(uf_norm == uf_alvo.upper())
    return df.filter(uf_norm.isin(sorted(UFS_VALIDAS)))


def converter_ibge_6_para_7_spark(
    df_indicador: DataFrame,
    df_municipios_ref: DataFrame,
    col_localidade_6: str = "localidade",
) -> DataFrame:
    """Padroniza código IBGE de 6 dígitos (preservando zeros à esquerda) e converte para 7 dígitos via tabela de municípios."""
    df_ind_pad = df_indicador.withColumn(
        "cod_municipio_6", col_padroniza_codigo(col_localidade_6, 6)
    )
    df_ref = df_municipios_ref.select(
        col_padroniza_codigo("cod_municipio", 7).alias("cod_municipio"),
        F.substring(col_padroniza_codigo("cod_municipio", 7), 1, 6).alias("cod_municipio_6"),
    ).dropDuplicates(["cod_municipio_6"])
    return df_ind_pad.join(df_ref, on="cod_municipio_6", how="inner")


def tratar_sidra_urbano_rural_spark(df_sidra_bronze: DataFrame) -> DataFrame:
    """Descarta linha de cabeçalho da SIDRA Tabela 9923, pivota Urbana/Rural e aplica convenção IBGE (100% + '-' -> 0%)."""
    df_dados = df_sidra_bronze.filter(F.col("D4C").isin("1", "2"))
    return (
        df_dados.select(
            col_padroniza_codigo("D1C", 7).alias("cod_municipio"),
            F.col("D4C").alias("situacao_cod"),
            col_limpa_double_expr(F.col("V")).alias("pct"),
        )
        .groupBy("cod_municipio")
        .agg(
            F.max(F.when(F.col("situacao_cod") == "1", F.col("pct"))).alias("pct_pop_urbana_2022"),
            F.max(F.when(F.col("situacao_cod") == "2", F.col("pct"))).alias("pct_pop_rural_2022"),
        )
        # Convenção IBGE SIDRA: '-' indica zero absoluto quando a parcela complementar já soma 100,0%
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


def calcular_investimento_municipal_spark(
    df_municipios_siconfi: DataFrame,
    df_matriculas: DataFrame,
) -> DataFrame:
    """Agrega matrículas EXCLUSIVAMENTE da rede municipal (tp_dependencia = '3'), calcula
    investimento_por_aluno_municipal de forma segura (sem divisão por zero) e sinaliza outliers suspeitos.
    """
    mat_mun = df_matriculas.groupBy(col_padroniza_codigo("cod_municipio", 7).alias("cod_municipio")).agg(
        F.sum(F.when(F.trim(F.col("tp_dependencia")) == "3", F.col("qt_mat_bas")).otherwise(F.lit(0))).alias(
            "total_matriculas_rede_municipal"
        ),
        F.sum("qt_mat_bas").alias("total_matriculas_rede_publica"),
    )

    df_joined = df_municipios_siconfi.join(mat_mun, on="cod_municipio", how="left")

    inv_col = F.when(
        F.col("despesa_educacao_liquidada").isNotNull()
        & (F.col("despesa_educacao_liquidada") > 0)
        & F.col("total_matriculas_rede_municipal").isNotNull()
        & (F.col("total_matriculas_rede_municipal") > 0),
        F.col("despesa_educacao_liquidada") / F.col("total_matriculas_rede_municipal"),
    ).otherwise(F.lit(None).cast("double"))

    df_calc = df_joined.withColumn("investimento_por_aluno_municipal", inv_col)

    tem_subfuncao_ef = "despesa_ensino_fundamental" in df_calc.columns
    cond_baixo = F.col("investimento_por_aluno_municipal") < F.lit(LIMITE_MIN_INVESTIMENTO_ALUNO_BRL)
    cond_alto = F.col("investimento_por_aluno_municipal") > F.lit(LIMITE_MAX_INVESTIMENTO_ALUNO_BRL)

    if tem_subfuncao_ef:
        cond_sem_ef = (
            F.col("investimento_por_aluno_municipal").isNotNull()
            & F.col("despesa_ensino_fundamental").isNull()
            & cond_baixo
        )
        motivo_col = (
            F.when(cond_sem_ef, F.lit("Valor < R$ 3.000/aluno e subfunção 12.361 (Ensino Fundamental) ausente no SICONFI"))
            .when(cond_baixo, F.lit("Valor atipicamente baixo (< R$ 3.000/aluno/ano) — possível declaração parcial no SICONFI"))
            .when(cond_alto, F.lit("Valor atipicamente alto (> R$ 35.000/aluno/ano) — verificar arrecadação/declaração"))
            .otherwise(F.lit(None).cast("string"))
        )
    else:
        motivo_col = (
            F.when(cond_baixo, F.lit("Valor atipicamente baixo (< R$ 3.000/aluno/ano) — possível declaração parcial no SICONFI"))
            .when(cond_alto, F.lit("Valor atipicamente alto (> R$ 35.000/aluno/ano) — verificar arrecadação/declaração"))
            .otherwise(F.lit(None).cast("string"))
        )

    return df_calc.withColumn(
        "flag_investimento_suspeito",
        F.coalesce(cond_baixo | cond_alto, F.lit(False)),
    ).withColumn("motivo_investimento_suspeito", motivo_col)
