"""Teste 1 (obrigatório) — Testes das funções PySpark reais usadas pela Bronze, Silver e Gold.

Valida diretamente as funções importadas de `src.bronze.carregar_bronze` e
`src.silver.transformacoes` sobre mini-DataFrames PySpark, garantindo que qualquer
regressão no código de produção quebre este teste.
"""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.bronze.carregar_bronze import localizar_linha_cabecalho
from src.common.spark_session import get_spark
from src.silver.transformacoes import (
    calcular_investimento_municipal_spark,
    col_limpa_double_expr,
    col_limpa_int,
    col_limpa_str,
    col_padroniza_codigo,
    converter_ibge_6_para_7_spark,
    filtrar_uf_valida_spark,
    tratar_sidra_urbano_rural_spark,
)


@pytest.fixture(scope="session")
def spark():
    return get_spark()


class TestBronzeCabecalhoERodape:
    def test_localizar_linha_cabecalho_tecnico_real(self):
        amostra = [
            ["Ministério da Educação", None, None, None],
            ["INEP", None, None, None],
            ["Sigla UF", "Cod Mun", "Escola", "IDEB 2025"],
            ["SG_UF", "CO_MUNICIPIO", "ID_ESCOLA", "VL_OBSERVADO_2025"],
            ["BA", "2900108", "29211956", "5.8"],
        ]
        idx = localizar_linha_cabecalho(amostra, ["SG_UF", "CO_MUNICIPIO", "VL_OBSERVADO_2025"])
        assert idx == 3

    def test_localizar_linha_cabecalho_erro_quando_ausente(self):
        with pytest.raises(ValueError):
            localizar_linha_cabecalho([["A", "B"], ["1", "2"]], ["SG_UF", "CO_MUNICIPIO"])

    def test_filtrar_uf_valida_descarta_rodapes_e_filtra_ba(self, spark):
        schema = T.StructType(
            [T.StructField("SG_UF", T.StringType(), True), T.StructField("ID_ESCOLA", T.StringType(), True)]
        )
        df = spark.createDataFrame(
            [
                ("BA", "29211956"),
                (" ba ", "29211999"),
                ("SP", "35000001"),
                ("(1) Nota metodológica INEP", None),
                ("Fonte: INEP/MEC", None),
                (None, None),
            ],
            schema=schema,
        )
        res_validas = filtrar_uf_valida_spark(df).collect()
        assert len(res_validas) == 3

        res_ba = filtrar_uf_valida_spark(df, uf_alvo="BA").collect()
        assert sorted(r["ID_ESCOLA"] for r in res_ba) == ["29211956", "29211999"]


class TestMarcadoresAusentesSpark:
    def test_marcadores_viram_null_nunca_zero_e_zero_real_preservado(self, spark):
        schema = T.StructType([T.StructField("v", T.StringType(), True)])
        entradas = [
            ("-",), ("--",), ("...",), ("*",), ("ND",), ("N/D",), ("",), ("   ",), (None,),
            ("0",), ("0,0",), ("5.8",), ("5,8",), ("1.234,56",),
        ]
        df = spark.createDataFrame(entradas, schema=schema)
        res = (
            df.select(
                F.col("v").alias("orig"),
                col_limpa_str("v").alias("s"),
                col_limpa_double_expr(F.col("v")).alias("d"),
            )
            .collect()
        )
        # Primeiros 9 são marcadores ausentes -> estritamente None (nunca 0!)
        for row in res[:9]:
            assert row["s"] is None, f"Esperado None para {row['orig']!r}, obtido {row['s']!r}"
            assert row["d"] is None, f"Esperado None para {row['orig']!r}, obtido {row['d']!r}"

        # Zeros reais e decimais válidos
        assert res[9]["d"] == pytest.approx(0.0)
        assert res[10]["d"] == pytest.approx(0.0)
        assert res[11]["d"] == pytest.approx(5.8)
        assert res[12]["d"] == pytest.approx(5.8)
        assert res[13]["d"] == pytest.approx(1234.56)

    def test_col_limpa_int_trata_ponto_zero_e_marcadores(self, spark):
        schema = T.StructType([T.StructField("v", T.StringType(), True)])
        df = spark.createDataFrame([("120.0",), ("0",), ("-",), ("...",), (None,)], schema=schema)
        vals = [r["n"] for r in df.select(col_limpa_int("v").alias("n")).collect()]
        assert vals == [120, 0, None, None, None]


class TestChavesIBGEEscolaESidraSpark:
    def test_padroniza_codigo_preserva_zeros_a_esquerda(self, spark):
        schema = T.StructType(
            [T.StructField("id_esc", T.StringType(), True), T.StructField("cod_mun", T.StringType(), True)]
        )
        df = spark.createDataFrame(
            [("01234567", "0100015"), ("1234567.0", "2900108.0"), ("-", "...")],
            schema=schema,
        )
        rows = (
            df.select(
                col_padroniza_codigo("id_esc", 8).alias("id_pad"),
                col_padroniza_codigo("cod_mun", 7).alias("mun_pad"),
            )
            .collect()
        )
        assert rows[0]["id_pad"] == "01234567"
        assert rows[0]["mun_pad"] == "0100015"
        assert rows[1]["id_pad"] == "01234567"
        assert rows[1]["mun_pad"] == "2900108"
        assert rows[2]["id_pad"] is None
        assert rows[2]["mun_pad"] is None

    def test_converter_ibge_6_para_7_spark(self, spark):
        df_ind = spark.createDataFrame([("010001", 950.0), ("290010", 747.65), ("999999", 500.0)], ["localidade", "renda"])
        df_ref = spark.createDataFrame([("0100015",), ("2900108",)], ["cod_municipio"])
        res = {
            r["cod_municipio"]: r["renda"]
            for r in converter_ibge_6_para_7_spark(df_ind, df_ref).collect()
        }
        assert res == {"0100015": 950.0, "2900108": 747.65}

    def test_tratar_sidra_convencao_100_urbano_rural_zero(self, spark):
        df_sidra = spark.createDataFrame(
            [
                ("Município (Código)", "Situação do domicílio (Código)", "Valor"),
                ("2927408", "1", "100.00"),
                ("2927408", "2", "-"),
                ("2900108", "1", "45.50"),
                ("2900108", "2", "54.50"),
            ],
            ["D1C", "D4C", "V"],
        )
        res = {r["cod_municipio"]: (r["pct_pop_urbana_2022"], r["pct_pop_rural_2022"]) for r in tratar_sidra_urbano_rural_spark(df_sidra).collect()}
        assert res["2927408"] == (100.0, 0.0)
        assert res["2900108"] == (45.5, 54.5)


class TestInvestimentoMunicipalSpark:
    def test_soma_apenas_rede_municipal_trata_zero_e_sinaliza_suspeito(self, spark):
        schema_sic = T.StructType(
            [
                T.StructField("cod_municipio", T.StringType(), False),
                T.StructField("despesa_educacao_liquidada", T.DoubleType(), True),
                T.StructField("despesa_ensino_fundamental", T.DoubleType(), True),
            ]
        )
        df_sic = spark.createDataFrame(
            [
                ("2900108", 10_000_000.0, 7_000_000.0),  # Normal: 10.000/aluno
                ("2914109", 1_000_000.0, None),          # Suspeito: 1.000/aluno + EF ausente
                ("2900207", 5_000_000.0, 3_000_000.0),   # Sem matrículas municipais -> None (sem erro)
                ("2900306", None, None),                 # Despesa nula -> None
                ("2900405", -500.0, None),               # Despesa negativa -> None
            ],
            schema=schema_sic,
        )
        schema_mat = T.StructType(
            [
                T.StructField("cod_municipio", T.StringType(), False),
                T.StructField("tp_dependencia", T.StringType(), False),
                T.StructField("qt_mat_bas", T.IntegerType(), True),
            ]
        )
        df_mat = spark.createDataFrame(
            [
                ("2900108", "3", 600),
                ("2900108", "3", 400),
                ("2900108", "2", 5000),  # Estadual: ignorar no denominador municipal!
                ("2900108", "4", 2000),  # Privada: ignorar!
                ("2914109", "3", 1000),  # 1.000.000 / 1.000 = 1.000 (< 3.000 -> suspeito!)
                ("2900207", "2", 300),   # Só estadual -> mat_municipal = 0 -> investimento = None
                ("2900306", "3", 250),
                ("2900405", "3", 250),
            ],
            schema=schema_mat,
        )

        rows = {
            r["cod_municipio"]: r
            for r in calcular_investimento_municipal_spark(df_sic, df_mat).collect()
        }

        assert rows["2900108"]["total_matriculas_rede_municipal"] == 1000
        assert rows["2900108"]["investimento_por_aluno_municipal"] == pytest.approx(10_000.0)
        assert rows["2900108"]["flag_investimento_suspeito"] is False

        assert rows["2914109"]["investimento_por_aluno_municipal"] == pytest.approx(1_000.0)
        assert rows["2914109"]["flag_investimento_suspeito"] is True
        assert rows["2914109"]["motivo_investimento_suspeito"] is not None

        assert rows["2900207"]["investimento_por_aluno_municipal"] is None
        assert rows["2900207"]["flag_investimento_suspeito"] is False
        assert rows["2900306"]["investimento_por_aluno_municipal"] is None
        assert rows["2900405"]["investimento_por_aluno_municipal"] is None
