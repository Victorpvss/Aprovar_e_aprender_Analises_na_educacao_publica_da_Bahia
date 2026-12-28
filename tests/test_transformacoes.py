"""Teste 1 (obrigatório) — Testes unitários das funções de limpeza e cálculo via pytest."""

from __future__ import annotations

import math
import pandas as pd
import pytest

from src.silver.transformacoes import (
    calcular_investimento_municipal_tabela,
    calcular_investimento_por_aluno_municipal,
    cod_municipio_7_para_6,
    converter_cod_6_para_7,
    extrair_tabela_ideb_sem_rodape,
    limpar_para_float,
    limpar_valor_ausente,
    localizar_cabecalho_ideb,
    padronizar_cod_municipio_7,
    padronizar_id_escola,
)


class TestMarcadoresAusentes:
    @pytest.mark.parametrize("marcador", ["-", "--", "...", "*", "ND", "N/D", "", "   ", None, float("nan")])
    def test_marcadores_viram_none_nunca_zero(self, marcador):
        assert limpar_valor_ausente(marcador) is None
        assert limpar_para_float(marcador) is None

    def test_zero_real_nao_vira_none(self):
        assert limpar_valor_ausente("0") == "0"
        assert limpar_para_float("0") == 0.0
        assert limpar_para_float("0,0") == 0.0
        assert limpar_para_float(0) == 0.0

    def test_numeros_validos_ponto_e_virgula(self):
        assert limpar_para_float("5.8") == pytest.approx(5.8)
        assert limpar_para_float("5,8") == pytest.approx(5.8)
        assert limpar_para_float("1.234,56") == pytest.approx(1234.56)


class TestCabecalhoERodapeIdeb:
    def test_localiza_cabecalho_tecnico_e_descarta_rodape(self):
        # Simula planilha bruta do Ideb com linhas de título no topo e notas de rodapé no fim
        linhas = [
            ["Ministério da Educação", None, None, None, None],
            ["INEP", None, None, None, None],
            [None, None, None, None, None],
            ["Sigla da UF", "Código Município", "Escola", "Rede", "IDEB 2025"],
            ["SG_UF", "CO_MUNICIPIO", "ID_ESCOLA", "REDE", "VL_OBSERVADO_2025"],
            ["BA", "2900108", "29211956", "Municipal", "5.8"],
            ["BA", "2900108", "29212111", "Municipal", "-"],
            [None, None, None, None, None],
            ["(1) Ver Nota informativa do Ideb de 2021...", None, None, None, None],
            ["Fonte: INEP/MEC", None, None, None, None],
        ]
        df_bruto = pd.DataFrame(linhas)

        assert localizar_cabecalho_ideb(df_bruto) == 4

        df_limpo = extrair_tabela_ideb_sem_rodape(df_bruto)
        assert list(df_limpo.columns) == ["SG_UF", "CO_MUNICIPIO", "ID_ESCOLA", "REDE", "VL_OBSERVADO_2025"]
        assert len(df_limpo) == 2
        assert df_limpo["ID_ESCOLA"].tolist() == ["29211956", "29212111"]
        # Verifica que o '-' permanece tratável como None (nunca zero)
        assert limpar_para_float(df_limpo.loc[1, "VL_OBSERVADO_2025"]) is None

    def test_erro_se_cabecalho_ausente(self):
        df_invalido = pd.DataFrame([["A", "B"], ["1", "2"]])
        with pytest.raises(ValueError):
            localizar_cabecalho_ideb(df_invalido)


class TestPadronizacaoChavesIBGEEscola:
    def test_id_escola_preserva_zeros_a_esquerda_e_remove_ponto_zero(self):
        assert padronizar_id_escola("01234567") == "01234567"
        assert padronizar_id_escola(1234567) == "01234567"
        assert padronizar_id_escola("29211956.0") == "29211956"
        assert padronizar_id_escola("-") is None

    def test_conversao_ibge_7_e_6_digitos_preserva_zeros(self):
        # Inclui um código hipotético com zero à esquerda e códigos reais da Bahia
        mapa = {
            "290010": "2900108",
            "292740": "2927408",
            "010001": "0100015",
        }
        assert padronizar_cod_municipio_7("0100015") == "0100015"
        assert padronizar_cod_municipio_7("2900108.0") == "2900108"
        assert cod_municipio_7_para_6("2900108") == "290010"
        assert cod_municipio_7_para_6("0100015") == "010001"
        assert converter_cod_6_para_7("290010", mapa) == "2900108"
        assert converter_cod_6_para_7("010001", mapa) == "0100015"
        assert converter_cod_6_para_7(10001, mapa) == "0100015"
        assert converter_cod_6_para_7("999999", mapa) is None


class TestInvestimentoPorAlunoMunicipal:
    def test_calculo_basico_e_protecao_divisao_zero_e_nulos(self):
        assert calcular_investimento_por_aluno_municipal(1_000_000, 100) == pytest.approx(10_000.0)
        assert calcular_investimento_por_aluno_municipal(1_000_000, 0) is None
        assert calcular_investimento_por_aluno_municipal(1_000_000, None) is None
        assert calcular_investimento_por_aluno_municipal(None, 100) is None
        assert calcular_investimento_por_aluno_municipal("-", 100) is None
        assert calcular_investimento_por_aluno_municipal(-500, 100) is None
        assert calcular_investimento_por_aluno_municipal(0, 100) is None

    def test_soma_apenas_matriculas_da_rede_municipal(self):
        df_siconfi = pd.DataFrame(
            [
                {"cod_municipio": "2900108", "despesa_educacao_liquidada": 10_000_000.0},
                {"cod_municipio": "2900207", "despesa_educacao_liquidada": 5_000_000.0},
                {"cod_municipio": "2900306", "despesa_educacao_liquidada": None},
            ]
        )
        # Inclui escolas municipais ('3'), estaduais ('2'), federais ('1') e privadas ('4')
        df_matriculas = pd.DataFrame(
            [
                {"cod_municipio": "2900108", "tp_dependencia": "3", "qt_mat_bas": 600},
                {"cod_municipio": "2900108", "tp_dependencia": "3", "qt_mat_bas": 400},
                {"cod_municipio": "2900108", "tp_dependencia": "2", "qt_mat_bas": 5000},  # Estadual (ignorar!)
                {"cod_municipio": "2900108", "tp_dependencia": "4", "qt_mat_bas": 2000},  # Privada (ignorar!)
                {"cod_municipio": "2900207", "tp_dependencia": "2", "qt_mat_bas": 300},   # Sem municipal -> None
                {"cod_municipio": "2900306", "tp_dependencia": "3", "qt_mat_bas": 250},   # Despesa nula -> None
            ]
        )

        res = calcular_investimento_municipal_tabela(df_siconfi, df_matriculas).set_index("cod_municipio")
        # 10.000.000 / (600 + 400) = 10.000 (ignorou os 5000 estaduais e 2000 privados!)
        assert res.loc["2900108", "total_matriculas_rede_municipal"] == pytest.approx(1000.0)
        assert res.loc["2900108", "investimento_por_aluno_municipal"] == pytest.approx(10_000.0)
        # Sem matrículas municipais -> NaN/None sem erro
        assert math.isnan(res.loc["2900207", "investimento_por_aluno_municipal"])
        # Despesa nula -> NaN/None sem erro
        assert math.isnan(res.loc["2900306", "investimento_por_aluno_municipal"])
