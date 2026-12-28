"""Funções puras de limpeza, padronização de chaves e cálculos da camada Silver."""

from __future__ import annotations

import math
from typing import Any, Mapping, Sequence

import pandas as pd

# Marcadores oficiais de valor ausente encontrados nas bases do INEP e IBGE
MARCADORES_AUSENTES: frozenset[str] = frozenset(
    {"-", "--", "---", "...", "*", "**", "ND", "N/D", "NA", "N/A", ""}
)

UFS_VALIDAS: frozenset[str] = frozenset(
    {
        "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO",
        "MA", "MG", "MS", "MT", "PA", "PB", "PE", "PI", "PR",
        "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO",
    }
)


def limpar_valor_ausente(valor: Any) -> str | None:
    """Converte marcadores de ausência ('-', '--', '...', '*', 'ND', '') em None (nunca em 0)."""
    if valor is None:
        return None
    if isinstance(valor, float) and math.isnan(valor):
        return None
    texto = str(valor).strip()
    if texto.upper() in MARCADORES_AUSENTES:
        return None
    return texto


def limpar_para_float(valor: Any) -> float | None:
    """Limpa marcadores ausentes e converte texto numérico (com ponto ou vírgula) em float."""
    texto = limpar_valor_ausente(valor)
    if texto is None:
        return None
    # Trata separador decimal brasileiro (vírgula) mantendo ponto decimal padrão
    if "," in texto and "." not in texto:
        texto = texto.replace(",", ".")
    elif "," in texto and "." in texto:
        texto = texto.replace(".", "").replace(",", ".")
    try:
        num = float(texto)
        return None if math.isnan(num) else num
    except ValueError:
        return None


def padronizar_codigo_texto(valor: Any, largura: int) -> str | None:
    """Padroniza código identificador (ID_ESCOLA ou CO_MUNICIPIO) como texto preservando zeros à esquerda."""
    texto = limpar_valor_ausente(valor)
    if texto is None:
        return None
    # Remove sufixo '.0' típico de colunas lidas como float do Excel
    if texto.endswith(".0") and texto[:-2].isdigit():
        texto = texto[:-2]
    if texto.isdigit():
        return texto.zfill(largura)
    return texto


def padronizar_id_escola(valor: Any) -> str | None:
    """Padroniza código INEP da escola (8 dígitos como texto, preservando zeros à esquerda)."""
    return padronizar_codigo_texto(valor, largura=8)


def padronizar_cod_municipio_7(valor: Any) -> str | None:
    """Padroniza código IBGE municipal de 7 dígitos como texto, preservando zeros à esquerda."""
    return padronizar_codigo_texto(valor, largura=7)


def cod_municipio_7_para_6(cod_7: Any) -> str | None:
    """Extrai o código IBGE de 6 dígitos (sem dígito verificador) preservando zeros à esquerda."""
    pad = padronizar_cod_municipio_7(cod_7)
    if pad is None or len(pad) != 7:
        return None
    return pad[:6]


def converter_cod_6_para_7(cod_6: Any, mapa_6_para_7: Mapping[str, str]) -> str | None:
    """Converte código IBGE de 6 dígitos de volta para 7 dígitos usando o mapa oficial de municípios."""
    pad6 = padronizar_codigo_texto(cod_6, largura=6)
    if pad6 is None:
        return None
    return mapa_6_para_7.get(pad6)


def localizar_cabecalho_ideb(
    df_bruto: pd.DataFrame,
    marcadores_obrigatorios: Sequence[str] = ("SG_UF", "CO_MUNICIPIO"),
    prefixo_observado: str = "VL_OBSERVADO_",
) -> int:
    """Localiza o índice (0-based) da linha do cabeçalho técnico em uma planilha bruta do Ideb."""
    for idx, row in df_bruto.iterrows():
        valores = {str(v).strip() for v in row.tolist() if pd.notna(v)}
        tem_obrigatorios = all(m in valores for m in marcadores_obrigatorios)
        tem_observado = any(v.startswith(prefixo_observado) for v in valores)
        if tem_obrigatorios and tem_observado:
            return int(idx)
    raise ValueError(
        f"Cabeçalho técnico do Ideb não encontrado (esperado {marcadores_obrigatorios} e {prefixo_observado}*)."
    )


def extrair_tabela_ideb_sem_rodape(
    df_bruto: pd.DataFrame,
    ufs_validas: frozenset[str] = UFS_VALIDAS,
) -> pd.DataFrame:
    """Promove o cabeçalho técnico da planilha do Ideb e descarta linhas de rodapé sem UF válida."""
    header_idx = localizar_cabecalho_ideb(df_bruto)
    colunas = [str(c).strip() if pd.notna(c) else "" for c in df_bruto.iloc[header_idx].tolist()]
    colunas_validas = [i for i, c in enumerate(colunas) if c != ""]

    df_dados = df_bruto.iloc[header_idx + 1 :, colunas_validas].copy()
    df_dados.columns = [colunas[i] for i in colunas_validas]

    df_dados["SG_UF"] = df_dados["SG_UF"].apply(
        lambda v: str(v).strip().upper() if limpar_valor_ausente(v) is not None else None
    )
    df_limpo = df_dados[df_dados["SG_UF"].isin(ufs_validas)].reset_index(drop=True)
    return df_limpo


def calcular_investimento_por_aluno_municipal(
    despesa_educacao_liquidada: Any,
    total_matriculas_rede_municipal: Any,
) -> float | None:
    """Calcula despesa / matrículas municipais tratando divisão por zero, nulos e valores <= 0 sem erro."""
    despesa = limpar_para_float(despesa_educacao_liquidada)
    matriculas = limpar_para_float(total_matriculas_rede_municipal)
    if despesa is None or matriculas is None:
        return None
    if despesa <= 0 or matriculas <= 0:
        return None
    return despesa / matriculas


def calcular_investimento_municipal_tabela(
    df_siconfi: pd.DataFrame,
    df_matriculas: pd.DataFrame,
) -> pd.DataFrame:
    """Agrega matrículas exclusivamente da rede municipal (tp_dependencia == '3' ou rede == 'Municipal')
    e calcula investimento_por_aluno_municipal por município."""
    mat = df_matriculas.copy()
    mat["cod_municipio"] = mat["cod_municipio"].apply(padronizar_cod_municipio_7)
    mat["qt_mat_bas"] = mat["qt_mat_bas"].apply(limpar_para_float)

    if "tp_dependencia" in mat.columns:
        filtro_mun = mat["tp_dependencia"].astype(str).str.strip() == "3"
    elif "rede" in mat.columns:
        filtro_mun = mat["rede"].astype(str).str.strip().str.lower() == "municipal"
    else:
        raise ValueError("DataFrame de matrículas precisa da coluna 'tp_dependencia' ou 'rede'.")

    mat_municipal = (
        mat[filtro_mun]
        .groupby("cod_municipio", as_index=False)["qt_mat_bas"]
        .sum(min_count=1)
        .rename(columns={"qt_mat_bas": "total_matriculas_rede_municipal"})
    )

    sic = df_siconfi.copy()
    sic["cod_municipio"] = sic["cod_municipio"].apply(padronizar_cod_municipio_7)
    sic["despesa_educacao_liquidada"] = sic["despesa_educacao_liquidada"].apply(limpar_para_float)

    merged = sic.merge(mat_municipal, on="cod_municipio", how="left")
    merged["investimento_por_aluno_municipal"] = [
        calcular_investimento_por_aluno_municipal(d, m)
        for d, m in zip(
            merged["despesa_educacao_liquidada"], merged["total_matriculas_rede_municipal"]
        )
    ]
    return merged
