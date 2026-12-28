"""Fase 5 — Análise estatística das 6 perguntas da SPEC e geração de gráficos em docs/imagens/."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
from scipy import stats
from sklearn.linear_model import LinearRegression
from sklearn.metrics import r2_score

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.common.spark_session import get_spark  # noqa: E402

IMG_DIR = REPO_ROOT / "docs" / "imagens"
IMG_DIR.mkdir(parents=True, exist_ok=True)

ETAPAS_ORDEM = ["anos_iniciais", "anos_finais", "ensino_medio"]
ETAPAS_LABEL = {
    "anos_iniciais": "Anos Iniciais (1º–5º)",
    "anos_finais": "Anos Finais (6º–9º)",
    "ensino_medio": "Ensino Médio",
}
CORES_ETAPA = {
    "anos_iniciais": "#1B6CA8",
    "anos_finais": "#E07A5F",
    "ensino_medio": "#3D405B",
}

RODAPE_FONTES = (
    "Fontes: INEP (Ideb/Saeb e Censo Escolar 2025; INSE 2023), IBGE (Censo 2022) e Tesouro Nacional (SICONFI 2024). "
    "Rede pública da Bahia."
)

sns.set_theme(style="whitegrid", font_scale=1.0)
plt.rcParams["figure.dpi"] = 160
plt.rcParams["savefig.dpi"] = 160
plt.rcParams["axes.titleweight"] = "bold"


def normalizar_nome_regiao(serie: pd.Series) -> pd.Series:
    """Corrige o caractere '¿' vindo da API do IBGE em 'Ilhéus ¿ Itabuna' para hífen legível."""
    return serie.astype(str).str.replace(" ¿ ", " - ", regex=False).str.replace("¿", "-", regex=False)


def carregar_dados_gold(catalog: str = "workspace", schema_gold: str = "edu_ba_gold") -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    spark = get_spark()
    df_fato_2025 = spark.table(f"{catalog}.{schema_gold}.fato_desempenho").filter("ano = 2025").toPandas()
    df_esc = spark.table(f"{catalog}.{schema_gold}.dim_escola").toPandas()
    df_mun = spark.table(f"{catalog}.{schema_gold}.dim_municipio").toPandas()
    df_mun["regiao_intermediaria"] = normalizar_nome_regiao(df_mun["regiao_intermediaria"])
    df_mun["regiao_imediata"] = normalizar_nome_regiao(df_mun["regiao_imediata"])
    df_serie = (
        spark.table(f"{catalog}.{schema_gold}.fato_desempenho")
        .filter("ideb IS NOT NULL")
        .groupBy("ano", "etapa")
        .agg({"ideb": "avg", "nota_saeb": "avg", "taxa_aprovacao": "avg", "id_escola": "count"})
        .toPandas()
        .rename(
            columns={
                "avg(ideb)": "media_ideb",
                "avg(nota_saeb)": "media_saeb",
                "avg(taxa_aprovacao)": "media_aprovacao",
                "count(id_escola)": "n_escolas",
            }
        )
        .sort_values(["etapa", "ano"])
    )
    return df_fato_2025, df_esc, df_mun, df_serie


def resumo_descritivo(serie: pd.Series) -> dict:
    s = serie.dropna()
    if len(s) == 0:
        return {"n": 0}
    q1, med, q3 = np.percentile(s, [25, 50, 75])
    p10, p90 = np.percentile(s, [10, 90])
    return {
        "n": int(len(s)),
        "media": round(float(s.mean()), 3),
        "mediana": round(float(med), 3),
        "desvio_padrao": round(float(s.std(ddof=1)), 3),
        "q1": round(float(q1), 3),
        "q3": round(float(q3), 3),
        "iqr": round(float(q3 - q1), 3),
        "p10": round(float(p10), 3),
        "p90": round(float(p90), 3),
        "min": round(float(s.min()), 3),
        "max": round(float(s.max()), 3),
    }


def analisar_pergunta_1(df_base: pd.DataFrame, df_esc: pd.DataFrame, df_mun: pd.DataFrame) -> dict:
    """P1: Estatística descritiva e variação entre regiões, municípios e escolas + % sem nota divulgada."""
    col_mat_etapa = {
        "anos_iniciais": "qt_mat_fund_ai",
        "anos_finais": "qt_mat_fund_af",
        "ensino_medio": "qt_mat_med",
    }
    esc_ativas = df_esc[(df_esc["tem_censo_2025"] == True) & (df_esc["situacao_funcionamento"] == "Em Atividade")]

    res = {"por_etapa": {}, "regioes_intermediarias": {}}

    for etapa in ETAPAS_ORDEM:
        sub = df_base[df_base["etapa"] == etapa]
        com_ideb = sub[sub["ideb"].notna()]
        com_saeb = sub[sub["nota_saeb"].notna()]

        # Escolas públicas ativas com matrícula nessa etapa no Censo 2025
        col_m = col_mat_etapa[etapa]
        eligiveis = esc_ativas[esc_ativas[col_m].fillna(0) > 0]
        n_eligiveis = int(eligiveis["id_escola"].nunique())
        n_com_ideb = int(com_ideb["id_escola"].nunique())
        pct_sem_nota = round(100.0 * max(n_eligiveis - n_com_ideb, 0) / max(n_eligiveis, 1), 2)

        mun_com_ideb = int(com_ideb["cod_municipio"].nunique())
        pct_mun_sem_nota = round(100.0 * (417 - mun_com_ideb) / 417.0, 2)

        # Agregação municipal (média das escolas avaliadas por município)
        mun_agg = com_saeb.groupby("cod_municipio").agg(
            media_saeb=("nota_saeb", "mean"),
            media_ideb=("ideb", "mean"),
            n_escolas=("id_escola", "nunique"),
        )

        # Agregação nas 10 regiões intermediárias
        reg_agg = (
            com_saeb.groupby("regiao_intermediaria")
            .agg(
                n_escolas=("id_escola", "nunique"),
                n_municipios=("cod_municipio", "nunique"),
                media_saeb=("nota_saeb", "mean"),
                mediana_saeb=("nota_saeb", "median"),
                media_ideb=("ideb", "mean"),
                mediana_ideb=("ideb", "median"),
                media_aprov=("taxa_aprovacao", "mean"),
            )
            .reset_index()
            .sort_values("media_saeb", ascending=False)
        )

        res["por_etapa"][etapa] = {
            "escolas_ativas_com_matricula_censo_2025": n_eligiveis,
            "escolas_com_ideb_2025": n_com_ideb,
            "pct_escolas_sem_nota_divulgada": pct_sem_nota,
            "municipios_com_ideb_2025": mun_com_ideb,
            "municipios_sem_ideb_2025": 417 - mun_com_ideb,
            "pct_municipios_sem_nota_divulgada": pct_mun_sem_nota,
            "ideb_escolas": resumo_descritivo(com_ideb["ideb"]),
            "saeb_escolas": resumo_descritivo(com_saeb["nota_saeb"]),
            "aprovacao_escolas": resumo_descritivo(sub["taxa_aprovacao"]),
            "saeb_municipios": resumo_descritivo(mun_agg["media_saeb"]),
            "ideb_municipios": resumo_descritivo(mun_agg["media_ideb"]),
        }
        res["regioes_intermediarias"][etapa] = reg_agg.round(3).to_dict(orient="records")

    # Gráfico 1: Nota Saeb 2025 nas 10 regiões intermediárias por etapa
    fig, axes = plt.subplots(1, 3, figsize=(17, 6.2), sharey=False)
    for ax, etapa in zip(axes, ETAPAS_ORDEM):
        df_r = pd.DataFrame(res["regioes_intermediarias"][etapa]).sort_values("media_saeb", ascending=True)
        bars = ax.barh(
            df_r["regiao_intermediaria"],
            df_r["media_saeb"],
            color=CORES_ETAPA[etapa],
            alpha=0.88,
            edgecolor="white",
        )
        media_ba = res["por_etapa"][etapa]["saeb_escolas"]["media"]
        ax.axvline(media_ba, color="#222222", linestyle="--", linewidth=1.2, label=f"Média BA ({media_ba:.2f})")
        for bar, (_, row) in zip(bars, df_r.iterrows()):
            ax.text(
                bar.get_width() + 0.05,
                bar.get_y() + bar.get_height() / 2,
                f"{row['media_saeb']:.2f} (n={int(row['n_escolas'])})",
                va="center",
                fontsize=8.2,
                color="#222222",
            )
        ax.set_title(f"{ETAPAS_LABEL[etapa]}\n(n={res['por_etapa'][etapa]['saeb_escolas']['n']} escolas)")
        ax.set_xlabel("Nota Média Padronizada Saeb 2025 (0 a 10)")
        ax.set_xlim(0, max(df_r["media_saeb"].max() + 2.3, 7.8))
        ax.legend(loc="lower right", fontsize=8.5)
        ax.grid(axis="y", visible=False)

    fig.suptitle(
        "Desempenho no Saeb 2025 nas 10 Regiões Intermediárias da Bahia (Rede Pública)",
        fontsize=13.5,
        fontweight="bold",
        y=0.98,
    )
    fig.text(0.5, 0.01, RODAPE_FONTES, ha="center", fontsize=8.5, color="#555555")
    plt.tight_layout(rect=[0, 0.04, 1, 0.93])
    fig.savefig(IMG_DIR / "01_desempenho_regioes_intermediarias.png")
    plt.close(fig)

    return res


def analisar_pergunta_2(df_base: pd.DataFrame) -> dict:
    """P2: Relação entre Taxa de Aprovação e Nota no Saeb 2025 (sem usar Aprovação x Ideb)."""
    res = {}
    fig, axes = plt.subplots(1, 3, figsize=(16.5, 5.4))

    for ax, etapa in zip(axes, ETAPAS_ORDEM):
        sub = df_base[(df_base["etapa"] == etapa) & df_base["taxa_aprovacao"].notna() & df_base["nota_saeb"].notna()]
        r_p, p_p = stats.pearsonr(sub["taxa_aprovacao"], sub["nota_saeb"])
        r_s, p_s = stats.spearmanr(sub["taxa_aprovacao"], sub["nota_saeb"])

        med_saeb = float(sub["nota_saeb"].median())
        alta_aprov = sub[sub["taxa_aprovacao"] >= 95.0]
        alta_aprov_baixo_saeb = alta_aprov[alta_aprov["nota_saeb"] < med_saeb]

        res[etapa] = {
            "n_escolas": int(len(sub)),
            "pearson_r": round(float(r_p), 4),
            "pearson_p": float(p_p),
            "spearman_rho": round(float(r_s), 4),
            "spearman_p": float(p_s),
            "mediana_saeb": round(med_saeb, 3),
            "qtd_aprov_ge_95": int(len(alta_aprov)),
            "pct_aprov_ge_95": round(100.0 * len(alta_aprov) / len(sub), 2),
            "qtd_aprov_ge_95_e_saeb_abaixo_mediana": int(len(alta_aprov_baixo_saeb)),
            "pct_das_aprov_ge_95_com_saeb_abaixo_mediana": round(
                100.0 * len(alta_aprov_baixo_saeb) / max(len(alta_aprov), 1), 2
            ),
        }

        ax.scatter(
            sub["taxa_aprovacao"],
            sub["nota_saeb"],
            alpha=0.28,
            s=18,
            color=CORES_ETAPA[etapa],
            edgecolors="none",
        )
        # Linha de tendência linear apenas ilustrativa
        m, b = np.polyfit(sub["taxa_aprovacao"], sub["nota_saeb"], 1)
        xs = np.linspace(sub["taxa_aprovacao"].min(), 100.0, 100)
        ax.plot(xs, m * xs + b, color="#111111", linewidth=1.8, linestyle="-")
        ax.axhline(med_saeb, color="#888888", linestyle=":", linewidth=1.1)
        ax.axvline(95.0, color="#888888", linestyle=":", linewidth=1.1)

        ax.set_title(
            f"{ETAPAS_LABEL[etapa]}\n"
            f"n={len(sub)} | r={r_p:.2f} | ρ={r_s:.2f} | Aprov≥95%<Med: {res[etapa]['pct_das_aprov_ge_95_com_saeb_abaixo_mediana']:.1f}% (ref. acaso: 50%)",
            fontsize=9.2,
        )
        ax.set_xlabel("Taxa de Aprovação 2025 (%)")
        ax.set_ylabel("Nota Padronizada Saeb 2025 (0–10)" if etapa == "anos_iniciais" else "")
        ax.set_xlim(50, 101.5)
        ax.set_ylim(2.0, 9.8)

    fig.suptitle(
        "Aprovar é aprender? Relação entre Taxa de Aprovação e Nota no Saeb 2025 (Escolas Públicas da BA)",
        fontsize=13,
        fontweight="bold",
        y=0.98,
    )
    fig.text(0.5, 0.01, RODAPE_FONTES, ha="center", fontsize=8.5, color="#555555")
    plt.tight_layout(rect=[0, 0.04, 1, 0.92])
    fig.savefig(IMG_DIR / "02_aprovacao_vs_saeb_por_etapa.png")
    plt.close(fig)
    return res


def analisar_pergunta_3(df_base: pd.DataFrame) -> dict:
    """P3: Variação de desempenho entre escolas com nível socioeconômico parecido (INSE 2023)."""
    res = {}
    niveis_ordem = ["Nível II", "Nível III", "Nível IV", "Nível V+"]

    fig, axes = plt.subplots(1, 3, figsize=(16.5, 5.4), sharey=True)

    for ax, etapa in zip(axes, ETAPAS_ORDEM):
        sub = df_base[(df_base["etapa"] == etapa) & df_base["nota_saeb"].notna() & df_base["inse_classificacao"].notna()].copy()
        # Agrupa níveis raros (I junto com II; V, VI, VII como V+) para grupos com n estatístico
        sub["faixa_inse_grupo"] = sub["inse_classificacao"].replace(
            {"Nível I": "Nível II", "Nível V": "Nível V+", "Nível VI": "Nível V+", "Nível VII": "Nível V+"}
        )

        grupos_presentes = [g for g in niveis_ordem if (sub["faixa_inse_grupo"] == g).sum() >= 10]
        sub_plot = sub[sub["faixa_inse_grupo"].isin(grupos_presentes)]

        stats_grupos = {}
        for g in grupos_presentes:
            sg = sub_plot[sub_plot["faixa_inse_grupo"] == g]["nota_saeb"]
            st = resumo_descritivo(sg)
            st["diferenca_p90_p10"] = round(st["p90"] - st["p10"], 3)
            stats_grupos[g] = st

        r_inse, _ = stats.pearsonr(sub["media_inse"], sub["nota_saeb"])
        res[etapa] = {
            "n_escolas_com_inse": int(len(sub)),
            "correlacao_pearson_inse_saeb": round(float(r_inse), 4),
            "por_nivel_inse": stats_grupos,
        }

        sns.boxplot(
            data=sub_plot,
            x="faixa_inse_grupo",
            y="nota_saeb",
            order=grupos_presentes,
            color=CORES_ETAPA[etapa],
            width=0.55,
            fliersize=2.5,
            ax=ax,
        )
        # Anota n e amplitude P90-P10 em cada faixa
        labels_x = [
            f"{g}\n(n={stats_grupos[g]['n']})\nP90-P10={stats_grupos[g]['diferenca_p90_p10']:.2f}"
            for g in grupos_presentes
        ]
        ax.set_xticks(range(len(grupos_presentes)))
        ax.set_xticklabels(labels_x, fontsize=8.5)
        ax.set_xlabel("Faixa de INSE 2023")
        ax.set_ylabel("Nota Padronizada Saeb 2025 (0–10)" if etapa == "anos_iniciais" else "")
        ax.set_title(f"{ETAPAS_LABEL[etapa]}\n(n={len(sub)} | r INSE×Saeb={r_inse:.2f})", fontsize=10.5)

    fig.suptitle(
        "Escolas com INSE Parecido Têm Resultados Muito Diferentes na Bahia (Saeb 2025)",
        fontsize=13,
        fontweight="bold",
        y=0.98,
    )
    fig.text(
        0.5,
        0.01,
        "Nível I agrupado com II e Níveis V–VII agrupados em V+ devido ao baixo número de escolas nos extremos. " + RODAPE_FONTES,
        ha="center",
        fontsize=8.2,
        color="#555555",
    )
    plt.tight_layout(rect=[0, 0.04, 1, 0.92])
    fig.savefig(IMG_DIR / "03_variacao_saeb_dentro_mesmo_inse.png")
    plt.close(fig)
    return res


def diferenca_equiparada_por_inse(sub: pd.DataFrame, col_bin: str) -> dict:
    """Calcula a diferença média da nota Saeb (col_bin==1 vs col_bin==0) bruta e equiparada dentro dos quartis de INSE."""
    df_v = sub[sub[col_bin].isin([0, 1]) & sub["nota_saeb"].notna() & sub["media_inse"].notna()].copy()
    n1_tot = int((df_v[col_bin] == 1).sum())
    n0_tot = int((df_v[col_bin] == 0).sum())
    if n1_tot < 15 or n0_tot < 15:
        return {"n_com": n1_tot, "n_sem": n0_tot, "suficiente": False}

    diff_bruta = float(df_v[df_v[col_bin] == 1]["nota_saeb"].mean() - df_v[df_v[col_bin] == 0]["nota_saeb"].mean())

    # Equiparação em quartis de INSE com erro-padrão estratificado e IC 95%
    df_v["q_inse"] = pd.qcut(df_v["media_inse"], q=4, labels=["Q1", "Q2", "Q3", "Q4"], duplicates="drop")
    diffs = []
    vars_q = []
    pesos = []
    for _, grp in df_v.groupby("q_inse", observed=True):
        g1 = grp[grp[col_bin] == 1]["nota_saeb"]
        g0 = grp[grp[col_bin] == 0]["nota_saeb"]
        if len(g1) >= 5 and len(g0) >= 5:
            diffs.append(float(g1.mean() - g0.mean()))
            v1 = float(g1.var(ddof=1)) / len(g1)
            v0 = float(g0.var(ddof=1)) / len(g0)
            vars_q.append(v1 + v0)
            pesos.append(len(grp))

    if diffs:
        w = np.array(pesos, dtype=float)
        w = w / w.sum()
        diff_eq = float(np.sum(w * np.array(diffs)))
        se_eq = float(np.sqrt(np.sum((w ** 2) * np.array(vars_q))))
        ic95_inf = diff_eq - 1.96 * se_eq
        ic95_sup = diff_eq + 1.96 * se_eq
    else:
        diff_eq = se_eq = ic95_inf = ic95_sup = None

    return {
        "suficiente": True,
        "n_com": n1_tot,
        "n_sem": n0_tot,
        "pct_com": round(100.0 * n1_tot / len(df_v), 1),
        "media_com": round(float(df_v[df_v[col_bin] == 1]["nota_saeb"].mean()), 3),
        "media_sem": round(float(df_v[df_v[col_bin] == 0]["nota_saeb"].mean()), 3),
        "diff_bruta": round(diff_bruta, 3),
        "diff_equiparada_inse": round(diff_eq, 3) if diff_eq is not None else None,
        "se_equiparado": round(se_eq, 3) if se_eq is not None else None,
        "ic95_inf": round(ic95_inf, 3) if ic95_inf is not None else None,
        "ic95_sup": round(ic95_sup, 3) if ic95_sup is not None else None,
    }


def analisar_pergunta_4(df_base: pd.DataFrame) -> dict:
    """P4: Infraestrutura escolar, água/saneamento escolar, localização e rede equiparados por INSE."""
    fatores = [
        ("in_agua_potavel", "Água potável"),
        ("in_esgoto_adequado_escola", "Esgoto adequado (rede/fossa séptica)"),
        ("in_biblioteca_sala_leitura", "Biblioteca / sala de leitura"),
        ("in_laboratorio_informatica", "Lab. de informática"),
        ("in_laboratorio_ciencias", "Lab. de ciências"),
        ("in_quadra_esportes", "Quadra de esportes"),
        ("in_internet_alunos", "Internet para alunos"),
        ("is_urbana", "Localização Urbana (vs Rural)"),
    ]

    res = {}
    fig, axes = plt.subplots(1, 3, figsize=(17, 5.8), sharey=True)

    for ax, etapa in zip(axes, ETAPAS_ORDEM):
        sub = df_base[(df_base["etapa"] == etapa) & df_base["nota_saeb"].notna() & df_base["media_inse"].notna()].copy()
        sub["is_urbana"] = (sub["localizacao"] == "Urbana").astype(int)

        res_etapa = {"n_escolas_com_inse": int(len(sub)), "fatores": {}, "redes_equiparadas": {}}
        linhas_plot = []
        for col, rotulo in fatores:
            d = diferenca_equiparada_por_inse(sub, col)
            res_etapa["fatores"][col] = d
            linhas_plot.append(
                {
                    "rotulo": rotulo,
                    "suficiente": bool(d.get("suficiente") and d.get("diff_equiparada_inse") is not None),
                    "diff_bruta": d.get("diff_bruta", 0.0) if d.get("suficiente") else 0.0,
                    "diff_eq": d.get("diff_equiparada_inse", 0.0) if d.get("suficiente") else 0.0,
                    "err95": 1.96 * d.get("se_equiparado", 0.0) if d.get("suficiente") and d.get("se_equiparado") is not None else 0.0,
                    "n_sem": d.get("n_sem", 0),
                }
            )

        # Comparação por rede (Municipal vs Estadual vs Federal) dentro da etapa
        for rede, grp in sub.groupby("rede"):
            res_etapa["redes_equiparadas"][rede] = {
                "n": int(len(grp)),
                "media_saeb": round(float(grp["nota_saeb"].mean()), 3),
                "mediana_saeb": round(float(grp["nota_saeb"].median()), 3),
                "media_inse": round(float(grp["media_inse"].mean()), 3),
            }
        # Diferença Estadual vs Municipal equiparada por INSE (quando ambas têm n>=15)
        sub_em_mun = sub[sub["rede"].isin(["Estadual", "Municipal"])].copy()
        sub_em_mun["is_estadual"] = (sub_em_mun["rede"] == "Estadual").astype(int)
        res_etapa["estadual_vs_municipal_equiparado"] = diferenca_equiparada_por_inse(sub_em_mun, "is_estadual")

        res[etapa] = res_etapa

        df_p = pd.DataFrame(linhas_plot)
        y_pos = np.arange(len(df_p))
        ax.barh(y_pos - 0.18, df_p["diff_bruta"], height=0.34, color="#BDBDBD", label="Diferença bruta")
        ax.barh(
            y_pos + 0.18,
            df_p["diff_eq"],
            xerr=df_p["err95"],
            height=0.34,
            color=CORES_ETAPA[etapa],
            error_kw={"ecolor": "#222222", "elinewidth": 1.0, "capsize": 2.5},
            label="Equiparada por INSE (±IC 95%)",
        )
        ax.axvline(0, color="#222222", linewidth=1.0)
        for idx, row in df_p.iterrows():
            if not row["suficiente"]:
                ax.text(0.02, idx, f"100% com item (n_sem={int(row['n_sem'])})", va="center", ha="left", fontsize=7.8, color="#666666", style="italic")
                continue
            val = row["diff_eq"]
            err = row["err95"]
            if err > 0.35:
                # Quando n_sem é muito pequeno (ex: 19 no EM), IC 95% é amplo: exibe rótulo junto à barra para não estourar a borda
                ax.text(0.03, idx + 0.24, f"{val:+.2f} (IC amplo, n_sem={int(row['n_sem'])})", va="center", ha="left", fontsize=7.4, fontweight="bold", color="#444444")
            elif val >= 0:
                ax.text(min(val + err + 0.015, 0.48), idx + 0.18, f"{val:+.2f}", va="center", ha="left", fontsize=8.0, fontweight="bold")
            else:
                ax.text(max(val - err - 0.015, -0.39), idx + 0.18, f"{val:+.2f}", va="center", ha="right", fontsize=8.0, fontweight="bold")

        ax.set_yticks(y_pos)
        ax.set_yticklabels(df_p["rotulo"], fontsize=9)
        ax.set_xlabel("Diferença na Nota Saeb 2025 (Com − Sem)")
        ax.set_title(f"{ETAPAS_LABEL[etapa]}\n(n={len(sub)} escolas com INSE)", fontsize=10.5, pad=24)
        ax.set_xlim(-0.42, 0.56)
        ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=2, fontsize=7.5, frameon=False)
        ax.grid(axis="y", visible=False)

    fig.suptitle(
        "Associação de Infraestrutura, Saneamento e Localização com a Nota Saeb 2025 (Equiparado por INSE)",
        fontsize=12.8,
        fontweight="bold",
        y=0.98,
    )
    fig.text(
        0.5,
        0.01,
        "Diferenças associativas (não causais), equiparadas em quartis de INSE 2023. " + RODAPE_FONTES,
        ha="center",
        fontsize=8.3,
        color="#555555",
    )
    plt.tight_layout(rect=[0, 0.04, 1, 0.92])
    fig.savefig(IMG_DIR / "04_infraestrutura_saneamento_equiparado_inse.png")
    plt.close(fig)
    return res


def analisar_pergunta_5(df_base: pd.DataFrame, df_mun: pd.DataFrame) -> dict:
    """P5: Rede municipal (AI e AF municipais EXCLUSIVAMENTE) vs investimento/aluno, renda, saneamento e urbano/rural entre pares."""
    # Regra de competência federativa: SOMENTE escolas da rede Municipal em Anos Iniciais e Anos Finais!
    df_m_base = df_base[(df_base["rede"] == "Municipal") & (df_base["etapa"].isin(["anos_iniciais", "anos_finais"])) & df_base["nota_saeb"].notna()]

    res = {
        "municipios_investimento_suspeito": df_mun[df_mun["flag_investimento_suspeito"] == True][
            [
                "cod_municipio",
                "nome_municipio",
                "despesa_educacao_liquidada",
                "total_matriculas_rede_municipal",
                "investimento_por_aluno_municipal",
                "motivo_investimento_suspeito",
            ]
        ]
        .round(2)
        .to_dict(orient="records"),
        "por_etapa_municipal": {},
        "pares_municipais": {},
    }

    fig, axes = plt.subplots(2, 2, figsize=(15.5, 10.5))

    for row_idx, etapa in enumerate(["anos_iniciais", "anos_finais"]):
        sub = df_m_base[df_m_base["etapa"] == etapa]
        mun_etapa = (
            sub.groupby("cod_municipio", as_index=False)
            .agg(
                n_escolas_mun=("id_escola", "nunique"),
                media_saeb_mun=("nota_saeb", "mean"),
                media_ideb_mun=("ideb", "mean"),
                media_inse_mun=("media_inse", "mean"),
            )
            .merge(df_mun, on="cod_municipio", how="inner")
        )

        # Remove outliers extremos de investimento apenas na visualizacao? Nao, usa escala/recorte P99 só no eixo se necessário, mas mantém todos nos cálculos!
        corrs = {}
        for col_x in [
            "investimento_por_aluno_municipal",
            "renda_per_capita_2022",
            "esgotamento_adequado_pct_2022",
            "pct_pop_urbana_2022",
        ]:
            v = mun_etapa[[col_x, "media_saeb_mun"]].dropna()
            r_p, p_p = stats.pearsonr(v[col_x], v["media_saeb_mun"])
            r_s, p_s = stats.spearmanr(v[col_x], v["media_saeb_mun"])
            corrs[col_x] = {
                "n_municipios": int(len(v)),
                "pearson_r": round(float(r_p), 4),
                "spearman_rho": round(float(r_s), 4),
                "spearman_p": round(float(p_s), 5),
            }

        # Sensibilidade: correlação de investimento excluindo municípios com flag_investimento_suspeito (ex: Ipupiara)
        v_sem_susp = mun_etapa[mun_etapa["flag_investimento_suspeito"] != True][
            ["investimento_por_aluno_municipal", "media_saeb_mun"]
        ].dropna()
        r_p_ss, _ = stats.pearsonr(v_sem_susp["investimento_por_aluno_municipal"], v_sem_susp["media_saeb_mun"])
        r_s_ss, p_s_ss = stats.spearmanr(v_sem_susp["investimento_por_aluno_municipal"], v_sem_susp["media_saeb_mun"])
        corrs["investimento_sem_suspeitos"] = {
            "n_municipios": int(len(v_sem_susp)),
            "pearson_r": round(float(r_p_ss), 4),
            "spearman_rho": round(float(r_s_ss), 4),
            "spearman_p": round(float(p_s_ss), 5),
        }

        # Comparação entre pares de perfil municipal semelhante (exclui flag_investimento_suspeito para evitar distorção de declaração parcial)
        mun_pares = mun_etapa[
            (mun_etapa["flag_investimento_suspeito"] != True)
        ].dropna(subset=["investimento_por_aluno_municipal", "renda_per_capita_2022", "perfil_urbano_rural"]).copy()
        mapa_perfil = {
            "Predominantemente Rural (<40% urbano)": "Rural (<40%)",
            "Intermediário (40% a 70% urbano)": "Interm. (40–70%)",
            "Predominantemente Urbano (>=70%)": "Urbano (≥70%)",
        }
        mun_pares["perfil_curto"] = mun_pares["perfil_urbano_rural"].map(mapa_perfil)
        mun_pares["faixa_renda"] = pd.qcut(
            mun_pares["renda_per_capita_2022"], q=2, labels=["Renda ≤Mediana", "Renda >Mediana"]
        )
        mun_pares["estrato_par"] = mun_pares["perfil_curto"] + " | " + mun_pares["faixa_renda"].astype(str)
        ordem_estratos = [
            "Rural (<40%) | Renda ≤Mediana",
            "Rural (<40%) | Renda >Mediana",
            "Interm. (40–70%) | Renda ≤Mediana",
            "Interm. (40–70%) | Renda >Mediana",
            "Urbano (≥70%) | Renda ≤Mediana",
            "Urbano (≥70%) | Renda >Mediana",
        ]

        tabela_pares = []
        for estrato in ordem_estratos:
            grp = mun_pares[mun_pares["estrato_par"] == estrato]
            if len(grp) < 10:
                continue
            med_inv = float(grp["investimento_por_aluno_municipal"].median())
            baixo = grp[grp["investimento_por_aluno_municipal"] <= med_inv]
            alto = grp[grp["investimento_por_aluno_municipal"] > med_inv]
            r_s_e, p_s_e = stats.spearmanr(grp["investimento_por_aluno_municipal"], grp["media_saeb_mun"])
            _, p_mw = stats.mannwhitneyu(alto["media_saeb_mun"], baixo["media_saeb_mun"])
            tabela_pares.append(
                {
                    "estrato_par": estrato,
                    "n_municipios": int(len(grp)),
                    "mediana_invest_aluno_brl": round(med_inv, 2),
                    "saeb_medio_inv_abaixo_mediana": round(float(baixo["media_saeb_mun"].mean()), 3),
                    "saeb_medio_inv_acima_mediana": round(float(alto["media_saeb_mun"].mean()), 3),
                    "diff_saeb_alto_vs_baixo_inv": round(
                        float(alto["media_saeb_mun"].mean() - baixo["media_saeb_mun"].mean()), 3
                    ),
                    "spearman_inv_saeb_no_estrato": round(float(r_s_e), 3),
                    "spearman_p_no_estrato": round(float(p_s_e), 4),
                    "mannwhitney_p_no_estrato": round(float(p_mw), 4),
                    "media_esgotamento_pct": round(float(grp["esgotamento_adequado_pct_2022"].mean()), 1),
                    "media_renda_brl": round(float(grp["renda_per_capita_2022"].mean()), 1),
                }
            )

        res["por_etapa_municipal"][etapa] = {
            "n_municipios_com_nota_municipal": int(len(mun_etapa)),
            "n_escolas_municipais_com_nota": int(sub["id_escola"].nunique()),
            "investimento_por_aluno_descritivo": resumo_descritivo(mun_etapa["investimento_por_aluno_municipal"]),
            "correlacoes_municipais": corrs,
        }
        res["pares_municipais"][etapa] = tabela_pares

        # Coluna esquerda: dispersão Investimento/Aluno Municipal vs Saeb Municipal (exclui flag_investimento_suspeito e P99 apenas na visualização)
        ax_l = axes[row_idx, 0]
        df_plot = mun_etapa[mun_etapa["flag_investimento_suspeito"] != True].dropna(
            subset=["investimento_por_aluno_municipal", "media_saeb_mun"]
        ).copy()
        p99 = float(np.percentile(df_plot["investimento_por_aluno_municipal"], 99))
        df_plot_vis = df_plot[df_plot["investimento_por_aluno_municipal"] <= p99]
        sns.scatterplot(
            data=df_plot_vis,
            x="investimento_por_aluno_municipal",
            y="media_saeb_mun",
            hue="perfil_urbano_rural",
            alpha=0.72,
            s=38,
            ax=ax_l,
        )
        ax_l.set_title(
            f"Rede Municipal — {ETAPAS_LABEL[etapa]}\n"
            f"Invest./Aluno (2024) × Saeb 2025 (n={len(df_plot)} mun. sem atípicos | ρ={corrs['investimento_sem_suspeitos']['spearman_rho']:.2f}, p={corrs['investimento_sem_suspeitos']['spearman_p']:.2f})",
            fontsize=9.6,
        )
        ax_l.set_xlabel("Investimento Municipal em Educação por Aluno (R$/ano — SICONFI 2024)")
        ax_l.set_ylabel("Nota Média Saeb 2025 (Rede Municipal)")
        ax_l.legend(title="Perfil Municipal", fontsize=7.8, title_fontsize=8, loc="upper right")

        # Coluna direita: comparação entre pares (Alto vs Baixo investimento dentro de municípios semelhantes)
        ax_r = axes[row_idx, 1]
        df_tp = pd.DataFrame(tabela_pares)
        x = np.arange(len(df_tp))
        w = 0.36
        ax_r.bar(x - w / 2, df_tp["saeb_medio_inv_abaixo_mediana"], width=w, color="#9FB3C8", label="Invest./aluno ≤ mediana do estrato")
        ax_r.bar(x + w / 2, df_tp["saeb_medio_inv_acima_mediana"], width=w, color=CORES_ETAPA[etapa], label="Invest./aluno > mediana do estrato")
        for i, r in df_tp.iterrows():
            ax_r.text(i - w / 2, r["saeb_medio_inv_abaixo_mediana"] + 0.05, f"{r['saeb_medio_inv_abaixo_mediana']:.2f}", ha="center", fontsize=8)
            ax_r.text(i + w / 2, r["saeb_medio_inv_acima_mediana"] + 0.05, f"{r['saeb_medio_inv_acima_mediana']:.2f}", ha="center", fontsize=8, fontweight="bold")
        ax_r.set_xticks(x)
        ax_r.set_xticklabels(
            [f"{r['estrato_par'].replace(' | ', chr(10))}\n(n={r['n_municipios']})" for _, r in df_tp.iterrows()],
            fontsize=8,
        )
        ax_r.set_ylim(0, max(df_tp["saeb_medio_inv_acima_mediana"].max(), df_tp["saeb_medio_inv_abaixo_mediana"].max()) + 1.1)
        ax_r.set_ylabel("Nota Média Saeb 2025 (Rede Municipal)")
        ax_r.set_title(
            f"Comparação Entre Pares — {ETAPAS_LABEL[etapa]}\n(Sinal fraco/inconclusivo: nenhuma correlação Spearman com p<0,05)",
            fontsize=9.6,
        )
        ax_r.legend(fontsize=8, loc="upper right")

    fig.suptitle(
        "Rede Municipal da Bahia: Investimento por Aluno, Perfil Territorial e Comparação Entre Pares",
        fontsize=13,
        fontweight="bold",
        y=0.985,
    )
    fig.text(
        0.5,
        0.008,
        "Competência federativa: apenas rede Municipal (AI e AF). 1 município com declaração SICONFI atípica (<R$ 3 mil/aluno: Ipupiara) sinalizado e excluído do gráfico. "
        + RODAPE_FONTES,
        ha="center",
        fontsize=8.0,
        color="#555555",
    )
    plt.tight_layout(rect=[0, 0.035, 1, 0.955])
    fig.savefig(IMG_DIR / "05_rede_municipal_investimento_pares.png")
    plt.close(fig)
    return res


def analisar_pergunta_6(df_base: pd.DataFrame) -> tuple[dict, pd.DataFrame]:
    """P6: Regressão linear simples (nota_saeb ~ media_inse + localizacao + rede) para escolas e municípios acima do esperado."""
    res = {}
    dfs_residuos = []

    fig, axes = plt.subplots(1, 3, figsize=(16.5, 5.5))

    min_escolas_mun = {"anos_iniciais": 5, "anos_finais": 3, "ensino_medio": 2}

    for ax, etapa in zip(axes, ETAPAS_ORDEM):
        sub = df_base[
            (df_base["etapa"] == etapa)
            & df_base["nota_saeb"].notna()
            & df_base["media_inse"].notna()
            & df_base["localizacao"].notna()
            & df_base["rede"].notna()
        ].copy()

        sub["is_urbana"] = (sub["localizacao"] == "Urbana").astype(float)
        # Cria dummies de rede mantendo Municipal como referência (ou Estadual no Ensino Médio)
        ref_rede = "Estadual" if etapa == "ensino_medio" else "Municipal"
        redes_extras = [r for r in sorted(sub["rede"].unique()) if r != ref_rede and (sub["rede"] == r).sum() >= 5]
        feature_cols = ["media_inse", "is_urbana"]
        for r in redes_extras:
            col_d = f"rede_{r.lower()}"
            sub[col_d] = (sub["rede"] == r).astype(float)
            feature_cols.append(col_d)

        X = sub[feature_cols].values
        y = sub["nota_saeb"].values
        model = LinearRegression()
        model.fit(X, y)
        y_pred = model.predict(X)
        r2 = float(r2_score(y, y_pred))

        sub["nota_saeb_esperada"] = y_pred
        sub["residuo_saeb"] = sub["nota_saeb"] - sub["nota_saeb_esperada"]
        dfs_residuos.append(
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
                    "nota_saeb_esperada",
                    "residuo_saeb",
                ]
            ].copy()
        )

        # Destaques positivos (APENAS acima do esperado — NUNCA ranking de piores escolas!)
        # Filtro de consistência: escolas com pelo menos 20 alunos respondentes no INSE para reduzir ruído amostral
        eleg_esc = sub[sub["qtd_alunos_inse"].fillna(0) >= 20]
        top_escolas = (
            eleg_esc.sort_values("residuo_saeb", ascending=False)
            .head(10)[
                [
                    "id_escola",
                    "no_escola",
                    "nome_municipio",
                    "regiao_intermediaria",
                    "rede",
                    "localizacao",
                    "media_inse",
                    "nota_saeb",
                    "nota_saeb_esperada",
                    "residuo_saeb",
                    "ideb",
                ]
            ]
            .round(3)
            .to_dict(orient="records")
        )

        # Municípios acima do esperado (mínimo de escolas avaliadas por etapa para estabilidade)
        min_n = min_escolas_mun[etapa]
        mun_res = (
            sub.groupby(["cod_municipio", "nome_municipio", "regiao_intermediaria"], as_index=False)
            .agg(
                n_escolas=("id_escola", "nunique"),
                media_saeb=("nota_saeb", "mean"),
                media_esperada=("nota_saeb_esperada", "mean"),
                residuo_medio=("residuo_saeb", "mean"),
                media_inse=("media_inse", "mean"),
            )
        )
        top_municipios = (
            mun_res[mun_res["n_escolas"] >= min_n]
            .sort_values("residuo_medio", ascending=False)
            .head(10)
            .round(3)
            .to_dict(orient="records")
        )

        p90_res = float(np.percentile(sub["residuo_saeb"], 90))
        res[etapa] = {
            "n_escolas_modelo": int(len(sub)),
            "r2": round(r2, 4),
            "intercepto": round(float(model.intercept_), 4),
            "coeficientes": {c: round(float(v), 4) for c, v in zip(feature_cols, model.coef_)},
            "rede_referencia": ref_rede,
            "residuo_desvio_padrao": round(float(sub["residuo_saeb"].std(ddof=1)), 3),
            "residuo_p90_limiar_destaque": round(p90_res, 3),
            "qtd_escolas_acima_p90": int((sub["residuo_saeb"] >= p90_res).sum()),
            "top_10_escolas_acima_esperado_min20_alunos_inse": top_escolas,
            "top_10_municipios_acima_esperado": {
                "criterio_min_escolas": min_n,
                "municipios": top_municipios,
            },
        }

        # Gráfico 6: Observado vs Esperado destacando o top 10% positivo (acima do esperado)
        acima = sub["residuo_saeb"] >= p90_res
        ax.scatter(
            sub.loc[~acima, "nota_saeb_esperada"],
            sub.loc[~acima, "nota_saeb"],
            alpha=0.25,
            s=16,
            color="#9AA5B1",
            label="Demais escolas",
        )
        ax.scatter(
            sub.loc[acima, "nota_saeb_esperada"],
            sub.loc[acima, "nota_saeb"],
            alpha=0.75,
            s=22,
            color="#2A9D8F",
            label=f"Top 10% acima do esperado (resíduo ≥ +{p90_res:.2f})",
        )
        lim_min = min(sub["nota_saeb_esperada"].min(), sub["nota_saeb"].min())
        lim_max = max(sub["nota_saeb_esperada"].max(), sub["nota_saeb"].max())
        ax.plot([lim_min, lim_max], [lim_min, lim_max], color="#222222", linestyle="--", linewidth=1.3, label="Linha esperado = observado")
        ax.set_title(
            f"{ETAPAS_LABEL[etapa]}\n(n={len(sub)} escolas | R²={r2:.2f})",
            fontsize=10.5,
        )
        ax.set_xlabel("Nota Saeb Esperada pelo Contexto (INSE + Loc. + Rede)")
        ax.set_ylabel("Nota Saeb Observada 2025" if etapa == "anos_iniciais" else "")
        ax.legend(fontsize=7.6, loc="upper left")

    fig.suptitle(
        "Escolas Acima do Esperado para seu Contexto Socioeconômico e Territorial (Saeb 2025)",
        fontsize=13,
        fontweight="bold",
        y=0.98,
    )
    fig.text(
        0.5,
        0.01,
        "Modelo linear simples (Saeb ~ INSE + Localização + Rede). Resíduo positivo indica desempenho acima do esperado; modelo não captura gestão/equipe/rotatividade. "
        + RODAPE_FONTES,
        ha="center",
        fontsize=8.0,
        color="#555555",
    )
    plt.tight_layout(rect=[0, 0.04, 1, 0.92])
    fig.savefig(IMG_DIR / "06_acima_do_esperado_residuos.png")
    plt.close(fig)

    df_residuos_all = pd.concat(dfs_residuos, ignore_index=True)
    return res, df_residuos_all


def salvar_residuos_na_gold(df_residuos: pd.DataFrame, catalog: str = "workspace", schema_gold: str = "edu_ba_gold") -> None:
    spark = get_spark()
    sdf = spark.createDataFrame(df_residuos)
    tabela = f"{catalog}.{schema_gold}.analise_residuos_escolas_2025"
    (
        sdf.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tabela)
    )
    print(f"[GOLD] Salva tabela analítica {tabela}: {sdf.count()} linhas")


def main() -> None:
    print("[ANALISE] Carregando tabelas da camada Gold no Databricks...")
    df_fato_2025, df_esc, df_mun, df_serie = carregar_dados_gold()

    # Junta fato 2025 com dimensões de escola e município
    df_base = (
        df_fato_2025.merge(
            df_esc.drop(columns=["cod_municipio", "sg_uf", "rede"], errors="ignore"),
            on="id_escola",
            how="left",
        )
        .merge(
            df_mun.drop(columns=["sg_uf"], errors="ignore"),
            on="cod_municipio",
            how="left",
        )
    )

    print("[ANALISE] Executando Pergunta 1 (variação regional, municipal e escolar)...")
    p1 = analisar_pergunta_1(df_base, df_esc, df_mun)

    print("[ANALISE] Executando Pergunta 2 (Aprovação × Saeb)...")
    p2 = analisar_pergunta_2(df_base)

    print("[ANALISE] Executando Pergunta 3 (variação dentro do mesmo INSE)...")
    p3 = analisar_pergunta_3(df_base)

    print("[ANALISE] Executando Pergunta 4 (infraestrutura, saneamento, localização e rede equiparados por INSE)...")
    p4 = analisar_pergunta_4(df_base)

    print("[ANALISE] Executando Pergunta 5 (rede municipal: investimento, renda, saneamento e pares)...")
    p5 = analisar_pergunta_5(df_base, df_mun)

    print("[ANALISE] Executando Pergunta 6 (regressão linear e acima do esperado)...")
    p6, _ = analisar_pergunta_6(df_base)
    # Nota: a tabela workspace.edu_ba_gold.analise_residuos_escolas_2025 já é materializada pelo Job na camada Gold (src/gold/construir_gold.py).

    resultados = {
        "defasagem_temporal_fontes": {
            "censo_demografico_ibge_renda_esgoto_urbano_rural": 2022,
            "inse_escolas_inep": 2023,
            "siconfi_despesas_educacao_tesouro": 2024,
            "ideb_saeb_taxas_rendimento_censo_escolar_inep": 2025,
        },
        "serie_historica_ideb_ba": df_serie.round(3).to_dict(orient="records"),
        "pergunta_1_variacao_territorial": p1,
        "pergunta_2_aprovacao_vs_saeb": p2,
        "pergunta_3_mesmo_inse": p3,
        "pergunta_4_infra_saneamento_equiparado_inse": p4,
        "pergunta_5_rede_municipal_investimento_pares": p5,
        "pergunta_6_acima_do_esperado": p6,
    }

    out_json = REPO_ROOT / "docs" / "resultados_analise.json"
    out_json.write_text(json.dumps(resultados, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[CONCLUIDO] Resultados salvos em {out_json} e 6 gráficos em {IMG_DIR}")


if __name__ == "__main__":
    main()
