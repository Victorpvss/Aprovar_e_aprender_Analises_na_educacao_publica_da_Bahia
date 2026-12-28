"""Teste 2 (obrigatório) — Auditoria de qualidade de dados sobre as tabelas Delta em Silver e Gold.

Pode ser executado tanto via CLI/Job Databricks (`python tests/test_qualidade_dados.py`)
quanto via `pytest tests/test_qualidade_dados.py`. Falha (exit code != 0) se qualquer regra quebrar.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def _resolver_repo_root() -> Path:
    if "__file__" in globals():
        return Path(__file__).resolve().parents[1]
    cwd = Path.cwd().resolve()
    for candidato in (cwd, *cwd.parents):
        if (candidato / "src").is_dir():
            return candidato
    return cwd


REPO_ROOT = _resolver_repo_root()
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.common.spark_session import get_spark  # noqa: E402


def executar_auditoria_qualidade(
    spark: SparkSession,
    catalog: str = "workspace",
    schema_silver: str = "edu_ba_silver",
    schema_gold: str = "edu_ba_gold",
) -> list[dict]:
    dim_mun = spark.table(f"{catalog}.{schema_gold}.dim_municipio")
    dim_esc = spark.table(f"{catalog}.{schema_gold}.dim_escola")
    fato = spark.table(f"{catalog}.{schema_gold}.fato_desempenho")
    agg_reg = spark.table(f"{catalog}.{schema_gold}.agg_regiao")
    residuos = spark.table(f"{catalog}.{schema_gold}.analise_residuos_escolas_2025")
    aud_rec = spark.table(f"{catalog}.{schema_silver}.auditoria_reconciliacao")
    aud_cov = spark.table(f"{catalog}.{schema_gold}.auditoria_cobertura_gold")

    resultados: list[dict] = []

    def registrar(nome: str, passou: bool, detalhe: str) -> None:
        status = "PASS" if passou else "FAIL"
        print(f"[{status}] {nome}: {detalhe}")
        resultados.append({"regra": nome, "status": status, "detalhe": detalhe})

    # 1. Completude territorial (exatamente 417 municípios únicos da Bahia)
    n_mun = dim_mun.count()
    n_mun_uniq = dim_mun.select("cod_municipio").distinct().count()
    n_inter = dim_mun.select("regiao_intermediaria").distinct().count()
    n_imed = dim_mun.select("regiao_imediata").distinct().count()
    registrar(
        "1. Completude territorial (417 municípios BA)",
        n_mun == 417 and n_mun_uniq == 417 and n_inter == 10 and n_imed == 34,
        f"total={n_mun}, distintos={n_mun_uniq}, reg_intermediarias={n_inter}, reg_imediatas={n_imed}",
    )

    # 2. Unicidade de chaves (zero duplicatas em dim_escola e fato_desempenho)
    n_esc = dim_esc.count()
    n_esc_uniq = dim_esc.select("id_escola").distinct().count()
    n_fato = fato.count()
    n_fato_uniq = fato.select("id_escola", "ano", "etapa").distinct().count()
    registrar(
        "2a. Unicidade dim_escola (id_escola)",
        n_esc > 0 and n_esc == n_esc_uniq,
        f"total={n_esc}, distintos={n_esc_uniq}, duplicatas={n_esc - n_esc_uniq}",
    )
    registrar(
        "2b. Unicidade fato_desempenho (id_escola, ano, etapa)",
        n_fato > 0 and n_fato == n_fato_uniq,
        f"total={n_fato}, distintos={n_fato_uniq}, duplicatas={n_fato - n_fato_uniq}",
    )

    # 3. Integridade referencial (zero órfãos)
    orfaos_escola = fato.select("id_escola").distinct().join(dim_esc.select("id_escola"), "id_escola", "left_anti").count()
    orfaos_mun_fato = fato.select("cod_municipio").distinct().join(dim_mun.select("cod_municipio"), "cod_municipio", "left_anti").count()
    orfaos_mun_esc = dim_esc.select("cod_municipio").distinct().join(dim_mun.select("cod_municipio"), "cod_municipio", "left_anti").count()
    registrar(
        "3. Integridade referencial (zero órfãos)",
        orfaos_escola == 0 and orfaos_mun_fato == 0 and orfaos_mun_esc == 0,
        f"orfaos_fato_escola={orfaos_escola}, orfaos_fato_mun={orfaos_mun_fato}, orfaos_escola_mun={orfaos_mun_esc}",
    )

    # 4. Filtro de escopo (somente BA e rede pública)
    fora_ba_mun = dim_mun.filter(F.col("sg_uf") != "BA").count()
    fora_ba_esc = dim_esc.filter(F.col("sg_uf") != "BA").count()
    fora_ba_fato = fato.filter(F.col("sg_uf") != "BA").count()
    priv_esc = dim_esc.filter((F.lower(F.col("rede")) == "privada") | (F.col("tp_dependencia") == "4")).count()
    priv_fato = fato.filter(F.lower(F.col("rede")) == "privada").count()
    priv_agg = agg_reg.filter(F.lower(F.col("rede")) == "privada").count()
    registrar(
        "4. Filtro de escopo (somente BA e rede pública)",
        (fora_ba_mun + fora_ba_esc + fora_ba_fato + priv_esc + priv_fato + priv_agg) == 0,
        f"fora_ba(mun={fora_ba_mun}, esc={fora_ba_esc}, fato={fora_ba_fato}), privadas(esc={priv_esc}, fato={priv_fato}, agg={priv_agg})",
    )

    # 5. Domínio e sanidade numérica
    ideb_fora = fato.filter(F.col("ideb").isNotNull() & ((F.col("ideb") < 0) | (F.col("ideb") > 10))).count()
    saeb_fora = fato.filter(F.col("nota_saeb").isNotNull() & ((F.col("nota_saeb") < 0) | (F.col("nota_saeb") > 10))).count()
    aprov_fora = fato.filter(F.col("taxa_aprovacao").isNotNull() & ((F.col("taxa_aprovacao") < 0) | (F.col("taxa_aprovacao") > 100))).count()
    rend_fora = fato.filter(F.col("indicador_rendimento").isNotNull() & ((F.col("indicador_rendimento") < 0) | (F.col("indicador_rendimento") > 1))).count()
    urb_rur_fora = dim_mun.filter(
        F.col("pct_pop_urbana_2022").isNull()
        | F.col("pct_pop_rural_2022").isNull()
        | (F.abs((F.col("pct_pop_urbana_2022") + F.col("pct_pop_rural_2022")) - 100.0) > 0.5)
    ).count()
    inv_invalido = dim_mun.filter(
        F.col("investimento_por_aluno_municipal").isNotNull()
        & (F.col("investimento_por_aluno_municipal") <= 0)
    ).count()
    inv_preenchidos = dim_mun.filter(F.col("investimento_por_aluno_municipal").isNotNull()).count()

    registrar(
        "5a. Sanidade desempenho (Ideb/Saeb [0,10], Aprovação [0,100], P [0,1])",
        (ideb_fora + saeb_fora + aprov_fora + rend_fora) == 0,
        f"ideb_fora={ideb_fora}, saeb_fora={saeb_fora}, aprov_fora={aprov_fora}, rend_fora={rend_fora}",
    )
    registrar(
        "5b. Sanidade municipal (urbana+rural≈100% e investimento/aluno > 0)",
        urb_rur_fora == 0 and inv_invalido == 0 and inv_preenchidos >= 400,
        f"urb_rur_fora={urb_rur_fora}, inv_invalido={inv_invalido}, mun_com_investimento={inv_preenchidos}/417",
    )

    # 5c. Auditoria de anomalias extremas no investimento SICONFI (< R$ 3.000 ou > R$ 35.000/aluno)
    # Exige consistência da flag E teto de tolerância (<= 5 municípios, ~1% da BA) para barrar cargas corrompidas em massa
    anomalias_sem_flag = dim_mun.filter(
        F.col("investimento_por_aluno_municipal").isNotNull()
        & (
            (F.col("investimento_por_aluno_municipal") < 3000.0)
            | (F.col("investimento_por_aluno_municipal") > 35000.0)
        )
        & (~F.coalesce(F.col("flag_investimento_suspeito"), F.lit(False)))
    ).count()
    qtd_suspeitos = dim_mun.filter(F.col("flag_investimento_suspeito") == True).count()
    max_suspeitos_aceitavel = 5
    registrar(
        "5c. Anomalias de investimento/aluno sinalizadas e dentro da tolerância (R$ 3k–35k, máx 5 mun.)",
        anomalias_sem_flag == 0 and qtd_suspeitos <= max_suspeitos_aceitavel,
        f"anomalias_sem_flag={anomalias_sem_flag}, municipios_sinalizados={qtd_suspeitos}/{max_suspeitos_aceitavel}",
    )

    # 6. Reconciliação de contagens, cobertura dos JOINs e tabela de resíduos do Dashboard
    n_rec = aud_rec.count()
    n_cov = aud_cov.count()
    n_agg = agg_reg.count()
    n_res = residuos.count()
    n_res_uniq = residuos.select("id_escola", "etapa").distinct().count()
    priv_res = residuos.filter(F.lower(F.col("rede")) == "privada").count()
    registrar(
        "6a. Reconciliação Bronze->Silver e auditoria de cobertura Gold presentes",
        n_rec >= 8 and n_cov >= 4 and n_agg > 0,
        f"linhas_reconciliacao={n_rec}, linhas_cobertura={n_cov}, agg_regiao={n_agg}",
    )
    registrar(
        "6b. Tabela de resíduos do Dashboard íntegra (analise_residuos_escolas_2025)",
        n_res > 0 and n_res == n_res_uniq and priv_res == 0,
        f"total={n_res}, unicos={n_res_uniq}, privadas={priv_res}",
    )

    print("\n=== MUNICÍPIOS COM FLAG DE INVESTIMENTO SUSPEITO (SICONFI 2024) ===")
    dim_mun.filter(F.col("flag_investimento_suspeito") == True).select(
        "cod_municipio",
        "nome_municipio",
        "despesa_educacao_liquidada",
        "despesa_ensino_fundamental",
        "total_matriculas_rede_municipal",
        F.round("investimento_por_aluno_municipal", 2).alias("invest_aluno_brl"),
        "motivo_investimento_suspeito",
    ).show(truncate=False)

    print("\n=== LOG DE RECONCILIAÇÃO BRONZE -> SILVER ===")
    aud_rec.show(truncate=False)
    print("=== LOG DE COBERTURA DOS JOINS NA GOLD ===")
    aud_cov.show(truncate=False)

    falhas = [r for r in resultados if r["status"] != "PASS"]
    if falhas:
        raise AssertionError(
            f"Teste 2 (qualidade de dados) falhou em {len(falhas)} regra(s): "
            + "; ".join(f"{f['regra']} ({f['detalhe']})" for f in falhas)
        )

    print(f"\n[SUCESSO] Todas as {len(resultados)} verificações de qualidade de dados passaram (0 falhas)!")
    return resultados


def test_qualidade_dados_databricks() -> None:
    """Entrypoint compatível com pytest."""
    spark = get_spark()
    executar_auditoria_qualidade(
        spark,
        catalog=os.getenv("EDU_BA_CATALOG", "workspace"),
        schema_silver=os.getenv("EDU_BA_SCHEMA_SILVER", "edu_ba_silver"),
        schema_gold=os.getenv("EDU_BA_SCHEMA_GOLD", "edu_ba_gold"),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Teste 2 — Validação de qualidade de dados no Databricks.")
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--schema-silver", default="edu_ba_silver")
    parser.add_argument("--schema-gold", default="edu_ba_gold")
    args, _ = parser.parse_known_args()

    spark = get_spark()
    executar_auditoria_qualidade(spark, args.catalog, args.schema_silver, args.schema_gold)


if __name__ == "__main__":
    main()
