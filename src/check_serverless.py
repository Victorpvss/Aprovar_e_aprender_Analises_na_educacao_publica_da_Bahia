"""Teste mínimo da Fase 0: executa SELECT 1 no Databricks Serverless."""

import os
from databricks.connect import DatabricksSession


def main() -> None:
    profile = os.getenv("DATABRICKS_CONFIG_PROFILE", "lakehouse")
    spark = (
        DatabricksSession.builder
        .profile(profile)
        .serverless(True)
        .getOrCreate()
    )

    df = spark.sql("SELECT 1 AS teste_conexao, current_catalog() AS catalogo_atual")
    df.show()


if __name__ == "__main__":
    main()
