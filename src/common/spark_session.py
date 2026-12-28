"""Utilitário compartilhado para obter a SparkSession no VS Code (Connect) ou em Jobs Databricks."""

from __future__ import annotations

import os
from pyspark.sql import SparkSession


def get_spark() -> SparkSession:
    """Retorna SparkSession ativa (Job/Notebook Databricks) ou cria via Databricks Connect Serverless."""
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        return SparkSession.builder.getOrCreate()

    from databricks.connect import DatabricksSession

    profile = os.getenv("DATABRICKS_CONFIG_PROFILE", "lakehouse")
    return DatabricksSession.builder.profile(profile).serverless(True).getOrCreate()
