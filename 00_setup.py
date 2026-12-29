# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 Setup - schemas e volume do projeto Passos Mágicos
# MAGIC
# MAGIC Cria os schemas `pm_bronze`, `pm_silver`, `pm_gold` e o volume `datathon_raw`

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.pm_bronze COMMENT 'Passos Mágicos - camada bronze (dados brutos da pesquisa PEDE)';
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.pm_silver COMMENT 'Passos Mágicos - camada silver (dados limpos e padronizados, 1 linha por aluno x ano)';
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.pm_gold   COMMENT 'Passos Mágicos - camada gold (métricas para dashboard e Genie)';
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.default.datathon_raw COMMENT 'Arquivos originais recebidos (xlsx da base PEDE)';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace LIKE 'pm_*';

# COMMAND ----------

import glob

VOLUME_PATH = "/Volumes/workspace/default/datathon_raw"
arquivos = sorted(glob.glob(f"{VOLUME_PATH}/*.xlsx"))
if arquivos:
    print("OK, arquivo encontrado:", arquivos[0])
else:
    print(f"Ainda não há .xlsx em {VOLUME_PATH}. Faça o upload (Catalog > workspace > default > Volumes > datathon_raw) antes de rodar o notebook 01.")
