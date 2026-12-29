# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "openpyxl==3.1.5",
# ]
# ///
# MAGIC %md
# MAGIC # 01 Bronze - ingestão da base PEDE
# MAGIC
# MAGIC Carrega cada aba do Excel em `pm_bronze`, tudo como texto, sem alterar o conteúdo

# COMMAND ----------

# MAGIC %md
# MAGIC Biblioteca para ler o Excel

# COMMAND ----------

# MAGIC %pip install openpyxl==3.1.5

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

CATALOG = "workspace"
SCHEMA_BRONZE = "pm_bronze"
VOLUME_PATH = "/Volumes/workspace/default/datathon_raw"

# COMMAND ----------

import glob, os, re, unicodedata
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

arquivos = sorted(glob.glob(f"{VOLUME_PATH}/*.xlsx"))
assert arquivos, f"Nenhum .xlsx encontrado em {VOLUME_PATH}. Faça o upload do arquivo no volume."
CAMINHO_XLSX = arquivos[0]
print("Arquivo:", CAMINHO_XLSX)

xls = pd.ExcelFile(CAMINHO_XLSX, engine="openpyxl")
print("Abas:", xls.sheet_names)

# COMMAND ----------

def normalizar_nome(coluna: str) -> str:
    """'Instituição de ensino' -> 'instituicao_de_ensino'; 'Nº Av' -> 'no_av'."""
    s = unicodedata.normalize("NFKD", str(coluna)).encode("ascii", "ignore").decode()
    s = re.sub(r"[^0-9a-zA-Z]+", "_", s).strip("_").lower()
    return s or "coluna_sem_nome"


def para_texto(valor):
    """Converte qualquer célula para texto, mantendo nulos como NULL."""
    if valor is None:
        return None
    try:
        if pd.isna(valor):
            return None
    except (TypeError, ValueError):
        pass
    return str(valor)


mapa = []
resumo = []

for aba in xls.sheet_names:
    ano = int(re.search(r"(\d{4})", aba).group(1))
    pdf = xls.parse(aba, dtype=object)

    novos, vistos = [], {}
    for col in pdf.columns:
        n = normalizar_nome(col)
        if n in vistos:
            vistos[n] += 1
            n = f"{n}_{vistos[n]}"
        else:
            vistos[n] = 0
        novos.append(n)
        mapa.append((ano, aba, str(col), n))
    pdf.columns = novos

    pdf = pdf.apply(lambda s: s.map(para_texto)).astype(object)
    pdf = pdf.where(pd.notna(pdf), None)

    schema = StructType([StructField(c, StringType(), True) for c in pdf.columns])
    sdf = (
        spark.createDataFrame(pdf.values.tolist(), schema=schema)
        .withColumn("_ano_pede", F.lit(ano))
        .withColumn("_aba_origem", F.lit(aba))
        .withColumn("_arquivo_origem", F.lit(os.path.basename(CAMINHO_XLSX)))
        .withColumn("_ingestao_ts", F.current_timestamp())
    )

    tabela = f"{CATALOG}.{SCHEMA_BRONZE}.pede_{ano}"
    (sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela))
    resumo.append((tabela, sdf.count(), len(pdf.columns)))
    print(f"✔ {tabela}: {sdf.count()} linhas, {len(pdf.columns)} colunas")

# COMMAND ----------

mapa_sdf = spark.createDataFrame(mapa, "ano_pede INT, aba STRING, coluna_original STRING, coluna_bronze STRING")
mapa_sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.{SCHEMA_BRONZE}.mapa_colunas")
display(mapa_sdf)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 2022 AS ano, COUNT(*) AS linhas, COUNT(DISTINCT ra) AS alunos FROM workspace.pm_bronze.pede_2022
# MAGIC UNION ALL SELECT 2023, COUNT(*), COUNT(DISTINCT ra) FROM workspace.pm_bronze.pede_2023
# MAGIC UNION ALL SELECT 2024, COUNT(*), COUNT(DISTINCT ra) FROM workspace.pm_bronze.pede_2024
# MAGIC UNION ALL SELECT 2025, COUNT(*), COUNT(DISTINCT ra) FROM workspace.pm_bronze.pede_2025
# MAGIC ORDER BY ano;
