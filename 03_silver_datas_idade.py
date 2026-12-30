# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 Silver - datas de nascimento e idade
# MAGIC
# MAGIC Corrige as datas de nascimento de 2023 e cria a idade calculada (`pm_silver.aluno_ano_datas`).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.pm_silver.aluno_ano_datas AS
# MAGIC WITH datas AS (
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN data_nasc_raw LIKE '____-__-__%' THEN to_date(substr(data_nasc_raw, 1, 10))
# MAGIC       ELSE to_date(try_to_timestamp(data_nasc_raw, 'M/d/yyyy'))
# MAGIC     -- 2023: o Excel em pt-BR inverteu dia e mês nas células gravadas como data
# MAGIC     END AS data_nasc_original,
# MAGIC     CASE
# MAGIC       WHEN ano_pede = 2023 AND data_nasc_raw LIKE '____-__-__%'
# MAGIC         THEN make_date(CAST(substr(data_nasc_raw, 1, 4) AS INT),
# MAGIC                        CAST(substr(data_nasc_raw, 9, 2) AS INT),
# MAGIC                        CAST(substr(data_nasc_raw, 6, 2) AS INT))
# MAGIC       WHEN data_nasc_raw LIKE '____-__-__%' THEN to_date(substr(data_nasc_raw, 1, 10))
# MAGIC       ELSE to_date(try_to_timestamp(data_nasc_raw, 'M/d/yyyy'))
# MAGIC     END AS data_nasc_corrigida,
# MAGIC     (ano_pede = 2023 AND data_nasc_raw LIKE '____-__-__%') AS flag_data_corrigida,
# MAGIC     CASE WHEN idade_raw LIKE '1900-01-%' THEN CAST(substr(idade_raw, 9, 2) AS INT)
# MAGIC          ELSE try_cast(try_cast(idade_raw AS DOUBLE) AS INT) END AS idade,
# MAGIC     (idade_raw LIKE '1900-01-%') AS flag_idade_formato_data
# MAGIC   FROM workspace.pm_silver.aluno_ano_base
# MAGIC )
# MAGIC SELECT
# MAGIC   * EXCEPT (data_nasc_raw, idade_raw),
# MAGIC   coalesce(year(data_nasc_corrigida), ano_nasc_2022) AS ano_nascimento,
# MAGIC   ano_pede - coalesce(year(data_nasc_corrigida), ano_nasc_2022) AS idade_calc
# MAGIC FROM datas;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS alunos_23_24,
# MAGIC   ROUND(100 * AVG(CASE WHEN a.data_nasc_original  = b.data_nasc_corrigida THEN 1 ELSE 0 END), 1) AS pct_igual_sem_correcao,
# MAGIC   ROUND(100 * AVG(CASE WHEN a.data_nasc_corrigida = b.data_nasc_corrigida THEN 1 ELSE 0 END), 1) AS pct_igual_com_correcao,
# MAGIC   ROUND(100 * AVG(CASE WHEN year(a.data_nasc_corrigida) = year(b.data_nasc_corrigida) THEN 1 ELSE 0 END), 1) AS pct_ano_igual
# MAGIC FROM workspace.pm_silver.aluno_ano_datas a
# MAGIC JOIN workspace.pm_silver.aluno_ano_datas b ON a.ra = b.ra AND a.ano_pede = 2023 AND b.ano_pede = 2024;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede,
# MAGIC        COUNT_IF(flag_data_corrigida)     AS datas_corrigidas,
# MAGIC        COUNT_IF(flag_idade_formato_data) AS idades_em_formato_data,
# MAGIC        ROUND(100 * AVG(CASE WHEN idade = idade_calc THEN 1 ELSE 0 END), 1) AS pct_idade_igual_calc,
# MAGIC        COUNT_IF(ano_nascimento IS NULL)  AS sem_ano_nascimento
# MAGIC FROM workspace.pm_silver.aluno_ano_datas
# MAGIC GROUP BY ano_pede ORDER BY ano_pede;
