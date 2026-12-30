# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 Silver - esquema canônico
# MAGIC
# MAGIC Empilha as 4 abas num esquema único (`pm_silver.aluno_ano_base`), com tipos e categorias padronizados.

# COMMAND ----------

abas = [
    """
    SELECT 2022 AS ano_pede, ra, nome, genero, CAST(NULL AS STRING) AS data_nasc_raw, ano_nasc AS ano_nasc_raw, idade_22 AS idade_raw,
          ano_ingresso, instituicao_de_ensino AS instituicao_raw, CAST(NULL AS STRING) AS escola, fase AS fase_raw, turma,
          fase_ideal AS fase_ideal_raw, defas AS defasagem_raw, inde_22 AS inde_raw, pedra_22 AS pedra_raw, ian, ida, ieg, iaa, ips,
          CAST(NULL AS STRING) AS ipp, ipv, matem AS mat, portug AS por, ingles AS ing, no_av, atingiu_pv, indicado,
          CAST(NULL AS STRING) AS inde_22_hist, CAST(NULL AS STRING) AS inde_23_hist, CAST(NULL AS STRING) AS inde_24_hist,
          _ingestao_ts
    FROM workspace.pm_bronze.pede_2022
    """,
    """
    SELECT 2023 AS ano_pede, ra, nome_anonimizado AS nome, genero, data_de_nasc AS data_nasc_raw,
          CAST(NULL AS STRING) AS ano_nasc_raw, idade AS idade_raw, ano_ingresso, instituicao_de_ensino AS instituicao_raw,
          CAST(NULL AS STRING) AS escola, fase AS fase_raw, turma, fase_ideal AS fase_ideal_raw, defasagem AS defasagem_raw,
          inde_2023 AS inde_raw, pedra_2023 AS pedra_raw, ian, ida, ieg, iaa, ips, ipp, ipv, mat, por, ing, no_av, atingiu_pv,
          indicado, CAST(NULL AS STRING) AS inde_22_hist, CAST(NULL AS STRING) AS inde_23_hist, CAST(NULL AS STRING) AS inde_24_hist,
          _ingestao_ts
    FROM workspace.pm_bronze.pede_2023
    """,
    """
    SELECT 2024 AS ano_pede, ra, nome_anonimizado AS nome, genero, data_de_nasc AS data_nasc_raw,
          CAST(NULL AS STRING) AS ano_nasc_raw, idade AS idade_raw, ano_ingresso, instituicao_de_ensino AS instituicao_raw, escola,
          fase AS fase_raw, turma, fase_ideal AS fase_ideal_raw, defasagem AS defasagem_raw, inde_2024 AS inde_raw,
          pedra_2024 AS pedra_raw, ian, ida, ieg, iaa, ips, ipp, ipv, mat, por, ing, no_av, atingiu_pv, indicado,
          CAST(NULL AS STRING) AS inde_22_hist, CAST(NULL AS STRING) AS inde_23_hist, CAST(NULL AS STRING) AS inde_24_hist,
          _ingestao_ts
    FROM workspace.pm_bronze.pede_2024
    """,
    """
    SELECT 2025 AS ano_pede, ra, nome, genero, data_de_nasc AS data_nasc_raw, CAST(NULL AS STRING) AS ano_nasc_raw,
          idade AS idade_raw, ano_ingresso, instituicao_de_ensino AS instituicao_raw, escola, fase AS fase_raw, turma,
          fase_ideal AS fase_ideal_raw, defasagem AS defasagem_raw, inde_2025 AS inde_raw, pedra_2025 AS pedra_raw, ian, ida, ieg,
          iaa, ips, ipp, ipv, mat, por, ing, no_av, atingiu_pv, indicado, inde_22 AS inde_22_hist, inde_23 AS inde_23_hist,
          inde_24 AS inde_24_hist, _ingestao_ts
    FROM workspace.pm_bronze.pede_2025
    """,
]

empilhado = spark.sql(abas[0])
for consulta in abas[1:]:
    empilhado = empilhado.unionByName(spark.sql(consulta))
empilhado.createOrReplaceTempView("empilhado")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.pm_silver.aluno_ano_base AS
# MAGIC SELECT
# MAGIC   ano_pede,
# MAGIC   trim(ra) AS ra,
# MAGIC   trim(nome) AS nome,
# MAGIC   CASE WHEN trim(genero) IN ('Menina', 'Feminino') THEN 'Feminino'
# MAGIC        WHEN trim(genero) IN ('Menino', 'Masculino') THEN 'Masculino'
# MAGIC        ELSE 'Não informado' END AS genero,
# MAGIC   trim(data_nasc_raw) AS data_nasc_raw,
# MAGIC   try_cast(try_cast(ano_nasc_raw AS DOUBLE) AS INT) AS ano_nasc_2022,
# MAGIC   trim(idade_raw) AS idade_raw,
# MAGIC   try_cast(try_cast(ano_ingresso AS DOUBLE) AS INT) AS ano_ingresso,
# MAGIC   trim(instituicao_raw) AS instituicao_original,
# MAGIC   CASE
# MAGIC     WHEN instituicao_raw IS NULL THEN 'Não informado'
# MAGIC     WHEN lower(trim(instituicao_raw)) IN ('pública', 'escola pública') THEN 'Pública'
# MAGIC     WHEN lower(trim(instituicao_raw)) LIKE 'privada - programa de apadrinhamento%' THEN 'Privada - Programa de Apadrinhamento'
# MAGIC     WHEN lower(trim(instituicao_raw)) LIKE 'privada *parcerias com bolsa%' THEN 'Privada - Parceria com Bolsa 100%'
# MAGIC     WHEN lower(trim(instituicao_raw)) LIKE 'privada - pagamento por%' THEN 'Privada - Empresa Parceira'
# MAGIC     WHEN lower(trim(instituicao_raw)) = 'privada' THEN 'Privada'
# MAGIC     WHEN lower(trim(instituicao_raw)) = 'rede decisão' THEN 'Privada - Rede Decisão'
# MAGIC     WHEN lower(trim(instituicao_raw)) = 'escola jp ii' THEN 'Privada - Escola JP II'
# MAGIC     WHEN lower(trim(instituicao_raw)) LIKE 'concluiu o 3%' THEN 'Concluiu o Ensino Médio'
# MAGIC     WHEN lower(trim(instituicao_raw)) LIKE 'bolsista universit%' THEN 'Universitário / Formado'
# MAGIC     ELSE 'Outro'
# MAGIC   END AS instituicao_ensino,
# MAGIC   CASE
# MAGIC     WHEN instituicao_raw IS NULL THEN 'Não informado'
# MAGIC     WHEN lower(trim(instituicao_raw)) IN ('pública', 'escola pública') THEN 'Pública'
# MAGIC     WHEN lower(trim(instituicao_raw)) LIKE 'privada%' OR lower(trim(instituicao_raw)) IN ('rede decisão', 'escola jp ii') THEN 'Privada'
# MAGIC     WHEN lower(trim(instituicao_raw)) LIKE 'concluiu%' OR lower(trim(instituicao_raw)) LIKE 'bolsista universit%' THEN 'Pós-Ensino Médio'
# MAGIC     ELSE 'Outro'
# MAGIC   END AS tipo_instituicao,
# MAGIC   trim(escola) AS escola,
# MAGIC   trim(fase_raw) AS fase_original,
# MAGIC   CASE WHEN upper(trim(fase_raw)) LIKE 'ALFA%' THEN 0
# MAGIC        ELSE try_cast(regexp_extract(fase_raw, '([0-9]+)', 1) AS INT) END AS fase,
# MAGIC   trim(turma) AS turma,
# MAGIC   regexp_replace(trim(fase_ideal_raw), '\\s+', ' ') AS fase_ideal_original,
# MAGIC   CASE WHEN upper(trim(fase_ideal_raw)) LIKE 'ALFA%' THEN 0
# MAGIC        ELSE try_cast(regexp_extract(fase_ideal_raw, 'Fase ([0-9]+)', 1) AS INT) END AS fase_ideal,
# MAGIC   try_cast(try_cast(defasagem_raw AS DOUBLE) AS INT) AS defasagem_original,
# MAGIC   -- try_cast: o serverless roda em modo ANSI e "INCLUIR" quebraria um cast
# MAGIC   try_cast(inde_raw AS DOUBLE) AS inde,
# MAGIC   CASE lower(translate(trim(pedra_raw), 'ÁáÃã', 'AaAa'))
# MAGIC        WHEN 'quartzo' THEN 'Quartzo' WHEN 'agata' THEN 'Ágata'
# MAGIC        WHEN 'ametista' THEN 'Ametista' WHEN 'topazio' THEN 'Topázio' END AS pedra,
# MAGIC   coalesce(upper(trim(inde_raw)) = 'INCLUIR' OR upper(trim(pedra_raw)) = 'INCLUIR', false) AS flag_incluir,
# MAGIC   try_cast(ian AS DOUBLE) AS ian,
# MAGIC   try_cast(ida AS DOUBLE) AS ida,
# MAGIC   try_cast(ieg AS DOUBLE) AS ieg,
# MAGIC   try_cast(iaa AS DOUBLE) AS iaa,
# MAGIC   try_cast(ips AS DOUBLE) AS ips,
# MAGIC   try_cast(ipp AS DOUBLE) AS ipp_original,
# MAGIC   try_cast(ipv AS DOUBLE) AS ipv_original,
# MAGIC   try_cast(mat AS DOUBLE) AS nota_mat,
# MAGIC   try_cast(por AS DOUBLE) AS nota_por,
# MAGIC   try_cast(ing AS DOUBLE) AS nota_ing,
# MAGIC   try_cast(try_cast(no_av AS DOUBLE) AS INT) AS qtd_avaliacoes,
# MAGIC   CASE trim(atingiu_pv) WHEN 'Sim' THEN true WHEN 'Não' THEN false END AS atingiu_pv,
# MAGIC   CASE trim(indicado) WHEN 'Sim' THEN true WHEN 'Não' THEN false END AS indicado_pv,
# MAGIC   try_cast(inde_22_hist AS DOUBLE) AS inde_22_hist,
# MAGIC   try_cast(inde_23_hist AS DOUBLE) AS inde_23_hist,
# MAGIC   try_cast(inde_24_hist AS DOUBLE) AS inde_24_hist,
# MAGIC   _ingestao_ts AS ingestao_bronze_ts
# MAGIC FROM empilhado;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Valores que a conversão não reconhece

# COMMAND ----------

numericas = ["ano_nasc_raw", "ano_ingresso", "defasagem_raw", "inde_raw", "ian", "ida", "ieg", "iaa", "ips", "ipp", "ipv",
             "mat", "por", "ing", "no_av", "inde_22_hist", "inde_23_hist", "inde_24_hist"]
regras = {c: f"try_cast({c} AS DOUBLE) IS NULL AND upper(trim({c})) <> 'INCLUIR'" for c in numericas}
regras["genero"] = "trim(genero) NOT IN ('Menina', 'Menino', 'Feminino', 'Masculino')"
regras["pedra_raw"] = "lower(translate(trim(pedra_raw), 'ÁáÃã', 'AaAa')) NOT IN ('quartzo', 'agata', 'ametista', 'topazio', 'incluir')"
regras["atingiu_pv"] = "trim(atingiu_pv) NOT IN ('Sim', 'Não')"
regras["indicado"] = "trim(indicado) NOT IN ('Sim', 'Não')"

contagem = spark.sql("SELECT " + ", ".join(f"count_if({sql}) AS {c}" for c, sql in regras.items()) + " FROM empilhado").collect()[0].asDict()
outros = spark.sql("""SELECT COUNT(*) FROM workspace.pm_silver.aluno_ano_base
                      WHERE instituicao_ensino = 'Outro' AND lower(instituicao_original) <> 'nenhuma das opções acima'""").collect()[0][0]
contagem["instituicao_raw"] = outros
novos = {c: n for c, n in contagem.items() if n}
assert not novos, f"Valores não reconhecidos na origem (coluna: linhas): {novos}"
print("Todos os valores da origem foram reconhecidos.")
spark.catalog.dropTempView("empilhado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, COUNT(*) AS linhas, COUNT(DISTINCT ra) AS ras_distintos,
# MAGIC        COUNT_IF(fase IS NULL) AS fase_nula, COUNT_IF(fase_ideal IS NULL) AS fase_ideal_nula,
# MAGIC        COUNT_IF(flag_incluir) AS incluir
# MAGIC FROM workspace.pm_silver.aluno_ano_base
# MAGIC GROUP BY ano_pede ORDER BY ano_pede;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'genero' AS campo, genero AS valor, COUNT(*) AS n FROM workspace.pm_silver.aluno_ano_base GROUP BY ALL
# MAGIC UNION ALL SELECT 'pedra', coalesce(pedra, '(nulo)'), COUNT(*) FROM workspace.pm_silver.aluno_ano_base GROUP BY ALL
# MAGIC UNION ALL SELECT 'tipo_instituicao', tipo_instituicao, COUNT(*) FROM workspace.pm_silver.aluno_ano_base GROUP BY ALL
# MAGIC ORDER BY campo, n DESC;
