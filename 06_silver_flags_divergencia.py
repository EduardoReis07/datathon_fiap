# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 Silver - flags de divergência, zeros tratados, pedras e tabela final `aluno_ano`
# MAGIC
# MAGIC Gera a tabela final `pm_silver.aluno_ano`: pedras por ano, zeros tratados e flags de divergência. O valor original é preservado.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Cortes das pedras por ano - `ref_pedras`

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.pm_silver.ref_pedras AS
# MAGIC WITH cortes AS (
# MAGIC   SELECT * FROM VALUES
# MAGIC     (2022, 5.506, 6.868, 8.230, '2,405 a 5,506 | 5,506 a 6,868 | 6,868 a 8,230 | 8,230 a 9,294'),
# MAGIC     (2023, 5.506, 6.868, 8.230, '2,405 a 5,506 | 5,506 a 6,868 | 6,868 a 8,230 | 8,230 a 9,294'),
# MAGIC     (2024, 6.1,   7.2,   8.2,   'abaixo de 6,1 | 6,1 até 7,2 | 7,2 até 8,2 | 8,2 ou mais'),
# MAGIC     (2025, 6.2,   7.4,   8.5,   '2,7 a 6,2 | 6,2 a 7,4 | 7,4 a 8,5 | 8,5 a 9,8')
# MAGIC   AS t(ano_pede, corte_agata, corte_ametista, corte_topazio, faixas_publicadas)
# MAGIC )
# MAGIC SELECT ano_pede, 'Quartzo'  AS pedra, 1 AS pedra_ordem, CAST(0 AS DOUBLE)           AS inde_min, CAST(corte_agata AS DOUBLE)    AS inde_max, faixas_publicadas AS faixa_descricao FROM cortes
# MAGIC UNION ALL SELECT ano_pede, 'Ágata',    2, CAST(corte_agata AS DOUBLE),    CAST(corte_ametista AS DOUBLE), faixas_publicadas FROM cortes
# MAGIC UNION ALL SELECT ano_pede, 'Ametista', 3, CAST(corte_ametista AS DOUBLE), CAST(corte_topazio AS DOUBLE),  faixas_publicadas FROM cortes
# MAGIC UNION ALL SELECT ano_pede, 'Topázio',  4, CAST(corte_topazio AS DOUBLE),  CAST(99 AS DOUBLE),             faixas_publicadas FROM cortes;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.pm_silver.ref_pedras ORDER BY ano_pede, pedra_ordem;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Tabela final `aluno_ano`

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.pm_silver.aluno_ano AS
# MAGIC WITH junta AS (
# MAGIC   SELECT d.* EXCEPT (pedra, genero), d.pedra AS pedra_oficial,
# MAGIC     -- gênero divergente é erro de preenchimento: vale o do ano mais recente
# MAGIC     d.genero AS genero_original,
# MAGIC     first_value(d.genero) OVER (PARTITION BY v.id_aluno ORDER BY d.ano_pede DESC) AS genero,
# MAGIC     v.id_aluno, v.metodo_vinculo, v.confianca_vinculo, v.conflito_vinculo,
# MAGIC     lead(d.ano_pede) OVER (PARTITION BY v.id_aluno ORDER BY d.ano_pede) AS proximo_ano_na_base,
# MAGIC     max(d.ano_pede) OVER () AS ultimo_ano_da_base
# MAGIC   FROM workspace.pm_silver.aluno_ano_defasagem d
# MAGIC   JOIN workspace.pm_silver.vinculo_aluno v ON v.ano_pede = d.ano_pede AND v.ra = d.ra
# MAGIC ),
# MAGIC calc AS (
# MAGIC   SELECT j.*,
# MAGIC     ROUND(CASE
# MAGIC       WHEN ano_pede = 2022 THEN NULL
# MAGIC       WHEN segmento_programa IN ('Universitários', 'Formados') THEN NULL
# MAGIC       WHEN casa_magica_formula_propria THEN ida*0.5 + ieg*0.1 + iaa*0.1 + ips*0.1 + itp*0.1 + oe*0.1
# MAGIC       ELSE ian*0.1 + ida*0.2 + ieg*0.2 + iaa*0.1 + ips*0.1 + ipp*0.1 + ipv*0.2
# MAGIC     END, 4) AS inde_calc,
# MAGIC     CASE WHEN inde < 6 THEN 'Quartzo' WHEN inde < 7 THEN 'Ágata'
# MAGIC          WHEN inde < 8 THEN 'Ametista' WHEN inde IS NOT NULL THEN 'Topázio' END AS pedra_faixa_base,
# MAGIC     CASE WHEN iaa = 0 AND ano_pede >= 2023 AND segmento_programa NOT IN ('Universitários', 'Formados')
# MAGIC          THEN ROUND(inde / 0.9, 4) ELSE inde END AS inde_ajustado_iaa,
# MAGIC     CASE WHEN defasagem_original >= 0 THEN 10.0 WHEN defasagem_original >= -2 THEN 5.0
# MAGIC          WHEN defasagem_original IS NOT NULL THEN 2.5 END AS ian_calc,
# MAGIC     CASE WHEN ieg = 0 AND segmento_programa IN ('Universitários', 'Formados')                         THEN 'nao_se_aplica'
# MAGIC          WHEN ieg = 0 AND ano_pede = 2024 AND segmento_programa = 'Casa Mágica' AND ida = 0            THEN 'bloco_sem_avaliacao'
# MAGIC          WHEN ieg = 0                                                                                  THEN 'zero_isolado' END AS zero_motivo_ieg,
# MAGIC     CASE WHEN ida = 0 AND nota_mat IS NULL AND nota_por IS NULL AND nota_ing IS NULL                   THEN 'sem_notas'
# MAGIC          WHEN ida = 0 AND ano_pede = 2024 AND segmento_programa = 'Casa Mágica' AND ieg = 0            THEN 'bloco_sem_avaliacao'
# MAGIC          WHEN ida = 0                                                                                  THEN 'notas_zero' END AS zero_motivo_ida,
# MAGIC     CASE WHEN iaa = 0 THEN 'nao_resposta_provavel' END AS zero_motivo_iaa
# MAGIC   FROM junta j
# MAGIC ),
# MAGIC pedras AS (
# MAGIC   SELECT c.*, p.pedra, p.pedra_ordem
# MAGIC   FROM calc c
# MAGIC   LEFT JOIN workspace.pm_silver.ref_pedras p ON p.ano_pede = c.ano_pede AND c.inde >= p.inde_min AND c.inde < p.inde_max
# MAGIC ),
# MAGIC flags AS (
# MAGIC   SELECT *,
# MAGIC     coalesce(defasagem_original <> fase - fase_ideal, false)                          AS diverge_defasagem,
# MAGIC     coalesce(ian <> ian_calc, false)                                                  AS diverge_ian,
# MAGIC     -- idade_calc - 1 é aceita: a base conta a idade antes do aniversário de quem nasce no fim do ano
# MAGIC     coalesce(idade NOT IN (idade_calc, idade_calc - 1), false)                        AS diverge_idade,
# MAGIC     coalesce(data_nasc_corrigida <> data_nasc_referencia, false)                      AS diverge_data_nasc,
# MAGIC     coalesce(pedra_oficial <> pedra_faixa_base
# MAGIC              AND least(abs(inde - 6), abs(inde - 7), abs(inde - 8)) >= 0.001, false)  AS diverge_pedra,
# MAGIC     coalesce(pedra_oficial <> pedra, false)                                           AS pedra_ajustada_difere,
# MAGIC     coalesce(abs(inde - inde_calc) > 0.02, false)                                     AS diverge_inde,
# MAGIC     -- IAA 10,002 e IPV 10,01 são arredondamento da origem
# MAGIC     coalesce(greatest(inde, ian, ida, ieg, ips, ipp, itp, oe) > 10
# MAGIC           OR greatest(iaa, ipv) > 10.011
# MAGIC           OR least(inde, ian, ida, ieg, iaa, ips, ipp, ipv, itp, oe) < 0, false)      AS fora_escala,
# MAGIC     coalesce(iaa = 0, false)                                                          AS iaa_suspeito_zero,
# MAGIC     coalesce(genero <> genero_original, false)                                        AS genero_corrigido,
# MAGIC     coalesce(zero_motivo_ida = 'bloco_sem_avaliacao' AND zero_motivo_ieg = 'bloco_sem_avaliacao', false) AS flag_inde_suspeito
# MAGIC   FROM pedras
# MAGIC )
# MAGIC SELECT
# MAGIC   id_aluno, ano_pede, ra, metodo_vinculo, confianca_vinculo, conflito_vinculo,
# MAGIC   nome, genero, genero_original, data_nasc_original, data_nasc_corrigida, data_nasc_referencia, flag_data_corrigida,
# MAGIC   ano_nascimento, idade, idade_calc, flag_idade_formato_data, ano_ingresso,
# MAGIC   ano_pede - ano_ingresso AS anos_no_programa,
# MAGIC   CASE WHEN ano_pede < ultimo_ano_da_base THEN coalesce(proximo_ano_na_base = ano_pede + 1, false) END AS aparece_ano_seguinte,
# MAGIC   (ano_pede < ultimo_ano_da_base
# MAGIC     -- Universitários e Formados não existem em 2025: saem só da transição 2024->2025
# MAGIC     AND NOT (ano_pede = 2024 AND segmento_programa IN ('Universitários', 'Formados')))             AS elegivel_retencao,
# MAGIC   instituicao_original, instituicao_ensino, tipo_instituicao, escola,
# MAGIC   estrutura_fases, segmento_programa, fase_original, fase, turma, fase_ideal_original, fase_ideal,
# MAGIC   defasagem_original, faixa_defasagem_oficial,
# MAGIC   idade_31mar, esperado_aproximado, ano_escolar_esperado, ano_escolar_fase_inicio, ano_escolar_fase_fim,
# MAGIC   defasagem_anos_escolares, faixa_defasagem_comparavel, defasagem_comparavel_difere_oficial,
# MAGIC   inde, inde_calc, inde_ajustado_iaa,
# MAGIC   pedra, pedra_ordem, pedra_oficial, pedra_faixa_base, pedra_ajustada_difere,
# MAGIC   CASE WHEN inde IS NOT NULL THEN 'Avaliado'
# MAGIC        WHEN flag_incluir THEN 'Incluir (sem INDE)'
# MAGIC        ELSE 'Sem INDE' END AS status_avaliacao,
# MAGIC   flag_incluir,
# MAGIC   ian, ian_calc, ida, ieg, iaa, ips, ipp, ipv, itp, oe, ipp_original, ipv_original,
# MAGIC   CASE WHEN zero_motivo_ieg IN ('nao_se_aplica', 'bloco_sem_avaliacao') THEN NULL ELSE ieg END AS ieg_analise,
# MAGIC   CASE WHEN zero_motivo_ida IN ('sem_notas',     'bloco_sem_avaliacao') THEN NULL ELSE ida END AS ida_analise,
# MAGIC   CASE WHEN iaa = 0 THEN NULL ELSE least(iaa, 10) END AS iaa_analise,
# MAGIC   least(ipv, 10) AS ipv_analise,
# MAGIC   zero_motivo_ieg, zero_motivo_ida, zero_motivo_iaa,
# MAGIC   nota_mat, nota_por, nota_ing, qtd_avaliacoes, atingiu_pv, indicado_pv,
# MAGIC   diverge_defasagem, diverge_ian, diverge_idade, diverge_data_nasc, diverge_pedra, diverge_inde,
# MAGIC   fora_escala, iaa_suspeito_zero, flag_inde_suspeito, genero_corrigido,
# MAGIC   CAST(diverge_defasagem AS INT) + CAST(diverge_ian AS INT) + CAST(diverge_idade AS INT)
# MAGIC     + CAST(diverge_data_nasc AS INT) + CAST(diverge_pedra AS INT) + CAST(diverge_inde AS INT)
# MAGIC     + CAST(fora_escala AS INT) + CAST(iaa_suspeito_zero AS INT) + CAST(genero_corrigido AS INT) AS qtd_divergencias,
# MAGIC   CASE
# MAGIC     WHEN diverge_defasagem OR diverge_ian OR diverge_inde OR diverge_pedra OR flag_inde_suspeito OR coalesce(conflito_vinculo, false) THEN 'Alta'
# MAGIC     WHEN diverge_data_nasc OR diverge_idade OR genero_corrigido THEN 'Média'
# MAGIC     WHEN fora_escala OR iaa_suspeito_zero OR zero_motivo_ieg = 'zero_isolado' OR zero_motivo_ida IS NOT NULL THEN 'Baixa'
# MAGIC     ELSE 'Nenhuma'
# MAGIC   END AS severidade,
# MAGIC   ingestao_bronze_ts,
# MAGIC   current_timestamp() AS processamento_silver_ts
# MAGIC FROM flags;

# COMMAND ----------

final = spark.table("workspace.pm_silver.aluno_ano")
linhas, esperado = final.count(), spark.table("workspace.pm_silver.aluno_ano_defasagem").count()
assert linhas == esperado, f"aluno_ano tem {linhas} linhas e a entrada tem {esperado}"
assert final.select("id_aluno", "ano_pede").distinct().count() == linhas, "id_aluno repetido no mesmo ano"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência - flags por ano

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, COUNT(*) AS alunos,
# MAGIC        COUNT_IF(diverge_defasagem) AS defasagem, COUNT_IF(diverge_ian)   AS ian,
# MAGIC        COUNT_IF(diverge_idade)     AS idade,     COUNT_IF(diverge_data_nasc) AS data_nasc,
# MAGIC        COUNT_IF(diverge_pedra)     AS pedra_oficial_x_6_7_8, COUNT_IF(diverge_inde)  AS inde,
# MAGIC        COUNT_IF(fora_escala)       AS fora_escala, COUNT_IF(iaa_suspeito_zero) AS iaa_zero,
# MAGIC        COUNT_IF(flag_inde_suspeito) AS inde_suspeito,
# MAGIC        COUNT_IF(severidade = 'Alta') AS severidade_alta
# MAGIC FROM workspace.pm_silver.aluno_ano
# MAGIC GROUP BY ano_pede ORDER BY ano_pede;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência - zeros: média original × média para análise

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede,
# MAGIC        ROUND(AVG(iaa), 2) AS iaa_media_original, ROUND(AVG(iaa_analise), 2) AS iaa_media_analise,
# MAGIC        ROUND(AVG(ieg), 2) AS ieg_media_original, ROUND(AVG(ieg_analise), 2) AS ieg_media_analise,
# MAGIC        ROUND(AVG(ida), 2) AS ida_media_original, ROUND(AVG(ida_analise), 2) AS ida_media_analise
# MAGIC FROM workspace.pm_silver.aluno_ano GROUP BY ano_pede ORDER BY ano_pede;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, 'ieg' AS indicador, zero_motivo_ieg AS motivo, COUNT(*) AS linhas FROM workspace.pm_silver.aluno_ano WHERE zero_motivo_ieg IS NOT NULL GROUP BY ALL
# MAGIC UNION ALL SELECT ano_pede, 'ida', zero_motivo_ida, COUNT(*) FROM workspace.pm_silver.aluno_ano WHERE zero_motivo_ida IS NOT NULL GROUP BY ALL
# MAGIC UNION ALL SELECT ano_pede, 'iaa', zero_motivo_iaa, COUNT(*) FROM workspace.pm_silver.aluno_ano WHERE zero_motivo_iaa IS NOT NULL GROUP BY ALL
# MAGIC ORDER BY indicador, ano_pede, motivo;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência - pedras: oficial × ajustada

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, pedra_oficial, pedra, COUNT(*) AS alunos
# MAGIC FROM workspace.pm_silver.aluno_ano
# MAGIC WHERE inde IS NOT NULL
# MAGIC GROUP BY ALL ORDER BY ano_pede, pedra_oficial, pedra;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, COUNT(*) AS avaliados, COUNT_IF(pedra_ajustada_difere) AS pedra_mudou,
# MAGIC        ROUND(100 * COUNT_IF(pedra_ajustada_difere) / COUNT(*), 1) AS pct_mudou
# MAGIC FROM workspace.pm_silver.aluno_ano WHERE inde IS NOT NULL
# MAGIC GROUP BY ano_pede ORDER BY ano_pede;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência - retenção (sem Universitários e Formados só em 2024 > 2025)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede AS ano_origem,
# MAGIC        COUNT(*) AS alunos,
# MAGIC        ROUND(100 * AVG(CASE WHEN aparece_ano_seguinte THEN 1 ELSE 0 END), 1) AS pct_permanece_todos,
# MAGIC        COUNT_IF(elegivel_retencao) AS alunos_elegiveis,
# MAGIC        ROUND(100 * COUNT_IF(elegivel_retencao AND aparece_ano_seguinte) / COUNT_IF(elegivel_retencao), 1) AS pct_permanece_elegiveis
# MAGIC FROM workspace.pm_silver.aluno_ano
# MAGIC WHERE ano_pede < 2025
# MAGIC GROUP BY ano_pede ORDER BY ano_pede;
