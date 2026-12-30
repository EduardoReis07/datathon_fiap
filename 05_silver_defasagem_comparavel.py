# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 Silver - defasagem comparável e segmentos do programa
# MAGIC
# MAGIC Calcula a defasagem em anos escolares e os segmentos. Comparável entre 2022 e 2024; 2025 usa fases de 1 ano e não se compara direto.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Tabelas de referência `ref_fases` e `ref_fases_depara`

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.pm_silver.ref_fases AS
# MAGIC SELECT * FROM VALUES
# MAGIC   ('Estrutura até 2024',  0, 'ALFA',                    '1º e 2º ano',   1,    2,    7,  8,  'Idade ideal oficial 7-8 anos (supõe entrada aos 7; não usada no cálculo)'),
# MAGIC   ('Estrutura até 2024',  1, 'Fase 1',                  '3º e 4º ano',   3,    4,    9,  9,  'Idade ideal oficial 9 anos (a Tabela 4 cita 8-9)'),
# MAGIC   ('Estrutura até 2024',  2, 'Fase 2',                  '5º e 6º ano',   5,    6,    10, 11, NULL),
# MAGIC   ('Estrutura até 2024',  3, 'Fase 3',                  '7º e 8º ano',   7,    8,    12, 13, NULL),
# MAGIC   ('Estrutura até 2024',  4, 'Fase 4',                  '9º ano',        9,    9,    14, 14, NULL),
# MAGIC   ('Estrutura até 2024',  5, 'Fase 5 (1º EM)',          '1º EM',         10,   10,   15, 15, NULL),
# MAGIC   ('Estrutura até 2024',  6, 'Fase 6 (2º EM)',          '2º EM',         11,   11,   16, 16, NULL),
# MAGIC   ('Estrutura até 2024',  7, 'Fase 7 (3º EM)',          '3º EM',         12,   12,   17, 17, NULL),
# MAGIC   ('Estrutura até 2024',  8, 'Fase 8 (Universitários)', 'Universitários', 13,  13,   18, 99, 'Sem correspondência em 2025: a base de 2025 não traz universitários'),
# MAGIC   ('Estrutura 2025',      0, 'ALFA',                    '1º e 2º ano',   1,    2,    0,  7,  'Ideal até 7 anos'),
# MAGIC   ('Estrutura 2025',      1, 'Fase 1',                  '3º ano',        3,    3,    8,  8,  NULL),
# MAGIC   ('Estrutura 2025',      2, 'Fase 2',                  '4º ano',        4,    4,    9,  9,  NULL),
# MAGIC   ('Estrutura 2025',      3, 'Fase 3',                  '5º ano',        5,    5,    10, 10, NULL),
# MAGIC   ('Estrutura 2025',      4, 'Fase 4',                  '6º ano',        6,    6,    11, 11, NULL),
# MAGIC   ('Estrutura 2025',      5, 'Fase 5',                  '7º ano',        7,    7,    12, 12, NULL),
# MAGIC   ('Estrutura 2025',      6, 'Fase 6',                  '8º ano',        8,    8,    13, 13, NULL),
# MAGIC   ('Estrutura 2025',      7, 'Fase 7',                  '9º ano',        9,    9,    14, 14, NULL),
# MAGIC   ('Estrutura 2025',      8, 'Fase 8 (1º EM)',          '1º ano EM',     10,   10,   15, 15, NULL),
# MAGIC   ('Estrutura 2025',      9, 'Fase 9 (2º EM)',          '2º ano EM',     11,   11,   16, 16, NULL),
# MAGIC   ('Estrutura 2025',     10, 'Fase 10 (3º EM)',         '3º ano EM',     12,   12,   17, 17, NULL),
# MAGIC   ('Estrutura 2025',     11, 'Fase 11 (Casa Mágica)',   'Casa Mágica',   CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT), 'Ensino médio técnico: sem ano escolar regular')
# MAGIC AS t(estrutura_fases, fase, rotulo, ano_escolar_oficial, ano_escolar_inicio, ano_escolar_fim, idade_ideal_min, idade_ideal_max, observacao);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.pm_silver.ref_fases_depara AS
# MAGIC SELECT o.fase AS fase_ate_2024, o.rotulo AS rotulo_ate_2024, o.ano_escolar_oficial AS ano_escolar_ate_2024,
# MAGIC        o.ano_escolar_inicio AS ano_escolar_inicio_ate_2024, o.ano_escolar_fim AS ano_escolar_fim_ate_2024,
# MAGIC        o.idade_ideal_min, o.idade_ideal_max,
# MAGIC        n.fase AS fase_2025, n.rotulo AS rotulo_2025, n.ano_escolar_oficial AS ano_escolar_2025
# MAGIC FROM workspace.pm_silver.ref_fases o
# MAGIC LEFT JOIN workspace.pm_silver.ref_fases n
# MAGIC   ON n.estrutura_fases = 'Estrutura 2025'
# MAGIC  AND n.ano_escolar_inicio IS NOT NULL
# MAGIC  AND n.ano_escolar_inicio <= o.ano_escolar_fim AND n.ano_escolar_fim >= o.ano_escolar_inicio
# MAGIC WHERE o.estrutura_fases = 'Estrutura até 2024' AND o.fase <> 8
# MAGIC UNION ALL
# MAGIC SELECT o.fase, o.rotulo, o.ano_escolar_oficial, o.ano_escolar_inicio, o.ano_escolar_fim, o.idade_ideal_min, o.idade_ideal_max,
# MAGIC        CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS STRING)
# MAGIC FROM workspace.pm_silver.ref_fases o WHERE o.estrutura_fases = 'Estrutura até 2024' AND o.fase = 8
# MAGIC UNION ALL
# MAGIC SELECT 7, 'Fase 7, turma 7E (Casa Mágica)', '3º EM', 12, 12, 17, 17, 11, 'Fase 11 (Casa Mágica)', 'Casa Mágica';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.pm_silver.ref_fases ORDER BY estrutura_fases DESC, fase;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.pm_silver.ref_fases_depara ORDER BY fase_ate_2024, fase_2025;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Tabela `aluno_ano_defasagem`

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.pm_silver.aluno_ano_defasagem AS
# MAGIC WITH ref AS (
# MAGIC   SELECT d.ano_pede, d.ra,
# MAGIC          first_value(d.data_nasc_corrigida, true) OVER (PARTITION BY v.id_aluno ORDER BY d.ano_pede DESC) AS data_nasc_referencia
# MAGIC   FROM workspace.pm_silver.aluno_ano_datas d
# MAGIC   JOIN workspace.pm_silver.vinculo_aluno v ON v.ano_pede = d.ano_pede AND v.ra = d.ra
# MAGIC ),
# MAGIC base AS (
# MAGIC   SELECT d.*, r.data_nasc_referencia,
# MAGIC     CASE WHEN d.ano_pede >= 2025 THEN 'Estrutura 2025' ELSE 'Estrutura até 2024' END AS estrutura_fases,
# MAGIC     CASE
# MAGIC       WHEN d.fase = 0 THEN 'Alfa'
# MAGIC       WHEN d.ano_pede <= 2024 AND d.fase = 8 THEN 'Universitários'
# MAGIC       WHEN d.ano_pede <= 2024 AND d.fase = 9 THEN 'Formados'
# MAGIC       WHEN d.ano_pede =  2024 AND upper(d.fase_original) = '7E' THEN 'Casa Mágica'
# MAGIC       WHEN d.ano_pede >= 2025 AND d.fase = 11 THEN 'Casa Mágica'
# MAGIC       ELSE 'Regular'
# MAGIC     END AS segmento_programa,
# MAGIC     (d.ano_pede >= 2025 AND d.fase = 11) AS casa_magica_formula_propria,
# MAGIC     (r.data_nasc_referencia IS NULL) AS esperado_aproximado,
# MAGIC     CASE WHEN r.data_nasc_referencia IS NOT NULL
# MAGIC          THEN CAST(floor(months_between(make_date(d.ano_pede, 3, 31), r.data_nasc_referencia) / 12) AS INT) END AS idade_31mar
# MAGIC   FROM workspace.pm_silver.aluno_ano_datas d
# MAGIC   LEFT JOIN ref r ON r.ano_pede = d.ano_pede AND r.ra = d.ra
# MAGIC ),
# MAGIC seg AS (
# MAGIC   SELECT b.*,
# MAGIC     -- idade em 31/03 (corte de matrícula) - 5; sem data: ano - ano de nascimento - 6
# MAGIC     CAST(least(13, greatest(1, coalesce(b.idade_31mar, b.ano_pede - b.ano_nascimento - 1) - 5)) AS INT) AS ano_escolar_esperado,
# MAGIC     atual.ano_escolar_inicio AS ano_escolar_fase_inicio,
# MAGIC     atual.ano_escolar_fim    AS ano_escolar_fase_fim
# MAGIC   FROM base b
# MAGIC   LEFT JOIN workspace.pm_silver.ref_fases atual ON atual.estrutura_fases = b.estrutura_fases AND atual.fase = b.fase
# MAGIC ),
# MAGIC calc AS (
# MAGIC   SELECT *,
# MAGIC     -- distância até a faixa da fase: 0 dentro, negativo atrasado, positivo adiantado
# MAGIC     CASE WHEN ano_escolar_fase_inicio IS NULL THEN NULL
# MAGIC          WHEN ano_escolar_esperado < ano_escolar_fase_inicio THEN ano_escolar_fase_inicio - ano_escolar_esperado
# MAGIC          WHEN ano_escolar_esperado > ano_escolar_fase_fim    THEN ano_escolar_fase_fim    - ano_escolar_esperado
# MAGIC          ELSE 0 END AS defasagem_anos_escolares
# MAGIC   FROM seg
# MAGIC )
# MAGIC SELECT
# MAGIC   * EXCEPT (ipp_original, ipv_original, idade_31mar),
# MAGIC   idade_31mar,
# MAGIC   CASE WHEN casa_magica_formula_propria THEN NULL ELSE ipp_original END AS ipp,
# MAGIC   CASE WHEN casa_magica_formula_propria THEN NULL ELSE ipv_original END AS ipv,
# MAGIC   CASE WHEN casa_magica_formula_propria THEN ipp_original END AS itp,
# MAGIC   CASE WHEN casa_magica_formula_propria THEN ipv_original END AS oe,
# MAGIC   ipp_original, ipv_original,
# MAGIC   CASE WHEN defasagem_anos_escolares >= 0  THEN 'Em fase ou adiantado'
# MAGIC        WHEN defasagem_anos_escolares >= -2 THEN 'Moderada (1-2 anos escolares)'
# MAGIC        WHEN defasagem_anos_escolares IS NOT NULL THEN 'Severa (3+ anos escolares)'
# MAGIC   END AS faixa_defasagem_comparavel,
# MAGIC   CASE WHEN defasagem_original >= 0  THEN 'Em fase ou adiantado'
# MAGIC        WHEN defasagem_original >= -2 THEN 'Moderada (1-2 fases)'
# MAGIC        WHEN defasagem_original IS NOT NULL THEN 'Severa (3+ fases)'
# MAGIC   END AS faixa_defasagem_oficial,
# MAGIC   coalesce((defasagem_original >= 0) <> (defasagem_anos_escolares >= 0), false) AS defasagem_comparavel_difere_oficial
# MAGIC FROM calc;

# COMMAND ----------

sem_base = spark.sql("SELECT COUNT(*) FROM workspace.pm_silver.aluno_ano_defasagem WHERE idade_31mar IS NULL AND ano_nascimento IS NULL").collect()[0][0]
assert sem_base == 0, f"{sem_base} linhas sem data e sem ano de nascimento: ano_escolar_esperado não tem base"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, segmento_programa, COUNT(*) AS alunos,
# MAGIC        COUNT_IF(defasagem_anos_escolares IS NULL) AS sem_defasagem_comparavel,
# MAGIC        COUNT_IF(esperado_aproximado)              AS esperado_aproximado
# MAGIC FROM workspace.pm_silver.aluno_ano_defasagem
# MAGIC GROUP BY ALL ORDER BY ano_pede, segmento_programa;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, defasagem_anos_escolares, COUNT(*) AS alunos
# MAGIC FROM workspace.pm_silver.aluno_ano_defasagem
# MAGIC WHERE defasagem_anos_escolares IS NOT NULL
# MAGIC GROUP BY ALL ORDER BY ano_pede, defasagem_anos_escolares;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede,
# MAGIC        ROUND(100 * AVG(CASE WHEN faixa_defasagem_comparavel = 'Em fase ou adiantado' THEN 1 ELSE 0 END), 1) AS pct_em_fase,
# MAGIC        ROUND(100 * AVG(CASE WHEN faixa_defasagem_comparavel LIKE 'Moderada%' THEN 1 ELSE 0 END), 1)          AS pct_moderada,
# MAGIC        ROUND(100 * AVG(CASE WHEN faixa_defasagem_comparavel LIKE 'Severa%' THEN 1 ELSE 0 END), 1)            AS pct_severa,
# MAGIC        ROUND(100 * AVG(CASE WHEN defasagem_comparavel_difere_oficial THEN 1 ELSE 0 END), 1)                  AS pct_difere_da_oficial
# MAGIC FROM workspace.pm_silver.aluno_ano_defasagem
# MAGIC WHERE defasagem_anos_escolares IS NOT NULL
# MAGIC GROUP BY ano_pede ORDER BY ano_pede;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, fase_ideal, fase_ideal_original, COUNT(*) AS alunos
# MAGIC FROM workspace.pm_silver.aluno_ano_defasagem
# MAGIC WHERE fase_ideal IN (0, 1)
# MAGIC GROUP BY ALL ORDER BY ano_pede, fase_ideal, alunos DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT d.ano_pede, d.fase,
# MAGIC        COUNT(*) AS alunos_em_fase_pela_base,
# MAGIC        COUNT_IF(d.defasagem_anos_escolares <> 0) AS fora_da_faixa,
# MAGIC        ROUND(100 * COUNT_IF(d.defasagem_anos_escolares <> 0) / COUNT(*), 1) AS pct_fora
# MAGIC FROM workspace.pm_silver.aluno_ano_defasagem d
# MAGIC WHERE d.defasagem_original = 0 AND d.defasagem_anos_escolares IS NOT NULL AND d.segmento_programa IN ('Alfa', 'Regular')
# MAGIC GROUP BY ALL ORDER BY d.ano_pede, d.fase;
