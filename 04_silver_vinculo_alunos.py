# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 Silver - vínculo de alunos entre anos (`id_aluno`)
# MAGIC
# MAGIC Cria o `id_aluno`: 2022-2024 pelo RA; 2025 ligado a 2024 pelo INDE (`pm_silver.vinculo_aluno`).

# COMMAND ----------

import pandas as pd
import numpy as np

ENTRADA = "workspace.pm_silver.aluno_ano_datas"
SAIDA = "workspace.pm_silver.vinculo_aluno"
# INDE 24 comparado como chave inteira de 6 casas: com 4, o ruído de ponto flutuante separava pares iguais
CASAS_INDE = 4
ESCALA_CHAVE_INDE = 1_000_000

base = spark.table(ENTRADA).select(
    "ano_pede", "ra", "genero", "ano_nascimento", "inde",
    "inde_22_hist", "inde_23_hist", "inde_24_hist"
).toPandas()
print(base.groupby("ano_pede").size())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 - 2022 a 2024 pelo RA

# COMMAND ----------

ate24 = base[base.ano_pede <= 2024].copy()

ate24 = ate24.sort_values(["ra", "ano_pede"])
anterior = ate24.groupby("ra")[["genero", "ano_nascimento"]].shift(1)
ate24["conflito_vinculo"] = (
    anterior["genero"].notna()
    & ((ate24["ano_nascimento"] - anterior["ano_nascimento"]).abs() > 1)
)
# Ano de nascimento divergente = alunos distintos. Para reunir um RA confirmado, inclua-o na lista
RAS_CONFIRMADOS_MESMO_ALUNO = []

ate24["quebra"] = ate24["conflito_vinculo"] & ~ate24["ra"].isin(RAS_CONFIRMADOS_MESMO_ALUNO)
ate24["trecho"] = ate24.groupby("ra")["quebra"].cumsum()
ultimo_trecho = ate24.groupby("ra")["trecho"].transform("max")
primeiro_ano = ate24.groupby(["ra", "trecho"])["ano_pede"].transform("min")
ate24["id_aluno"] = np.where(ate24["trecho"] == ultimo_trecho, ate24["ra"], ate24["ra"] + "_" + primeiro_ano.astype(str))

ras_conflito = set(ate24.loc[ate24.quebra, "ra"])
ate24["conflito_vinculo"] = ate24["ra"].isin(ras_conflito)

ate24["metodo_vinculo"] = "RA (2022-2024)"
ate24["confianca_vinculo"] = np.where(ate24["conflito_vinculo"], "Separado",
                                      np.where(ate24["ra"].isin(RAS_CONFIRMADOS_MESMO_ALUNO), "Confirmado", "Alta"))
ate24["ra_2024_vinculado"] = None
ate24["qtd_candidatos"] = None
print("RAs com conflito de gênero/ano de nascimento:", len(ras_conflito))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 - 2025 -> 2024 pelo INDE 24

# COMMAND ----------

a25 = base[base.ano_pede == 2025].copy()
a24 = base[(base.ano_pede == 2024) & base.inde.notna()][["ra", "inde", "genero", "ano_nascimento"]].copy()
a24["chave_inde"] = (a24["inde"] * ESCALA_CHAVE_INDE).round().astype("Int64")
a25["chave_inde"] = (a25["inde_24_hist"] * ESCALA_CHAVE_INDE).round().astype("Int64")

cand = a25[["ra", "chave_inde", "genero", "ano_nascimento"]].merge(
    a24[["ra", "chave_inde", "genero", "ano_nascimento"]],
    on="chave_inde", how="inner", suffixes=("", "_24"))
cand["mesmo_genero"] = cand["genero"] == cand["genero_24"]
cand["mesmo_ano_nasc"] = cand["ano_nascimento"] == cand["ano_nascimento_24"]

def resolver(grupo: pd.DataFrame) -> pd.Series:
    """Decide o vínculo de um aluno de 2025 a partir dos candidatos de 2024."""
    n = len(grupo)
    if n == 1:
        c = grupo.iloc[0]
        if not c.mesmo_genero:
            return pd.Series({"ra_2024": None, "confianca": "Sem vínculo", "motivo": "Candidato único com gênero diferente", "n": n})
        if c.mesmo_ano_nasc:
            return pd.Series({"ra_2024": c.ra_24, "confianca": "Alta", "motivo": "INDE 24 único + gênero + ano de nascimento", "n": n})
        return pd.Series({"ra_2024": c.ra_24, "confianca": "Média", "motivo": "INDE 24 único + gênero; ano de nascimento diferente", "n": n})
    ok = grupo[grupo.mesmo_genero & grupo.mesmo_ano_nasc]
    if len(ok) == 1:
        return pd.Series({"ra_2024": ok.iloc[0].ra_24, "confianca": "Média", "motivo": f"{n} candidatos; resolvido por gênero + ano de nascimento", "n": n})
    return pd.Series({"ra_2024": None, "confianca": "Sem vínculo", "motivo": f"{n} candidatos; empate", "n": n})

decisao = cand.groupby("ra").apply(resolver).reset_index()

dup = decisao["ra_2024"].notna() & decisao.duplicated("ra_2024", keep=False)
decisao.loc[dup, ["confianca", "motivo"]] = ["Sem vínculo", "Mesmo aluno de 2024 vinculado a dois alunos de 2025"]
decisao.loc[dup, "ra_2024"] = None
print("Conflitos 1-para-1 desfeitos:", int(dup.sum()))

a25 = a25.merge(decisao, on="ra", how="left")
a25["motivo"] = np.where(a25["motivo"].notna(), a25["motivo"],
                np.where(a25["inde_24_hist"].isna(), "Sem INDE 24 (ingressante ou sem histórico)", "INDE 24 não encontrado em 2024"))
a25["confianca"] = a25["confianca"].fillna("Sem vínculo")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 - validação cruzada com INDE 23 e INDE 22 da aba 2025

# COMMAND ----------

ref23 = base[base.ano_pede == 2023][["ra", "inde"]].rename(columns={"ra": "ra_2024", "inde": "inde_2023_original"})
ref22 = base[base.ano_pede == 2022][["ra", "inde"]].rename(columns={"ra": "ra_2024", "inde": "inde_2022_original"})
a25 = a25.merge(ref23, on="ra_2024", how="left").merge(ref22, on="ra_2024", how="left")

def valida(hist, original):
    """True = bate, False = diverge, None = não há o que comparar."""
    return np.where(hist.isna() | original.isna(), None,
                    (hist.round(CASAS_INDE) - original.round(CASAS_INDE)).abs() < 10 ** -(CASAS_INDE - 1))

a25["valida_inde_23"] = valida(a25["inde_23_hist"], a25["inde_2023_original"])
a25["valida_inde_22"] = valida(a25["inde_22_hist"], a25["inde_2022_original"])
falhou = (a25["valida_inde_23"] == False) | (a25["valida_inde_22"] == False)  # noqa: E712
rebaixar = falhou & (a25["confianca"] == "Alta")
a25.loc[rebaixar, "confianca"] = "Média"
a25.loc[rebaixar, "motivo"] = a25.loc[rebaixar, "motivo"] + "; INDE 23/22 não confirma"
print("Vínculos rebaixados pela validação cruzada:", int(rebaixar.sum()))

a25["id_aluno"] = np.where(a25["ra_2024"].notna(), a25["ra_2024"], "N25_" + a25["ra"])
a25["metodo_vinculo"] = np.where(a25["ra_2024"].notna(), "INDE 24 (2025 → 2024)", "Novo id (sem vínculo)")
a25["confianca_vinculo"] = a25["confianca"]
a25["conflito_vinculo"] = a25["motivo"].str.contains("gênero diferente|dois alunos", regex=True)
a25["ra_2024_vinculado"] = a25["ra_2024"]
a25["qtd_candidatos"] = a25["n"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravação

# COMMAND ----------

ate24["motivo"] = np.where(ate24["conflito_vinculo"], "RA com ano de nascimento diferente entre anos; tratado como alunos distintos", "Mesmo RA entre 2022 e 2024")
ate24["valida_inde_23"] = None
ate24["valida_inde_22"] = None

cols = ["ano_pede", "ra", "id_aluno", "metodo_vinculo", "confianca_vinculo", "motivo",
        "ra_2024_vinculado", "qtd_candidatos", "valida_inde_23", "valida_inde_22", "conflito_vinculo"]
vinculo = pd.concat([ate24[cols], a25[cols]], ignore_index=True)
vinculo["qtd_candidatos"] = vinculo["qtd_candidatos"].astype("Int64")
vinculo = vinculo.astype(object).where(vinculo.notna(), None)

schema = """ano_pede INT, ra STRING, id_aluno STRING, metodo_vinculo STRING, confianca_vinculo STRING, motivo STRING,
            ra_2024_vinculado STRING, qtd_candidatos INT, valida_inde_23 BOOLEAN, valida_inde_22 BOOLEAN, conflito_vinculo BOOLEAN"""
(spark.createDataFrame(vinculo.values.tolist(), schema)
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(SAIDA))
print("Linhas gravadas:", len(vinculo))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano_pede, metodo_vinculo, confianca_vinculo, motivo, COUNT(*) AS alunos
# MAGIC FROM workspace.pm_silver.vinculo_aluno
# MAGIC WHERE ano_pede = 2025
# MAGIC GROUP BY ALL ORDER BY alunos DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*)                                             AS vinculados_2025,
# MAGIC   COUNT_IF(s25.genero <> s24.genero)                   AS genero_divergente,
# MAGIC   COUNT_IF(abs(s25.ano_nascimento - s24.ano_nascimento) > 0) AS ano_nasc_divergente,
# MAGIC   COUNT_IF(v.valida_inde_23 = true)  AS inde23_confirma, COUNT_IF(v.valida_inde_23 = false) AS inde23_diverge,
# MAGIC   COUNT_IF(v.valida_inde_22 = true)  AS inde22_confirma, COUNT_IF(v.valida_inde_22 = false) AS inde22_diverge
# MAGIC FROM workspace.pm_silver.vinculo_aluno v
# MAGIC JOIN workspace.pm_silver.aluno_ano_datas s25 ON s25.ano_pede = 2025 AND s25.ra = v.ra
# MAGIC JOIN workspace.pm_silver.aluno_ano_datas s24 ON s24.ano_pede = 2024 AND s24.ra = v.ra_2024_vinculado
# MAGIC WHERE v.ano_pede = 2025;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH ids AS (SELECT DISTINCT ano_pede, id_aluno FROM workspace.pm_silver.vinculo_aluno)
# MAGIC SELECT a.ano_pede AS ano_origem, a.ano_pede + 1 AS ano_destino,
# MAGIC        COUNT(*) AS alunos_origem,
# MAGIC        COUNT(b.id_aluno) AS permanecem,
# MAGIC        ROUND(100 * COUNT(b.id_aluno) / COUNT(*), 1) AS pct_permanecem
# MAGIC FROM ids a
# MAGIC LEFT JOIN ids b ON b.id_aluno = a.id_aluno AND b.ano_pede = a.ano_pede + 1
# MAGIC WHERE a.ano_pede < 2025
# MAGIC GROUP BY ALL ORDER BY ano_origem;
