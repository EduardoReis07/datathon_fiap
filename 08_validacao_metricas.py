# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 08 Silver - validação de métricas e tratamento de zeros (somente leitura)
# MAGIC
# MAGIC Recalcula as métricas de `aluno_ano` e confere o tratamento de zeros. Somente leitura.

# COMMAND ----------

import os, sys
import numpy as np
import pandas as pd

# --- configuração -----------------------------------------------------------------------------
ORIGEM_TABELA = "workspace.pm_silver.aluno_ano"
ORIGEM_ARQUIVO = os.environ.get("PM_ALUNO_ANO_PARQUET") or (sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("-") else None)
GRAVAR_RESULTADO = False
DESTINO_TABELA = "workspace.pm_silver.dq_validacao_metricas"
FALHAR_SE_BLOQUEANTE = True

# tolerâncias de arredondamento da origem
TOL_INDE = 0.02
TOL_IDA = 0.10
TOL_PEDRA = 0.001
SEG_NAO_APLICA = ["Universitários", "Formados"]
PESOS_REGULAR = dict(ian=.1, ida=.2, ieg=.2, iaa=.1, ips=.1, ipp=.1, ipv=.2)
PESOS_CASA_MAGICA_2025 = dict(ida=.5, ieg=.1, iaa=.1, ips=.1, itp=.1, oe=.1)

# COMMAND ----------

# --- carga ------------------------------------------------------------------------------------
def carregar() -> pd.DataFrame:
    if ORIGEM_ARQUIVO:
        if ORIGEM_ARQUIVO.endswith(".csv"):
            return pd.read_csv(ORIGEM_ARQUIVO)
        return pd.read_parquet(ORIGEM_ARQUIVO)
    return spark.table(ORIGEM_TABELA).toPandas()          # noqa: F821  (spark existe no Databricks)

df = carregar()
df["ano_pede"] = df["ano_pede"].astype(int)
print(f"Linhas: {len(df)} | colunas: {df.shape[1]} | anos: {sorted(df.ano_pede.unique().tolist())}")
assert len(df) == 4092, f"Esperava 4092 linhas (860+1014+1156+1062), veio {len(df)}"

# COMMAND ----------

# --- infraestrutura de resultados ---------------------------------------------------------------
resultados = []

def registrar(bloco, nome, tipo, descricao, base, violacoes, detalhe=""):
    """tipo: 'Bloqueante' (FALHA se violar) | 'Informativa' (ALERTA se violar)."""
    violacoes = int(violacoes)
    status = "OK" if violacoes == 0 else ("FALHA" if tipo == "Bloqueante" else "ALERTA")
    resultados.append(dict(bloco=bloco, checagem=nome, tipo=tipo, descricao=descricao,
                           linhas_avaliadas=int(base), violacoes=violacoes,
                           pct=round(100 * violacoes / base, 2) if base else 0.0,
                           status=status, detalhe=detalhe))

def por_ano(serie_bool, base_mask=None):
    """'2022:3 | 2023:0 ...' para uma máscara booleana."""
    m = serie_bool if base_mask is None else (serie_bool & base_mask)
    return " | ".join(f"{a}:{int(n)}" for a, n in m.groupby(df.ano_pede).sum().items())

notas = df[["nota_mat", "nota_por", "nota_ing"]]
sem_notas = notas.isna().all(axis=1)
notas_todas_zero = (notas.fillna(0) == 0).all(axis=1) & ~sem_notas
nao_aplica = df.segmento_programa.isin(SEG_NAO_APLICA)
cm2024_bloco = (df.ano_pede == 2024) & (df.segmento_programa == "Casa Mágica") & (df.ida == 0) & (df.ieg == 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bloco Z — zeros, métrica a métrica

# COMMAND ----------

# Z1 · indicadores em que o zero não existe na base
for ind in ["ian", "ips", "ipp", "ipv", "inde"]:
    z = df[ind] == 0
    registrar("Z · zeros", f"z1_{ind}_sem_zero", "Bloqueante",
              f"{ind.upper()} não deveria ter zero em nenhum ano (hoje não tem). Se aparecer, decidir a regra antes de seguir.",
              df[ind].notna().sum(), z.sum(), por_ano(z))

motivo = pd.DataFrame(index=df.index)
motivo["ieg"] = np.select(
    [(df.ieg == 0) & nao_aplica, (df.ieg == 0) & cm2024_bloco, df.ieg == 0],
    ["nao_se_aplica", "bloco_sem_avaliacao", "zero_isolado"], default="")
motivo["ida"] = np.select(
    [(df.ida == 0) & sem_notas, (df.ida == 0) & cm2024_bloco, (df.ida == 0) & notas_todas_zero, df.ida == 0],
    ["sem_notas", "bloco_sem_avaliacao", "notas_zero", "outro"], default="")
motivo["iaa"] = np.where(df.iaa == 0, "nao_resposta_provavel", "")

# Z2 · IEG
if "ieg_analise" in df.columns:
    bad = (df.ieg_analise == 0) & (nao_aplica | cm2024_bloco)
    registrar("Z · zeros", "z2_ieg_analise_trata_zero", "Bloqueante",
              "ieg_analise não pode manter zero onde o zero é 'não se aplica' ou 'bloco sem avaliação'.", (df.ieg == 0).sum(), bad.sum(), por_ano(bad))
else:
    m = motivo.ieg.isin(["nao_se_aplica", "bloco_sem_avaliacao"])
    registrar("Z · zeros", "z2_ieg_zero_mascarando_nulo", "Informativa",
              "IEG = 0 que na verdade é 'não se aplica' (Universitários/Formados) ou bloco sem avaliação (Casa Mágica 2024). "
              "Sem tratamento, derruba a média de IEG de 2024 (de ~8,14 para ~7,38). Criar ieg_analise.",
              df.ieg.notna().sum(), m.sum(), por_ano(m))
registrar("Z · zeros", "z2b_ieg_zero_isolado", "Informativa",
          "IEG = 0 sem evidência de que seja nulo (mantido, só sinalizar).", df.ieg.notna().sum(), (motivo.ieg == "zero_isolado").sum(), por_ano(motivo.ieg == "zero_isolado"))

# Z3 · IDA
if "ida_analise" in df.columns:
    bad = (df.ida_analise == 0) & (sem_notas | cm2024_bloco)
    registrar("Z · zeros", "z3_ida_analise_trata_zero", "Bloqueante",
              "ida_analise não pode manter zero quando as notas estão vazias ou no bloco Casa Mágica 2024.", (df.ida == 0).sum(), bad.sum(), por_ano(bad))
else:
    m = motivo.ida.isin(["sem_notas", "bloco_sem_avaliacao"])
    registrar("Z · zeros", "z3_ida_zero_mascarando_nulo", "Informativa",
              "IDA = 0 com notas todas vazias, ou no bloco sem avaliação da Casa Mágica 2024. Criar ida_analise.",
              df.ida.notna().sum(), m.sum(), por_ano(m))
registrar("Z · zeros", "z3b_ida_zero_com_notas_zero", "Informativa",
          "IDA = 0 e todas as notas disponíveis = 0: coerente com a fonte (mantido, sinalizar).",
          df.ida.notna().sum(), (motivo.ida == "notas_zero").sum(), por_ano(motivo.ida == "notas_zero"))
iso = ((notas == 0).any(axis=1)) & (df.ida > 0)
registrar("Z · zeros", "z3c_nota_zero_isolada", "Informativa",
          "Alguma nota = 0 com IDA > 0 (aluno que provavelmente faltou à prova). 2024 tem pico anormal; manter e sinalizar.",
          df.ida.notna().sum(), iso.sum(), por_ano(iso))

# Z4 · IAA
if "iaa_analise" in df.columns:
    bad = (df.iaa_analise == 0) | (df.iaa_analise > 10)
    registrar("Z · zeros", "z4_iaa_analise_limpo", "Bloqueante",
              "iaa_analise sem zero e sem valor > 10.", df.iaa_analise.notna().sum(), bad.sum(), por_ano(bad))
z = df.iaa == 0
registrar("Z · zeros", "z4b_iaa_zero", "Informativa",
          "IAA = 0 (não resposta provável). Nenhum IAA fica entre 0 e ~1,7. 2023 concentra 190 casos, sem relação com desempenho.",
          df.iaa.notna().sum(), z.sum(), por_ano(z))
if "ipv_analise" in df.columns:
    registrar("Z · zeros", "z4c_ipv_analise_ate_10", "Bloqueante", "ipv_analise ≤ 10.", df.ipv_analise.notna().sum(), (df.ipv_analise > 10).sum(), por_ano(df.ipv_analise > 10))

# Z5 · contagens de referência (detectam mudança de dados ou de regra)
REFERENCIA = {
    ("iaa", "nao_resposta_provavel", 2022): 39, ("iaa", "nao_resposta_provavel", 2023): 190,
    ("iaa", "nao_resposta_provavel", 2024): 20, ("iaa", "nao_resposta_provavel", 2025): 10,
    ("ieg", "nao_se_aplica", 2024): 102, ("ieg", "bloco_sem_avaliacao", 2024): 7, ("ieg", "zero_isolado", 2022): 1,
    ("ida", "sem_notas", 2022): 2, ("ida", "bloco_sem_avaliacao", 2024): 7,
    ("ida", "notas_zero", 2022): 4, ("ida", "notas_zero", 2023): 1, ("ida", "notas_zero", 2024): 9, ("ida", "notas_zero", 2025): 1,
}
atual = {}
for ind in ["iaa", "ieg", "ida"]:
    t = pd.crosstab(df.ano_pede[motivo[ind] != ""], motivo[ind][motivo[ind] != ""])
    for ano, linha in t.iterrows():
        for mot, n in linha.items():
            if n: atual[(ind, mot, int(ano))] = int(n)
dif = {k: (REFERENCIA.get(k, 0), atual.get(k, 0)) for k in set(REFERENCIA) | set(atual) if REFERENCIA.get(k, 0) != atual.get(k, 0)}
registrar("Z · zeros", "z5_contagens_de_referencia", "Informativa",
          "Contagem de zeros por motivo igual à da análise de referência. Se mudou, os dados ou as regras mudaram.",
          len(REFERENCIA), len(dif), "; ".join(f"{k}: ref={a} atual={b}" for k, (a, b) in sorted(dif.items())))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bloco R — recálculos (o INDE como prova de que o zero entrou na conta)

# COMMAND ----------

def recalcular_inde(d):
    reg = sum(d[c] * w for c, w in PESOS_REGULAR.items())
    cm = sum(d[c] * w for c, w in PESOS_CASA_MAGICA_2025.items())
    cm25 = (d.ano_pede == 2025) & (d.segmento_programa == "Casa Mágica")
    out = pd.Series(np.where(cm25, cm, reg), index=d.index)
    out[(d.ano_pede == 2022) | d.segmento_programa.isin(SEG_NAO_APLICA)] = np.nan
    return out

df["_inde_val"] = recalcular_inde(df)
dif_inde = (df.inde - df._inde_val).abs()
comp = dif_inde.notna()
registrar("R · recálculos", "r1_inde_formula", "Bloqueante",
          f"INDE oficial = soma ponderada dos indicadores (pesos 0,1/0,2/0,2/0,1/0,1/0,1/0,2; Casa Mágica 2025 0,5/0,1×5), tolerância {TOL_INDE}. "
          "Confirma os pesos de 2025 para 2023 e 2024. 2022 não é recalculável (sem IPP).",
          comp.sum(), (dif_inde > TOL_INDE).sum(),
          f"comparáveis por ano: {por_ano(comp)} | diferença máx: {dif_inde.max():.4f} | linhas > 0,01: {int((dif_inde > 0.01).sum())}")

for col, nome in [("iaa", "IAA"), ("ida", "IDA"), ("ieg", "IEG")]:
    zz = (df[col] == 0) & comp
    ok = zz & (dif_inde <= TOL_INDE)
    registrar("R · recálculos", f"r2_{col}_zero_entrou_no_inde", "Informativa",
              f"Nas linhas com {nome}=0 e INDE comparável, o INDE oficial só bate com o zero na conta (prova de que o zero entrou no cálculo oficial). "
              "Violação = linha em que o INDE NÃO bate com o zero.",
              zz.sum(), (zz & ~ok).sum(), f"linhas com {nome}=0 comparáveis: {por_ano(zz)}")

media_notas = notas.mean(axis=1)
d_ida = (df.ida - media_notas).abs()
cmp_ida = d_ida.notna()
registrar("R · recálculos", "r3_ida_media_das_notas", "Bloqueante",
          "IDA = MÉDIA DAS NOTAS DISPONÍVEIS (não soma/3 como diz a fórmula do docx: nem todo aluno tem Inglês).",
          cmp_ida.sum(), (d_ida > TOL_IDA).sum(),
          f"diferença máx por ano: " + " | ".join(f"{a}:{v:.3f}" for a, v in d_ida.groupby(df.ano_pede).max().items()) +
          f" | pela fórmula literal soma/3 só bate em {100*((df.ida - notas.sum(axis=1, min_count=1)/3).abs() <= TOL_IDA)[cmp_ida].mean():.0f}%")

ian_esp = np.select([df.defasagem_original >= 0, df.defasagem_original >= -2, df.defasagem_original.notna()], [10.0, 5.0, 2.5], default=np.nan)
registrar("R · recálculos", "r4_ian_x_defasagem", "Bloqueante", "IAN confere com a faixa da defasagem oficial (≥0→10; -1/-2→5; ≤-3→2,5).",
          df.ian.notna().sum(), ((df.ian != ian_esp) & df.ian.notna() & ~np.isnan(ian_esp)).sum())

calc_d = df.fase - df.fase_ideal
viol_d = (df.defasagem_original != calc_d) & df.defasagem_original.notna()
conhecida = ((df.ano_pede == 2025) & ((df.fase_ideal == 11) | (df.fase_original == "3T"))) | \
            ((df.ano_pede == 2024) & (df.fase_original == "3A") & (df.defasagem_original == 3))
registrar("R · recálculos", "r5_defasagem_x_fases_sem_explicacao", "Bloqueante",
          "defasagem = fase - fase_ideal, exceto os casos já documentados (Casa Mágica 2025 e fase ideal 11; 3T/2025; 3A/2024).",
          df.defasagem_original.notna().sum(), (viol_d & ~conhecida).sum(),
          f"divergências conhecidas: {int((viol_d & conhecida).sum())} ({por_ano(viol_d & conhecida)})")

if "defasagem_anos_escolares" in df.columns:
    comp_d = df.defasagem_anos_escolares
    sem_escala = (df.segmento_programa == "Formados") | ((df.segmento_programa == "Casa Mágica") & (df.ano_pede == 2025))
    registrar("R · recálculos", "r6_defasagem_comparavel_nula_inesperada", "Bloqueante",
              "defasagem_anos_escolares só é nula para Formados 2024 e Casa Mágica 2025 (sem ano escolar regular).",
              len(df), (comp_d.isna() & ~sem_escala).sum(), por_ano(comp_d.isna() & ~sem_escala))
    esp = df.ano_escolar_esperado
    registrar("R · recálculos", "r6b_ano_escolar_esperado_1_a_13", "Bloqueante", "ano_escolar_esperado entre 1 e 13.",
              esp.notna().sum(), ((esp < 1) | (esp > 13)).sum())
    ini, fim = df.ano_escolar_fase_inicio, df.ano_escolar_fase_fim
    reca = np.where(esp < ini, ini - esp, np.where(esp > fim, fim - esp, 0.0))
    ok_rows = comp_d.notna()
    registrar("R · recálculos", "r6c_defasagem_comparavel_recalculo", "Bloqueante",
              "defasagem_anos_escolares = distância do ano esperado até a faixa da fase (0 dentro da faixa).",
              ok_rows.sum(), ((comp_d != reca) & ok_rows).sum(), por_ano((comp_d != reca) & ok_rows))
    if "data_nasc_referencia" in df.columns:
        dref = pd.to_datetime(df.data_nasc_referencia)
        idade31 = df.ano_pede - dref.dt.year - (dref.dt.month > 3).astype(int)
        e2 = (idade31 - 5).clip(1, 13)
        tem = dref.notna()
        registrar("R · recálculos", "r6d_esperado_pela_idade_31mar", "Bloqueante",
                  "ano_escolar_esperado = idade em 31/03 - 5 (6 anos completos até 31/03 = 1º ano), onde há data de nascimento.",
                  tem.sum(), ((e2 != esp) & tem).sum(), por_ano((e2 != esp) & tem))
    dif_of = df.get("defasagem_comparavel_difere_oficial", pd.Series(False, index=df.index)).astype(bool)
    registrar("R · recálculos", "r7_comparavel_x_oficial", "Informativa",
              "Defasagem comparável e oficial discordam sobre estar em fase. Esperado: a Fase Ideal oficial usa regra diferente a cada ano (2022 calendário, 2023 coluna Idade, 2024-25 corte 30/06), e a comparável usa o corte de matrícula 31/03 com os rótulos oficiais de ano escolar.",
              comp_d.notna().sum(), dif_of.sum(), por_ano(dif_of))
    aprox = df.get("esperado_aproximado", pd.Series(False, index=df.index)).astype(bool)
    registrar("R · recálculos", "r7b_esperado_aproximado", "Informativa",
              "Ano esperado calculado só com o ano de nascimento (sem data). Só deve ocorrer em 2022.",
              len(df), aprox.sum(), por_ano(aprox) + (" | FORA DE 2022!" if (aprox & (df.ano_pede != 2022)).any() else ""))
    em_fase_of = df.defasagem_original >= 0
    pct = (comp_d[em_fase_of & comp_d.notna()] >= 0).groupby(df.ano_pede).mean() * 100
    resumo = " | ".join(f"{a}:{v:.0f}%" for a, v in pct.items())
    registrar("R · recálculos", "r7c_em_fase_oficial_tambem_em_fase", "Informativa",
              "Entre quem está em fase pela base, % que também está em fase pela comparável (quanto mais perto de 100%, mais coerentes).",
              (em_fase_of & comp_d.notna()).sum(), ((em_fase_of) & (comp_d < 0)).sum(), resumo)

_C = {2022: (5.506, 6.868, 8.230), 2023: (5.506, 6.868, 8.230), 2024: (6.1, 7.2, 8.2), 2025: (6.2, 7.4, 8.5)}
PEDRA_CORTES = {a: [(0.0, c[0], "Quartzo"), (c[0], c[1], "Ágata"), (c[1], c[2], "Ametista"), (c[2], 99.0, "Topázio")] for a, c in _C.items()}
def pedra_por_ano(d):
    out = pd.Series("", index=d.index)
    for ano, faixas in PEDRA_CORTES.items():
        m = d.ano_pede == ano
        for lo, hi, nome in faixas:
            out[m & (d.inde >= lo) & (d.inde < hi)] = nome
    return out
pedra_aj = pedra_por_ano(df)
if "pedra_oficial" in df.columns:
    registrar("R · recálculos", "r8_pedra_ajustada_x_cortes", "Bloqueante",
              "pedra (ajustada) confere com os cortes de cada ano (2022-23: 5,506/6,868/8,230; 2024: 6,2/7,3/8,3; 2025: 6,2/7,4/8,5; intervalos [min, max)).",
              df.inde.notna().sum(), ((df.pedra != pedra_aj) & df.inde.notna()).sum(), por_ano((df.pedra != pedra_aj) & df.inde.notna()))
    mudou = (df.pedra != df.pedra_oficial) & df.inde.notna() & df.pedra_oficial.notna()
    ordem = {"Quartzo": 1, "Ágata": 2, "Ametista": 3, "Topázio": 4}
    subiu = (df.pedra.map(ordem) > df.pedra_oficial.map(ordem)) & mudou
    desceu = (df.pedra.map(ordem) < df.pedra_oficial.map(ordem)) & mudou
    registrar("R · recálculos", "r8c_pedra_ajustada_x_oficial", "Informativa",
              "Alunos cuja pedra ajustada difere da oficial (os cortes por ano diferem dos ~6/7/8 da base).",
              df.inde.notna().sum(), mudou.sum(),
              "mudaram: " + por_ano(mudou) + " | subiram: " + por_ano(subiu) + " | desceram: " + por_ano(desceu))
    oficial = df.pedra_oficial
else:
    oficial = df.pedra

pedra_calc = pd.Series(np.select([df.inde < 6, df.inde < 7, df.inde < 8, df.inde.notna()], ["Quartzo", "Ágata", "Ametista", "Topázio"], default=""), index=df.index)
perto = np.minimum.reduce([(df.inde - x).abs() for x in (6, 7, 8)]) < TOL_PEDRA
dp = (oficial != pedra_calc) & oficial.notna() & ~perto
registrar("R · recálculos", "r8b_pedra_oficial_2023_2025", "Bloqueante", "Pedra OFICIAL confere com a faixa 6/7/8 do INDE em 2023-2025 (auditoria da base).",
          (df.inde.notna() & (df.ano_pede >= 2023)).sum(), (dp & (df.ano_pede >= 2023)).sum(), por_ano(dp, df.ano_pede >= 2023))
registrar("R · recálculos", "r8d_pedra_oficial_2022", "Informativa",
          "2022: a pedra oficial usa cortes ligeiramente deslocados (Ágata até 7,028; Ametista até 8,058). Divergência da base, não do script.",
          (df.inde.notna() & (df.ano_pede == 2022)).sum(), (dp & (df.ano_pede == 2022)).sum(), "faixa observada em 2022: Ágata até 7,028; Ametista de 7,035 a 8,058")

registrar("R · recálculos", "r9_idade_x_ano_menos_nascimento", "Informativa", "Idade da base diferente de ano - ano de nascimento (sinalizar, não corrigir).",
          df.idade.notna().sum(), (df.idade != df.idade_calc).sum(), por_ano(df.idade != df.idade_calc))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bloco S — estrutura e vieses que mudam a leitura dos números

# COMMAND ----------

n_uf = df.segmento_programa.isin(SEG_NAO_APLICA).groupby(df.ano_pede).sum()
ids25 = set(df[df.ano_pede == 2025].id_aluno)
u24 = df[(df.ano_pede == 2024) & nao_aplica].id_aluno
a24 = df[(df.ano_pede == 2024)]
ret_total = a24.id_aluno.isin(ids25).mean()
ret_reg = a24[~a24.segmento_programa.isin(SEG_NAO_APLICA)].id_aluno.isin(ids25).mean()
registrar("S · estrutura", "s1_universitarios_somem_em_2025", "Informativa",
          "Nenhum Universitário/Formado de 2024 aparece em 2025 (e 2025 não tem esses segmentos). Retenção 2024→2025 deve ser lida sem eles.",
          len(u24), int(u24.isin(ids25).sum()),
          f"retenção 2024→2025: {100*ret_total:.1f}% com eles | {100*ret_reg:.1f}% sem eles | Univ/Formados por ano: "
          + " | ".join(f"{a}:{int(n)}" for a, n in n_uf.items()))

sem_inde_nao_aplica = nao_aplica & df.inde.isna()
registrar("S · estrutura", "s2_status_nao_aplica_coerente", "Informativa",
          "Universitários/Formados sem INDE devem estar fora de médias de IEG/IDA/INDE (2023 vem nulo, 2024 vinha como IEG=0).",
          nao_aplica.sum(), (nao_aplica & df.inde.notna()).sum(), por_ano(sem_inde_nao_aplica))

registrar("S · estrutura", "s3_casa_magica_2024_inde_suspeito", "Informativa",
          "Casa Mágica 2024 (turma 7E): 7 de 25 com IDA=IEG=notas=0 e INDE ≈ 4,8 (Quartzo) enquanto os colegas ficam entre 7,5 e 8,6. "
          "Nos outros anos os mesmos alunos têm IDA 6-8 e IEG 8-10. Tratar INDE/pedra desses 7 como suspeitos.",
          ((df.ano_pede == 2024) & (df.segmento_programa == "Casa Mágica")).sum(), cm2024_bloco.sum())

imp = []
for ano, g in df[(df.iaa == 0) & df.inde.notna() & (df.ano_pede >= 2023)].groupby("ano_pede"):
    novo = g.inde / 0.9
    f = lambda x, a=int(ano): pd.cut(x, [-1] + [hi for _, hi, _ in PEDRA_CORTES[a]], labels=[n for *_, n in PEDRA_CORTES[a]], right=False)
    ch = int((f(g.inde) != f(novo)).sum())
    imp.append(dict(ano=int(ano), alunos_iaa_zero=len(g), inde_medio_oficial=round(g.inde.mean(), 2),
                    inde_sem_iaa_renormalizado=round(novo.mean(), 2), mudariam_de_pedra=ch, pct=round(100 * ch / len(g))))
impacto_iaa = pd.DataFrame(imp)

# COMMAND ----------

# --- relatório ------------------------------------------------------------------------------------
res = pd.DataFrame(resultados)
pd.set_option("display.width", 250, "display.max_colwidth", 120, "display.max_rows", 200)

def mostrar(x):
    try:
        display(x) 
    except NameError:
        print(x.to_string(index=False) if hasattr(x, "to_string") else x)

print("=== RESUMO ===")
mostrar(res.groupby(["bloco", "status"]).size().unstack(fill_value=0).reset_index())
print("\n=== CHECAGENS ===")
mostrar(res[["bloco", "checagem", "tipo", "linhas_avaliadas", "violacoes", "pct", "status"]])
print("\n=== DETALHES (o que está por trás de cada contagem) ===")
for _, r in res[res.detalhe != ""].iterrows():
    print(f"- {r.checagem}: {r.detalhe}")
print("\n=== IMPACTO: pedra dos alunos com IAA = 0 se o IAA fosse ausente (INDE renormalizado, 2023 em diante) ===")
mostrar(impacto_iaa)

# COMMAND ----------

if GRAVAR_RESULTADO:
    (spark.createDataFrame(res.assign(executado_em=pd.Timestamp.now()))
          .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(DESTINO_TABELA))
    print("Resultados gravados em", DESTINO_TABELA)

falhas = res[res.status == "FALHA"].checagem.tolist()
print(f"\nFALHA: {len(falhas)} | ALERTA: {(res.status == 'ALERTA').sum()} | OK: {(res.status == 'OK').sum()}")
if FALHAR_SE_BLOQUEANTE:
    assert not falhas, f"Checagens bloqueantes falharam: {falhas}"
