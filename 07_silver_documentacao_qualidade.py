# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 07 Silver - documentação semântica e checagens de qualidade
# MAGIC
# MAGIC Grava o dicionário de dados no Unity Catalog (lido pelo Genie) e roda as checagens de qualidade.

# COMMAND ----------

def comentar(tabela: str, descricao_tabela: str, colunas: dict):
    """Grava o comentário da tabela e de cada coluna no Unity Catalog."""
    esc = lambda t: t.replace("'", "\\'")
    spark.sql(f"COMMENT ON TABLE {tabela} IS '{esc(descricao_tabela)}'")
    existentes = set(spark.table(tabela).columns)
    faltando = [c for c in existentes if c not in colunas]
    for col, txt in colunas.items():
        if col in existentes:
            spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {col} COMMENT '{esc(txt)}'")
    print(f"{tabela}: {len(colunas)} comentários; colunas sem comentário: {faltando or 'nenhuma'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Tabela principal `aluno_ano`

# COMMAND ----------

comentar(
    "workspace.pm_silver.aluno_ano",
    "Pesquisa PEDE da Associação Passos Mágicos, 2022 a 2025. Grão: 1 linha por aluno (id_aluno) por ano da pesquisa (ano_pede). "
    "Indicadores em escala 0 a 10 (há IAA e IPV até 10,01, ruído da origem). Valores originais preservados; colunas _calc são recálculos, _analise são as versões recomendadas para médias "
    "e diverge_* indicam divergências. Para evolução do mesmo aluno entre anos use id_aluno (não ra). Em 2025 a estrutura de fases mudou: "
    "compare a defasagem entre anos com defasagem_anos_escolares apenas de 2022 a 2024; não compare 2025 diretamente com os anos anteriores. Médias de INDE e pedra devem usar status_avaliacao = 'Avaliado'. A pedra é a ajustada (ref_pedras); a da base é pedra_oficial. Para médias de IEG, IDA e IAA use as colunas _analise (zeros tratados).",
    {
        "id_aluno": "Identificador do aluno entre anos. Use esta coluna (e não ra) para acompanhar o mesmo aluno de um ano para outro. Alunos novos em 2025 sem vínculo têm prefixo N25_.",
        "ano_pede": "Ano da pesquisa PEDE (2022, 2023, 2024 ou 2025).",
        "ra": "Registro do aluno como veio em cada aba. Estável de 2022 a 2024, mas renumerado em 2025: o mesmo ra em 2024 e 2025 NÃO é o mesmo aluno.",
        "metodo_vinculo": "Como o id_aluno foi atribuído: RA (2022-2024), INDE 24 (2025 → 2024) ou Novo id (sem vínculo).",
        "confianca_vinculo": "Confiança do vínculo: Alta, Média, Separado (RA com ano de nascimento divergente, tratado como alunos distintos), Confirmado (reunido manualmente) ou Sem vínculo. Em análises de evolução, rode com e sem os vínculos de confiança Média.",
        "conflito_vinculo": "Verdadeiro se o RA foi separado (ano de nascimento divergente), se o candidato único de 2024 tinha outro gênero ou se dois alunos de 2025 disputaram o mesmo aluno.",
        "nome": "Nome anonimizado do aluno.",
        "genero": "Feminino ou Masculino. Quando o mesmo aluno aparece com gêneros diferentes, vale o do ano mais recente (erro de preenchimento).",
        "genero_original": "Gênero do ano como veio na base (Menina/Menino convertidos para Feminino/Masculino).",
        "genero_corrigido": "Verdadeiro se o gênero do ano difere do registro mais recente do aluno e foi substituído em genero.",
        "data_nasc_original": "Data de nascimento como veio na base, sem correção. Não existe em 2022.",
        "data_nasc_corrigida": "Data de nascimento corrigida. Em 2023, células que o Excel guardou como data tinham dia e mês trocados e foram corrigidas.",
        "data_nasc_referencia": "Data de nascimento do ano mais recente em que o aluno aparece (fonte de verdade adotada).",
        "flag_data_corrigida": "Verdadeiro se a data de 2023 veio como data do Excel e passou pela troca de dia e mês (em parte delas o valor não muda).",
        "ano_nascimento": "Ano de nascimento (2022 vem da coluna Ano nasc; demais anos, da data corrigida).",
        "idade": "Idade como veio na base (em 2023, valores no formato 1900-01-DD foram lidos como DD).",
        "idade_calc": "Idade calculada com regra única: ano_pede - ano_nascimento.",
        "flag_idade_formato_data": "Verdadeiro se a idade de 2023 veio no formato de data (1900-01-DD).",
        "ano_ingresso": "Ano em que o aluno entrou na Passos Mágicos.",
        "anos_no_programa": "ano_pede - ano_ingresso.",
        "aparece_ano_seguinte": "Verdadeiro se o id_aluno aparece no ano seguinte. Nulo em 2025 (último ano da base).",
        "elegivel_retencao": "Verdadeiro se o aluno entra no denominador da retenção: não é 2025 e, em 2024, não é Universitário/Formado (esses segmentos não existem em 2025). Em 2022 e 2023 eles contam. Retenção = média de aparece_ano_seguinte entre os elegíveis.",
        "instituicao_original": "Instituição de ensino como veio na base.",
        "instituicao_ensino": "Instituição de ensino padronizada.",
        "tipo_instituicao": "Pública, Privada, Pós-Ensino Médio, Outro ou Não informado. Rede Decisão e Escola JP II (2022) classificadas como Privada (premissa).",
        "escola": "Nome da escola (só 2024 e 2025).",
        "estrutura_fases": "Estrutura até 2024 (Alfa a Fase 8; Fase 9 = Formados) ou Estrutura 2025 (Alfa a Fase 11, sem Universitários nem Formados). Números de fase não são comparáveis entre as duas.",
        "segmento_programa": "Alfa, Regular, Casa Mágica (Fase 11 em 2025; turma 7E em 2024), Universitários ou Formados. Universitários e Formados só existem até 2024: nenhum dos 102 de 2024 aparece em 2025.",
        "fase_original": "Fase como veio (2022: número; 2023: FASE 3; 2024/2025: código de turma, ex. 3B).",
        "fase": "Fase numérica do aluno. ALFA = 0.",
        "turma": "Turma do aluno.",
        "fase_ideal_original": "Fase ideal para a idade, como veio (ex.: Fase 2 (5° e 6° ano)).",
        "fase_ideal": "Fase ideal numérica. ALFA = 0.",
        "defasagem_original": "Defasagem oficial em fases = fase efetiva - fase ideal. Negativo = atrasado.",
        "faixa_defasagem_oficial": "Faixa da defasagem oficial: Em fase ou adiantado, Moderada (1-2 fases), Severa (3+ fases). Corresponde ao IAN 10 / 5 / 2,5.",
        "idade_31mar": "Idade completa em 31/03 do ano da pesquisa (corte de matrícula), calculada com data_nasc_referencia. Nula quando não há data de nascimento (parte de 2022).",
        "esperado_aproximado": "Verdadeiro quando o ano escolar esperado foi calculado só com o ano de nascimento (ano - ano de nascimento - 6, o caso mais comum), por falta de data. Só ocorre em 2022.",
        "ano_escolar_esperado": "Ano escolar esperado pela idade: idade em 31/03 - 5, limitado a 1-13 (6 anos completos até 31/03 = 1º ano). Mesma regra para os 4 anos, independente da coluna Fase Ideal da base. Sem data: ano - ano de nascimento - 6 (esperado_aproximado).",
        "ano_escolar_fase_inicio": "Primeiro ano escolar coberto pela fase atual (rótulo oficial do PEDE, ref_fases). Nulo para Casa Mágica 2025 e Formados 2024.",
        "ano_escolar_fase_fim": "Último ano escolar coberto pela fase atual. Até 2024 uma fase pode cobrir 2 anos escolares; em 2025 cobre 1.",
        "defasagem_anos_escolares": "Defasagem em anos escolares. Comparável entre 2022 e 2024. Em 2025 as fases cobrem 1 ano e revelam atrasos que as fases de 2 anos escondiam: não comparar 2025 diretamente com os anos anteriores. Cálculo: 0 se o ano esperado está dentro da faixa da fase; faixa_fim - esperado (negativo) se atrasado; faixa_inicio - esperado (positivo) se adiantado. É o atraso MÍNIMO garantido. Nula para Casa Mágica 2025 e Formados 2024. Use esta, e não defasagem_original, para comparar anos de 2022 a 2024.",
        "faixa_defasagem_comparavel": "Faixa da defasagem comparável: Em fase ou adiantado (>= 0), Moderada (-1 ou -2 anos escolares), Severa (<= -3). Limitação: fases de 2 anos (até 2024) escondem atrasos de 1 ano que as fases de 1 ano (2025) revelam.",
        "defasagem_comparavel_difere_oficial": "Verdadeiro se a defasagem oficial e a comparável discordam sobre estar em fase (>= 0) ou atrasado (< 0). Esperado em parte dos alunos: a Fase Ideal oficial segue regras diferentes a cada ano (2022: ano-ano nasc.; 2023: coluna Idade; 2024-25: data de nascimento).",
        "inde": "INDE oficial (0 a 10). Demais fases: IAN*0,1 + IDA*0,2 + IEG*0,2 + IAA*0,1 + IPS*0,1 + IPP*0,1 + IPV*0,2. Casa Mágica 2025: IDA*0,5 + IEG*0,1 + IAA*0,1 + IPS*0,1 + ITP*0,1 + OE*0,1.",
        "inde_calc": "INDE recalculado pela fórmula oficial. Nulo em 2022 (fórmula do ano não documentada), universitários e formados.",
        "inde_ajustado_iaa": "INDE renormalizado sem o IAA quando IAA = 0 (inde / 0,9), só de 2023 em diante; igual ao INDE nos demais casos, inclusive em 2022 (pesos do ano não documentados), onde o zero continua na conta. Nulo só onde o INDE é nulo. O INDE oficial inclui o zero na conta; use esta coluna só como alternativa/sensibilidade para comparar anos.",
        "pedra": "Pedra AJUSTADA pelo INDE com os cortes de cada ano (tabela ref_pedras): 2022-23 = 5,506 / 6,868 / 8,230; 2024 = 6,1 / 7,2 / 8,2; 2025 = 6,2 / 7,4 / 8,5. Use esta pedra nas análises. A pedra da base está em pedra_oficial.",
        "pedra_oficial": "Pedra como veio na base (cortes ~6 / 7 / 8). Uma parte dos alunos tem pedra diferente na versão ajustada (pedra_ajustada_difere).",
        "pedra_faixa_base": "Pedra recalculada com os cortes observados na base (Quartzo < 6 <= Ágata < 7 <= Ametista < 8 <= Topázio). Serve só para auditar pedra_oficial.",
        "pedra_ajustada_difere": "Verdadeiro se pedra (ajustada) é diferente de pedra_oficial.",
        "pedra_ordem": "Ordem da pedra ajustada (ref_pedras): 1 Quartzo, 2 Ágata, 3 Ametista, 4 Topázio.",
        "status_avaliacao": "Avaliado (tem INDE), Incluir (sem INDE; os 38 Formados de 2024) ou Sem INDE (Universitários e alguns alunos Regulares). Médias de INDE e pedra só com Avaliado.",
        "flag_incluir": "Verdadeiro se a base trazia o texto INCLUIR no lugar de INDE/pedra.",
        "ian": "IAN - Adequação de Nível. Só assume 10 (em fase), 5 (defasagem moderada) e 2,5 (severa). Não tratar como nota contínua.",
        "ian_calc": "IAN esperado pela defasagem oficial.",
        "ida": "IDA - Desempenho Acadêmico (média de Matemática, Português e Inglês; Casa Mágica: todas as disciplinas).",
        "ieg": "IEG - Engajamento (tarefas realizadas e registradas).",
        "iaa": "IAA - Autoavaliação, como veio. Contém zeros que provavelmente são não resposta: para médias use iaa_analise.",
        "ips": "IPS - Psicossocial (avaliação de psicólogos).",
        "ipp": "IPP - Psicopedagógico. Não existe em 2022. Nulo para a Casa Mágica 2025.",
        "ipv": "IPV - Ponto de Virada. Nulo para a Casa Mágica 2025. Para médias use ipv_analise.",
        "itp": "ITP - Interpessoal e Intrapessoal. Só Casa Mágica 2025 (veio gravado na coluna IPP).",
        "oe": "OE - Orientação de Estudos. Só Casa Mágica 2025 (veio gravado na coluna IPV).",
        "ipp_original": "IPP como veio na coluna da base (na Casa Mágica 2025 contém o ITP).",
        "ipv_original": "IPV como veio na coluna da base (na Casa Mágica 2025 contém o OE).",
        "iaa_analise": "IAA recomendado para análise: zeros viram nulo (não resposta) e valores acima de 10 são limitados a 10.",
        "ieg_analise": "IEG recomendado para análise: zero vira nulo quando é \"não se aplica\" (Universitários/Formados 2024) ou \"bloco sem avaliação\" (Casa Mágica 2024). Zero isolado é mantido.",
        "ida_analise": "IDA recomendado para análise: zero vira nulo quando as 3 notas estão vazias ou no bloco sem avaliação da Casa Mágica 2024. Zero com notas = 0 é mantido (coerente com a fonte).",
        "zero_motivo_ieg": "Motivo do IEG = 0: nao_se_aplica, bloco_sem_avaliacao ou zero_isolado. Nulo se IEG não é zero.",
        "zero_motivo_ida": "Motivo do IDA = 0: sem_notas, bloco_sem_avaliacao ou notas_zero. Nulo se IDA não é zero.",
        "zero_motivo_iaa": "Motivo do IAA = 0: nao_resposta_provavel. Nulo se IAA não é zero.",
        "ipv_analise": "IPV recomendado para análise: limitado a 10.",
        "nota_mat": "Nota de Matemática.",
        "nota_por": "Nota de Português.",
        "nota_ing": "Nota de Inglês. Nula em 55% a 67% das linhas: nem toda fase tem Inglês. Média só entre quem tem a nota.",
        "qtd_avaliacoes": "Quantidade de avaliações do aluno (coluna Nº Av).",
        "atingiu_pv": "Se o aluno atingiu o ponto de virada. Só existe em 2022.",
        "indicado_pv": "Se o aluno foi indicado ao ponto de virada. Só existe em 2022.",
        "diverge_defasagem": "Verdadeiro se defasagem_original diferente de fase - fase_ideal.",
        "diverge_ian": "Verdadeiro se o IAN não corresponde à faixa da defasagem oficial.",
        "diverge_idade": "Verdadeiro se idade diferente de idade_calc e de idade_calc - 1 (a base conta a idade antes do aniversário de quem nasce no fim do ano).",
        "diverge_data_nasc": "Verdadeiro se a data de nascimento difere da do ano mais recente do mesmo aluno.",
        "diverge_pedra": "Verdadeiro se pedra_oficial não corresponde à faixa 6/7/8 do INDE (ignora INDE a menos de 0,001 de um corte). Auditoria da base; 20 casos em 2022, onde os cortes estão deslocados.",
        "diverge_inde": "Verdadeiro se o INDE difere do recálculo pela fórmula em mais de 0,02 (tolerância de arredondamento; 2023 tem diferenças de até 0,015).",
        "fora_escala": "Verdadeiro se algum indicador está fora de 0 a 10. IAA e IPV têm tolerância até 10,01 (arredondamento da origem).",
        "iaa_suspeito_zero": "Verdadeiro se IAA = 0 (provável não resposta).",
        "flag_inde_suspeito": "Verdadeiro nos 7 alunos da Casa Mágica 2024 com IDA, IEG e notas = 0: o INDE oficial (~4,8, Quartzo) está deprimido por dado ausente; os colegas ficam entre 7,5 e 8,6.",
        "qtd_divergencias": "Quantas destas flags são verdadeiras: diverge_defasagem, diverge_ian, diverge_idade, diverge_data_nasc, diverge_pedra, diverge_inde, fora_escala, iaa_suspeito_zero e genero_corrigido. Não conta flag_inde_suspeito nem conflito de vínculo.",
        "severidade": "Alta (defasagem, IAN, INDE, pedra, INDE suspeito ou vínculo), Média (data, idade ou gênero corrigido), Baixa (fora de escala, IAA zero, IEG zero isolado ou IDA zero) ou Nenhuma.",
        "ingestao_bronze_ts": "Data/hora da ingestão na bronze.",
        "processamento_silver_ts": "Data/hora do processamento da silver.",
    },
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Tabelas de apoio

# COMMAND ----------

comentar(
    "workspace.pm_silver.vinculo_aluno",
    "Vínculo de alunos entre anos: 1 linha por ra x ano com o id_aluno atribuído, o método, a confiança e as validações.",
    {
        "ano_pede": "Ano da pesquisa.",
        "ra": "RA como veio na aba do ano.",
        "id_aluno": "Identificador do aluno entre anos.",
        "metodo_vinculo": "RA (2022-2024), INDE 24 (2025 → 2024) ou Novo id (sem vínculo).",
        "confianca_vinculo": "Alta, Média, Separado, Confirmado ou Sem vínculo.",
        "motivo": "Explicação da decisão de vínculo.",
        "ra_2024_vinculado": "Para alunos de 2025: RA do aluno de 2024 ao qual foi vinculado.",
        "qtd_candidatos": "Para alunos de 2025: quantos alunos de 2024 tinham o mesmo INDE.",
        "valida_inde_23": "Para alunos de 2025 vinculados: o INDE 23 da aba 2025 bate com o INDE 2023 original? Nulo se não há o que comparar.",
        "valida_inde_22": "Idem para o INDE 22.",
        "conflito_vinculo": "Verdadeiro se o RA foi separado (ano de nascimento divergente), houve gênero diferente no candidato único ou disputa entre dois alunos.",
    },
)

comentar(
    "workspace.pm_silver.ref_fases",
    "Fase x anos escolares (rótulos oficiais do PEDE) por estrutura (até 2024 e 2025). Base da defasagem comparável. A idade ideal é só informativa e não entra no cálculo.",
    {
        "estrutura_fases": "Estrutura até 2024 (anos 2022-2024) ou Estrutura 2025.",
        "fase": "Fase numérica (ALFA = 0).",
        "rotulo": "Nome da fase.",
        "ano_escolar_oficial": "Ano escolar da fase conforme as tabelas oficiais do PEDE (texto).",
        "ano_escolar_inicio": "Primeiro ano escolar da fase (EF 1-9, EM 10-12, Universitários 13). Nulo para Casa Mágica.",
        "ano_escolar_fim": "Último ano escolar da fase.",
        "idade_ideal_min": "Idade ideal mínima da fase (oficial até 2024; 2025 = ano escolar + 5). Informativa.",
        "idade_ideal_max": "Idade ideal máxima da fase. 99 = sem limite (universitários). Informativa.",
        "observacao": "Observações da fase.",
    },
)

comentar(
    "workspace.pm_silver.ref_fases_depara",
    "DE-PARA entre as fases da estrutura até 2024 e as da estrutura 2025 que cobrem o mesmo ano escolar. Uma fase antiga pode corresponder a duas novas. Não diz para onde o aluno vai no ano seguinte e não usa a tabela de correspondência do PDF de 2025 (que não bate com a migração real).",
    {
        "fase_ate_2024": "Fase na estrutura até 2024 (ALFA = 0).",
        "rotulo_ate_2024": "Nome da fase até 2024.",
        "ano_escolar_ate_2024": "Ano escolar oficial da fase antiga (texto).",
        "ano_escolar_inicio_ate_2024": "Primeiro ano escolar da fase antiga.",
        "ano_escolar_fim_ate_2024": "Último ano escolar da fase antiga.",
        "idade_ideal_min": "Idade ideal mínima da fase antiga (informativa).",
        "idade_ideal_max": "Idade ideal máxima da fase antiga (informativa).",
        "fase_2025": "Fase correspondente na estrutura 2025. Nula para Universitários (não existem em 2025).",
        "rotulo_2025": "Nome da fase em 2025.",
        "ano_escolar_2025": "Ano escolar da fase em 2025.",
    },
)

comentar(
    "workspace.pm_silver.ref_pedras",
    "Cortes do INDE para cada pedra, POR ANO (única fonte dos cortes). inde_min inclusivo, inde_max exclusivo; primeira e última faixa abertas. Para mudar os cortes, altere esta tabela no notebook 06.",
    {
        "ano_pede": "Ano da pesquisa a que o corte se aplica.",
        "pedra": "Quartzo, Ágata, Ametista ou Topázio.",
        "pedra_ordem": "1 Quartzo, 2 Ágata, 3 Ametista, 4 Topázio.",
        "inde_min": "INDE mínimo da pedra (inclusivo). Quartzo começa em 0.",
        "inde_max": "INDE máximo da pedra (exclusivo). Topázio termina em 99.",
        "faixa_descricao": "Faixas publicadas para o ano, como definidas pelo grupo.",
    },
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Checagens de qualidade → `pm_silver.dq_resultados`

# COMMAND ----------

from datetime import datetime

S = "workspace.pm_silver.aluno_ano"
V = "workspace.pm_silver.vinculo_aluno"
B = "workspace.pm_bronze"

checagens = [
    ("contagem_bronze_silver", "Bloqueante", "Silver tem o mesmo nº de linhas que as 4 abas da bronze",
     f"""SELECT abs((SELECT COUNT(*) FROM {S}) - ((SELECT COUNT(*) FROM {B}.pede_2022) + (SELECT COUNT(*) FROM {B}.pede_2023)
                 + (SELECT COUNT(*) FROM {B}.pede_2024) + (SELECT COUNT(*) FROM {B}.pede_2025)))""",
     f"SELECT COUNT(*) FROM {S}"),
    ("chave_unica_id_aluno_ano", "Bloqueante", "Um id_aluno aparece no máximo uma vez por ano",
     f"SELECT coalesce(SUM(n - 1), 0) FROM (SELECT id_aluno, ano_pede, COUNT(*) n FROM {S} GROUP BY ALL HAVING COUNT(*) > 1)",
     f"SELECT COUNT(*) FROM {S}"),
    ("id_aluno_nulo", "Bloqueante", "Toda linha tem id_aluno",
     f"SELECT COUNT(*) FROM {S} WHERE id_aluno IS NULL", f"SELECT COUNT(*) FROM {S}"),
    ("vinculo_genero_divergente", "Bloqueante", "Nenhum vínculo 2025 -> 2024 liga alunos de gêneros diferentes",
     f"""SELECT COUNT(*) FROM {S} a JOIN {S} b ON a.id_aluno = b.id_aluno AND a.ano_pede = 2025 AND b.ano_pede = 2024
         WHERE a.genero_original <> b.genero_original""",
     f"SELECT COUNT(*) FROM {S} WHERE ano_pede = 2025 AND metodo_vinculo LIKE 'INDE%'"),
    ("fase_nao_convertida", "Bloqueante", "Fase e fase ideal convertidas para número",
     f"SELECT COUNT(*) FROM {S} WHERE fase IS NULL OR fase_ideal IS NULL", f"SELECT COUNT(*) FROM {S}"),
    ("casa_magica_itp_oe", "Bloqueante", "Casa Mágica 2025 com ITP e OE preenchidos",
     f"SELECT COUNT(*) FROM {S} WHERE ano_pede = 2025 AND fase = 11 AND (itp IS NULL OR oe IS NULL)",
     f"SELECT COUNT(*) FROM {S} WHERE ano_pede = 2025 AND fase = 11"),
    ("avaliado_sem_pedra", "Bloqueante", "Todo aluno com INDE tem pedra",
     f"SELECT COUNT(*) FROM {S} WHERE inde IS NOT NULL AND pedra IS NULL", f"SELECT COUNT(*) FROM {S} WHERE inde IS NOT NULL"),
    ("pedra_sem_corte", "Bloqueante", "ref_pedras tem 4 faixas por ano, de 0 a 99, sem buraco nem sobreposição",
     """SELECT COUNT(*) FROM (
          SELECT ano_pede FROM (SELECT *, lead(inde_min) OVER (PARTITION BY ano_pede ORDER BY pedra_ordem) AS proximo_min FROM workspace.pm_silver.ref_pedras)
          GROUP BY ano_pede
          HAVING COUNT(*) <> 4 OR min(inde_min) <> 0 OR max(inde_max) <> 99 OR count_if(inde_max <> proximo_min) > 0)""",
     "SELECT COUNT(DISTINCT ano_pede) FROM workspace.pm_silver.ref_pedras"),
    ("defasagem_comparavel_nula_inesperada", "Bloqueante", "Defasagem comparável só pode ser nula para Casa Mágica 2025 e Formados 2024",
     f"SELECT COUNT(*) FROM {S} WHERE defasagem_anos_escolares IS NULL AND NOT (segmento_programa = 'Formados' OR (segmento_programa = 'Casa Mágica' AND ano_pede = 2025))",
     f"SELECT COUNT(*) FROM {S}"),
    ("zero_nao_aplica_sem_tratamento", "Bloqueante", "Zeros que não são nota real estão nulos em ieg_analise e ida_analise",
     f"""SELECT COUNT(*) FROM {S} WHERE (segmento_programa IN ('Universitários', 'Formados') AND ieg_analise = 0)
         OR (ano_pede = 2024 AND segmento_programa = 'Casa Mágica' AND ida = 0 AND ieg = 0 AND (ida_analise IS NOT NULL OR ieg_analise IS NOT NULL))
         OR (ida = 0 AND nota_mat IS NULL AND nota_por IS NULL AND nota_ing IS NULL AND ida_analise IS NOT NULL)""",
     f"SELECT COUNT(*) FROM {S} WHERE ieg = 0 OR ida = 0"),
    ("vinculo_inde_24_nao_encontrado", "Bloqueante", "Todo INDE 24 informado em 2025 encontra um aluno de 2024",
     f"SELECT COUNT(*) FROM {V} WHERE motivo LIKE 'INDE 24 não encontrado%'", f"SELECT COUNT(*) FROM {V} WHERE ano_pede = 2025"),
    ("id_aluno_mistura_alunos", "Bloqueante", "Nenhum id_aluno junta gêneros diferentes ou anos de nascimento com mais de 1 ano de diferença (exceto Confirmado)",
     f"SELECT COUNT(*) FROM (SELECT id_aluno FROM {S} WHERE confianca_vinculo <> 'Confirmado' GROUP BY id_aluno HAVING COUNT(DISTINCT genero) > 1 OR max(ano_nascimento) - min(ano_nascimento) > 1)",
     f"SELECT COUNT(DISTINCT id_aluno) FROM {S}"),
    ("flag_sem_insumo", "Bloqueante", "Nenhuma comparação de divergência fica sem resposta por falta de insumo",
     f"""SELECT COUNT(*) FROM {S} WHERE (inde IS NOT NULL AND pedra_oficial IS NULL)
         OR (inde IS NOT NULL AND inde_calc IS NULL AND ano_pede >= 2023 AND segmento_programa NOT IN ('Universitários', 'Formados'))
         OR (defasagem_original IS NOT NULL AND ian IS NULL) OR (idade IS NOT NULL AND idade_calc IS NULL)""",
     f"SELECT COUNT(*) FROM {S}"),
    ("pedra_ajustada_difere", "Informativa", "Pedra ajustada diferente da pedra oficial (efeito dos novos cortes)",
     f"SELECT COUNT(*) FROM {S} WHERE pedra_ajustada_difere", f"SELECT COUNT(*) FROM {S} WHERE inde IS NOT NULL"),
    ("defasagem_comparavel_difere_oficial", "Informativa", "Defasagem comparável discorda da oficial sobre estar em fase (a regra oficial muda por ano)",
     f"SELECT COUNT(*) FROM {S} WHERE defasagem_comparavel_difere_oficial", f"SELECT COUNT(*) FROM {S} WHERE defasagem_anos_escolares IS NOT NULL"),
    ("flag_inde_suspeito", "Informativa", "INDE suspeito por IDA e IEG ausentes (Casa Mágica 2024)",
     f"SELECT COUNT(*) FROM {S} WHERE flag_inde_suspeito", f"SELECT COUNT(*) FROM {S} WHERE ano_pede = 2024 AND segmento_programa = 'Casa Mágica'"),
    ("vinculo_separado", "Informativa", "Linhas de RAs de 2022-2024 separados em alunos distintos (ano de nascimento divergente)",
     f"SELECT COUNT(*) FROM {S} WHERE confianca_vinculo = 'Separado'", f"SELECT COUNT(*) FROM {S} WHERE ano_pede <= 2024"),
    ("alunos_2025_sem_vinculo", "Informativa", "Alunos de 2025 sem vínculo com 2024 (ingressantes, INDE não encontrado ou empate)",
     f"SELECT COUNT(*) FROM {S} WHERE ano_pede = 2025 AND confianca_vinculo = 'Sem vínculo'", f"SELECT COUNT(*) FROM {S} WHERE ano_pede = 2025"),
    ("diverge_defasagem", "Informativa", "Defasagem oficial diferente de fase - fase ideal",
     f"SELECT COUNT(*) FROM {S} WHERE diverge_defasagem", f"SELECT COUNT(*) FROM {S}"),
    ("diverge_ian", "Informativa", "IAN fora da faixa da defasagem oficial",
     f"SELECT COUNT(*) FROM {S} WHERE diverge_ian", f"SELECT COUNT(*) FROM {S} WHERE ian IS NOT NULL"),
    ("diverge_idade", "Informativa", "Idade da base diferente de ano - ano de nascimento e de ano - ano de nascimento - 1",
     f"SELECT COUNT(*) FROM {S} WHERE diverge_idade", f"SELECT COUNT(*) FROM {S}"),
    ("diverge_data_nasc", "Informativa", "Data de nascimento diferente da do ano mais recente do aluno",
     f"SELECT COUNT(*) FROM {S} WHERE diverge_data_nasc", f"SELECT COUNT(*) FROM {S} WHERE data_nasc_corrigida IS NOT NULL"),
    ("diverge_pedra", "Informativa", "Pedra OFICIAL fora da faixa 6/7/8 do INDE (auditoria da base)",
     f"SELECT COUNT(*) FROM {S} WHERE diverge_pedra", f"SELECT COUNT(*) FROM {S} WHERE inde IS NOT NULL"),
    ("diverge_inde", "Informativa", "INDE diferente do recálculo pela fórmula (> 0,02)",
     f"SELECT COUNT(*) FROM {S} WHERE diverge_inde", f"SELECT COUNT(*) FROM {S} WHERE inde_calc IS NOT NULL"),
    ("fora_escala", "Informativa", "Indicador fora de 0-10 (IAA e IPV com tolerância até 10,01)",
     f"SELECT COUNT(*) FROM {S} WHERE fora_escala", f"SELECT COUNT(*) FROM {S}"),
    ("iaa_suspeito_zero", "Informativa", "IAA = 0 (provável não resposta)",
     f"SELECT COUNT(*) FROM {S} WHERE iaa_suspeito_zero", f"SELECT COUNT(*) FROM {S} WHERE iaa IS NOT NULL"),
]

linhas = []
for nome, tipo, descricao, sql_viol, sql_base in checagens:
    viol = int(spark.sql(sql_viol).collect()[0][0] or 0)
    base = int(spark.sql(sql_base).collect()[0][0] or 0)
    status = "OK" if viol == 0 else ("FALHA" if tipo == "Bloqueante" else "ALERTA")
    linhas.append((nome, tipo, descricao, base, viol, round(100.0 * viol / base, 2) if base else 0.0, status, datetime.now()))

dq = spark.createDataFrame(linhas, "checagem STRING, tipo STRING, descricao STRING, linhas_avaliadas BIGINT, violacoes BIGINT, "
                                   "pct_violacoes DOUBLE, status STRING, executado_em TIMESTAMP")
dq.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.pm_silver.dq_resultados")
display(dq)

falhas = [l[0] for l in linhas if l[6] == "FALHA"]
assert not falhas, f"Checagens bloqueantes falharam: {falhas}"
print("Nenhuma checagem bloqueante falhou.")
