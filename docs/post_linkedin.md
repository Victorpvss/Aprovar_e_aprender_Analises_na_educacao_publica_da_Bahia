# Sugestão de Post — LinkedIn

**Gráfico recomendado para anexar:** `docs/imagens/02_aprovacao_vs_saeb_por_etapa.png`

---

**Aprovar quase todos os alunos significa que eles estão aprendendo?**

Nos últimos dias, construí um projeto de Engenharia e Análise de Dados sobre a **educação pública da Bahia** usando dados oficiais do **INEP (Ideb/Saeb e Censo Escolar 2025; INSE 2023)**, **IBGE (Censo 2022)** e **Tesouro Nacional (SICONFI 2024)**, rodando no **Databricks Serverless** com arquitetura medalhão (`Bronze → Silver → Gold`), **Declarative Automation Bundles** e **AI/BI Dashboard**.

Um dos achados que mais chamou minha atenção olhando as 3 etapas separadamente:
- A correlação entre **taxa de aprovação** e **nota padronizada no Saeb 2025** é positiva, porém **fraca** (`r = 0,28` nos Anos Iniciais com 3.503 escolas; `r = 0,20` nos Anos Finais com 2.410 escolas; e `r = 0,20` no Ensino Médio com 1.034 escolas).
- Se aprovação e Saeb não tivessem relação alguma, esperaríamos cerca de **50%** das escolas abaixo da mediana estadual. Entre as escolas que aprovam **95% ou mais** dos estudantes, **41,9%** (Anos Iniciais), **40,4%** (Anos Finais) e **44,0%** (Ensino Médio) ficam abaixo da mediana — um resultado um pouco melhor que o acaso (`50%`), mas que ainda coloca mais de 4 em cada 10 escolas de altíssima aprovação na metade inferior de aprendizagem.

Outros pontos importantes da análise (sempre tratando como associação, nunca causalidade, e declarando a defasagem temporal de 2022–2025 das bases):
- Dentro do **mesmo nível socioeconômico (INSE Nível III)**, a distância entre o 10% melhor e o 10% pior desempenho no Saeb chega a **1,88 ponto** nos Anos Iniciais.
- Na rede municipal (cruzando o SICONFI 2024 exclusivamente com escolas municipais de Anos Iniciais e Finais), a correlação entre gasto por aluno e nota é próxima de zero (`ρ = 0,05` em AI e `0,01` em AF), e mesmo comparando municípios pares por perfil urbano/rural e renda há apenas um sinal fraco e ainda inconclusivo (`p > 0,05` nas correlações por grupo).

**O que mais aprendi construindo na prática:**
- Estruturar testes sobre as **funções PySpark reais** do pipeline (`pytest`) e uma **porta de qualidade de dados sobre Delta Lake** dentro do próprio Job no Databricks. Os testes de qualidade no Job pegaram a convenção `"-"` do IBGE SIDRA em municípios 100% urbanos (Salvador, Madre de Deus e Itaparica). Numa revisão posterior, identifiquei uma declaração atípica no SICONFI (Ipupiara, R\$ 1.093 por aluno, sem subfunção de Ensino Fundamental) e passei a sinalizá-la no pipeline.
- Lidar com certificados SSL no Windows (`truststore`), adaptar scripts Python para Jobs Serverless e versionar pipeline e dashboard como código.

O código completo, os testes, os gráficos e o diário técnico estão abertos para consulta e reprodução no GitHub:
https://github.com/Victorpvss/Aprovar_e_aprender_Analises_na_educacao_publica_da_Bahia

#EngenhariaDeDados #Databricks #PySpark #DeltaLake #DadosPublicos #Educacao #Bahia
