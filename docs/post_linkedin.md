# Sugestão de Post — LinkedIn

**Gráfico recomendado para anexar:** `docs/imagens/02_aprovacao_vs_saeb_por_etapa.png`

---

**Aprovar quase todos os alunos significa que eles estão aprendendo?**

Nos últimos dias, construí meu projeto de Engenharia e Análise de Dados sobre a **educação pública da Bahia** usando dados oficiais do **INEP (Ideb/Saeb e Censo Escolar 2025; INSE 2023)**, **IBGE (Censo 2022)** e **Tesouro Nacional (SICONFI 2024)**, rodando no **Databricks Serverless** com arquitetura medalhão (`Bronze → Silver → Gold`), **Declarative Automation Bundles** e **AI/BI Dashboard**.

Um dos achados que mais chamou minha atenção olhando as 3 etapas separadamente:
- A correlação entre **taxa de aprovação** e **nota padronizada no Saeb 2025** é positiva, porém **fraca** (`r = 0,28` nos Anos Iniciais com 3.503 escolas; `r = 0,20` nos Anos Finais com 2.410 escolas; e `r = 0,20` no Ensino Médio com 1.034 escolas).
- Em todas as etapas, **mais de 40% das escolas públicas que aprovam 95% ou mais dos estudantes ficam abaixo da mediana estadual do Saeb**.

Outros pontos importantes da análise (sempre tratando como associação, nunca causalidade, e declarando a defasagem temporal de 2022–2025 das bases):
- Dentro do **mesmo nível socioeconômico (INSE Nível III)**, a distância entre o 10% melhor e o 10% pior desempenho no Saeb chega a **1,88 ponto** nos Anos Iniciais.
- Na rede municipal (cruzando o SICONFI 2024 exclusivamente com escolas municipais de Anos Iniciais e Finais), a correlação bruta entre gasto por aluno e nota parece nula — mas ao comparar **municípios pares rurais e intermediários de menor renda**, maior investimento por aluno está associado a **+0,18 a +0,29 ponto no Saeb**.

**O que mais aprendi construindo na prática:**
- Como estruturar testes unitários (`pytest`) e uma **porta de qualidade de dados sobre Delta Lake** dentro do próprio Job no Databricks — que inclusive pegou um caso real no IBGE SIDRA onde `"-"` representava zero rural absoluto em Salvador, Madre de Deus e Itaparica.
- Como inspecionar dados reais, lidar com certificados SSL no Windows (`truststore`), adaptar scripts Python para rodar em Jobs Serverless e versionar pipeline e dashboard como código.

O código completo, os testes, os gráficos e o diário técnico estão abertos para consulta e reprodução no GitHub:
https://github.com/Victorpvss/Aprovar_e_aprender_Analises_na_educacao_publica_da_Bahia

#EngenhariaDeDados #Databricks #PySpark #DeltaLake #DadosPublicos #Educacao #Bahia
