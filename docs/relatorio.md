# Relatório de Execução — Aprovar é aprender? Análises na Educação Pública da Bahia

Este relatório resume, com base no diário de bordo técnico (`docs/diario.md`), o passo a passo que executei para construir este projeto de Engenharia e Análise de Dados no Databricks, os problemas reais encontrados em produção e os principais aprendizados.

---

## 1. Passo a passo executado

### Fase 0 — Ambiente
- Organizei o repositório local na branch `main` ligado ao GitHub, com `.gitignore` protegendo `data/`, `.venv/`, `.env` e `.databricks/`.
- Consultei a documentação oficial da Databricks e confirmei que os ambientes **Serverless v4 e v5** usam **Python 3.12**, então criei o `.venv` especificamente com **Python 3.12.10** (evitando o Python 3.14 também instalado no computador) e instalei `databricks-connect 18.3.10`, `truststore 0.10.5` e `pytest 9.2.0`.
- Renovei o login OAuth da Databricks CLI (`databricks auth login --profile lakehouse`), confirmei a existência do catálogo `workspace`, validei o `databricks.yml` (`Validation OK!`) e executei um `SELECT 1` direto do VS Code rodando no compute Serverless.

### Fase 1 — Ingestão
- Criei os schemas `workspace.edu_ba_bronze`, `workspace.edu_ba_silver`, `workspace.edu_ba_gold` e o Volume gerenciado `workspace.edu_ba_bronze.landing`.
- Implementei `src/ingestao/baixar_inep.py` com `truststore.inject_into_ssl()` (mantendo verificação SSL ativa pelo repositório oficial do Windows) para baixar os 6 arquivos do INEP (Ideb 2025 das 3 etapas, Taxas de Rendimento 2025, Censo Escolar 2025 e INSE 2023).
- Ao inspecionar o ZIP do Censo Escolar 2025 (`V2`, 512 MB), descobri que ele veio dividido em 6 tabelas CSV + manuais PDF; após checar os cabeçalhos reais, enviei ao Volume **apenas os 2 CSVs necessários** (`Tabela_Escola_2025_V2.csv` e `Tabela_Matricula_2025_V2.csv`, ambos separados por `;` em `ISO-8859-1`), economizando ~260 MB na Free Edition, além de enviar somente os `.xlsx` (economizando ~133 MB de `.ods` duplicados).
- Implementei `src/ingestao/coletar_apis.py` para coletar as 4 APIs do IBGE (100% dos 417 municípios) e os 417 municípios no SICONFI 2024 com pausa de `0,75s`, retentativas e cache incremental local (61.932 linhas, 0 erros de API, 413/417 municípios com conta `12 - Educação`).
- Subi os 12 arquivos (418,09 MB) ao Volume `landing` via `src/ingestao/upload_volume.py`.

### Fase 2 — Bronze
- Criei `src/common/spark_session.py` (compatível com execução local via Databricks Connect e execução remota em Jobs) e `src/bronze/carregar_bronze.py`.
- Carreguei todas as 12 fontes como tabelas Delta brutas em `workspace.edu_ba_bronze` com `_arquivo_origem` e `_data_carga_utc`, usando o leitor nativo `excel` do Databricks com detecção dinâmica da linha de cabeçalho técnico (L10 no Ideb, L9 em Taxas de Rendimento, L1 no INSE) e reconciliei 12/12 contagens de linhas entre arquivo e tabela Delta.

### Fase 3 — Silver e Teste 1 (`pytest`)
- Perfilei os valores reais da Bronze e consultei o dicionário oficial do Censo 2025 antes de codar. Descobri e filtrei escolas privadas presentes no Ideb Ensino Médio (48), Taxas de Rendimento (2.236), Censo Escola (3.092) e Censo Matrícula (2.669).
- Centralizei as funções PySpark reais de limpeza, padronização de chaves, tratamento do SIDRA e cálculo do investimento municipal em `src/silver/transformacoes.py` (removendo código duplicado) e validei diretamente essas funções de produção (e `localizar_linha_cabecalho` da Bronze) em `tests/test_transformacoes.py` (**9/9 PASSED**).
- Gerei 9 tabelas limpas em `workspace.edu_ba_silver` (incluindo `auditoria_reconciliacao`), com 0 chaves duplicadas e conversão validada de códigos IBGE `6 ↔ 7` dígitos.

### Fase 4 — Gold e Teste 2 (`test_qualidade_dados.py`)
- Modelei a camada Gold (`src/gold/construir_gold.py`) em esquema estrela: `dim_municipio` (417, incluindo `flag_investimento_suspeito` para sinalizar valores atípicos do SICONFI como Ipupiara — R\$ 1.093/aluno com subfunção `12.361` ausente), `dim_escola` (17.189), `fato_desempenho` (70.047), `agg_regiao` (1.501), `analise_residuos_escolas_2025` (6.445, gerada dentro da própria Gold via `numpy.linalg.lstsq` para que o Dashboard funcione imediatamente após `bundle run`) e `auditoria_cobertura_gold`.
- Para manter **0 órfãos** na série histórica 2005–2025 do Ideb, incluí em `dim_escola` as 677 escolas históricas extintas antes de 2025 marcadas explicitamente como `origem_cadastro = 'somente_ideb_historico'`, enquanto as 5.848 escolas com Ideb 2025 tiveram **100% de cobertura** no Censo 2025 e **91,79%** no INSE 2023.
- Implementei e executei o Teste 2 (`tests/test_qualidade_dados.py`) sobre as tabelas Delta reais, obtendo **10/10 regras verdes**.

### Fase 5 — Análise
- Desenvolvi `src/analise/executar_analise.py` respondendo às 6 perguntas por etapa, lendo os resíduos OLS diretamente de `workspace.edu_ba_gold.analise_residuos_escolas_2025` (materializada na camada Gold), gerando 6 gráficos em `docs/imagens/` e salvando `docs/analise_resultados.md` e `docs/resultados_analise.json`.

### Fases 6 e 7 — Orquestração e Dashboard
- Orquestrei o pipeline completo no Databricks Declarative Automation Bundle (`resources/educacao_bahia_job.yml`) com compute Serverless v4: `bronze -> silver -> gold -> test_qualidade` (`TERMINATED SUCCESS` em 5m25s, com `test_qualidade` verde).
- Criei e implantei o Dashboard AI/BI (Lakeview) versionado em `resources/dashboard_educacao_bahia.lvdash.json` com os 5 filtros globais (Etapa, Região Intermediária, Região Imediata, Município e Rede), conferindo que todas as médias e contagens batem com a camada Gold até a 3ª casa decimal.

---

## 2. Dificuldades reais enfrentadas e como resolvi

1. **Sintaxe de `dataAddress` no leitor nativo Excel do Databricks (Fase 2):** especificar intervalo com linha final fixa (`A10:BF25000`) gerava linhas vazias extras até o limite do range, e o nome da aba com acento falhou no parser. **Solução:** usar `spark.read.format("excel").option("headerRows", 0).option("inferSchema", "false")` sem range fixo e localizar dinamicamente o cabeçalho técnico em PySpark.
2. **Convenção `"-"` do IBGE SIDRA capturada pelo Teste 2 (Fase 4):** na primeira execução do Teste 2, a regra `pct_pop_urbana + pct_pop_rural ≈ 100%` falhou para exatamente 3 municípios (**Salvador**, **Madre de Deus** e **Itaparica**). Inspecionando a Bronze, descobri que na convenção do SIDRA `"-"` representa zero absoluto (`Urbana = 100,0%`, `Rural = '-'`). **Solução:** regra cirúrgica apenas no bloco do SIDRA na Silver (preencher `0,0` quando a parcela complementar já soma `100,0%`), preservando intacta a regra `- → NULL` para todas as planilhas do INEP.
3. **Revisão visual e estatística dos gráficos e textos (Fase 5 + revisão final):** além de corrigir o caractere `¿` em *Ilhéus - Itabuna*, o alinhamento do gráfico 4 e o agrupamento urbano/rural no gráfico 5, incorporei **IC 95%** nas diferenças equiparadas de infraestrutura (mostrando que muitos itens cruzam zero e que água potável em AI se apoia em apenas 73 escolas sem o item), incluí a referência base de **50%** para a mediana na análise de aprovação × Saeb, sinalizei o outlier de **Ipupiara** (R\$ 1.093/aluno, provável declaração parcial no SICONFI) e calibrei a conclusão sobre investimento municipal como **sinal fraco e estatisticamente inconclusivo** (0/10 correlações de Spearman com $p < 0{,}05$).
4. **`NameError: name '__file__' is not defined` no Serverless Job (Fase 6):** tarefas `spark_python_task` no Databricks Serverless executam o código via ipykernel sem definir `__file__`. **Solução:** helper `_resolver_repo_root()` com fallback por `Path.cwd()` e `parser.parse_known_args()` nos 4 scripts do Job.
5. **Reprodutibilidade do Dashboard e testes alinhados à produção (revisão pós-Fase 8):** identifiquei que os testes unitários iniciais testavam réplicas em Pandas em vez das funções PySpark do pipeline e que o Dashboard dependia de `analise_residuos_escolas_2025` antes criada fora do Job. **Solução:** refatorei `transformacoes.py` + `test_transformacoes.py` para testar diretamente as funções PySpark reais da Silver/Gold e movi a materialização de `analise_residuos_escolas_2025` para dentro de `construir_gold.py` (validada pelo Teste 2 dentro do Job).

---

## 3. Principais aprendizados

- **Inspecionar dados reais antes de codar evita retrabalho:** checar os cabeçalhos reais do Censo 2025 (`V2`), as escolas privadas ocultas no Ideb Ensino Médio e a unicidade do SICONFI evitou bugs silenciosos de explosão de JOIN.
- **Testes automatizados de dados (Teste 2) não são burocracia — salvam a análise:** foi o Teste 2 que pegou o caso real de Salvador/Itaparica/Madre de Deus no SIDRA antes que chegasse à análise e ao dashboard.
- **Rigor metodológico muda completamente a leitura dos dados:** separar as etapas, equiparar por INSE, respeitar a competência federativa (orçamento municipal só na rede municipal) e comparar municípios pares evitou cair na falácia ecológica e revelou nuances reais sobre a educação pública baiana.
