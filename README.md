# Aprovar é aprender? Análises na Educação Pública da Bahia

Projeto de Engenharia e Análise de Dados ponta a ponta construído no **Databricks (Serverless / Unity Catalog)** com **PySpark**, **Delta Lake**, **Declarative Automation Bundles**, **testes automatizados de código e qualidade de dados** e **AI/BI Dashboard (Lakeview)**.

O objetivo é analisar o desempenho das escolas públicas da Bahia (**Anos Iniciais**, **Anos Finais** e **Ensino Médio**, separadamente) e os fatores escolares e territoriais **associados** a ele, produzindo informação transparente, auditável e útil para a população.

---

## Perguntas respondidas

1. **Como o desempenho varia entre regiões, municípios e escolas?**
2. **Qual é a relação entre aprovação e nota no Saeb?** *(sem usar aprovação × Ideb como achado, pois a aprovação compõe a fórmula do Ideb)*
3. **Escolas com nível socioeconômico parecido (INSE) têm resultados diferentes?**
4. **Infraestrutura escolar (incluindo água e saneamento), localização (urbana/rural) e rede estão associadas à nota** quando equiparamos escolas pelo INSE?
5. **Como o desempenho da rede municipal se relaciona ao investimento público por aluno, renda domiciliar per capita, saneamento básico e perfil urbano/rural** (comparando municípios pares)?
6. **Quais escolas e municípios ficam acima do esperado para o seu contexto?** *(sem publicar ranking de "piores escolas")*

---

## Fontes de dados oficiais (e defasagem temporal)

Todas as bases são públicas e agregadas no nível de escola ou município (nenhum dado individual de aluno é utilizado):

| Fonte | Ano-base | Nível | Origem |
|---|---:|---|---|
| Ideb 2025 por escola (Anos Iniciais, Anos Finais e Ensino Médio) | 2025 | Escola | INEP (`download.inep.gov.br`) |
| Taxas de Rendimento Escolar (Aprovação, Reprovação e Abandono) | 2025 | Escola | INEP (`download.inep.gov.br`) |
| Microdados do Censo Escolar (`Tabela_Escola_2025_V2.csv` e `Tabela_Matricula_2025_V2.csv`) | 2025 | Escola | INEP (`download.inep.gov.br`) |
| INSE por escola (Indicador de Nível Socioeconômico) | 2023 | Escola | INEP (`download.inep.gov.br`) |
| Localidades da Bahia (417 municípios, 10 regiões intermediárias, 34 imediatas) | 2022+ | Município | API IBGE Localidades |
| Renda domiciliar per capita e Esgotamento sanitário adequado | 2022 | Município | API IBGE Pesquisas (Censo 2022) |
| População urbana vs. rural (SIDRA Tabela 9923) | 2022 | Município | API IBGE SIDRA (Censo 2022) |
| Despesas Liquidadas em Educação (`DCA-Anexo I-E`, função `12 - Educação` e subfunções) | 2024 | Município | API SICONFI / Tesouro Nacional |

> **Atenção à defasagem temporal:** os cruzamentos integram bases de **2022** (IBGE Censo), **2023** (INSE), **2024** (SICONFI) e **2025** (Ideb, Saeb, Rendimento e Censo Escolar). Essa diferença de anos-base é considerada em todas as interpretações.

---

## Arquitetura do pipeline (Medalhão + Porta de Qualidade)

```text
Computador local (Windows / Python 3.12)               Databricks Serverless (Unity Catalog: workspace)
────────────────────────────────────────               ────────────────────────────────────────────────
INEP (truststore SSL) + APIs IBGE & SICONFI            Volume: workspace.edu_ba_bronze.landing (12 arquivos, 418 MB)
        │                                                       │
        ▼                                                       ▼
  data/raw (ignorado pelo Git)  ── upload_volume.py ──▶  [1. BRONZE] workspace.edu_ba_bronze (12 tabelas Delta brutas)
                                                                │
                                                                ▼
                                                         [2. SILVER] workspace.edu_ba_silver (9 tabelas limpas, BA + rede pública)
                                                                │
                                                                ▼
                                                         [3. GOLD]   workspace.edu_ba_gold (modelo estrela + agg_regiao)
                                                                │
                                                                ▼
                                                         [4. TESTE 2] test_qualidade_dados.py (porta de segurança do Job)
                                                                │
                                                                ▼
                                                         [5. ANÁLISE & DASHBOARD] Gráficos PNG + AI/BI Lakeview Dashboard
```

### Estrutura do repositório

```text
├── databricks.yml                                 # Configuração do Databricks Bundle (Serverless)
├── resources/
│   ├── educacao_bahia_job.yml                     # Job: bronze -> silver -> gold -> test_qualidade
│   ├── educacao_bahia_dashboard.yml               # Recurso declarativo do AI/BI Dashboard
│   └── dashboard_educacao_bahia.lvdash.json       # Definição versionada do Lakeview Dashboard
├── src/
│   ├── common/spark_session.py                    # Sessão Spark compatível com Connect local e Jobs Serverless
│   ├── ingestao/                                  # baixar_inep.py, coletar_apis.py, upload_volume.py
│   ├── bronze/carregar_bronze.py                  # Leitura nativa Excel/CSV/JSON -> 12 tabelas Delta Bronze
│   ├── silver/                                    # transformacoes.py (funções puras) + processar_silver.py
│   ├── gold/construir_gold.py                     # dim_municipio, dim_escola, fato_desempenho, agg_regiao
│   └── analise/executar_analise.py                # Estatísticas das 6 perguntas + 6 gráficos PNG
├── tests/
│   ├── test_transformacoes.py                     # Teste 1: 9 testes das funções PySpark reais de Bronze/Silver/Gold (pytest)
│   └── test_qualidade_dados.py                    # Teste 2: 10 auditorias sobre Delta Silver/Gold (porta do Job)
├── docs/
│   ├── diario.md                                  # Diário de bordo técnico (Fases 0 a 8 + revisão técnica)
│   ├── analise_resultados.md                      # Respostas detalhadas às 6 perguntas (com IC 95% e p-valores)
│   ├── dicionario.md                              # Dicionário de dados da camada Gold
│   ├── relatorio.md                               # Relatório de execução, erros e aprendizados
│   ├── post_linkedin.md                           # Resumo para publicação
│   └── imagens/                                   # 6 gráficos gerados a partir da camada Gold
├── LICENSE
├── pyproject.toml
└── requirements.txt
```

---

## Testes automatizados (Código e Dados)

1. **Teste 1 — Validação de Código em PySpark (`tests/test_transformacoes.py`, via `pytest`):** 9 testes executados diretamente sobre as **funções reais de produção** importadas de `src/bronze/carregar_bronze.py` e `src/silver/transformacoes.py` (com mini-DataFrames PySpark), validando localização de cabeçalho técnico, descarte de rodapés, conversão de marcadores ausentes (`-`, `--`, `...`, `*`, `ND`, `""`) em `NULL` (nunca `0`), chaves `ID_ESCOLA` (8 dígitos) e IBGE (`6 ↔ 7` dígitos) preservando zeros à esquerda, convenção SIDRA (`100% + '-' → 0%`), cálculo seguro de `investimento_por_aluno_municipal` apenas com matrículas municipais e sinalização de anomalias SICONFI.
2. **Teste 2 — Validação de Dados no Databricks (`tests/test_qualidade_dados.py`, tarefa final do Job):** 10 verificações diretamente sobre as tabelas Delta em `workspace.edu_ba_silver` e `workspace.edu_ba_gold`:
   - Completude territorial exata (`417` municípios únicos, `10` regiões intermediárias, `34` imediatas);
   - Unicidade de chaves (`0` duplicatas em `dim_escola` [17.189], `fato_desempenho` [70.047] e `analise_residuos_escolas_2025` [6.445]);
   - Integridade referencial (`0` órfãos entre `fato_desempenho`, `dim_escola` e `dim_municipio`);
   - Filtro de escopo (`0` registros fora da Bahia e `0` escolas privadas);
   - Sanidade numérica (`ideb` e `nota_saeb` em `[0, 10]`, `taxa_aprovacao` em `[0, 100]`, `% urbana + % rural = 100%`, `investimento_por_aluno_municipal > 0` em 413/417 municípios) + auditoria de anomalias SICONFI (`< R\$ 3.000` ou `> R\$ 35.000/aluno` sinalizadas em `flag_investimento_suspeito`, destacando **Ipupiara** com R\$ 1.093/aluno e subfunção `12.361` ausente);
   - Reconciliação Bronze → Silver, cobertura dos JOINs e integridade da tabela de resíduos consumida pelo Dashboard.

---

## Principais achados (Bahia — Rede Pública, 2025)

### 1. Aprovar em massa não garante aprendizagem proporcional
A correlação entre taxa de aprovação e nota padronizada do Saeb 2025 é **positiva, porém fraca** nas três etapas: **Anos Iniciais** ($r = 0{,}28$, $n = 3.503$), **Anos Finais** ($r = 0{,}20$, $n = 2.410$) e **Ensino Médio** ($r = 0{,}20$, $n = 1.034$). Sob total independência entre aprovação e Saeb, esperaríamos **50%** das escolas abaixo da mediana estadual; entre as escolas com aprovação ≥ 95%, **41,9%** (Anos Iniciais), **40,4%** (Anos Finais) e **44,0%** (Ensino Médio) ficam abaixo dessa mediana — indicando associação ligeiramente melhor que o acaso (`50%`), mas ainda com mais de 4 em cada 10 escolas de altíssima aprovação na metade inferior de desempenho.

![Aprovação vs Nota no Saeb 2025](docs/imagens/02_aprovacao_vs_saeb_por_etapa.png)

### 2. Desigualdades territoriais e forte variação dentro do mesmo INSE
* **Vitória da Conquista** fica entre as duas primeiras regiões intermediárias nas três etapas, e **Guanambi** lidera nos Anos Iniciais e no Ensino Médio (ficando em 3º nos Anos Finais, atrás de Paulo Afonso), enquanto **Salvador** ocupa a 4ª posição nos Anos Iniciais (`5,57`) mas cai para a última nos Anos Finais (`4,42`, $n = 367$).
* Dentro do mesmo nível socioeconômico (**Nível III de INSE**), a diferença entre o 90º e o 10º percentil (P90 − P10) alcança **1,88 ponto** nos Anos Iniciais ($n = 1.489$), **1,42 ponto** nos Anos Finais ($n = 1.246$) e **1,03 ponto** no Ensino Médio ($n = 596$).

![Desempenho por Região Intermediária](docs/imagens/01_desempenho_regioes_intermediarias.png)

![Variação dentro da mesma faixa de INSE](docs/imagens/03_variacao_saeb_dentro_mesmo_inse.png)

### 3. Infraestrutura e saneamento escolar equiparados por INSE (com IC 95%)
Controlando por quartis de INSE 2023, as diferenças associadas à infraestrutura física são **pequenas** e muitos itens têm intervalo de confiança de 95% cruzando zero:
* **Anos Iniciais ($n = 3.235$):** permanecem estritamente positivas **localização urbana** (`+0,11`, IC 95% `[+0,06; +0,17]`, metade do efeito bruto `+0,24`), **biblioteca/sala de leitura** (`+0,09`, IC `[+0,04; +0,14]`) e **quadra de esportes** (`+0,08`, IC `[+0,03; +0,14]`). **Água potável** aparece com `+0,13`, mas com IC 95% `[-0,02; +0,29]` por se apoiar em apenas `73` escolas sem o item; **laboratório de ciências** aparece negativo (`-0,08`, IC `[-0,23; +0,07]`, presente em só 3,1% das escolas AI).
* **Anos Finais ($n = 2.332$):** todos os itens físicos têm IC 95% cruzando zero; o contraste estatisticamente robusto é de **rede**, com escolas **Estaduais** `-0,40` ponto abaixo das **Municipais** (`IC 95% [-0,48; -0,32]`) mesmo equiparadas por INSE.
* **Ensino Médio ($n = 878$):** **laboratório de ciências** é o único item físico com IC 95% estritamente acima de zero (`+0,10`, IC `[+0,05; +0,16]`); demais itens cruzam zero (incluindo esgoto adequado `-0,07`, IC `[-0,23; +0,09]`), e *internet para alunos* possui amostra insuficiente de escolas sem o item (`n_sem = 19`).

![Infraestrutura e Saneamento Equiparados por INSE](docs/imagens/04_infraestrutura_saneamento_equiparado_inse.png)

### 4. Rede municipal: investimento por aluno e comparação entre pares
Cruzando o orçamento municipal (SICONFI 2024, mediana de **R\$ 12.119/aluno/ano**, $n = 413$ municípios; 1 município sinalizado com declaração atípica `< R\$ 3.000/aluno`: **Ipupiara**, R\$ 1.093/aluno e subfunção `12.361` ausente) **exclusivamente** com a rede municipal nos Anos Iniciais e Anos Finais:
* No agregado estadual (excluindo o valor atípico sinalizado), a correlação entre gasto por aluno e nota Saeb municipal é praticamente nula (**AI:** $\rho = 0{,}05$, $p = 0{,}32$; **AF:** $\rho = 0{,}01$, $p = 0{,}90$).
* Comparando **municípios pares** (mesmo perfil urbano/rural e faixa de renda per capita), observa-se apenas um **sinal positivo fraco e estatisticamente inconclusivo** nos estratos de menor renda — **Rurais (`<40%` urbanos):** `+0,29` em AI ($\rho = 0{,}27, p = 0{,}054$) e `+0,11` em AF ($\rho = 0{,}07, p = 0{,}62$); **Intermediários (`40–70%`):** `+0,19` em AI ($\rho = 0{,}04, p = 0{,}68$) e `+0,20` em AF ($\rho = 0{,}17, p = 0{,}061$; teste de Mann-Whitney entre metades `p = 0,018`). **Nenhuma das 10 correlações de Spearman por estrato atinge $p < 0{,}05$**, e com 10 comparações simultâneas um único $p = 0{,}018$ isolado pode surgir ao acaso — não permitindo concluir associação consistente entre volume de gasto isolado e nota municipal.

![Rede Municipal: Investimento por Aluno e Pares](docs/imagens/05_rede_municipal_investimento_pares.png)

### 5. Escolas e municípios acima do esperado para o seu contexto
O modelo linear simples (`nota_saeb ~ media_inse + localizacao + rede`) explica entre **10% e 17%** da variância ($R^2 = 0{,}10$ AI, $0{,}13$ AF, $0{,}17$ EM), mostrando que fatores não observados nesta base respondem pela maior parte das diferenças entre escolas. Destacam-se positivamente municípios como **Licínio de Almeida**, **Mortugaba**, **Adustina**, **Ribeira do Pombal**, **Mata de São João**, **Una**, **Rio do Pires** e colégios estaduais de **Tempo Integral** no Ensino Médio.

![Escolas Acima do Esperado](docs/imagens/06_acima_do_esperado_residuos.png)

> Consulte todas as tabelas e detalhes completos em [docs/analise_resultados.md](docs/analise_resultados.md) e [docs/dicionario.md](docs/dicionario.md).

---

## Limitações metodológicas

1. **Escolas sem nota divulgada em 2025:** `57,44%` das escolas públicas ativas com matrícula nos Anos Iniciais (sobretudo escolas rurais pequenas/multisseriadas com menos de 10 alunos no 5º ano), `21,55%` nos Anos Finais e `11,40%` no Ensino Médio não possuem Ideb 2025 divulgado.
2. **Defasagem temporal e declarações incompletas:** cruzamento de bases de 2022 (IBGE), 2023 (INSE, ausente em `8,21%` das escolas com Ideb 2025), 2024 (SICONFI, ausente em 4 municípios — *Caetité*, *Souto Soares*, *Cachoeira* e *Manoel Vitorino* — e com 1 declaração atípica sinalizada em *Ipupiara*, R\$ 1.093/aluno) e 2025 (Ideb/Censo Escolar).
3. **Associação vs. Causalidade e Falácia Ecológica:** os dados são observacionais; nenhuma associação deve ser lida como relação de causa e efeito. Indicadores municipais agregados (renda e saneamento do município) sofrem efeito de composição da rede privada e servem para agrupar municípios pares, não para inferir a condição individual de alunos da rede pública.
4. **Limitação da regressão linear:** o modelo simples não mede gestão escolar, formação/rotatividade docente, tempo integral ou processos seletivos de entrada (escolas federais/militares).

---

## Como reproduzir este projeto

### Pré-requisitos
* **Python 3.12** (compatível com Databricks Serverless v4/v5)
* **Databricks CLI (`v0.230+` / `v1.x`)** autenticada em um workspace com Unity Catalog e Serverless habilitado (inclusive Free Edition)
* Git

### Passo a passo

1. **Clone o repositório e crie o ambiente virtual Python 3.12:**
   ```powershell
   git clone https://github.com/Victorpvss/Aprovar_e_aprender_Analises_na_educacao_publica_da_Bahia.git
   cd Aprovar_e_aprender_Analises_na_educacao_publica_da_Bahia
   python -m venv .venv
   .\.venv\Scripts\python.exe -m pip install --upgrade pip
   .\.venv\Scripts\python.exe -m pip install -r requirements.txt
   ```

2. **Autentique a Databricks CLI e ajuste seu perfil/host/warehouse em `databricks.yml`:**
   ```powershell
   databricks auth login --profile lakehouse
   .\.venv\Scripts\python.exe src\check_serverless.py
   ```

3. **Crie os schemas e o Volume `landing` no Unity Catalog:**
   ```powershell
   databricks schemas create edu_ba_bronze workspace --profile lakehouse
   databricks schemas create edu_ba_silver workspace --profile lakehouse
   databricks schemas create edu_ba_gold workspace --profile lakehouse
   databricks volumes create workspace edu_ba_bronze landing MANAGED --profile lakehouse
   ```

4. **Execute a ingestão local (INEP + APIs IBGE e SICONFI) e suba os 12 arquivos para o Volume:**
   ```powershell
   .\.venv\Scripts\python.exe -u src\ingestao\baixar_inep.py
   .\.venv\Scripts\python.exe -u src\ingestao\coletar_apis.py
   .\.venv\Scripts\python.exe -u src\ingestao\upload_volume.py
   ```

5. **Execute o Teste 1 sobre as funções PySpark reais do pipeline** *(requer a autenticação da Databricks CLI do passo 2, pois utiliza Databricks Connect)*:
   ```powershell
   .\.venv\Scripts\pytest.exe tests\test_transformacoes.py -v
   ```

6. **Implante e execute o pipeline completo no Databricks via Bundle (Bronze → Silver → Gold [incluindo `analise_residuos_escolas_2025`] → Teste 2 + Dashboard):**
   ```powershell
   databricks bundle validate
   databricks bundle deploy
   databricks bundle run pipeline_educacao_bahia
   databricks bundle summary
   ```
   *Ao final do passo 6, todas as tabelas da camada Gold — inclusive `analise_residuos_escolas_2025` — já estão prontas e o Dashboard AI/BI funciona integralmente.*

7. *(Opcional)* **Gere localmente as estatísticas em JSON e os 6 gráficos PNG da análise:**
   ```powershell
   .\.venv\Scripts\python.exe -u src\analise\executar_analise.py
   ```

---

## Licença

Distribuído sob a licença MIT. Veja [LICENSE](LICENSE) para mais detalhes.
