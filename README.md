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
│   ├── test_transformacoes.py                     # Teste 1: 18 testes unitários de código (pytest)
│   └── test_qualidade_dados.py                    # Teste 2: 8 auditorias sobre Delta Silver/Gold (porta do Job)
├── docs/
│   ├── diario.md                                  # Diário de bordo técnico (Fases 0 a 8)
│   ├── analise_resultados.md                      # Respostas detalhadas às 6 perguntas
│   ├── dicionario.md                              # Dicionário de dados da camada Gold
│   ├── relatorio.md                               # Relatório de execução, erros e aprendizados
│   ├── post_linkedin.md                           # Resumo para publicação
│   └── imagens/                                   # 6 gráficos gerados a partir da camada Gold
├── pyproject.toml
├── requirements.txt
└── SPEC.md
```

---

## Testes automatizados (Código e Dados)

1. **Teste 1 — Validação de Código (`tests/test_transformacoes.py`, via `pytest`):** 18 testes unitários validando conversão de marcadores ausentes (`-`, `--`, `...`, `*`, `ND`, `""`) em `NULL` (nunca `0`), localização dinâmica de cabeçalho e descarte de rodapés no Ideb, padronização de chaves `ID_ESCOLA` (8 dígitos) e IBGE (`6 ↔ 7` dígitos) preservando zeros à esquerda, e cálculo seguro de `investimento_por_aluno_municipal` usando exclusivamente matrículas municipais.
2. **Teste 2 — Validação de Dados no Databricks (`tests/test_qualidade_dados.py`, tarefa final do Job):** 8 verificações diretamente sobre as tabelas Delta em `workspace.edu_ba_silver` e `workspace.edu_ba_gold`:
   - Completude territorial exata (`417` municípios únicos, `10` regiões intermediárias, `34` imediatas);
   - Unicidade de chaves (`0` duplicatas em `dim_escola` [17.189] e `fato_desempenho` [70.047]);
   - Integridade referencial (`0` órfãos entre `fato_desempenho`, `dim_escola` e `dim_municipio`);
   - Filtro de escopo (`0` registros fora da Bahia e `0` escolas privadas);
   - Sanidade numérica (`ideb` e `nota_saeb` em `[0, 10]`, `taxa_aprovacao` em `[0, 100]`, `% urbana + % rural = 100%`, `investimento_por_aluno_municipal > 0` em 413/417 municípios);
   - Reconciliação Bronze → Silver e auditoria de cobertura dos JOINs.

---

## Principais achados (Bahia — Rede Pública, 2025)

### 1. Aprovar em massa não garante aprendizagem proporcional
A correlação entre taxa de aprovação e nota padronizada do Saeb 2025 é **positiva, porém fraca** nas três etapas: **Anos Iniciais** ($r = 0{,}28$, $n = 3.503$), **Anos Finais** ($r = 0{,}20$, $n = 2.410$) e **Ensino Médio** ($r = 0{,}20$, $n = 1.034$). Em todas as etapas, **mais de 40% das escolas com aprovação ≥ 95%** ficam abaixo da mediana estadual do Saeb (`41,9%` nos Anos Iniciais, `40,4%` nos Anos Finais e `44,0%` no Ensino Médio).

![Aprovação vs Nota no Saeb 2025](docs/imagens/02_aprovacao_vs_saeb_por_etapa.png)

### 2. Desigualdades territoriais e forte variação dentro do mesmo INSE
* As regiões intermediárias de **Guanambi** e **Vitória da Conquista** lideram a média do Saeb nas três etapas, enquanto **Salvador** ocupa a 4ª posição nos Anos Iniciais (`5,57`) mas cai para a última nos Anos Finais (`4,42`, $n = 367$).
* Dentro do mesmo nível socioeconômico (**Nível III de INSE**), a diferença entre o 90º e o 10º percentil (P90 − P10) alcança **1,88 ponto** nos Anos Iniciais ($n = 1.489$), **1,42 ponto** nos Anos Finais ($n = 1.246$) e **1,03 ponto** no Ensino Médio ($n = 596$).

![Desempenho por Região Intermediária](docs/imagens/01_desempenho_regioes_intermediarias.png)

![Variação dentro da mesma faixa de INSE](docs/imagens/03_variacao_saeb_dentro_mesmo_inse.png)

### 3. Infraestrutura e saneamento escolar equiparados por INSE
Controlando por quartis de INSE 2023, parte expressiva das diferenças brutas se reduz — por exemplo, a vantagem urbana nos Anos Iniciais cai pela metade (de `+0,24` bruto para `+0,11` equiparado). Ainda assim, permanecem associadas a notas maiores: **água potável** (`+0,13`), **biblioteca/sala de leitura** (`+0,09`) e **quadra de esportes** (`+0,08`) nos Anos Iniciais ($n = 3.235$); e **laboratório de ciências** (`+0,10`) no Ensino Médio ($n = 878$). Nos Anos Finais ($n = 2.332$), escolas **Estaduais** ficam `-0,40` ponto abaixo das **Municipais** mesmo após equiparação por INSE.

![Infraestrutura e Saneamento Equiparados por INSE](docs/imagens/04_infraestrutura_saneamento_equiparado_inse.png)

### 4. Rede municipal: investimento por aluno e comparação entre pares
Cruzando o orçamento municipal (SICONFI 2024, mediana de **R\$ 12.119/aluno/ano**, $n = 413$ municípios) **exclusivamente** com a rede municipal nos Anos Iniciais e Anos Finais:
* No agregado estadual, a correlação bruta entre gasto por aluno e nota Saeb é próxima de zero ($\rho = 0{,}04$ em AI; $\rho = 0{,}00$ em AF).
* Porém, **entre municípios pares mais vulneráveis (rurais `<40%` urbanos e intermediários com renda ≤ mediana)**, maior investimento por aluno está associado a **`+0,18` a `+0,29` ponto** no Saeb — contraste que se dissolve nos municípios mais urbanos ou de maior renda.

![Rede Municipal: Investimento por Aluno e Pares](docs/imagens/05_rede_municipal_investimento_pares.png)

### 5. Escolas e municípios acima do esperado para o seu contexto
O modelo linear simples (`nota_saeb ~ media_inse + localizacao + rede`) explica entre **10% e 17%** da variância ($R^2 = 0{,}10$ AI, $0{,}13$ AF, $0{,}17$ EM), reforçando que fatores pedagógicos e de gestão respondem pela maior parte das diferenças. Destacam-se positivamente municípios como **Licínio de Almeida**, **Mortugaba**, **Adustina**, **Ribeira do Pombal**, **Mata de São João**, **Una**, **Rio do Pires** e colégios estaduais de **Tempo Integral** no Ensino Médio.

![Escolas Acima do Esperado](docs/imagens/06_acima_do_esperado_residuos.png)

> Consulte todas as tabelas e detalhes completos em [docs/analise_resultados.md](docs/analise_resultados.md) e [docs/dicionario.md](docs/dicionario.md).

---

## Limitações metodológicas

1. **Escolas sem nota divulgada em 2025:** `57,44%` das escolas públicas ativas com matrícula nos Anos Iniciais (sobretudo escolas rurais pequenas/multisseriadas com menos de 10 alunos no 5º ano), `21,55%` nos Anos Finais e `11,40%` no Ensino Médio não possuem Ideb 2025 divulgado.
2. **Defasagem temporal:** cruzamento de bases de 2022 (IBGE), 2023 (INSE, ausente em `8,21%` das escolas com Ideb 2025), 2024 (SICONFI, ausente em 4 dos 417 municípios: *Caetité*, *Souto Soares*, *Cachoeira* e *Manoel Vitorino*) e 2025 (Ideb/Censo Escolar).
3. **Associação vs. Causalidade e Falácia Ecológica:** os dados são observacionais; nenhuma associação deve ser lida como relação de causa e efeito. Indicadores municipais agregados (renda e saneamento do município) sofrem efeito de composição da rede privada e servem para agrupar municípios pares, não para inferir a condição individual de alunos da rede pública.
4. **Limitação da regressão linear:** o modelo simples não captura gestão escolar, formação/rotatividade docente, tempo integral ou processos seletivos de entrada (escolas federais/militares).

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

5. **Execute os testes unitários locais (Teste 1):**
   ```powershell
   .\.venv\Scripts\pytest.exe tests\test_transformacoes.py -v
   ```

6. **Implante e execute o pipeline completo no Databricks via Bundle (Bronze → Silver → Gold → Teste 2 + Dashboard):**
   ```powershell
   databricks bundle validate
   databricks bundle deploy
   databricks bundle run pipeline_educacao_bahia
   databricks bundle summary
   ```

7. **Gere novamente as estatísticas e os 6 gráficos locais da Fase 5:**
   ```powershell
   .\.venv\Scripts\python.exe -u src\analise\executar_analise.py
   ```
