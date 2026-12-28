# Diário de Bordo — Aprovar é aprender? Análises na educação pública da Bahia

Registro cronológico de comandos, decisões técnicas, erros encontrados e soluções em cada fase do projeto.

---

## Fase 0 — Ambiente

**Data:** 27/12/2026

### Decisões técnicas
- **Pasta raiz do projeto:** `D:\PROJETOS ENG DADOS 2027\Aprovar é aprender Desigualdades na educação pública da Bahia` (unificada pelo usuário).
- **Repositório GitHub:** `https://github.com/Victorpvss/Aprovar_e_aprender_Analises_na_educacao_publica_da_Bahia.git` (branch principal `main`).
- **Versão do Python e Databricks Connect:** conforme documentação oficial da Databricks, os ambientes Serverless v4 e v5 utilizam Python `3.12.3`. Foi utilizado o Python `3.12.10` (gerenciado via `pyenv-win`) para criar o ambiente virtual `.venv`, evitando o Python `3.14` também presente na máquina. Instalado `databricks-connect==18.3.10`, `databricks-sdk==0.180.0`, `truststore==0.10.5` e `pytest==9.2.0`.
- **Workspace e Catálogo:** perfil CLI `lakehouse` apontando para `https://dbc-8c5d896a-07ee.cloud.databricks.com`. Confirmada a existência do catálogo gerenciado `workspace` (além de `sismos`, `saneamento`, `system` e `samples`).
- **Segurança:** nenhuma credencial, token ou arquivo de dados local foi versionado. `.gitignore` configurado para ignorar `data/`, `.venv/`, `.env`, `.databricks/`, `__pycache__/` e `.vscode/`.

### Comandos executados
```powershell
# Diagnóstico inicial
py -0p
python --version
git --version
databricks --version
databricks auth profiles

# Reautenticação da Databricks CLI (OAuth no navegador)
databricks auth login --profile lakehouse

# Inicialização do Git e estrutura de pastas
git init -b main
git remote add origin https://github.com/Victorpvss/Aprovar_e_aprender_Analises_na_educacao_publica_da_Bahia.git

# Criação do ambiente virtual com Python 3.12.10 e instalação de dependências
& "C:\Users\PAULO VICTOR\.pyenv\pyenv-win\versions\3.12.10\python.exe" -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

# Validação de autenticação, catálogo, bundle e conexão Serverless
databricks auth profiles
databricks current-user me --profile lakehouse
databricks catalogs list --profile lakehouse
databricks bundle validate
.\.venv\Scripts\python.exe src\check_serverless.py
```

### Erros encontrados e soluções
1. **Token OAuth expirado na Databricks CLI:** `databricks current-user me` retornou `Error: A new access token could not be retrieved because the refresh token is invalid`.
   - **Solução:** reautenticação interativa no navegador com `databricks auth login --profile lakehouse`, passando o perfil para `Valid: YES`.
2. **`AttributeError` ao consultar `databricks.connect.__version__`:** o submódulo não expõe `__version__` diretamente.
   - **Solução:** versão confirmada pelo log do `pip` (`databricks-connect-18.3.10`) e validada na execução real com `DatabricksSession`.

### Resultados de conferência
- `databricks bundle validate`: **Validation OK!** (`Name: educacao_bahia`, `Target: dev`, `Path: /Workspace/Users/vitao.pvss@gmail.com/.bundle/educacao_bahia/dev`).
- `src/check_serverless.py` (`SELECT 1 AS teste_conexao, current_catalog() AS catalogo_atual`): retornou `teste_conexao = 1` e `catalogo_atual = workspace` em 26s no compute Serverless.

---

## Fase 1 — Ingestão

**Data:** 27/12/2026 (22:48–23:05 BRT / 28/12/2026 01:48–02:05 UTC)

### Decisões técnicas e descobertas nos arquivos reais
- **Schemas e Volume no Unity Catalog:** criados `workspace.edu_ba_bronze`, `workspace.edu_ba_silver`, `workspace.edu_ba_gold` e o Volume gerenciado `workspace.edu_ba_bronze.landing`.
- **SSL no INEP (`download.inep.gov.br`):** utilizado `truststore.inject_into_ssl()` em `src/ingestao/baixar_inep.py` (sem desativar a verificação SSL). Todos os 6 downloads oficiais do INEP concluíram com sucesso na primeira tentativa.
- **Descoberta importante no Censo Escolar 2025 (`V2`):** o ZIP oficial (`microdados_censo_escolar_2025_.zip`, 512,33 MB) trouxe 6 tabelas separadas por domínio + dicionário + questionários/PDFs. Ao inspecionar os cabeçalhos reais, confirmamos que:
  - `Tabela_Escola_2025_V2.csv` (134,87 MB, `;`, `ISO-8859-1`, 290 colunas) concentra `CO_ENTIDADE`, `SG_UF`, `CO_MUNICIPIO`, `TP_DEPENDENCIA`, `TP_LOCALIZACAO`, infraestrutura escolar (`IN_BIBLIOTECA`, `IN_LABORATORIO_INFORMATICA`, `IN_LABORATORIO_CIENCIAS`, `IN_QUADRA_ESPORTES`, `IN_INTERNET`) e água/saneamento/serviços básicos (`IN_AGUA_POTAVEL`, `IN_ESGOTO_*`, `IN_ENERGIA_*`, `IN_LIXO_*`).
  - `Tabela_Matricula_2025_V2.csv` (117,61 MB, `;`, `ISO-8859-1`, 263 colunas) concentra `QT_MAT_BAS` e matrículas por etapa (necessárias para o cálculo de `investimento_por_aluno_municipal`).
  - Foram enviados ao Volume `landing` **apenas esses 2 CSVs** (evitando subir `Tabela_Docente`, `Tabela_Turma`, `Tabela_Gestor_Escolar`, `Tabela_Curso_Tecnico` e PDFs/anexos, economizando ~260 MB).
- **Planilhas Ideb e Taxas de Rendimento:** cada ZIP contém cópias idênticas em `.ods` e `.xlsx`; foram enviados ao Volume apenas os `.xlsx` (economizando ~133 MB).
- **APIs IBGE e SICONFI:** coleta realizada por `src/ingestao/coletar_apis.py` com pausa de `0,75s` entre requisições ao SICONFI, retentativa com backoff e cache incremental por município em `data/raw/apis/siconfi_cache/` (ignorado pelo Git), consolidado em JSON Lines (`siconfi_dca_anexo_ie_2024_ba.jsonl`).

### Cobertura das APIs municipais (Bahia = 417 municípios)
- **IBGE Localidades (`ibge_municipios_ba.json`):** 417 / 417 municípios (100,0%).
- **IBGE Renda domiciliar per capita 2022 (`ibge_renda_per_capita_ba.json`):** 417 / 417 localidades (100,0%).
- **IBGE Esgotamento sanitário adequado (`ibge_esgotamento_sanitario_ba.json`):** 417 / 417 localidades (100,0%).
- **IBGE SIDRA Tabela 9923 urbano/rural 2022 (`ibge_sidra_urbano_rural_2022_ba.json`):** 417 / 417 municípios — 1.251 registros (`417 × 3`: Total, Urbana, Rural) + 1 linha de cabeçalho.
- **SICONFI DCA Anexo I-E 2024 (`siconfi_dca_anexo_ie_2024_ba.jsonl`):** 61.932 linhas; **0 erros de API**; **415 / 417** municípios retornaram dados (99,5%) e **413 / 417** possuem a conta `12 - Educação` (99,04%):
  - Sem declaração DCA 2024 publicada (2): `2905206` (Caetité) e `2930808` (Souto Soares).
  - Com DCA 2024 mas sem conta `12 - Educação` (2): `2904902` (Cachoeira, 3 linhas) e `2920403` (Manoel Vitorino, 27 linhas).

### Inventário no Volume `/Volumes/workspace/edu_ba_bronze/landing` (12 arquivos — 418,09 MB)
| Arquivo no Volume | Tamanho (MB) | Última modificação (UTC) |
|---|---:|---|
| `apis/ibge_esgotamento_sanitario_ba.json` | 0,28 | 2026-12-28T02:03:51+00:00 |
| `apis/ibge_municipios_ba.json` | 0,34 | 2026-12-28T02:03:49+00:00 |
| `apis/ibge_renda_per_capita_ba.json` | 0,08 | 2026-12-28T02:03:49+00:00 |
| `apis/ibge_sidra_urbano_rural_2022_ba.json` | 0,40 | 2026-12-28T02:03:52+00:00 |
| `apis/siconfi_dca_anexo_ie_2024_ba.jsonl` | 21,67 | 2026-12-28T02:04:14+00:00 |
| `inep/censo_escolar_2025/Tabela_Escola_2025_V2.csv` | 134,87 | 2026-12-28T02:03:31+00:00 |
| `inep/censo_escolar_2025/Tabela_Matricula_2025_V2.csv` | 117,61 | 2026-12-28T02:04:55+00:00 |
| `inep/ideb_anos_finais_2025/divulgacao_anos_finais_escolas_2025.xlsx` | 36,71 | 2026-12-28T01:59:51+00:00 |
| `inep/ideb_anos_iniciais_2025/divulgacao_anos_iniciais_escolas_2025.xlsx` | 53,36 | 2026-12-28T01:58:31+00:00 |
| `inep/ideb_ensino_medio_2025/divulgacao_ensino_medio_escolas_2025.xlsx` | 8,40 | 2026-12-28T02:01:29+00:00 |
| `inep/inse_2023/INSE_2023_escolas.xlsx` | 8,38 | 2026-12-28T02:03:28+00:00 |
| `inep/tx_rend_escolas_2025/tx_rend_escolas_2025.xlsx` | 35,99 | 2026-12-28T02:01:52+00:00 |

### Comandos executados
```powershell
git push -u origin main
databricks schemas create edu_ba_bronze workspace --profile lakehouse
databricks schemas create edu_ba_silver workspace --profile lakehouse
databricks schemas create edu_ba_gold workspace --profile lakehouse
databricks volumes create workspace edu_ba_bronze landing MANAGED --profile lakehouse
.\.venv\Scripts\python.exe -u src\ingestao\baixar_inep.py
.\.venv\Scripts\python.exe -u src\ingestao\coletar_apis.py
.\.venv\Scripts\python.exe -u src\ingestao\upload_volume.py --somente inep
.\.venv\Scripts\python.exe -u src\ingestao\upload_volume.py --somente apis
```

### Erros encontrados e soluções
- Nenhum erro de download, SSL ou coleta de API ocorreu após a aplicação de `truststore.inject_into_ssl()` e controle de cadência (`0,75s`) no SICONFI.

---

## Fase 2 — Bronze

**Data:** 27/12/2026 (23:06–23:18 BRT / 28/12/2026 02:06–02:18 UTC)

### Decisões técnicas e inspeção real das fontes
- **Helper de sessão Spark (`src/common/spark_session.py`):** criado `get_spark()` compatível tanto com execução local via Databricks Connect (Serverless) quanto com execução futura em Databricks Jobs (Fase 6).
- **Leitura nativa de Excel no Databricks Serverless:** utilizado `spark.read.format("excel").option("headerRows", 0).option("inferSchema", "false")`, sem necessidade de bibliotecas externas no cluster. O cabeçalho técnico de cada planilha do INEP é localizado dinamicamente nas primeiras 25 linhas procurando marcadores obrigatórios (`SG_UF`, `CO_MUNICIPIO` e `VL_OBSERVADO_2025` / `CO_ENTIDADE` / `ID_ESCOLA`), preservando todos os valores brutos como texto (incluindo `-`, `--` e linhas de rodapé).
- **Descobertas nas planilhas reais:**
  - Ideb 2025 (Anos Iniciais, Anos Finais e Ensino Médio): cabeçalho técnico na **linha 10**, 8 linhas de rodapé de notas metodológicas no fim e 1 linha final totalmente vazia (descartada automaticamente pelo leitor Excel). Colunas-chave reais para 2025: `VL_APROVACAO_2025_SI_4`, `VL_INDICADOR_REND_2025`, `VL_NOTA_MATEMATICA_2025`, `VL_NOTA_PORTUGUES_2025`, `VL_NOTA_MEDIA_2025`, `VL_OBSERVADO_2025`.
  - Taxas de Rendimento 2025 (`tx_rend_escolas_2025.xlsx`): cabeçalho técnico na **linha 9** (`NU_ANO_CENSO`, ..., `CO_ENTIDADE`, ..., `1_CAT_FUN_AI`, `1_CAT_FUN_AF`, `1_CAT_MED`, etc.) e 1 linha de rodapé (`Fonte: INEP/Censo Escolar da Educação Básica.`).
  - INSE 2023 (`INSE_2023_escolas.xlsx`): cabeçalho na **linha 1** (`ID_ESCOLA`, `MEDIA_INSE`, `INSE_CLASSIFICACAO`, `QTD_ALUNOS_INSE`, `PC_NIVEL_1..8`), sem rodapé.
- **JSONs das APIs:**
  - `ibge_municipios_ba`: gravado com `delta.columnMapping.mode = 'name'` para preservar os campos originais com hífen (`regiao-imediata`, `regiao-intermediaria`).
  - `ibge_renda_per_capita_ba` e `ibge_esgotamento_sanitario_ba`: array `resultados` explodido em 1 linha por município (417 linhas), preservando `res_json` e `notas_json` brutos para parsing seguro na Silver.
- **Metadados de rastreabilidade:** todas as 12 tabelas Bronze receberam `_arquivo_origem` e `_data_carga_utc`.

### Reconciliação de contagens (arquivo original vs tabela Delta Bronze)
| Tabela (`workspace.edu_ba_bronze.*`) | Origem (linhas após cabeçalho) | Linhas na Bronze | Colunas | Situação |
|---|---:|---:|---:|---|
| `ideb_anos_iniciais_2025` | 66.153 (+1 vazia final) | 66.153 | 137 | Conferido |
| `ideb_anos_finais_2025` | 48.020 (+1 vazia final) | 48.020 | 126 | Conferido |
| `ideb_ensino_medio_2025` | 22.184 (+1 vazia final) | 22.184 | 60 | Conferido |
| `tx_rend_escolas_2025` | 126.686 | 126.686 | 65 | Conferido |
| `inse_2023_escolas` | 69.756 | 69.756 | 24 | Conferido |
| `censo_escola_2025` | 214.192 | 214.192 | 292 | Conferido |
| `censo_matricula_2025` | 178.766 | 178.766 | 265 | Conferido |
| `ibge_municipios_ba` | 417 | 417 | 6 | Conferido |
| `ibge_renda_per_capita_ba` | 417 | 417 | 6 | Conferido |
| `ibge_esgotamento_sanitario_ba` | 417 | 417 | 6 | Conferido |
| `ibge_sidra_urbano_rural_2022_ba` | 1.252 | 1.252 | 15 | Conferido |
| `siconfi_dca_anexo_ie_2024_ba` | 61.932 | 61.932 | 14 | Conferido |

### Comandos executados
```powershell
git push origin main
.\.venv\Scripts\python.exe -u src\bronze\carregar_bronze.py
```

### Erros encontrados e soluções
1. **Sintaxe de `dataAddress` no leitor nativo Excel do Databricks:** testes iniciais com `'IDEB_Escolas (ENSINO MÉDIO)'!A10` falharam (`EXCEL_DATA_ADDRESS_SHEET_NOT_FOUND`), e intervalos com linha final fixa (`A10:BF25000`) geravam linhas vazias extras até o limite do range.
   - **Solução:** leitura sem `dataAddress` fixo usando `headerRows=0` + localização dinâmica da linha de cabeçalho técnico em PySpark (`src/bronze/carregar_bronze.py`), eliminando linhas fantasmas e mantendo resiliência caso o INEP altere o número de linhas de título.

---

## Fase 3 — Silver e Teste 1 (`test_transformacoes.py`)

**Data:** 27/12/2026 (23:23–23:30 BRT / 28/12/2026 02:23–02:30 UTC)

### Decisões técnicas e perfilamento real da Bronze
- **Escopo estrito (Bahia + Rede Pública):**
  - Ao perfilar a Bronze, confirmamos que `ideb_ensino_medio_2025` possuía 48 escolas `Privada` na BA, `tx_rend_escolas_2025` possuía 2.236 escolas `Privada`, `censo_escola_2025` possuía 3.092 escolas `TP_DEPENDENCIA = '4'` e `censo_matricula_2025` possuía 2.669. Todas foram filtradas na Silver, mantendo exclusivamente `Federal` (`1`), `Estadual` (`2`) e `Municipal` (`3`) com `SG_UF = 'BA'`.
- **Dicionário oficial do Censo Escolar 2025:** consultado localmente (`dicionário_dados_educação_básica.xlsx`) para mapear `TP_DEPENDENCIA` (`1=Federal`, `2=Estadual`, `3=Municipal`, `4=Privada`), `TP_LOCALIZACAO` (`1=Urbana`, `2=Rural`), `TP_SITUACAO_FUNCIONAMENTO` (`1=Em Atividade`, `2=Paralisada`, `3=Extinta`) e todas as flags `IN_*` de infraestrutura, água, esgoto, energia e lixo. Criada a flag derivada `in_esgoto_adequado_escola` (`1` se `in_esgoto_rede_publica = 1` ou `in_esgoto_fossa_septica = 1`).
- **SICONFI 2024:** verificado que `coluna = 'Despesas Liquidadas'` possui 1 único registro por município para `conta = '12 - Educação'` (`413` municípios), além das subfunções `12.361 - Ensino Fundamental` (`404`) e `12.365 - Educação Infantil` (`396`).
- **IBGE 6 ↔ 7 dígitos:** `ibge_renda_per_capita_ba` e `ibge_esgotamento_sanitario_ba` foram convertidos de 6 para 7 dígitos via `ibge_municipios_ba` (417/417 com 100% de preenchimento para o Censo 2022) e consolidados com o SIDRA Tabela 9923 (`pct_pop_urbana_2022 + pct_pop_rural_2022 = 100,0%` em todos os 417 municípios).
- **Formato longo do Ideb (`ideb_escolas_ba`):** unificadas as 3 planilhas (`anos_iniciais`, `anos_finais`, `ensino_medio`) em 1 linha por `(id_escola, ano, etapa)`, totalizando **70.047 registros únicos** (0 duplicatas).

### Teste 1 — Validação de Código (`tests/test_transformacoes.py`)
- Implementadas funções puras em `src/silver/transformacoes.py` e suíte de 18 testes unitários em `tests/test_transformacoes.py` cobrindo:
  - Marcadores ausentes (`-`, `--`, `...`, `*`, `ND`, `N/D`, `""`, espaços, `None`, `NaN`) -> `None` (nunca `0`), mantendo `"0"` real como `0.0`.
  - Localização dinâmica do cabeçalho técnico do Ideb e descarte de linhas de rodapé sem UF válida.
  - Padronização de `ID_ESCOLA` (8 dígitos) e conversão IBGE `7 ↔ 6` dígitos preservando zeros à esquerda.
  - Cálculo de `investimento_por_aluno_municipal` tratando divisão por zero/nulos/negativos e somando exclusivamente matrículas da rede municipal.
- **Resultado:** `18 passed in 0.56s` (100% verde).

### Tabelas geradas em `workspace.edu_ba_silver` e reconciliação
| Tabela Silver | Linhas | Chaves únicas | Observação |
|---|---:|---:|---|
| `ideb_escolas_ba` | 70.047 | 70.047 (`id_escola, ano, etapa`) | 3 etapas unificadas (2025 com Ideb: 3.503 AI, 2.410 AF, 1.034 EM) |
| `tx_rend_escolas_2025_ba` | 10.576 | 10.576 (`id_escola`) | Descartadas 2.236 privadas na BA |
| `censo_escola_2025_ba` | 16.512 | 16.512 (`id_escola`) | Descartadas 3.092 privadas na BA |
| `censo_matricula_2025_ba` | 13.185 | 13.185 (`id_escola`) | Descartadas 2.669 privadas na BA |
| `inse_2023_escolas_ba` | 6.119 | 6.119 (`id_escola`) | Todas públicas (Federal/Estadual/Municipal) |
| `ibge_municipios_ba` | 417 | 417 (`cod_municipio`) | 10 regiões intermediárias, 34 regiões imediatas |
| `ibge_indicadores_municipais_ba` | 417 | 417 (`cod_municipio`) | Renda 2022, esgotamento 2022/2010, % urbano/rural 2022 |
| `siconfi_educacao_2024_ba` | 413 | 413 (`cod_municipio`) | Despesas liquidadas 2024 (R\$ 1,94M a R\$ 2,51B) |
| `auditoria_reconciliacao` | 10 | 10 (`fonte`) | Contagens Bronze → filtros → Silver |

### Comandos executados
```powershell
git push origin main
.\.venv\Scripts\pytest.exe tests\test_transformacoes.py -v
.\.venv\Scripts\python.exe -u src\silver\processar_silver.py
```

### Erros encontrados e soluções
- Nenhum erro na execução da Silver; adicionado `pyproject.toml` com `pythonpath = ["."]` para que `pytest` localize `src/` automaticamente sem variáveis de ambiente manuais.

---

## Fase 4 — Gold e Teste 2 (`test_qualidade_dados.py`)

**Data:** 27/12/2026 (23:31–23:38 BRT / 28/12/2026 02:31–02:38 UTC)

### Decisões técnicas e modelagem estrela (`workspace.edu_ba_gold`)
- **`dim_municipio` (417 municípios únicos):** consolida os 417 municípios da Bahia com 10 regiões intermediárias, 34 regiões imediatas, renda domiciliar per capita 2022, esgotamento sanitário adequado 2022/2010, % população urbana/rural 2022, perfil urbano/rural, despesas liquidadas SICONFI 2024 (`12 - Educação`, `12.361 - Ensino Fundamental`, `12.365 - Educação Infantil`, etc.), `total_matriculas_rede_municipal` (somando **exclusivamente** `tp_dependencia = '3'`) e a métrica derivada `investimento_por_aluno_municipal`.
- **`dim_escola` (17.189 escolas públicas únicas):** reúne as 16.512 escolas públicas da Bahia do Censo Escolar 2025 + as 677 escolas presentes apenas no histórico do Ideb 2005–2023 (extintas/encerradas em anos anteriores, marcadas com `origem_cadastro = 'somente_ideb_historico'` e `tem_censo_2025 = false`). Essa decisão garante **100% de integridade referencial (0 órfãos)** com `fato_desempenho` sem inventar atributos de infraestrutura para escolas históricas. Enriquecida com matrículas 2025, INSE 2023, taxas de rendimento 2025, `indice_infraestrutura_basica` (0 a 5) e `in_agua_e_esgoto_adequado`.
- **`fato_desempenho` (70.047 registros únicos por `id_escola, ano, etapa`):** série histórica das 3 etapas (`anos_iniciais`, `anos_finais`, `ensino_medio`) para a rede pública da Bahia.
- **`agg_regiao` (1.501 grupos):** agregações por ano, etapa, região intermediária, região imediata e rede (média, mediana e desvio-padrão do Ideb, média/mediana do Saeb, aprovação, INSE e % de água potável, esgoto adequado e internet).
- **`auditoria_cobertura_gold` (5 indicadores):** registra todas as taxas de cobertura de JOINs e a explicação para cada registro sem par.

### Cobertura dos JOINs medida na Gold
| Relacionamento | Base | Com par | Sem par | Cobertura | Explicação |
|---|---:|---:|---:|---:|---|
| Escolas com Ideb 2025 → Censo Escolar 2025 | 5.848 | 5.848 | 0 | **100,00%** | Todas as escolas com Ideb 2025 divulgado estão no Censo 2025 |
| Escolas com Ideb 2025 → INSE 2023 | 5.848 | 5.368 | 480 | **91,79%** | Defasagem de 2 anos ou mínimo de respondentes no Saeb 2023 |
| Histórico Ideb (2005–2025) → Censo 2025 | 8.671 | 7.994 | 677 | **92,19%** | Escolas extintas antes de 2025 (preservadas como `somente_ideb_historico`) |
| Municípios BA → IBGE (Renda, Esgoto, Urb/Rur) | 417 | 417 | 0 | **100,00%** | Cobertura completa do Censo 2022 |
| Municípios BA → Investimento/Aluno (SICONFI 2024) | 417 | 413 | 4 | **99,04%** | Caetité e Souto Soares sem DCA 2024; Cachoeira e Manoel Vitorino sem conta `12 - Educação` |

### Erros encontrados e soluções (valor prático do Teste 2!)
1. **Falha detectada pelo Teste 2 (`urb_rur_fora = 3`) na primeira execução:** a regra `pct_pop_urbana_2022 + pct_pop_rural_2022 ≈ 100%` falhou para **3 municípios 100% urbanos** da Bahia: **Salvador (`2927408`)**, **Madre de Deus (`2919926`)** e **Itaparica (`2916104`)**. Ao inspecionar a Bronze do SIDRA Tabela 9923, verificamos que na notação do IBGE o símbolo `"-"` indica **zero absoluto** (`Urbana = 100.00`, `Rural = '-'`), que havia sido convertido para `NULL`.
   - **Solução:** em `src/silver/processar_silver.py`, adicionada regra explícita apenas no bloco do SIDRA: quando uma parcela já é `100.0` e a complementar é `NULL`, preenche a complementar com `0.0` (preservando intacta a regra `-` → `NULL` para todas as bases do INEP). Após reexecutar Silver → Gold, todas as 8 verificações do Teste 2 passaram com **0 falhas**.

### Comandos executados
```powershell
git push origin main
.\.venv\Scripts\python.exe -u src\silver\processar_silver.py
.\.venv\Scripts\python.exe -u src\gold\construir_gold.py
.\.venv\Scripts\pytest.exe tests\test_transformacoes.py tests\test_qualidade_dados.py -v -s
```

### Resultado final das suítes de testes
- **Teste 1 (`tests/test_transformacoes.py`):** 18/18 PASSED.
- **Teste 2 (`tests/test_qualidade_dados.py`):** 8/8 verificações PASSED sobre as tabelas Delta reais no Databricks (0 falhas).
- **Consolidado:** `19 passed in 22.80s`.

---

## Fase 5 — Análise Estatística e Gráficos

**Data:** 27/12/2026 (23:40–23:47 BRT / 28/12/2026 02:40–02:47 UTC)

### Decisões técnicas e metodológicas
- Instalados `matplotlib 3.11.2`, `seaborn 0.13.2`, `scipy 1.18.1` e `scikit-learn 1.10.0` (registrados em `requirements.txt`).
- Implementado `src/analise/executar_analise.py` lendo diretamente da camada Gold (`workspace.edu_ba_gold`) e persistindo também a tabela analítica `workspace.edu_ba_gold.analise_residuos_escolas_2025` (6.445 linhas) para uso posterior no Dashboard (Fase 7).
- Todas as 6 perguntas foram analisadas separadamente por etapa (`anos_iniciais`, `anos_finais`, `ensino_medio`), seguindo todas as salvaguardas metodológicas definidas no escopo do projeto:
  - Aprovação × Saeb (nunca Aprovação × Ideb);
  - Infraestrutura, água/saneamento escolar, localização e rede equiparados em quartis de INSE 2023;
  - Investimento municipal por aluno (SICONFI 2024) cruzado exclusivamente com a rede municipal nos Anos Iniciais e Anos Finais (Ensino Médio estadual excluído) e comparado entre pares de perfil urbano/rural e renda semelhantes para prevenir falácia ecológica;
  - Regressão linear simples (`nota_saeb ~ media_inse + is_urbana + rede`) destacando apenas resíduos positivos (zero ranking de "piores escolas");
  - Declaração explícita de defasagem temporal (2022/2023/2024/2025) e percentual de escolas ativas sem nota divulgada (57,44% AI, 21,55% AF, 11,40% EM).

### Principais achados reais registrados (`docs/analise_resultados.md` e `docs/resultados_analise.json`)
- **P1:** Médias Saeb 2025 = `5,48` (AI, `n=3.503`), `4,61` (AF, `n=2.411`), `4,02` (EM, `n=1.034`). *Vitória da Conquista* fica entre as duas primeiras regiões nas três etapas e *Guanambi* lidera em AI e EM (3º em AF, atrás de *Paulo Afonso*); *Salvador* fica em 4º nos Anos Iniciais (`5,57`) mas cai para 10º nos Anos Finais (`4,42`).
- **P2 (Aprovação × Saeb):** correlação fraca nas 3 etapas (`Pearson r = 0,28` AI, `0,20` AF, `0,20` EM). Mais de 40% das escolas com aprovação ≥ 95% ficam abaixo da mediana estadual do Saeb (`41,9%` AI, `40,4%` AF, `44,0%` EM).
- **P3 (Mesmo INSE):** amplitude P90−P10 dentro do Nível III de INSE é de `1,88` ponto em AI (`n=1.489`), `1,42` em AF (`n=1.246`) e `1,03` em EM (`n=596`).
- **P4 (Equiparado por INSE):** nos Anos Iniciais destacam-se água potável (`+0,13`), localização urbana (`+0,11`, metade do efeito bruto `+0,24`), biblioteca (`+0,09`) e quadra (`+0,08`); nos Anos Finais escolas estaduais ficam `-0,40` ponto abaixo das municipais mesmo equiparadas por INSE; no Ensino Médio destaca-se laboratório de ciências (`+0,10`).
- **P5 (Rede municipal e pares):** investimento mediano = `R\$ 12.119/aluno/ano` (`n=413`). Correlação bruta estadual próxima de zero (`ρ = 0,04` AI; `0,00` AF), mas **entre municípios rurais/intermediários de menor renda**, maior investimento por aluno está associado a `+0,18` a `+0,29` ponto no Saeb!
- **P6 (Acima do esperado):** $R^2$ entre `0,10` e `0,17`; destaques consistentes em municípios como *Licínio de Almeida*, *Mortugaba*, *Adustina*, *Ribeira do Pombal*, *Mata de São João*, *Una*, *Rio do Pires* e colégios estaduais de Tempo Integral no Ensino Médio.

### Ajustes feitos após revisão visual dos gráficos
1. **Caractere `¿` na API do IBGE (`Ilhéus ¿ Itabuna`):** normalizado para `Ilhéus - Itabuna` em `executar_analise.py`.
2. **Desalinhamento no Gráfico 4 (`sharey=True`):** como 100% das escolas avaliadas do Ensino Médio têm água potável (`n_sem = 0`), o eixo Y havia ficado com 7 itens no EM vs 8 em AI/AF. Corrigido mantendo todos os 8 fatores alinhados nos 3 painéis com anotação explícita `100% com item (n_sem=0)`.
3. **Agrupamento de rótulo no Gráfico 5:** `perfil_urbano_rural.str.split(" ").str[0]` havia unido `"Predominantemente Urbano"` e `"Predominantemente Rural"` sob o mesmo prefixo `"Predominantemente"`. Substituído por mapeamento explícito (`Rural (<40%)`, `Interm. (40–70%)`, `Urbano (≥70%)`), revelando o contraste positivo do investimento nos estratos rurais/intermediários de menor renda.

### Artefatos gerados
- `src/analise/executar_analise.py`
- `docs/analise_resultados.md` e `docs/resultados_analise.json`
- 6 gráficos em `docs/imagens/`: `01_desempenho_regioes_intermediarias.png` a `06_acima_do_esperado_residuos.png`
- Tabela Delta `workspace.edu_ba_gold.analise_residuos_escolas_2025` (6.445 linhas)

### Comandos executados
```powershell
git push origin main
.\.venv\Scripts\python.exe -m pip install -q matplotlib seaborn scipy scikit-learn
.\.venv\Scripts\python.exe -u src\analise\executar_analise.py
```

---

## Fase 6 — Orquestração (Databricks Declarative Automation Bundle)

**Data:** 27/12/2026 (23:50–23:59 BRT / 28/12/2026 02:50–02:59 UTC)

### Decisões técnicas
- Criado o Job declarativo `resources/educacao_bahia_job.yml` (`pipeline_educacao_bahia`) utilizando compute **Serverless (`environment_version: "4"`)**, com DAG encadeado:
  `bronze` → `silver` → `gold` → `test_qualidade`
- Configurada a diretiva `sync.exclude` em `databricks.yml` para excluir `data/**`, `.venv/**`, `.pytest_cache/**`, `docs/imagens/**` e `**/__pycache__/**`, mantendo o deploy enxuto (apenas 21 arquivos de código sincronizados).
- A tarefa final `test_qualidade` executa `tests/test_qualidade_dados.py` diretamente sobre `workspace.edu_ba_silver` e `workspace.edu_ba_gold`, funcionando como porta de segurança que falha o Job caso qualquer regra de completude, unicidade, integridade referencial, escopo ou sanidade numérica quebre.

### Erros encontrados e soluções
1. **`NameError: name '__file__' is not defined` na primeira execução do Job Serverless (`run 43830728599478`):** no Databricks Serverless, tarefas `spark_python_task` executam o script via `exec(compile(...))` dentro de um ipykernel, onde a variável global `__file__` não existe.
   - **Solução:** adicionada a função `_resolver_repo_root()` (com fallback via `Path.cwd()` subindo até localizar o diretório `src/`) e substituído `parser.parse_args()` por `parser.parse_known_args()` nos 4 scripts do Job (`carregar_bronze.py`, `processar_silver.py`, `construir_gold.py` e `test_qualidade_dados.py`).

### Execução validada no Databricks Serverless
- **Bundle validate:** `Validation OK!`
- **Bundle deploy:** `Current Deployment Version: 1130893445008104` (Job ID `622294993383352`).
- **Bundle run (`run 112744999769490`):** **`TERMINATED SUCCESS`** em **5m25s** com todas as 4 tarefas verdes:
  - `bronze` ✅ (12 tabelas Delta carregadas do Volume `landing`)
  - `silver` ✅ (9 tabelas Delta limpas e reconciliadas em 47,2s)
  - `gold` ✅ (`dim_municipio`, `dim_escola`, `fato_desempenho`, `agg_regiao` e `auditoria_cobertura_gold`)
  - `test_qualidade` ✅ (`Todas as 8 verificações de qualidade de dados passaram (0 falhas)!`)

### Comandos executados
```powershell
databricks bundle validate
databricks bundle deploy
databricks bundle run pipeline_educacao_bahia
```

---

## Fase 7 — Dashboard (Databricks AI/BI Lakeview no Bundle)

**Data:** 28/12/2026 (00:04–00:16 BRT / 03:04–03:16 UTC)

### Decisões técnicas
- Identificado o SQL Warehouse Serverless do workspace (`d3e9036eb98a48b3` — `Serverless Starter Warehouse`, 2X-Small) e parametrizado como variável `warehouse_id` em `databricks.yml`.
- Criado o Dashboard AI/BI (Lakeview) versionado como código em `resources/dashboard_educacao_bahia.lvdash.json` e declarado como recurso em `resources/educacao_bahia_dashboard.yml`, conectado diretamente às tabelas da camada Gold (`workspace.edu_ba_gold`).
- **5 filtros globais (`PAGE_TYPE_GLOBAL_FILTERS`):** Etapa (`1. Anos Iniciais`, `2. Anos Finais`, `3. Ensino Médio`), Região Intermediária (10), Região Imediata (34), Município (417) e Rede (`Municipal`, `Estadual`, `Federal`).
- **2 páginas no grid `GRID_V1` (12 colunas):**
  - *Página 1 — Panorama e Aprendizagem (2025):* 4 KPIs (escolas avaliadas, média Saeb, média Ideb, aprovação média), barras por Região Intermediária, dispersão Aprovação × Saeb, barras por Classificação INSE 2023 e linha de evolução histórica (`2005–2025`).
  - *Página 2 — Rede Municipal, Saneamento e Destaques:* dispersão Investimento/Aluno Municipal (SICONFI 2024) × Saeb Municipal (exclusivamente AI e AF municipais, colorido por perfil urbano/rural), barras de saneamento escolar × localização e tabela de destaques positivos acima do esperado (`residuo_saeb > 0`, sem ranking de piores).

### Conferência SQL Dashboard vs Camada Gold
Todas as 4 queries SQL embutidas no `.lvdash.json` foram executadas diretamente sobre `workspace.edu_ba_gold`:
- `ds_escolas_2025` (6.947 linhas):
  - Anos Iniciais: **3.503** escolas | Saeb **5,484** | Ideb **5,262** | Aprovação **95,85%** (100% idêntico à Gold).
  - Anos Finais: **2.410** escolas | Saeb **4,613** | Ideb **4,230** | Aprovação **91,54%** (100% idêntico à Gold).
  - Ensino Médio: **1.034** escolas | Saeb **4,020** | Ideb **3,783** | Aprovação **93,54%** (100% idêntico à Gold).
- `ds_serie_historica`: 60.268 linhas (`2005–2025`).
- `ds_rede_municipal`: 819 pares `(município, etapa)` exclusivamente da rede municipal (AI e AF).
- `ds_destaques_positivos`: 2.811 escolas com resíduo positivo (`≥ 20` alunos no INSE).

### Deploy no Databricks
- `databricks bundle validate`: `Validation OK!`
- `databricks bundle deploy`: `Created dashboards.dashboard_educacao_bahia` (Deployment Version 2).
- **URL do Dashboard publicado:** `https://dbc-8c5d896a-07ee.cloud.databricks.com/dashboardsv3/01f2026d6d4a1a97a65d976d9c61b0cf/published?w=7474652594848891`

### Comandos executados
```powershell
git push origin main
databricks warehouses list --profile lakehouse
databricks bundle validate
databricks bundle deploy
databricks bundle summary
```

---

## Fase 8 — Publicação e Documentação Final

**Data:** 28/12/2026 (00:24 BRT / 03:24 UTC)

### Entregas produzidas a partir deste diário e dos resultados auditados
- `README.md`: visão geral do problema, 6 perguntas, tabela de fontes com anos-base e defasagem temporal, diagrama de arquitetura, suítes de testes, principais achados com os 6 gráficos, limitações metodológicas e passo a passo completo para reprodução.
- `docs/dicionario.md`: dicionário de dados detalhado das 5 tabelas da camada Gold (`dim_municipio`, `dim_escola`, `fato_desempenho`, `agg_regiao` e `analise_residuos_escolas_2025`).
- `docs/relatorio.md`: relato em 1ª pessoa do passo a passo executado, dificuldades reais encontradas (leitor Excel, SIDRA `"-"` em municípios 100% urbanos, ajustes visuais nos gráficos, `__file__` em Serverless Jobs) e aprendizados.
- `docs/post_linkedin.md`: texto curto, realista e objetivo com achado real, recomendação de gráfico e link do repositório no GitHub.

### Auditoria final pré-push
- Varredura de segredos/tokens nos arquivos versionados: 0 ocorrências.
- Verificação de tamanho de arquivos versionados: nenhum arquivo de dados (`data/`) ou ambiente virtual (`.venv/`) rastreado pelo Git; maior arquivo versionado é uma imagem PNG (~529 KB).
- Revalidação final de `pytest tests/test_transformacoes.py` (18/18 PASSED) e `databricks bundle validate` (`Validation OK!`).

---

## Revisão Técnica Pós-Fase 8 (Qualidade de Testes, Rigor Estatístico e Reprodutibilidade)

**Data:** 28/12/2026 (00:48–01:02 BRT / 03:48–04:02 UTC)

### Melhorias aplicadas após revisão crítica do repositório
1. **Testes unitários alinhados ao código PySpark real (`src/silver/transformacoes.py` + `tests/test_transformacoes.py`):**
   - Removida a duplicação entre funções Pandas de teste e funções PySpark da Silver/Gold (e removida a função morta `col_limpa_double` com `if False` em `processar_silver.py`).
   - `tests/test_transformacoes.py` agora importa e testa diretamente as funções reais de produção (`localizar_linha_cabecalho`, `col_limpa_str`, `col_limpa_double_expr`, `col_limpa_int`, `col_padroniza_codigo`, `filtrar_uf_valida_spark`, `converter_ibge_6_para_7_spark`, `tratar_sidra_urbano_rural_spark`, `calcular_investimento_municipal_spark`) — **9/9 PASSED** em PySpark.
2. **Auditoria de valor atípico no SICONFI (`flag_investimento_suspeito`):**
   - Identificado o município de **Ipupiara (`2914109`)** com `R\$ 1.093,00/aluno/ano` (`R\$ 1,94M` para `1.771` matrículas e subfunção `12.361 - Ensino Fundamental` ausente — provável declaração parcial na DCA 2024).
   - Adicionadas as colunas `flag_investimento_suspeito` e `motivo_investimento_suspeito` em `dim_municipio`, regra `5c` no Teste 2 (`test_qualidade_dados.py`), filtro no dataset municipal do Dashboard e análise de sensibilidade na P5.
3. **Reprodutibilidade 100% fechada para o Dashboard (`analise_residuos_escolas_2025` na Gold):**
   - Movido o cálculo OLS de `workspace.edu_ba_gold.analise_residuos_escolas_2025` (via `numpy.linalg.lstsq`) para `src/gold/construir_gold.py`, com verificação dedicada (`6b`) no Teste 2. Reexecutado `databricks bundle deploy` (v3) e `databricks bundle run pipeline_educacao_bahia` (`TERMINATED SUCCESS`, **10/10 regras verdes**).
4. **Rigor estatístico na análise e textos (`README.md`, `analise_resultados.md`, `relatorio.md`, `post_linkedin.md`):**
   - **P2:** incluída a referência de **50%** (esperado sob independência) junto aos `40,4%–44,0%` abaixo da mediana.
   - **P4:** adicionados **IC 95%** estratificados (no gráfico 4 e nos textos), destacando que água potável em AI se apoia em `73` escolas sem o item (`IC [-0,02; +0,29]`) e mencionando resultados negativos/nulos como laboratório de ciências nos Anos Iniciais (`-0,08`, `IC [-0,23; +0,07]`).
   - **P5:** incluídos os p-valores exatos de Spearman e Mann-Whitney dos 5 estratos (AI e AF), recalibrando a conclusão para **sinal positivo fraco e estatisticamente inconclusivo** (0/10 correlações de Spearman com $p < 0{,}05$) e removendo extrapolações não medidas sobre gestão.
5. **Boas práticas de repositório e ajustes finais:**
   - Versões exatas (`==`) fixadas em `requirements.txt`, adicionada licença `LICENSE` (MIT) e notas locais de planejamento mantidas fora do repositório via `.gitignore`.
   - Critério de amostra mínima na P4 elevado para `n >= 30` por grupo (marcando `Internet para alunos` no Ensino Médio como amostra insuficiente, `n_sem = 19`, sem riscar o gráfico).
   - Regra `5c` no `test_qualidade_dados.py` reforçada com teto real de tolerância (`<= 5` municípios suspeitos) para barrar cargas corrompidas em massa.
   - `executar_analise.py` atualizado para ler `workspace.edu_ba_gold.analise_residuos_escolas_2025` diretamente (fonte única de verdade compartilhada com o Dashboard, sem duplicar a regressão).
