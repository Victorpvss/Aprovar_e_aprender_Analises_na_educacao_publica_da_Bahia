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
