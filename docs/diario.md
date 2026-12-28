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
