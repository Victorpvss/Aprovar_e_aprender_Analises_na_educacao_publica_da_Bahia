# Dicionário de Dados — Camada Gold (`workspace.edu_ba_gold`)

Todas as tabelas da camada Gold estão filtradas exclusivamente para a **Bahia (`sg_uf = 'BA'`)** e **rede pública (`Municipal`, `Estadual`, `Federal`)**, em formato Delta Lake no Unity Catalog.

---

## 1. `workspace.edu_ba_gold.dim_municipio`
- **Granularidade:** 1 linha por município da Bahia (**417 linhas**, chave única `cod_municipio`).
- **Fontes:** IBGE Localidades, IBGE Pesquisas (Censo 2022), IBGE SIDRA Tabela 9923 (2022), SICONFI DCA Anexo I-E (2024), Censo Escolar (2025).

| Coluna | Tipo | Descrição |
|---|---|---|
| `cod_municipio` | `STRING` | Código IBGE de 7 dígitos (chave primária, texto) |
| `cod_municipio_6` | `STRING` | Código IBGE de 6 dígitos (sem dígito verificador) |
| `nome_municipio` | `STRING` | Nome oficial do município |
| `sg_uf` | `STRING` | Sigla da UF (sempre `'BA'`) |
| `cod_regiao_intermediaria` / `regiao_intermediaria` | `STRING` | Código e nome da Região Geográfica Intermediária (10 na BA) |
| `cod_regiao_imediata` / `regiao_imediata` | `STRING` | Código e nome da Região Geográfica Imediata (34 na BA) |
| `mesorregiao` / `microrregiao` | `STRING` | Divisão territorial clássica do IBGE |
| `renda_per_capita_2022` | `DOUBLE` | Rendimento nominal mensal domiciliar per capita em R\$ (Censo 2022) |
| `esgotamento_adequado_pct_2022` | `DOUBLE` | % de domicílios com esgotamento sanitário adequado (Censo 2022) |
| `esgotamento_adequado_pct_2010` | `DOUBLE` | % de domicílios com esgotamento sanitário adequado (Censo 2010) |
| `pct_pop_urbana_2022` | `DOUBLE` | % da população residente em área urbana (SIDRA 9923, Censo 2022) |
| `pct_pop_rural_2022` | `DOUBLE` | % da população residente em área rural (`0,0` em Salvador, Madre de Deus e Itaparica) |
| `perfil_urbano_rural` | `STRING` | Classificação derivada (`<40%`, `40–70%`, `>=70%` urbano) |
| `despesa_educacao_liquidada` | `DOUBLE` | Despesa liquidada 2024 na função `12 - Educação` em R\$ (SICONFI; 413/417) |
| `despesa_ensino_fundamental` | `DOUBLE` | Despesa liquidada 2024 na subfunção `12.361 - Ensino Fundamental` (R\$) |
| `despesa_educacao_infantil` | `DOUBLE` | Despesa liquidada 2024 na subfunção `12.365 - Educação Infantil` (R\$) |
| `despesa_eja` / `despesa_educacao_basica` | `DOUBLE` | Despesas liquidadas 2024 nas subfunções `12.366` e `12.368` (R\$) |
| `total_matriculas_rede_municipal` | `BIGINT` | Soma de `QT_MAT_BAS` **exclusivamente** de escolas da dependência Municipal (`tp_dependencia = '3'`) |
| `total_matriculas_rede_publica` | `BIGINT` | Soma de `QT_MAT_BAS` de todas as redes públicas no município |
| `investimento_por_aluno_municipal` | `DOUBLE` | `despesa_educacao_liquidada / total_matriculas_rede_municipal` (R\$/aluno/ano; `NULL` nos 4 municípios sem conta 12) |
| `flag_investimento_suspeito` | `BOOLEAN` | `TRUE` para valores fora da faixa plausível (`< R\$ 3.000` ou `> R\$ 35.000/aluno/ano`; sinaliza **Ipupiara**, R\$ 1.093/aluno) |
| `motivo_investimento_suspeito` | `STRING` | Motivo explícito da sinalização de anomalia SICONFI |
| `qtd_escolas_publicas_ativas` | `BIGINT` | Total de escolas públicas com situação `Em Atividade` no Censo 2025 |
| `qtd_escolas_municipais_ativas` | `BIGINT` | Total de escolas municipais com situação `Em Atividade` no Censo 2025 |
| `tem_siconfi_2024` | `BOOLEAN` | Indica se o município possui despesa `12 - Educação` liquidada em 2024 |

---

## 2. `workspace.edu_ba_gold.dim_escola`
- **Granularidade:** 1 linha por escola pública da Bahia (**17.189 linhas**, chave única `id_escola` = `CO_ENTIDADE`, 8 dígitos como texto).
- **Observação de integridade referencial:** reúne 16.512 escolas públicas do Censo Escolar 2025 + 677 escolas históricas extintas antes de 2025 (`origem_cadastro = 'somente_ideb_historico'`) para garantir **zero órfãos** com `fato_desempenho` (2005–2025).

| Grupo | Colunas principais | Descrição |
|---|---|---|
| Identificação | `id_escola`, `cod_municipio`, `sg_uf`, `no_escola`, `rede`, `tp_dependencia`, `localizacao`, `situacao_funcionamento` | Dados cadastrais da escola pública (Federal/Estadual/Municipal, Urbana/Rural) |
| Cobertura | `origem_cadastro`, `tem_censo_2025`, `tem_matricula_2025`, `tem_inse_2023`, `tem_tx_rend_2025` | Flags de auditoria de junção entre fontes |
| Infraestrutura (Censo 2025) | `in_biblioteca`, `in_biblioteca_sala_leitura`, `in_laboratorio_informatica`, `in_laboratorio_ciencias`, `in_quadra_esportes`, `in_internet`, `in_internet_alunos`, `in_banheiro`, `indice_infraestrutura_basica` (0–5) | Flags binárias (`0`/`1`/`NULL`) de dependências físicas e conectividade |
| Água, Esgoto, Energia e Lixo | `in_agua_potavel`, `in_agua_rede_publica`, `in_agua_inexistente`, `in_esgoto_rede_publica`, `in_esgoto_fossa_septica`, `in_esgoto_inexistente`, `in_esgoto_adequado_escola`, `in_agua_e_esgoto_adequado`, `in_energia_rede_publica`, `in_lixo_servico_coleta` | Condições de saneamento e serviços básicos do prédio escolar |
| Matrículas (Censo 2025) | `qt_mat_bas`, `qt_mat_inf`, `qt_mat_fund`, `qt_mat_fund_ai`, `qt_mat_fund_af`, `qt_mat_med`, `qt_mat_eja` | Quantidade de matrículas por etapa na educação básica |
| INSE (2023) | `qtd_alunos_inse`, `media_inse`, `inse_classificacao`, `pc_nivel_1` .. `pc_nivel_8` | Nível socioeconômico da escola (escala numérica e classificação Nível I–VII) |
| Rendimento (2025) | `tx_aprov_*`, `tx_reprov_*`, `tx_abandono_*` (`fund`, `ai`, `af`, `em`) | Taxas percentuais (0–100) de aprovação, reprovação e abandono em 2025 |

---

## 3. `workspace.edu_ba_gold.fato_desempenho`
- **Granularidade:** 1 linha por `(id_escola, ano, etapa)` (**70.047 linhas**; série histórica 2005–2025 para Anos Iniciais e Anos Finais, e 2017–2025 para Ensino Médio).

| Coluna | Tipo | Descrição |
|---|---|---|
| `id_escola` | `STRING` | FK para `dim_escola.id_escola` (0 órfãos) |
| `cod_municipio` | `STRING` | FK para `dim_municipio.cod_municipio` (0 órfãos) |
| `sg_uf` | `STRING` | `'BA'` |
| `ano` | `INT` | Ano da edição do Ideb (`2005, 2007, ..., 2025`) |
| `etapa` | `STRING` | `'anos_iniciais'`, `'anos_finais'` ou `'ensino_medio'` |
| `rede` | `STRING` | `'Municipal'`, `'Estadual'` ou `'Federal'` |
| `taxa_aprovacao` | `DOUBLE` | Taxa de aprovação consolidada da etapa (`0` a `100`, `NULL` se ausente) |
| `indicador_rendimento` | `DOUBLE` | Indicador de rendimento $P$ (`0` a `1`) |
| `nota_matematica` / `nota_portugues` | `DOUBLE` | Notas médias nas provas do Saeb (escala Saeb) |
| `nota_saeb` | `DOUBLE` | Nota Média Padronizada $N$ do Saeb (`0` a `10`) |
| `ideb` | `DOUBLE` | Ideb observado $N \times P$ (`0` a `10`) |
| `projecao_ideb` | `DOUBLE` | Meta do 1º ciclo do Ideb (disponível até 2021) |

---

## 4. `workspace.edu_ba_gold.agg_regiao`
- **Granularidade:** 1 linha por `(ano, etapa, cod_regiao_intermediaria, cod_regiao_imediata, rede)` (**1.501 grupos**).
- **Métricas:** `qtd_registros`, `qtd_escolas_com_ideb`, `qtd_escolas_com_saeb`, `media_ideb`, `mediana_ideb`, `desvio_padrao_ideb`, `media_saeb`, `mediana_saeb`, `media_aprovacao`, `media_inse`, `pct_agua_potavel`, `pct_esgoto_adequado_escola`, `pct_internet`.

---

## 5. `workspace.edu_ba_gold.analise_residuos_escolas_2025`
- **Granularidade:** 1 linha por `(id_escola, etapa)` com Nota Saeb 2025 e INSE 2023 preenchidos (**6.445 linhas**).
- **Métricas do modelo linear (`nota_saeb ~ media_inse + is_urbana + rede`):** `intercepto_ols`, `coef_media_inse_ols`, `nota_saeb_esperada` e `residuo_saeb = nota_saeb - nota_saeb_esperada`.
