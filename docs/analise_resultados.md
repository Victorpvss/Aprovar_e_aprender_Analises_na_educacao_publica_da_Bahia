# Análise dos Resultados — Aprovar é aprender? Educação Pública da Bahia (2025)

Este documento responde às **6 perguntas da especificação** a partir das tabelas Delta da camada Gold (`workspace.edu_ba_gold`), analisando cada etapa de ensino separadamente (**Anos Iniciais**, **Anos Finais** e **Ensino Médio**).

> **Nota metodológica e defasagem temporal das fontes**
> - **Defasagem temporal:** os indicadores cruzam fontes oficiais de anos-base distintos — **Censo Demográfico IBGE (2022)** (renda per capita, esgotamento sanitário e % urbano/rural), **INSE/INEP (2023)**, **SICONFI/Tesouro Nacional (2024)** e **Ideb/Saeb, Taxas de Rendimento e Censo Escolar INEP (2025)**.
> - **Associação ≠ Causalidade:** todos os achados descrevem **associações estatísticas** em dados observacionais e não permitem inferir relação causal direta.
> - **Escopo:** exclusivamente **rede pública da Bahia** (`Federal`, `Estadual` e `Municipal`). Nenhuma lista ou ranking de "piores escolas" é publicada.

---

## 1. Como o desempenho varia entre regiões, municípios e escolas?

### Cobertura e escolas sem nota divulgada em 2025
Uma limitação relevante da avaliação em larga escala é que escolas pequenas ou sem o mínimo de estudantes participantes no Saeb não têm nota divulgada:

| Etapa (Rede Pública BA — 2025) | Escolas ativas no Censo 2025 (com matrícula na etapa) | Escolas com Ideb 2025 divulgado | % de escolas sem nota divulgada | Municípios com nota (de 417) |
|---|---:|---:|---:|---:|
| **Anos Iniciais (1º–5º)** | 8.230 | 3.503 | **57,44%** | 417 (100,0%) |
| **Anos Finais (6º–9º)** | 3.072 | 2.410 *(2.411 Saeb)* | **21,55%** | 416 (99,76%) |
| **Ensino Médio** | 1.167 | 1.034 | **11,40%** | 416 (99,76%) |

*Nota: nos Anos Iniciais, 57,44% das escolas ativas (sobretudo rurais/multisseriadas com menos de 10 alunos no 5º ano) não têm Ideb divulgado; as médias refletem as escolas avaliadas.*

### Estatística descritiva (Escolas públicas avaliadas em 2025)

| Etapa | Indicador | n escolas | Média | Mediana | Q1 | Q3 | IQR | Desvio-padrão | Mín – Máx |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Anos Iniciais** | **Ideb 2025** | 3.503 | 5,26 | 5,20 | 4,70 | 5,80 | 1,10 | 0,86 | 2,30 – 9,20 |
| **Anos Iniciais** | **Nota Saeb 2025** | 3.503 | 5,48 | 5,46 | 4,97 | 5,95 | 0,98 | 0,76 | 3,16 – 9,24 |
| **Anos Iniciais** | **Aprovação 2025 (%)** | 3.622 | 95,67 | 97,60 | 93,30 | 100,00 | 6,70 | 5,38 | 58,90 – 100,00 |
| **Anos Finais** | **Ideb 2025** | 2.410 | 4,23 | 4,20 | 3,70 | 4,70 | 1,00 | 0,74 | 1,80 – 7,40 |
| **Anos Finais** | **Nota Saeb 2025** | 2.411 | 4,61 | 4,57 | 4,20 | 4,99 | 0,80 | 0,62 | 2,89 – 7,64 |
| **Anos Finais** | **Aprovação 2025 (%)** | 2.550 | 91,07 | 93,10 | 86,40 | 97,60 | 11,20 | 8,18 | 54,50 – 100,00 |
| **Ensino Médio** | **Ideb 2025** | 1.034 | 3,78 | 3,80 | 3,50 | 4,10 | 0,60 | 0,53 | 2,20 – 6,40 |
| **Ensino Médio** | **Nota Saeb 2025** | 1.034 | 4,02 | 4,00 | 3,72 | 4,32 | 0,60 | 0,47 | 2,74 – 7,00 |
| **Ensino Médio** | **Aprovação 2025 (%)** | 1.084 | 93,30 | 95,00 | 90,80 | 97,23 | 6,43 | 5,71 | 59,90 – 100,00 |

### Variação entre as 10 Regiões Intermediárias
- **Vitória da Conquista** fica entre as duas primeiras regiões intermediárias nas três etapas (AI: `5,69`, 2ª; AF: `4,93`, 1ª; EM: `4,20`, 2ª), e **Guanambi** lidera nos Anos Iniciais (`5,82`) e no Ensino Médio (`4,22`), ficando em 3º nos Anos Finais (`4,83`), atrás de **Paulo Afonso** (`4,87`, 2ª em AF e 3ª em AI).
- **Salvador** aparece acima da média nos Anos Iniciais (`5,57`, 4ª posição), mas cai para a **última posição nos Anos Finais (`4,42`, n=367 escolas)** e para a 8ª posição no Ensino Médio (`3,91`, n=202).
- A dispersão **entre escolas** (IQR de `0,98` em AI, `0,80` em AF e `0,60` em EM) é maior que a distância entre a melhor e a pior região intermediária (`0,63` ponto em AI, `0,51` em AF e `0,34` em EM), mostrando que desigualdades internas dentro das regiões são muito expressivas.

![Desempenho no Saeb 2025 nas 10 Regiões Intermediárias](imagens/01_desempenho_regioes_intermediarias.png)

---

## 2. Qual é a relação entre aprovação e nota no Saeb?

*(Nota metodológica: analisa-se exclusivamente Aprovação × Nota Padronizada do Saeb; a correlação entre Aprovação e Ideb não é usada como achado porque a aprovação entra diretamente na fórmula do Ideb.)*

| Etapa | n escolas | Pearson ($r$) | Spearman ($\rho$) | Escolas com Aprovação ≥ 95% | Dessas, quantas têm Saeb abaixo da mediana estadual? |
|---|---:|---:|---:|---:|---:|
| **Anos Iniciais** | 3.503 | **0,28** | **0,29** | 2.379 (67,9%) | **997 (41,9%)** abaixo da mediana `5,46` |
| **Anos Finais** | 2.410 | **0,20** | **0,21** | 1.004 (41,7%) | **406 (40,4%)** abaixo da mediana `4,57` |
| **Ensino Médio** | 1.034 | **0,20** | **0,20** | 545 (52,7%) | **240 (44,0%)** abaixo da mediana `4,00` |

- **Achado central:** a associação entre taxa de aprovação e aprendizado medido pelo Saeb é **positiva, porém fraca** nas três etapas (`r` entre `0,20` e `0,28`).
- **Referência de independência (50%):** por definição de mediana, se aprovação e nota no Saeb fossem totalmente independentes, esperaríamos cerca de **50%** das escolas abaixo da mediana estadual. Os percentuais reais entre escolas com aprovação ≥ 95% (**41,9%** em AI, **40,4%** em AF e **44,0%** em EM) indicam associação um pouco melhor que o acaso (`50%`), mas ainda assim mais de 4 em cada 10 escolas com altíssima aprovação permanecem na metade inferior de desempenho no Saeb.

![Aprovação vs Nota no Saeb 2025 por etapa](imagens/02_aprovacao_vs_saeb_por_etapa.png)

---

## 3. Escolas com nível socioeconômico parecido (INSE) têm resultados diferentes?

Sim — a variação **dentro da mesma faixa de INSE** é muito grande em todas as etapas, mesmo existindo associação positiva moderada entre INSE 2023 e Nota Saeb 2025 (`r = 0,31` em AI, `n = 3.235`; `r = 0,31` em AF, `n = 2.332`; `r = 0,35` em EM, `n = 878`).

| Etapa | Faixa INSE 2023 | n escolas | Mediana Saeb | P10 | P90 | Amplitude P90 − P10 |
|---|---|---:|---:|---:|---:|---:|
| **Anos Iniciais** | Nível II *(incl. I)* | 200 | 5,05 | 4,04 | 6,29 | **2,25 pontos** |
| **Anos Iniciais** | Nível III | 1.489 | 5,32 | 4,41 | 6,29 | **1,88 ponto** |
| **Anos Iniciais** | Nível IV | 1.474 | 5,66 | 4,83 | 6,51 | **1,68 ponto** |
| **Anos Finais** | Nível III | 1.246 | 4,49 | 3,83 | 5,24 | **1,42 ponto** |
| **Anos Finais** | Nível IV | 858 | 4,71 | 4,05 | 5,55 | **1,50 ponto** |
| **Ensino Médio** | Nível III | 596 | 4,04 | 3,53 | 4,56 | **1,03 ponto** |
| **Ensino Médio** | Nível IV | 120 | 4,22 | 3,64 | 4,77 | **1,13 ponto** |

- **Destaque:** no Nível III dos Anos Iniciais (`n = 1.489` escolas com perfil socioeconômico semelhante), os 10% melhores superam os 10% piores em **1,88 ponto** no Saeb — uma distância quase **3 vezes maior** que a diferença entre a mediana do Nível III (`5,32`) e a do Nível IV (`5,66`). O contexto socioeconômico está associado ao desempenho, mas está longe de determiná-lo sozinho.

![Variação da Nota Saeb dentro da mesma faixa de INSE](imagens/03_variacao_saeb_dentro_mesmo_inse.png)

---

## 4. Infraestrutura escolar (incluindo água e saneamento), localização e rede estão associadas à nota?

Para evitar confundimento socioeconômico, todas as comparações foram **equiparadas em quartis de INSE 2023** dentro de cada etapa, acompanhadas de **intervalo de confiança de 95% (IC 95%)**. No geral, as diferenças associadas a itens isolados de infraestrutura física são pequenas:

- **Anos Iniciais (`n = 3.235` com INSE):**
  - Diferenças com **IC 95% estritamente positivo**: **localização urbana vs. rural** cai pela metade após equiparação (de `+0,24` bruto para **`+0,11`**, IC 95% `[+0,06; +0,17]`), **biblioteca/sala de leitura** (**`+0,09`**, IC `[+0,04; +0,14]`) e **quadra de esportes** (**`+0,08`**, IC `[+0,03; +0,14]`).
  - **Água potável** apresenta diferença pontual de `+0,13`, porém com **IC 95% `[-0,02; +0,29]`** (cruzando zero), pois se apoia em apenas **`73` escolas sem água potável** no grupo avaliado.
  - **Esgoto escolar adequado (`+0,04`, IC `[-0,01; +0,10]`)**, **internet para alunos (`+0,03`, IC `[-0,02; +0,08]`)**, **laboratório de informática (`-0,02`, IC `[-0,09; +0,05]`)** e **laboratório de ciências (`-0,08`, IC `[-0,23; +0,07]`, presente em apenas 3,1% das escolas AI)** têm IC 95% cruzando zero (sem evidência conclusiva de diferença).
- **Anos Finais (`n = 2.332` com INSE):**
  - Após equiparação por INSE, **todos os 8 itens físicos e de localização** apresentam diferenças pequenas cujo IC 95% cruza zero (`água potável +0,06 [IC -0,13; +0,25]` com apenas 60 escolas sem o item; `biblioteca +0,03`; `quadra +0,01`; `internet -0,01`; `lab. ciências -0,02`; `lab. informática -0,02`; `urbana -0,03`; `esgoto -0,04`).
  - O único contraste estatisticamente robusto é de **rede administrativa**: escolas **Estaduais** (`n = 182`, Saeb médio `4,28`) ficam **`-0,40` ponto abaixo das Municipais** (`n = 2.149`, Saeb médio `4,64`; **IC 95% `[-0,48; -0,32]`**) mesmo após equiparação por INSE.
- **Ensino Médio (`n = 878` com INSE):**
  - 100% das 878 escolas avaliadas com INSE possuem água potável.
  - O único item físico com **IC 95% estritamente positivo** é **laboratório de ciências (`+0,10`, IC 95% `[+0,05; +0,16]`)**. Os demais cruzam zero: `lab. informática` (`+0,05`, IC `[-0,01; +0,11]`), `quadra` (`+0,05`, IC `[-0,04; +0,13]`), `biblioteca` (`+0,04`, IC `[-0,05; +0,13]`), `urbana` (`+0,03`, IC `[-0,07; +0,13]`) e `esgoto adequado` (`-0,07`, IC `[-0,23; +0,09]`). `Internet para alunos` possui **amostra insuficiente** de escolas sem o item (`n_sem = 19` de 878).
  - Por rede, as **7 escolas Federais** avaliadas (`Saeb 5,30`, `INSE 4,96`) superam a rede **Estadual** (`4,06`, `n = 862`) e as **9 escolas Municipais** (`3,57`).

![Infraestrutura, saneamento e localização equiparados por INSE](imagens/04_infraestrutura_saneamento_equiparado_inse.png)

---

## 5. Rede municipal: investimento por aluno, renda per capita, saneamento e perfil urbano/rural

*(Regra de competência federativa: esta análise cruza o orçamento municipal SICONFI 2024 **exclusivamente** com escolas da **rede municipal** nos **Anos Iniciais** [3.486 escolas / 417 municípios; 413 com SICONFI] e **Anos Finais** [2.224 escolas / 416 municípios; 412 com SICONFI]. O Ensino Médio estadual foi excluído.)*

- **Investimento municipal por aluno (SICONFI 2024 / Matrículas Municipais Censo 2025, `n = 413` municípios):** mediana de **R\$ 12.119/aluno/ano** (Q1 `R\$ 10.995`, Q3 `R\$ 13.544`, média `R\$ 12.534`).
- **Auditoria de valor atípico (SICONFI 2024):** a regra de qualidade sinalizou **1 município** com `flag_investimento_suspeito = true`: **Ipupiara (`2914109`)**, com `R\$ 1.093,00/aluno/ano` (`R\$ 1,94 milhão` para `1.771` matrículas municipais e subfunção `12.361 - Ensino Fundamental` ausente — provável declaração parcial na DCA 2024). A análise de sensibilidade excluindo Ipupiara confirma que a conclusão não muda.
- **Correlações brutas municipais e alerta contra falácia ecológica:**
  - No conjunto dos municípios (sem o valor atípico sinalizado), a correlação entre investimento/aluno e nota Saeb municipal é praticamente nula (**AI:** $\rho = 0{,}05, p = 0{,}32, n = 412$; **AF:** $\rho = 0{,}01, p = 0{,}90, n = 411$). Com todos os 413 municípios, os valores são quase idênticos ($\rho = 0{,}04$ em AI; $\rho = 0{,}00$ em AF).
  - Renda per capita municipal apresenta associação positiva fraca ($\rho = +0,12, p = 0,015$ em AI; $\rho = +0,10, p = 0,048$ em AF), enquanto % esgotamento sanitário municipal ($r = -0,10$ em AI) e % população urbana ($r = -0,10$ em AF) aparecem com leve sinal negativo — **fenômeno clássico de falácia ecológica**, pois cidades mais urbanizadas têm maior proporção da população de maior renda matriculada na rede privada, enquanto a rede pública municipal atende públicos mais vulneráveis.
- **Comparação entre pares de perfil semelhante (Perfil Urbano/Rural × Renda per capita — sinal fraco e inconclusivo):**
  - Nos estratos de menor renda, há um **sinal positivo fraco, porém estatisticamente inconclusivo**, pois **nenhuma das 10 correlações de Spearman por estrato atinge $p < 0{,}05$**:
    - **Rurais (`<40%` urbanos) com renda ≤ mediana (`n = 50`, esgotamento médio `12,1%`):** AI `+0,29` (`5,53` vs `5,24`; $\rho = +0,27, p = 0,054$; Mann-Whitney $p = 0,091$); AF `+0,11` (`4,63` vs `4,53`; $\rho = +0,07, p = 0,62$; MW $p = 0,79$).
    - **Intermediários (`40–70%` urbanos) com renda ≤ mediana (`n = 129`):** AI `+0,19` (`5,60` vs `5,41`; $\rho = +0,04, p = 0,68$; MW $p = 0,15$); AF `+0,20` (`4,79` vs `4,58`; $\rho = +0,17, p = 0,061$; MW $p = 0,018$ — único teste não-paramétrico abaixo de 0,05, mas que pode surgir ao acaso em 10 comparações simultâneas).
    - **Estratos urbanos (`≥70%`) ou com renda > mediana:** diferenças próximas de zero ou levemente negativas (`-0,03` a `-0,20`, todas com $p > 0,09$).
  - Portanto, **os dados não permitem concluir associação consistente** entre volume adicional de gasto por aluno isoladamente e desempenho municipal; fatores não observados nesta base (como composição detalhada das despesas e condições pedagógicas locais) precisam ser investigados em estudos futuros.

![Rede municipal: investimento por aluno e comparação entre pares](imagens/05_rede_municipal_investimento_pares.png)

---

## 6. Quais escolas e municípios ficam acima do esperado para o seu contexto?

Foi ajustada uma regressão linear simples por etapa (`nota_saeb ~ media_inse + is_urbana + rede`):

| Etapa | n escolas no modelo | $R^2$ | Coef. `media_inse` | Limiar Top 10% (P90 do resíduo) | Escolas no Top 10% |
|---|---:|---:|---:|---:|---:|
| **Anos Iniciais** | 3.235 | **0,104** | `+0,766` | `≥ +0,92` ponto | 324 |
| **Anos Finais** | 2.332 | **0,132** | `+0,711` | `≥ +0,73` ponto | 234 |
| **Ensino Médio** | 878 | **0,167** | `+0,480` | `≥ +0,50` ponto | 88 |

### Destaques positivos de municípios acima do esperado (resíduo médio positivo)
- **Anos Iniciais** *(municípios com ≥ 5 escolas avaliadas com INSE)*: **Mortugaba** (`n=5`, Saeb `7,31`, resíduo `+1,87`), **Quixabeira** (`n=6`, `7,02`, `+1,47`), **Maragogipe** (`n=12`, `6,63`, `+1,40`), **Mata de São João** (`n=24`, `7,03`, `+1,39`), **Abaré** (`n=7`, `6,64`, `+1,39`) e **Ribeira do Pombal** (`n=18`, `6,61`, `+1,25`).
- **Anos Finais** *(municípios com ≥ 3 escolas)*: **Licínio de Almeida** (`n=4`, Saeb `6,83`, resíduo `+1,97`), **Adustina** (`n=3`, `6,12`, `+1,80`), **Jacaraci** (`n=4`, `6,09`, `+1,29`), **Ribeira do Pombal** (`n=12`, `5,75`, `+1,19`), **Tremedal** (`n=4`, `5,75`, `+1,17`) e **Una** (`n=3`, `5,63`, `+1,07`).
- **Ensino Médio** *(municípios com ≥ 2 escolas)*: **Rio do Pires** (`n=2`, Saeb `4,89`, resíduo `+0,88`), **Andaraí** (`n=2`, `4,54`, `+0,67`), **Rio do Antônio** (`n=2`, `4,64`, `+0,64`), **Anagé** (`n=2`, `4,48`, `+0,54`) e **Riachão do Jacuípe** (`n=4`, `4,55`, `+0,52`).

### Destaques positivos de escolas (com ≥ 20 alunos respondentes no INSE)
- **Anos Iniciais e Anos Finais:** a escola municipal rural **ESC LIBERALINO BARBOSA SOUTO** (*Una*, INSE `4,17`) destaca-se em ambas as etapas (AI: Saeb `9,24` vs esperado `5,24`, resíduo `+4,01`; AF: Saeb `7,64` vs esperado `4,48`, resíduo `+3,16`), junto a escolas municipais de **Itatim**, **Licínio de Almeida**, **Barreiras**, **Adustina**, **Maragogipe**, **Mata de São João** e **Mortugaba**.
- **Ensino Médio:** forte presença de **Colégios Estaduais de Tempo Integral** no interior baiano (*Rio do Pires*, *Bom Jesus da Lapa*, *Crisópolis*, *Botuporã*, *Firmino Alves*, *Piripá*, *Jacaraci*, *Heliópolis*), além do *Colégio Militar de Salvador* (Federal) e *CPM Teixeira de Freitas*.

### Limitações explícitas do modelo
- O $R^2$ entre `0,10` e `0,17` evidencia que o modelo simples explica apenas uma pequena fração da variação entre escolas — **83% a 90% da variação permanece nos resíduos** por fatores não observados nesta base (práticas pedagógicas, estabilidade e formação docente, gestão escolar, jornada integral, seleção de entrada em escolas militares/federais ou flutuações de turmas pequenas).
- A defasagem de 2 anos entre o **INSE 2023** e o **Saeb 2025** (e a ausência de INSE em 8,2% das escolas com Ideb 2025) também introduz incerteza nas estimativas individuais. Por isso, os resíduos servem para **identificar casos positivos inspiradores para investigação qualitativa**, nunca para rotular ou punir escolas.

![Escolas acima do esperado por contexto socioeconômico e territorial](imagens/06_acima_do_esperado_residuos.png)
