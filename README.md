# 🏛️ Lakehouse de Compras Públicas Federais

![CI](https://github.com/Guisimas/lakehouse-compras-publicas/actions/workflows/ci.yml/badge.svg)

**Dados abertos do governo, do JSON bruto ao star schema confiável.**

> **Stack:** Python 3.12 · PySpark · SQL · Lakeflow Spark Declarative Pipelines (Auto Loader,
> `AUTO CDC`, materialized views, expectations) · Lakeflow Jobs · Delta Lake (VARIANT, clustering
> líquido) · Unity Catalog (Volumes) · Databricks SQL (dashboard AI/BI e alerta) S· Asset Bundles · GitHub Actions · uv · ruff · pytest
> **Fonte:** [API de Dados Abertos do Compras.gov.br](https://dadosabertos.compras.gov.br/swagger-ui/index.html)
> (Lei 14.133 via PNCP e Lei 8.666 via Legado), mais a [API do PNCP](https://pncp.gov.br/api/pncp/swagger-ui/index.html)
> para o código do catálogo dos itens

---

## 🧭 O problema

O governo federal publica tudo o que compra: licitações, itens, contratos e fornecedores. Os
dados são abertos, mas **não estão prontos para análise**:

- vêm de **duas leis com APIs diferentes** (14.133 no PNCP e 8.666 no Legado), com campos e
  formatos distintos para a mesma coisa;
- chegam **paginados, por órgão e por modalidade**, exigindo milhares de chamadas;
- trazem **registros inválidos** (CNPJ com dígito errado, valor negativo, contrato que termina
  antes de começar);
- **contratos aparecem com meses de atraso**, então uma carga só do dia anterior quase sempre
  vem vazia;
- o cadastro de fornecedores **muda com o tempo** (razão social, porte, endereço), e sem
  histórico não dá para saber como a empresa era na data da compra.

Este projeto resolve isso com um pipeline batch **semanal, incremental e idempotente**, que
responde perguntas como:

| # | Pergunta | Onde responde |
| --- | --- | --- |
| 1 | Quais órgãos mais gastam, por mês? | `fato_compras` + `dim_orgao` |
| 2 | Quais fornecedores receberam mais em contratos? | `fato_contratos` + `dim_fornecedor` |
| 3 | Quais itens são mais comprados, em quantidade e valor? | `fato_compras` + `dim_item` |
| 4 | Como o gasto evolui mês a mês? | `fato_compras` + `dim_data` |
| 5 | Quais modalidades (pregão, dispensa…) concentram o volume? | `fato_compras` + `dim_modalidade` |

---

## 📖 Glossário de bolso

| Termo | O que é |
| --- | --- |
| **UASG** | Unidade administrativa que faz a compra. É o "órgão" no nível mais fino |
| **CATMAT / CATSER** | Catálogos oficiais de materiais e serviços; identificam o item comprado |
| **PNCP** | Portal Nacional de Contratações Públicas, a fonte das compras pela Lei 14.133 |
| **Legado** | Sistema das compras pela Lei 8.666, com dados até ~2023 |
| **Modalidade** | Forma da compra: pregão, concorrência, dispensa, inexigibilidade… |
| **Medalhão** | Organização em camadas: Bronze (bruto), Silver (limpo) e Gold (modelo de análise) |
| **Landing** | Pasta no UC Volume onde o JSON da API chega antes da Bronze |
| **Janela** | Um dia de dados da fonte. O run semanal processa as janelas desde o último run |
| **Watermark** | Marca da última janela processada com sucesso; é dela que o próximo run continua |
| **Fan-out** | Uma chamada por órgão, modalidade ou CNPJ, quando a API exige esse filtro |
| **Quarentena** | Tabela onde ficam os registros reprovados, com a regra e o motivo |
| **Surrogate key (sk)** | Chave numérica da dimensão. `-1` é o membro "desconhecido" |
| **SCD tipo 2** | Dimensão que guarda o histórico: cada mudança cadastral vira uma nova versão |
| **Idempotente** | Rodar de novo a mesma janela dá o mesmo resultado, sem duplicar nada |

---

## 💼 Vantagens

| Sem o lakehouse | Com o lakehouse | Ganho |
| --- | --- | --- |
| Baixar e juntar JSON de duas APIs na mão | Um job faz tudo: ingestão, pipeline declarativo e qualidade | Zero trabalho manual |
| Campos diferentes para 14.133 e 8.666 | Schema único na Silver, com prioridade para o PNCP | Uma consulta cobre as duas leis |
| Registro ruim some ou contamina o total | Quarentena com regra e motivo; reconciliação Silver ↔ Gold | Nada é descartado em silêncio |
| Contrato atrasado nunca entra | Varredura de 365 dias por órgão, uma vez por semana | Contratos tardios são capturados |
| Fornecedor só com o cadastro atual | SCD tipo 2 com consulta pela data do evento | Análise histórica correta |
| Falha no meio = recomeçar do zero | Retomada da última página e janelas idempotentes | Reexecução segura |
| Deploy manual | Asset Bundles + GitHub Actions (dev no merge, prod na tag) | Ambientes reproduzíveis |

---

## 🏗️ Arquitetura

O projeto foi feito em duas etapas: **(1)** o pipeline completo com tasks Python, que provou as
regras de negócio e fez a carga histórica; **(2)** a migração da Bronze, da Silver e da Gold para
um pipeline declarativo do Databricks, sem mudar os resultados. As duas rodaram lado a lado sobre
o mesmo landing até a comparação bater; a etapa 1 foi removida em 02/12/2026 (versão `v0.2.0`).

Esta seção mostra primeiro a arquitetura de antes, depois a atual e, em seguida, por que a troca
foi feita, o que se ganhou, o que se perdeu e como ela foi validada.

### Antes: tasks Python (etapa 1)

![Arquitetura antes da migração: fontes de dados → ingestão local (compras-ingest) → landing → Bronze → Silver → Gold em tasks Python → dashboard, consultas e alerta, orquestrado pelo Lakeflow Jobs](docs/arquitetura/etapa1-tasks-python.png)

O pipeline da imagem é lido da esquerda para a direita, em seis etapas, todas orquestradas pelo
**Lakeflow Jobs**:

1. **Fontes de dados.** A **API de Dados Abertos do Compras.gov.br**, um endpoint por módulo: PNCP
   (Lei 14.133), Legado (Lei 8.666), contratos, fornecedores e os cadastros de UASG, CATMAT e
   CATSER. Ao lado, a **API do PNCP**, que devolve o código do catálogo dos itens do PNCP, e os
   **CSVs do portal**, para a carga histórica.
2. **Camada de ingestão · compras-ingest.** O Free Edition limita a saída do workspace para a
   internet, então a ingestão rodava fora do Databricks: o `scripts/ingestao_semanal.ps1`, agendado
   no Windows para segunda às 7h, chamava `compras-ingest`, que baixava a API com paginação, retry e
   watermark, gravava o JSON no Volume do landing e, se tudo desse certo, **disparava o job**.
3. **Landing e Bronze · Raw + Controle.** O landing ficava no mesmo catálogo das tabelas
   (`dev_compras` ou `prd_compras`). A task `bronze` gravava uma tabela por entidade, com uma coluna
   string por campo da fonte e o `run_id`. O **Controle** (`chaves_carregadas`) dizia quais janelas
   já estavam carregadas, e cada uma era regravada por `replaceWhere` em `data_referencia` e
   `endpoint`.
4. **Silver · Cleaned + Quarentena.** A task `silver` lia só a Bronze do próprio `run_id`, juntava
   as duas leis num schema único, deduplicava e fazia `MERGE` por chave. Os registros reprovados
   iam para a **Quarentena** dentro da própria task.
5. **Gold · Enriched + Reconciliação.** A task `gold` montava as dimensões (`dim_fornecedor` SCD 2)
   e as fatos em PySpark, numa staging `_stg_*`. A **Reconciliação** (DQ-13/14/15) era conferida em
   código antes da publicação por `replaceWhere` nas partições `ano_mes` afetadas.
6. **Consumo.** O **Dashboard** AI/BI e as **Consultas** q1 a q7 leem a Gold. O **Alerta** lê só o
   `dq_resultados` e dispara com avisos e falhas novos; a quarentena não entra nele.

**Lakeflow Jobs · orquestração.** O `compras-semanal` (toda segunda às 06:00, pausado quando a
ingestão rodava fora) e o `compras-backfill` (carga histórica em blocos) rodavam as mesmas tasks
Python do wheel `compras`, com 2 retries cada; o `run_id` do job ligava a Bronze, a Silver e a Gold:

```
planejar → ingestao → bronze → silver → gold → qualidade → otimizar
```

### Depois: pipeline declarativo (etapa 2, a atual)

![Arquitetura atual: fontes de dados → landing → Bronze → Silver → Gold no pipeline declarativo → dashboard, consultas e alerta, orquestrado pelo Lakeflow Jobs](docs/arquitetura/etapa2-pipeline-sdp.png)

O pipeline da imagem também é lido da esquerda para a direita, em seis etapas, todas orquestradas
pelo **Lakeflow Jobs**:

1. **Fontes de dados.** As mesmas da etapa 1: a **API de Dados Abertos do Compras.gov.br**, a
   **API do PNCP** e os **CSVs do portal**.
2. **Camada de ingestão · Landing.** A ingestão passou para dentro do job: a task `ingestao` roda o
   mesmo `compras.ingestion` e grava o JSON no Volume `prd_compras.landing.raw`, que guarda todo o
   histórico desde o backfill. O landing saiu do catálogo das tabelas; o dev lê o landing de prod e
   não baixa nada.
3. **Bronze · Raw + DQ-01.** O **Auto Loader** leva para seis streaming tables só os arquivos novos
   ou regravados do landing, com `payload` e `payload_v` (VARIANT). O **DQ-01** confere os campos
   de origem de cada endpoint e interrompe o pipeline se faltarem.
4. **Silver · Cleaned + Quarentena.** O mesmo mapeamento 8.666 × 14.133, gerado de
   `compras.silver.schemas`, e a versão vencedora de cada registro por **`AUTO CDC`**
   (PNCP > Legado > CSV, a mais recente). Depois do pipeline, a task `qualidade` grava na
   **Quarentena** os registros reprovados (DQ-02 a DQ-08, DQ-10 e DQ-11).
5. **Gold · Enriched + Reconciliação.** Dimensões, `dim_fornecedor` SCD 2 e fatos em
   **materialized views**. A **Reconciliação** (DQ-13/14/15) virou expectation `FAIL UPDATE` em
   `quality._checagem_fato_*`: divergência = nada publicado.
6. **Consumo.** O **Dashboard** AI/BI e as **Consultas** q1 a q7 leem a Gold. O **Alerta** lê só o
   `dq_resultados` e dispara com avisos e falhas novos; a quarentena não entra nele.

**Lakeflow Jobs · orquestração.** Um job só, o `compras-medalhao-sdp`, sem agendamento: roda sob
demanda (`databricks bundle run compras_medalhao_sdp -t prod`), e a carga histórica é o mesmo job
com `modo=historico`:

```
planejar → ingestao → medalhao → qualidade → testes_de_qualidade → otimizar
```

![Job compras-medalhao-sdp com as 6 tasks concluídas, na tela Runs do Lakeflow Jobs](docs/arquitetura/job-compras-medalhao-sdp.png)

![Grafo do pipeline compras-medalhao: landing → Bronze → checagem de origem (_avaliado_*) → Silver → dimensões e fatos da Gold, com a quarentena da fato_compras](docs/arquitetura/grafo_pipeline_compras_publicas.png)

### Silver

| Tabela | Linhas | O que resolve |
| --- | --- | --- |
| `silver_itens_compra` | 2.674.753 | Itens das duas leis num schema único; o código do catálogo que o PNCP deixou de trazer (mai/2026) vem da API do PNCP; unitário ou total completado pelo outro; números em JSON, científico (`4.96E10`) e BR (`1.234,56`) |
| `silver_catalogo` | 349.790 | CATMAT e CATSER na versão mais recente, com grupo, classe e PDM |
| `silver_licitacoes` | 329.110 | Licitações e compras diretas da 14.133 (PNCP) e da 8.666 (Legado), com a mesma compra baixada várias vezes resolvida por `AUTO CDC` (PNCP > Legado > CSV, a mais recente); datas em 5 formatos |
| `silver_contratos` | 136.120 | Vigência, valores, órgão, fornecedor e compra de origem; UASG com 6 dígitos |
| `silver_fornecedores` | 39.102 | CNPJ só dígitos, CPF mascarado (`***.ddd.ddd-**`), estrangeiro com os dígitos trocados por `#` |
| `silver_orgaos` | 22.259 | UASG sem zeros à esquerda e sem os dados do órgão, completada pelo endpoint de órgãos |

Vazio vira nulo em todas as tabelas, e nada é apagado: a exclusão na fonte fica em `excluido`.

### Gold

| Tabela | Grão | Linhas | Observações |
| --- | --- | --- | --- |
| `fato_compras` | 1 item de 1 licitação ou compra direta | 2.627.175 | Quantidade, valor unitário e total (homologado ou estimado, `valor_eh_estimado`), partição `ano_mes` da publicação |
| `fato_contratos` | 1 contrato | 136.120 | Valor global, parcelas, acumulado e prazo; **nunca somar com `fato_compras`** |
| `dim_fornecedor` | versão do cadastro do fornecedor | 133.467 | **SCD tipo 2** (razão social, porte, UF, município, situação); fornecedor visto antes do cadastro entra como `inferido` |
| `dim_item` | CATMAT/CATSER | 349.791 | SCD tipo 1, com grupo, classe e PDM |
| `dim_orgao` | UASG | 22.260 | SCD tipo 1, com órgão e órgão superior |
| `dim_data` | dia | 9.497 | Gerada, de 2010 a 2035 |
| `dim_modalidade` | regime:código | 30 | Regimes 8.666 e 14.133; Dispensa, Inexigibilidade e Inaplicabilidade são `sem_licitacao` |

Números do backfill completo em prod (02/12/2026). Toda dimensão tem um membro desconhecido
(`sk = -1`), contado nas linhas acima. Toda linha da Gold é rastreável até o arquivo de origem por
`arquivo_origem` e `run_id` (`sql/rastreabilidade.sql`).

### Lado a lado

| | Antes (tasks Python) | Depois (pipeline declarativo) |
| --- | --- | --- |
| Jobs | `compras-semanal` (segunda 06:00) e `compras-backfill` | `compras-medalhao-sdp` (sob demanda; carga histórica com `modo=historico`) |
| Bronze → Gold | tasks `bronze`, `silver` e `gold` em PySpark | pipeline `compras-medalhao` (Lakeflow Spark Declarative Pipelines), serverless com Photon |
| Bronze | uma coluna string por campo da fonte; janelas carregadas controladas à mão | Auto Loader com checkpoint; `payload` + `payload_v` (VARIANT) |
| Silver | dedup + `MERGE` escrito à mão, ligado ao `run_id` do job | `AUTO CDC` por chave natural e `SEQUENCE BY` |
| Gold | fato em staging `_stg_*`, reconciliação em código, `replaceWhere` por `ano_mes` | materialized views; reconciliação como expectations `FAIL UPDATE` |
| Otimização | OPTIMIZE + Z-ORDER + VACUUM em todas as camadas | Bronze, Silver e Gold mantidas pelo pipeline (clustering líquido); OPTIMIZE só nas tabelas fora dele |
| Catálogos | `dev_compras` / `prd_compras`, landing e tabelas juntos | `dev_compras_sdp` / `prd_compras_sdp`; landing em `prd_compras.landing` |
| Bronze → Gold sobre o landing de jun a nov/2026 | ~4h45 (Bronze 4h36, Silver 4 min, Gold 2 min) | **32 min** |

### Por que trocar

Na etapa 1, as tasks diziam **como** processar: quais janelas ler, em que ordem gravar, como
fazer o `replaceWhere` e como retomar depois de uma falha. Esse código de controle crescia a cada
caso novo e falhou justamente no caso mais pesado, o último bloco do backfill (novembro de 2026):

- a Bronze relia todas as janelas pedidas a cada retry; só a janela de fornecedores de 30/11
  tinha ~30 mil arquivos, e a task estourou o timeout de 1h30 três vezes seguidas;
- como a Silver só lia a Bronze do próprio `run_id`, não bastava disparar outro run: foi preciso
  corrigir o código, publicar e reparar o mesmo run;
- o reparo rodou a task `otimizar` com os parâmetros padrão do job, e não com os do run original.

No Lakeflow Spark Declarative Pipelines (SDP), cada tabela é declarada pelo **que** deve conter
(`CREATE OR REFRESH STREAMING TABLE … AS SELECT …`); o pipeline monta o grafo Bronze → Silver →
Gold, executa na ordem certa e guarda o estado do processamento. A regra de negócio não muda: o
mapeamento das duas leis continua em `compras.silver.schemas`.

### Ganhos

| Na etapa 1 (tasks Python) | No pipeline declarativo |
| --- | --- |
| A Bronze controlava à mão quais janelas já carregou, e um retry relia tudo o que foi pedido | O **Auto Loader** guarda um checkpoint dos arquivos lidos e processa só os novos ou regravados, em qualquer retry ou run seguinte |
| Uma falha exigia reparar o mesmo run, porque a Silver dependia do `run_id` | O estado fica no pipeline, não no run: a execução seguinte continua de onde a anterior parou |
| A versão vencedora de cada registro (PNCP > Legado > CSV, a mais recente) era um `MERGE` escrito à mão | **`AUTO CDC`** com a chave natural e o `SEQUENCE BY` |
| DQ-13/14/15 rodavam em staging antes do `replaceWhere`, com código próprio | **Expectations** `FAIL UPDATE`: divergência na reconciliação impede a publicação da fato |
| Dimensões e fatos recalculadas por partição, com a lógica de quais meses mudaram | **Materialized views** com atualização incremental quando possível |
| ~4h45 da Bronze à Gold no último bloco do backfill | 32 min para o landing inteiro, com o mesmo resultado |

**Benefícios que vêm junto, sem código adicional:** linhagem entre as tabelas no Unity Catalog;
log de eventos do pipeline com métricas, resultado de cada expectation e o primeiro erro de cada
falha; compute serverless com Photon e otimização das tabelas geridos pela plataforma; e um job
só, em vez de dois (semanal e backfill), com a carga histórica pelo parâmetro `modo=historico`.

### Pontos negativos

- **Não é menos código, é outro código.** A Bronze, a Silver e a Gold em Python somavam ~2.000
  linhas; o pipeline tem ~1.400 linhas de SQL e PySpark, mais ~420 do gerador da avaliação da
  Silver e ~430 da qualidade pós-pipeline. O ganho está no tipo de código: sai o controle
  (janelas, `run_id`, `MERGE`, staging, `replaceWhere`), fica a regra de negócio.
- **Menos controle fino:** não dá para escolher exatamente quais partições reprocessar; uma
  mudança de regra pode exigir *full refresh* do pipeline.
- **Depuração diferente:** em vez do log de cada task, o log de eventos do pipeline.
- **Teste local mais trabalhoso:** o pipeline não roda fora do Databricks; os testes com Spark
  usam um executor próprio (`tests/fixtures/sdp_local.py`) que lê os mesmos arquivos SQL e imita o
  pipeline, e que precisa acompanhar cada recurso novo usado nele.
- **Dependência da plataforma:** a sintaxe (`STREAMING TABLE`, `AUTO CDC`, expectations) é a do
  Databricks.
- **Uma regra mudou de semântica:** o membro `inferido` da `dim_fornecedor` passou a ser decidido
  pelo run de ingestão, e não pelo run de processamento. Na carga em blocos isso gerou versões
  `inferido` a mais (sem efeito nas fatos); no run normal, em que baixar e processar acontecem
  juntos, os dois se comportam igual.

**O que fica fora do pipeline, de propósito:** a ingestão da API, que tem paginação, retomada da
última página, fan-out por órgão, modalidade e CNPJ e tratamento de erros passageiros (`HTTP 400`
e `429`), e por isso continua imperativa; e a task de qualidade pós-pipeline, que grava em tabelas
que o pipeline não controla (quarentena, `dq_resultados` e watermark).

### Como a troca foi validada

**Em dev** (landing de nov/2025 a mai/2026): `fato_compras`, Silver de licitações, itens e
fornecedores e `dim_fornecedor` idênticas ao job Python nas chaves comuns. Em órgãos e catálogo, só
`data_atualizacao` diferia: no job Python ela foi gravada só com a data pelo primeiro run do
backfill e nunca regravada; o pipeline grava data e hora.

**Em prod** (landing completo, com contratos, em 02/12/2026): Silver de catálogo, licitações,
itens, contratos e fornecedores, `fato_compras` (2.627.175 itens idênticos em valor, quantidade e
em todas as chaves), `fato_contratos`, as demais dimensões e a quarentena aberta iguais ao job
Python. As diferenças que sobraram não mudam nenhum número das fatos: 7 órgãos em que o job Python
guardava uma versão antiga, com o nome do órgão vazio, e as versões `inferido` a mais na
`dim_fornecedor` descritas acima.

**Roteiro da troca:**

1. Terminar o backfill no job Python: os blocos de junho a outubro de 2026 só com a ingestão e o
   último bloco (novembro, com contratos e fornecedores) com o job inteiro.
2. `databricks bundle deploy -t prod`, que cria o pipeline e o job no catálogo `prd_compras_sdp`.
   O pipeline exige o catálogo existente: na primeira vez, `CREATE CATALOG IF NOT EXISTS` antes do
   deploy e um run só do `planejar` (`"only": ["planejar"]`) para criar os schemas.
3. Copiar o histórico de `dq_resultados`, da quarentena e do watermark para o catálogo novo.
4. Rodar o `compras-medalhao-sdp` sobre o landing inteiro e comparar camada a camada.
5. Com a comparação batendo, trocar o catálogo do dashboard e do alerta.
6. Remover a etapa 1 (jobs, tasks Python de Bronze, Silver e Gold e as tabelas de `prd_compras`),
   mantendo o Volume `prd_compras.landing`; a ingestão passa a ser feita pelo próprio
   `compras-medalhao-sdp`.

---

## 📁 Estrutura

```
src/compras/
  ingestion/    cliente da API, registro de endpoints, landing, watermark, CLI
  bronze/       espelho das tabelas de controle do landing em Delta e watermark
  silver/       schema canônico 8.666/14.133 e regras de linha, usados pelo pipeline
  quality/      quarentena, dq_resultados, reconciliação, atualidade e volume
  maintenance/  OPTIMIZE / VACUUM fora do pipeline e benchmark de consultas
  consultas/    as 7 consultas de negócio + extras, empacotadas no wheel
  tasks/        entrypoints das tasks do job (compras-task <etapa>)
src/pipeline/   pipeline declarativo (Lakeflow): bronze/, silver/, gold/
src/testes/     testes de qualidade da Silver e da Gold (task SQL do job)
resources/      job, pipeline, benchmark, dashboard e alerta (Asset Bundle)
sql/            métricas deste README, alerta de qualidade, rastreabilidade
docs/           dicionário de dados e arquitetura/ (diagramas de antes e depois, print do job e grafo do pipeline)
scripts/        ingestão local (alternativa de emergência) e run_sql.py
tests/          unit (sem Spark) e spark (Delta local), com fixtures versionadas
.github/        CI (lint, testes, build) e deploy (dev no merge, prod na tag)
```

---

## 🚀 Como executar

### Pré-requisitos

- [uv](https://docs.astral.sh/uv/), que instala o Python 3.12 sozinho;
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) e um workspace do
  Free Edition;
- Java 17, só para os testes com Spark na sua máquina.

### Passo a passo

1. **Instale as dependências**
   ```bash
   uv sync                    # desenvolvimento
   uv sync --extra spark      # + PySpark/Delta para os testes com Spark
   ```
2. **Autentique no workspace**
   ```bash
   databricks auth login --host <url-do-workspace>
   ```
3. **Valide e publique o bundle**
   ```bash
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   ```
4. **Rode o job** (sob demanda; ele não tem agendamento)
   ```bash
   databricks bundle run compras_medalhao_sdp -t prod
   ```
   Em `-t dev` o job lê o landing de prod e não baixa nada (`ingestao_no_job = false`).
5. **Carga histórica, se quiser** (inclui os endpoints anuais do Legado), em blocos e em ordem
   cronológica, com `modo=historico`. Só o último bloco inclui `contratos`: a varredura de
   contratos cobre 365 dias de uma vez e consulta o cadastro de todos os fornecedores deles
   (~30 mil CNPJs). As entidades vão separadas por `+`, porque o `--params` já usa a vírgula
   ```bash
   databricks bundle run compras_medalhao_sdp -t prod \
       --params modo=historico,data_inicio=2025-10-01,data_fim=2025-10-31,entidades=orgaos+catalogo+licitacoes+itens_compra+fornecedores
   ```

Toda a execução acontece no Databricks: ingestão, pipeline, qualidade e manutenção. As tasks têm
retries e o job manda e-mail em caso de falha.


---

## ✅ Testes

| O que | Comando | Esperado |
| --- | --- | --- |
| Lint e formatação | `uv run ruff check . && uv run ruff format --check .` | sem erros |
| Unitários (sem Spark) | `uv run pytest -m "not spark"` | 90 passando (inclui o contrato dos SQL do pipeline) |
| Pipeline em Delta local | `uv run pytest -m spark` | 9 passando: 8 do pipeline declarativo (`test_pipeline_sdp.py`, os mesmos SQL pelo executor `tests/fixtures/sdp_local.py`) e 1 de manutenção |
| API real (opt-in) | `uv run pytest -m live -o addopts=""` | chama a API de verdade |

O CI roda lint, unitários, testes com Spark (Ubuntu + Java 17) e build a cada PR. No Windows, o
Spark local também precisa do `winutils.exe` (`HADOOP_HOME`).

---

## 🛡️ Qualidade de dados

Nenhum dado inválido é descartado em silêncio. Cada regra tem uma de três severidades:

| Severidade | Efeito |
| --- | --- |
| **Crítica** | Interrompe a etapa e nada é publicado na Gold. As expectations `FAIL UPDATE` impedem a atualização da fato |
| **Quarentena** | O registro vai para `quarentena_<entidade>`, numa linha com todas as regras violadas, e é marcado `resolvido = true` quando chega corrigido |
| **Aviso** | O pipeline segue; o resultado aparece em `dq_resultados`, no dashboard e no alerta SQL |

"DQ" vem de *data quality*. O código de cada regra é o valor gravado na coluna `regra` de
`quality.dq_resultados` e na coluna `regra_violada` das tabelas de quarentena. O catálogo fica em
`src/compras/quality/results.py`.

| Código | O que verifica | Etapa | Severidade |
| --- | --- | --- | --- |
| DQ-01 | As colunas de origem esperadas existem e vêm preenchidas em cada endpoint | Bronze → Silver | Crítica |
| DQ-02 | Campos obrigatórios (chave e data do evento) não nulos | Bronze → Silver | Quarentena |
| DQ-03 | CNPJ com 14 dígitos e dígito verificador válido (fornecedor estrangeiro passa, com `sk_fornecedor = -1`) | Bronze → Silver | Quarentena |
| DQ-04 | Valores numéricos, maiores ou iguais a zero e até R$ 50 bilhões (acima disso é erro de digitação na fonte) | Bronze → Silver | Quarentena |
| DQ-05 | Quantidade do item maior que zero | Bronze → Silver | Quarentena |
| DQ-06 | Data válida e, para datas de evento, não futura | Bronze → Silver | Quarentena |
| DQ-07 | Fim da vigência do contrato maior ou igual ao início | Bronze → Silver | Quarentena |
| DQ-08 | Contrato com órgão ou unidade gestora identificada | Bronze → Silver | Quarentena |
| DQ-09 | Chave natural única na Silver depois do `AUTO CDC` | Silver | Crítica |
| DQ-10 | Compra ligada a uma UASG existente em `dim_orgao` | Silver → Gold | Quarentena |
| DQ-11 | Item ligado a uma compra existente | Silver → Gold | Quarentena |
| DQ-12 | Contrato com fornecedor identificado | Silver → Gold | Aviso |
| DQ-13 | Nenhuma surrogate key nula na fato | Gold | Crítica |
| DQ-14 | Soma dos valores na Gold = soma na Silver − rejeitadas, por `ano_mes` (tolerância de R$ 0,01) | Gold | Crítica |
| DQ-15 | Linhas na Silver = linhas na Gold + rejeitadas, por `ano_mes` | Gold | Crítica |
| DQ-16 | Última carga com sucesso há menos de 24 h | Ingestão | Aviso |
| DQ-17 | Volume da janela dentro de ±30% da média das 28 janelas anteriores | Ingestão | Aviso |
| DQ-18 | No máximo 2% de registros rejeitados por entidade e janela | Silver | Aviso |
| SCHEMA-NOVA-COLUNA | Coluna nova apareceu na fonte | Landing → Bronze | Aviso |
| DIM-DESCONHECIDO | Linhas da fato ligadas ao membro desconhecido (sk = -1) | Gold | Aviso |

O alerta SQL (`resources/compras.alert.yml`, com a consulta de `sql/alerta_qualidade.sql`) é
criado pelo bundle. Ele compara o último run com o
anterior e só dispara por aviso ou falha **novos**, ou por atraso da ingestão (DQ-16). Os
avisos que se repetem toda semana não geram e-mail de novo.

---

## 📊 Consultas e dashboard

**Consultas de negócio** (`src/compras/consultas/`), uma por pergunta:

| Arquivo | Pergunta |
| --- | --- |
| `q1_gasto_orgao_mes.sql` | Quais órgãos têm os maiores gastos, por ano e mês? |
| `q2_fornecedores_contratos.sql` | Quais fornecedores receberam os maiores valores em contratos? |
| `q3_itens_mais_comprados.sql` | Quais itens são mais comprados, em quantidade e valor? |
| `q4_evolucao_mensal.sql` | Como os gastos evoluíram mês a mês? |
| `q5_modalidades.sql` | Quais modalidades concentram mais volume? |
| `q6_economia_disputa.sql` | Quanto o pregão e a concorrência economizam em relação ao estimado, e quantos itens já têm resultado? |
| `q7_preco_por_item.sql` | Quais compras pagaram mais que o dobro do preço mediano do mesmo material (mesmo código e unidade, 3+ órgãos)? |
| `extra_mpe_concentracao_economia.sql` | Participação de micro e pequenas empresas, fornecedores que concentram mais de 30% de um órgão e economia entre valor estimado e homologado |

**Dashboard** "Compras Públicas Federais" (`resources/compras.lvdash.json`), publicado pelo
bundle:

| Página | O que mostra |
| --- | --- |
| **Onde o dinheiro vai** | Valor, compras e itens; gasto por grupo e classe do catálogo; órgãos com maior gasto; evolução mensal por modalidade; fornecedores com maior valor contratado |
| **Economia na disputa** | Pregão e concorrência: economia (1 − homologado ÷ estimado) nos itens com resultado, sempre ao lado da cobertura (% de itens com resultado); por modalidade, por mês e por órgão |
| **Preço por item** | Materiais de mesmo código e unidade comprados por 3+ órgãos: compras acima de 2× a mediana e quanto se pagou acima dela |
| **Qualidade** | Atualidade da ingestão; quarentena aberta por regra; resultados das regras nos últimos 30 dias |

As três páginas de negócio têm filtros de mês, órgão, modalidade e grupo do catálogo e mostram
só a esfera federal.

**Onde o dinheiro vai**

https://github.com/user-attachments/assets/07ec1399-18fa-48fa-925b-898893b73357

**Economia na disputa**

https://github.com/user-attachments/assets/523d82bb-e80a-4efb-b722-a9e8416bdeae

**Preço por item**

https://github.com/user-attachments/assets/84264192-261c-4daf-aa97-252d4727b4fc

**Qualidade**

https://github.com/user-attachments/assets/54bdd04d-36c4-467c-8270-ff34686358b6

**Benchmark:** medição padronizada de desempenho, feita sempre do mesmo jeito para que
resultados de momentos diferentes possam ser comparados. O job `compras-benchmark` roda as 7
consultas sobre a Gold do pipeline; cada consulta roda 3 vezes, e a mediana fica em
`quality.benchmark_consultas`:

```
databricks bundle run compras_benchmark -t prod --params rotulo=<nome da medição>
```

Na etapa 1, o benchmark mediu as consultas antes e depois do OPTIMIZE/Z-ORDER.

**Resultado** (prod, 02/12/2026, após o backfill completo; mediana em segundos):

| Consulta | Antes do OPTIMIZE | Depois do OPTIMIZE | Ganho |
| --- | ---: | ---: | ---: |
| `q1_gasto_orgao_mes` | 2,49 | 1,47 | 41% |
| `q2_fornecedores_contratos` | 1,68 | 1,05 | 38% |
| `q3_itens_mais_comprados` | 3,61 | 2,94 | 18% |
| `q4_evolucao_mensal` | 1,17 | 0,98 | 17% |
| `q5_modalidades` | 1,14 | 0,98 | 14% |
| `q6_economia_disputa` | 1,01 | 0,86 | 15% |
| `q7_preco_por_item` | 3,01 | 2,27 | 25% |

---

## 📏 Métricas

Números **medidos pelo pipeline**.

**Execução real de teste** (API real, dados do dia 29/10/2026, Bronze → Gold em ~3 min):

| Métrica | Valor |
| --- | --- |
| Licitações | 1.611 |
| Itens na Silver | 13.149 |
| Linhas na `fato_compras` | 13.070 |
| UASGs na `dim_orgao` | 22.240 |
| Fornecedores | 624 |
| Reconciliação Silver ↔ Gold (DQ-13/14/15) | ok |

**Varredura semanal de contratos** (365 dias por órgão federal): 136.621 contratos em 1.299
requisições e 13,7 min por semana. Buscar uma janela por dia levaria ~34 min por dia.

**Após o backfill completo** (gerado por [`sql/metricas_readme.sql`](sql/metricas_readme.sql)):

| Métrica | Valor |
| --- | --- |
| Linhas na Bronze | licitações 354.995 · itens 5.581.869 · contratos 162.484 · fornecedores 48.447 |
| Linhas na Silver | licitações 329.110 · itens 2.674.753 · contratos 136.120 · fornecedores 39.102 |
| Linhas na Gold | `fato_compras` 2.627.175 · `fato_contratos` 136.120 |
| Quarentena aberta | licitações 24.141 · itens 48.249 · contratos 25 · fornecedores 0 |
| Licitações / contratos / fornecedores / itens | 308.709 / 136.120 / 109.092 / 2.627.175 |
| % rejeitados por entidade e regra | licitações 6,78% (DQ-02) e 0,02% (DQ-04); itens 0,03% (DQ-05), 0,002% (DQ-04) e 0,0002% (DQ-03); contratos 0,008% (DQ-03), 0,005% (DQ-04) e 0,004% (DQ-07); fornecedores, órgãos e catálogo 0% |
| Tempo da ingestão (mediana dos últimos 7 runs) | 4,6 h (blocos mensais do backfill) |
| Tempo das consultas antes/depois da otimização | de 1,0–3,6 s para 0,9–2,9 s (14% a 41% mais rápidas; ver o benchmark) |
| Volume (GB) por camada | Bronze 1,236 · Silver 0,458 · Gold 0,121 · quarentena 0,015 |
| Fornecedores com mudança cadastral (SCD2) | 9.345 |
