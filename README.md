# 🏛️ Lakehouse de Compras Públicas Federais

**Dados abertos do governo, do JSON bruto ao star schema confiável, toda semana, sem intervenção.**

> **Stack:** Python 3.12 · PySpark · Lakeflow Spark Declarative Pipelines · Delta Lake ·
> Databricks Free Edition (serverless) · Unity Catalog · Asset Bundles · GitHub Actions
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

![Arquitetura do Lakehouse de Compras Públicas Federais](docs/arquitetura.svg)

O job `compras-medalhao-sdp` roda as tasks
`planejar → ingestao → medalhao → qualidade → testes_de_qualidade → otimizar`. Ele está sem
agendamento e roda sob demanda (`databricks bundle run compras_medalhao_sdp -t prod`):

1. **planejar** calcula as janelas: os dias desde o último run até ontem e, para cada um deles,
   os mesmos dias 14, 30, 60 e 90 dias antes. A fonte publica os itens com cerca de duas
   semanas de atraso e o resultado do pregão com semanas ou meses; por isso essas janelas
   antigas são baixadas de novo, mesmo já tendo sido baixadas (vazias ou incompletas).
2. **ingestao** baixa da API para o landing. Contratos usam uma varredura de 365 dias por órgão
   federal; órgãos e catálogo são recarregados por inteiro. Os itens do PNCP chegam sem o código
   do catálogo, que é buscado na API do PNCP, uma chamada por compra.
3. **medalhao** atualiza o pipeline declarativo `compras-medalhao` (Lakeflow): o Auto Loader
   leva para a Bronze só os arquivos novos ou regravados do landing, a Silver escolhe a versão
   vencedora de cada registro por `AUTO CDC` e a Gold recalcula dimensões e fatos, publicadas só
   se a reconciliação (DQ-13/14/15) passar.
4. **qualidade** grava a quarentena, `dq_resultados`, as regras de atualidade e volume e o
   watermark; **testes_de_qualidade** confere os invariantes da Silver e da Gold; **otimizar**
   faz OPTIMIZE e VACUUM das tabelas gravadas fora do pipeline.

### Modelo Gold

| Tabela | Grão | Observações |
| --- | --- | --- |
| `fato_compras` | 1 item de 1 licitação ou compra direta | quantidade, valor unitário e total (homologado ou estimado), partição `ano_mes` |
| `fato_contratos` | 1 contrato | valor global, parcelas, acumulado, prazo; **nunca somar com `fato_compras`** |
| `dim_fornecedor` | CNPJ / CPF mascarado | **SCD tipo 2** (razão social, porte, UF, município, situação) |
| `dim_orgao` | UASG | SCD tipo 1, com órgão e órgão superior |
| `dim_item` | CATMAT/CATSER | SCD tipo 1 |
| `dim_modalidade` | regime:código | regimes 8.666 e 14.133 |
| `dim_data` | dia | gerada, de 2010 a 2035 |

Toda dimensão tem um membro desconhecido (`sk = -1`). Toda linha da Gold é rastreável até o
arquivo de origem por `arquivo_origem` e `run_id` (`sql/rastreabilidade.sql`).

---

## 🔀 Do job Python ao pipeline declarativo

O projeto foi feito em duas etapas: **(1)** o pipeline completo com tasks Python e o backfill;
**(2)** a migração para as ferramentas nativas do Databricks, sem mudar os resultados. As duas
rodaram lado a lado até a comparação bater; hoje só a etapa 2 está em produção:

| | Etapa 1 (removida) | Etapa 2 (em produção) |
| --- | --- | --- |
| Job | `compras-semanal` / `compras-backfill` | `compras-medalhao-sdp` |
| Bronze → Gold | tasks Python (`compras-task bronze/silver/gold`) | pipeline `compras-medalhao` (Lakeflow Spark Declarative Pipelines) |
| Catálogo | `prd_compras` | `${var.catalog_sdp}` (`dev_compras_sdp` / `prd_compras_sdp`) |
| Landing | `prd_compras.landing` | o mesmo Volume (`${var.landing_sdp}`), mantido com todo o histórico |

O pipeline (`src/pipeline/`, `resources/compras_medalhao.pipeline.yml`):

- **Bronze** (SQL): Auto Loader lê as páginas novas ou regravadas do landing; um registro por
  linha, com `payload` e `payload_v` (VARIANT);
- **Silver** (PySpark + SQL): o mesmo mapeamento 8.666 × 14.133 e as mesmas regras DQ-01 a DQ-08,
  geradas de `compras.silver.schemas`; a versão vencedora de cada registro por `AUTO CDC`;
- **Gold** (SQL): dimensões, `dim_fornecedor` SCD 2 e fatos, com DQ-13/14/15 como expectations
  `FAIL UPDATE` antes das fatos: divergência = nada publicado.

Depois do pipeline, a task `qualidade_sdp` grava quarentena, `dq_resultados`, DQ-16/17 e watermark,
e a task `testes_de_qualidade` (`src/testes/testes.sql`) confere os invariantes com `raise_error`.

### Por que um pipeline declarativo

Na etapa 1, as tasks Python dizem **como** processar: quais janelas ler, em que ordem gravar, como
fazer o `replaceWhere` e como retomar depois de uma falha. No Lakeflow Spark Declarative Pipelines
(SDP), cada tabela é declarada pelo **que** deve conter (`CREATE OR REFRESH STREAMING TABLE … AS
SELECT …`); o pipeline monta o grafo de dependências Bronze → Silver → Gold, executa na ordem
certa e guarda o estado do processamento. A regra de negócio não muda: o mapeamento das duas leis
continua em `compras.silver.schemas`, usado pelos dois caminhos.

| Na etapa 1 (tasks Python) | No pipeline declarativo |
| --- | --- |
| A Bronze controla à mão quais janelas já carregou; no backfill de novembro de 2026, cada retry relia as janelas pedidas e a task estourou o timeout três vezes | O **Auto Loader** guarda um checkpoint dos arquivos lidos e processa só os novos ou regravados, em qualquer retry ou run seguinte |
| A Silver lê da Bronze só as linhas do próprio `run_id`; uma falha exige reparar o mesmo run, e não disparar outro | O estado fica no pipeline, não no run: a execução seguinte continua de onde a anterior parou |
| A versão vencedora de cada registro (PNCP > Legado > CSV, a mais recente) é um `MERGE` escrito à mão | **`AUTO CDC`** com a chave natural e o `SEQUENCE BY` |
| DQ-13/14/15 rodam em staging antes do `replaceWhere`, com código próprio | **Expectations** `FAIL UPDATE`: divergência na reconciliação impede a publicação da fato |
| Dimensões e fatos recalculadas por partição, com a lógica de quais meses mudaram | **Materialized views** com atualização incremental quando possível |

O pipeline também entrega, sem código adicional, a linhagem entre as tabelas no Unity Catalog, o
log de eventos (métricas, resultado de cada expectation e o primeiro erro de cada falha) e o
compute serverless com Photon gerido pela plataforma.

**O que fica fora do pipeline, de propósito:** a ingestão da API, que tem paginação, retomada da
última página, fan-out por órgão, modalidade e CNPJ e tratamento de erros passageiros (`HTTP 400`
e `429`), e por isso continua imperativa; e a task de qualidade pós-pipeline, que grava em tabelas
que o pipeline não controla (quarentena, `dq_resultados` e watermark).

**Custos da troca:** menos controle fino sobre quais partições reprocessar (uma mudança de regra
pode exigir *full refresh*); a depuração passa pelo log de eventos do pipeline em vez do log de
cada task; no Free Edition, um pipeline por vez e nunca junto com outro run
(`RESOURCE_EXHAUSTED`); e a sintaxe (`STREAMING TABLE`, `AUTO CDC`, expectations) é a do
Databricks.

**Por que em duas etapas:** a etapa 1 provou as regras de negócio com código controlado e testado
linha a linha; o pipeline refaz o mesmo resultado com menos código e mais garantias. A
comparação camada a camada entre os dois catálogos foi o que provou que os dois chegavam aos
mesmos números antes de o dashboard trocar de catálogo.

**Resultado da validação em dev** (landing de nov/2025 a mai/2026): `fato_compras`, Silver de
licitações, itens e fornecedores e `dim_fornecedor` idênticas ao job atual nas chaves comuns. Em
órgãos e catálogo, só `data_atualizacao` difere: no job atual ela foi gravada só com a data pelo
primeiro run do backfill (13/11/2026) e nunca regravada; o pipeline grava data e hora, como o
código atual, e a comparação ignora essa coluna.

**Resultado da comparação em prod** (landing completo, com contratos, em 02/12/2026): Silver de
catálogo, licitações, itens, contratos e fornecedores, `fato_compras` (2.627.175 itens idênticos
em valor, quantidade e em todas as chaves), `fato_contratos`, as demais dimensões e a quarentena
aberta iguais ao job Python. O pipeline rodou da Bronze à Gold em 32 minutos. As diferenças que
sobraram não mudam nenhum número das fatos: 7 órgãos em que o job Python guardava uma versão
antiga, com o nome do órgão vazio; e versões `inferido` a mais na `dim_fornecedor`, porque o
pipeline decide o membro inferido pelo run de ingestão (os itens chegaram nos blocos de junho a
outubro e o cadastro só em 30/11), enquanto o job Python decidia pelo run que processou os dados.

**Roteiro da troca:**

1. ✅ Termina o backfill no job atual: os blocos de junho a outubro de 2026 só com a ingestão
   (`databricks bundle run compras_backfill -t prod --only planejar,ingestao --params ...`) e o
   último bloco (novembro, com contratos e fornecedores) com o job inteiro, que processa tudo o
   que ficou no landing.
2. ✅ `databricks bundle deploy -t prod`, que cria o pipeline e o job no catálogo
   `prd_compras_sdp`. O pipeline exige o catálogo existente: na primeira vez,
   `CREATE CATALOG IF NOT EXISTS prd_compras_sdp` antes do deploy e um run só do `planejar`
   (`"only": ["planejar"]`) para criar os schemas.
3. ✅ Cópia do histórico de `dq_resultados`, da quarentena e do watermark de `prd_compras` para
   `prd_compras_sdp`.
4. ✅ Um run do `compras-medalhao-sdp`, que processa o landing inteiro, e a comparação camada a
   camada com `prd_compras`, agora com contratos.
5. ✅ Com a comparação batendo: o dashboard e o alerta passam para o catálogo do pipeline
   (`dataset_catalog: ${var.catalog_sdp}`).
6. ✅ Remoção da etapa 1: os jobs `compras-semanal` e `compras-backfill`, as tasks Python de
   Bronze, Silver e Gold e as tabelas `bronze`, `silver`, `gold`, `quality` e `ctl` de
   `prd_compras`. O Volume `prd_compras.landing`, lido pelo pipeline, é mantido, e a ingestão
   passa a ser feita pelo próprio `compras-medalhao-sdp` (`ingestao_no_job = true` em prod).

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
docs/           dicionário de dados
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

> **Sobre a internet no Free Edition:** o acesso à internet a partir do workspace é limitado a
> domínios confiáveis. Se a API do governo ficar inacessível, existe uma alternativa de
> emergência: `scripts/ingestao_semanal.ps1` baixa os dados numa máquina local, grava no Volume
> e dispara o job (deploy com `--var ingestao_no_job=false`).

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
criado pelo bundle (agendado para segunda às 20:00, hoje pausado). Ele compara o último run com o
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
só a esfera federal (a Gold guarda todas as esferas).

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

Números **medidos pelo pipeline**, nunca estimados.

**Execução real de teste** (API real, janela de 29/10/2026, Bronze → Gold em ~3 min):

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
