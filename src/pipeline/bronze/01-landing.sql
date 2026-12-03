-- Landing → Bronze
-- Cada página baixada pela ingestão chega ao landing como um envelope JSON, com os metadados
-- da chamada (endpoint, fan-out, janela, run) e a resposta da API. A Bronze lê os envelopes
-- novos ou regravados pelo Auto Loader e grava um registro por linha, como recebido: o texto
-- original em payload, o mesmo conteúdo em payload_v (VARIANT, para leitura por campo na
-- Silver) e as colunas de controle. A resposta pode ser uma lista simples (API do PNCP), uma
-- lista em resultado ou um único objeto em resultado; os três formatos viram a mesma lista.
-- A janela vem da pasta data_referencia=<chave>, em que uma chave anual (YYYY) representa o
-- primeiro dia do ano. Os arquivos de controle (_SUCCESS, _controle) ficam de fora. Uma
-- página baixada de novo entra outra vez, com data_ingestao mais recente; a Silver escolhe
-- a versão vencedora de cada registro, e as contagens usam a versão mais recente de cada
-- arquivo. O momento do download de cada página (baixado_em) ordena os runs da ingestão.

---------- bronze_orgaos ----------
CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.bronze_orgaos
COMMENT 'UASGs e órgãos do cadastro do SIASG, um snapshot por carga: um registro por linha, como recebido, com as colunas de controle'
CLUSTER BY (data_referencia, endpoint)
AS WITH envelopes AS (
  SELECT _metadata.file_path                                                     AS arquivo_origem,
         from_json(value, 'struct<meta:struct<endpoint:string,fanout:string,pagina:int,regime_legal:string,sistema_origem:string,tipo_janela:string,data_referencia:string,run_id:string,baixado_em:string>>').meta AS meta,
         get_json_object(value, '$.payload')                                     AS resposta,
         regexp_extract(url_decode(_metadata.file_path), 'data_referencia=([^/]+)/', 1) AS chave
  FROM STREAM read_files(
    '${landing}/orgaos/',
    format => 'text',
    wholeText => true,
    pathGlobFilter => '[!_]*.json',
    recursiveFileLookup => true,
    allowOverwrites => true
  )
),
registros AS (
  SELECT arquivo_origem, meta, chave,
         CASE
           WHEN left(ltrim(resposta), 1) = '['                                     THEN resposta
           WHEN left(ltrim(get_json_object(resposta, '$.resultado')), 1) = '{'      THEN concat('[', get_json_object(resposta, '$.resultado'), ']')
           ELSE get_json_object(resposta, '$.resultado')
         END                                                                     AS registros_json
  FROM envelopes
)
SELECT
  current_timestamp()                                                            AS data_ingestao,
  arquivo_origem,
  'api'                                                                          AS fonte_dados,
  CASE WHEN length(chave) = 4 THEN make_date(CAST(chave AS INT), 1, 1)
       ELSE to_date(chave) END                                                   AS data_referencia,
  meta.tipo_janela                                                               AS tipo_janela,
  meta.run_id                                                                    AS run_id,
  meta.run_id                                                                    AS run_id_ingestao,
  try_cast(meta.baixado_em AS TIMESTAMP)                                         AS baixado_em,
  meta.endpoint                                                                  AS endpoint,
  meta.fanout                                                                    AS fanout,
  meta.sistema_origem                                                            AS sistema_origem,
  meta.regime_legal                                                              AS regime_legal_origem,
  sha2(payload, 256)                                                             AS hash_registro,
  payload,
  parse_json(payload)                                                            AS payload_v
FROM registros
LATERAL VIEW explode(from_json(registros_json, 'array<string>')) r AS payload
WHERE payload IS NOT NULL;

---------- bronze_catalogo ----------
CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.bronze_catalogo
COMMENT 'Itens de material (CATMAT) e de serviço (CATSER), um snapshot por carga: um registro por linha, como recebido, com as colunas de controle'
CLUSTER BY (data_referencia, endpoint)
AS WITH envelopes AS (
  SELECT _metadata.file_path                                                     AS arquivo_origem,
         from_json(value, 'struct<meta:struct<endpoint:string,fanout:string,pagina:int,regime_legal:string,sistema_origem:string,tipo_janela:string,data_referencia:string,run_id:string,baixado_em:string>>').meta AS meta,
         get_json_object(value, '$.payload')                                     AS resposta,
         regexp_extract(url_decode(_metadata.file_path), 'data_referencia=([^/]+)/', 1) AS chave
  FROM STREAM read_files(
    '${landing}/catalogo/',
    format => 'text',
    wholeText => true,
    pathGlobFilter => '[!_]*.json',
    recursiveFileLookup => true,
    allowOverwrites => true
  )
),
registros AS (
  SELECT arquivo_origem, meta, chave,
         CASE
           WHEN left(ltrim(resposta), 1) = '['                                     THEN resposta
           WHEN left(ltrim(get_json_object(resposta, '$.resultado')), 1) = '{'      THEN concat('[', get_json_object(resposta, '$.resultado'), ']')
           ELSE get_json_object(resposta, '$.resultado')
         END                                                                     AS registros_json
  FROM envelopes
)
SELECT
  current_timestamp()                                                            AS data_ingestao,
  arquivo_origem,
  'api'                                                                          AS fonte_dados,
  CASE WHEN length(chave) = 4 THEN make_date(CAST(chave AS INT), 1, 1)
       ELSE to_date(chave) END                                                   AS data_referencia,
  meta.tipo_janela                                                               AS tipo_janela,
  meta.run_id                                                                    AS run_id,
  meta.run_id                                                                    AS run_id_ingestao,
  try_cast(meta.baixado_em AS TIMESTAMP)                                         AS baixado_em,
  meta.endpoint                                                                  AS endpoint,
  meta.fanout                                                                    AS fanout,
  meta.sistema_origem                                                            AS sistema_origem,
  meta.regime_legal                                                              AS regime_legal_origem,
  sha2(payload, 256)                                                             AS hash_registro,
  payload,
  parse_json(payload)                                                            AS payload_v
FROM registros
LATERAL VIEW explode(from_json(registros_json, 'array<string>')) r AS payload
WHERE payload IS NOT NULL;

---------- bronze_licitacoes ----------
CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.bronze_licitacoes
COMMENT 'Licitações e compras diretas das Leis 14.133 (PNCP) e 8.666 (Legado), por dia de publicação: um registro por linha, como recebido, com as colunas de controle'
CLUSTER BY (data_referencia, endpoint)
AS WITH envelopes AS (
  SELECT _metadata.file_path                                                     AS arquivo_origem,
         from_json(value, 'struct<meta:struct<endpoint:string,fanout:string,pagina:int,regime_legal:string,sistema_origem:string,tipo_janela:string,data_referencia:string,run_id:string,baixado_em:string>>').meta AS meta,
         get_json_object(value, '$.payload')                                     AS resposta,
         regexp_extract(url_decode(_metadata.file_path), 'data_referencia=([^/]+)/', 1) AS chave
  FROM STREAM read_files(
    '${landing}/licitacoes/',
    format => 'text',
    wholeText => true,
    pathGlobFilter => '[!_]*.json',
    recursiveFileLookup => true,
    allowOverwrites => true
  )
),
registros AS (
  SELECT arquivo_origem, meta, chave,
         CASE
           WHEN left(ltrim(resposta), 1) = '['                                     THEN resposta
           WHEN left(ltrim(get_json_object(resposta, '$.resultado')), 1) = '{'      THEN concat('[', get_json_object(resposta, '$.resultado'), ']')
           ELSE get_json_object(resposta, '$.resultado')
         END                                                                     AS registros_json
  FROM envelopes
)
SELECT
  current_timestamp()                                                            AS data_ingestao,
  arquivo_origem,
  'api'                                                                          AS fonte_dados,
  CASE WHEN length(chave) = 4 THEN make_date(CAST(chave AS INT), 1, 1)
       ELSE to_date(chave) END                                                   AS data_referencia,
  meta.tipo_janela                                                               AS tipo_janela,
  meta.run_id                                                                    AS run_id,
  meta.run_id                                                                    AS run_id_ingestao,
  try_cast(meta.baixado_em AS TIMESTAMP)                                         AS baixado_em,
  meta.endpoint                                                                  AS endpoint,
  meta.fanout                                                                    AS fanout,
  meta.sistema_origem                                                            AS sistema_origem,
  meta.regime_legal                                                              AS regime_legal_origem,
  sha2(payload, 256)                                                             AS hash_registro,
  payload,
  parse_json(payload)                                                            AS payload_v
FROM registros
LATERAL VIEW explode(from_json(registros_json, 'array<string>')) r AS payload
WHERE payload IS NOT NULL;

---------- bronze_itens_compra ----------
CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.bronze_itens_compra
COMMENT 'Itens das compras, com o código do catálogo complementado pela API do PNCP: um registro por linha, como recebido, com as colunas de controle'
CLUSTER BY (data_referencia, endpoint)
AS WITH envelopes AS (
  SELECT _metadata.file_path                                                     AS arquivo_origem,
         from_json(value, 'struct<meta:struct<endpoint:string,fanout:string,pagina:int,regime_legal:string,sistema_origem:string,tipo_janela:string,data_referencia:string,run_id:string,baixado_em:string>>').meta AS meta,
         get_json_object(value, '$.payload')                                     AS resposta,
         regexp_extract(url_decode(_metadata.file_path), 'data_referencia=([^/]+)/', 1) AS chave
  FROM STREAM read_files(
    '${landing}/itens_compra/',
    format => 'text',
    wholeText => true,
    pathGlobFilter => '[!_]*.json',
    recursiveFileLookup => true,
    allowOverwrites => true
  )
),
registros AS (
  SELECT arquivo_origem, meta, chave,
         CASE
           WHEN left(ltrim(resposta), 1) = '['                                     THEN resposta
           WHEN left(ltrim(get_json_object(resposta, '$.resultado')), 1) = '{'      THEN concat('[', get_json_object(resposta, '$.resultado'), ']')
           ELSE get_json_object(resposta, '$.resultado')
         END                                                                     AS registros_json
  FROM envelopes
)
SELECT
  current_timestamp()                                                            AS data_ingestao,
  arquivo_origem,
  'api'                                                                          AS fonte_dados,
  CASE WHEN length(chave) = 4 THEN make_date(CAST(chave AS INT), 1, 1)
       ELSE to_date(chave) END                                                   AS data_referencia,
  meta.tipo_janela                                                               AS tipo_janela,
  meta.run_id                                                                    AS run_id,
  meta.run_id                                                                    AS run_id_ingestao,
  try_cast(meta.baixado_em AS TIMESTAMP)                                         AS baixado_em,
  meta.endpoint                                                                  AS endpoint,
  meta.fanout                                                                    AS fanout,
  meta.sistema_origem                                                            AS sistema_origem,
  meta.regime_legal                                                              AS regime_legal_origem,
  sha2(payload, 256)                                                             AS hash_registro,
  payload,
  parse_json(payload)                                                            AS payload_v
FROM registros
LATERAL VIEW explode(from_json(registros_json, 'array<string>')) r AS payload
WHERE payload IS NOT NULL;

---------- bronze_contratos ----------
CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.bronze_contratos
COMMENT 'Contratos da varredura semanal de 365 dias por órgão federal: um registro por linha, como recebido, com as colunas de controle'
CLUSTER BY (data_referencia, endpoint)
AS WITH envelopes AS (
  SELECT _metadata.file_path                                                     AS arquivo_origem,
         from_json(value, 'struct<meta:struct<endpoint:string,fanout:string,pagina:int,regime_legal:string,sistema_origem:string,tipo_janela:string,data_referencia:string,run_id:string,baixado_em:string>>').meta AS meta,
         get_json_object(value, '$.payload')                                     AS resposta,
         regexp_extract(url_decode(_metadata.file_path), 'data_referencia=([^/]+)/', 1) AS chave
  FROM STREAM read_files(
    '${landing}/contratos/',
    format => 'text',
    wholeText => true,
    pathGlobFilter => '[!_]*.json',
    recursiveFileLookup => true,
    allowOverwrites => true
  )
),
registros AS (
  SELECT arquivo_origem, meta, chave,
         CASE
           WHEN left(ltrim(resposta), 1) = '['                                     THEN resposta
           WHEN left(ltrim(get_json_object(resposta, '$.resultado')), 1) = '{'      THEN concat('[', get_json_object(resposta, '$.resultado'), ']')
           ELSE get_json_object(resposta, '$.resultado')
         END                                                                     AS registros_json
  FROM envelopes
)
SELECT
  current_timestamp()                                                            AS data_ingestao,
  arquivo_origem,
  'api'                                                                          AS fonte_dados,
  CASE WHEN length(chave) = 4 THEN make_date(CAST(chave AS INT), 1, 1)
       ELSE to_date(chave) END                                                   AS data_referencia,
  meta.tipo_janela                                                               AS tipo_janela,
  meta.run_id                                                                    AS run_id,
  meta.run_id                                                                    AS run_id_ingestao,
  try_cast(meta.baixado_em AS TIMESTAMP)                                         AS baixado_em,
  meta.endpoint                                                                  AS endpoint,
  meta.fanout                                                                    AS fanout,
  meta.sistema_origem                                                            AS sistema_origem,
  meta.regime_legal                                                              AS regime_legal_origem,
  sha2(payload, 256)                                                             AS hash_registro,
  payload,
  parse_json(payload)                                                            AS payload_v
FROM registros
LATERAL VIEW explode(from_json(registros_json, 'array<string>')) r AS payload
WHERE payload IS NOT NULL;

---------- bronze_fornecedores ----------
CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.bronze_fornecedores
COMMENT 'Cadastro dos fornecedores que aparecem em itens e contratos: um registro por linha, como recebido, com as colunas de controle'
CLUSTER BY (data_referencia, endpoint)
AS WITH envelopes AS (
  SELECT _metadata.file_path                                                     AS arquivo_origem,
         from_json(value, 'struct<meta:struct<endpoint:string,fanout:string,pagina:int,regime_legal:string,sistema_origem:string,tipo_janela:string,data_referencia:string,run_id:string,baixado_em:string>>').meta AS meta,
         get_json_object(value, '$.payload')                                     AS resposta,
         regexp_extract(url_decode(_metadata.file_path), 'data_referencia=([^/]+)/', 1) AS chave
  FROM STREAM read_files(
    '${landing}/fornecedores/',
    format => 'text',
    wholeText => true,
    pathGlobFilter => '[!_]*.json',
    recursiveFileLookup => true,
    allowOverwrites => true
  )
),
registros AS (
  SELECT arquivo_origem, meta, chave,
         CASE
           WHEN left(ltrim(resposta), 1) = '['                                     THEN resposta
           WHEN left(ltrim(get_json_object(resposta, '$.resultado')), 1) = '{'      THEN concat('[', get_json_object(resposta, '$.resultado'), ']')
           ELSE get_json_object(resposta, '$.resultado')
         END                                                                     AS registros_json
  FROM envelopes
)
SELECT
  current_timestamp()                                                            AS data_ingestao,
  arquivo_origem,
  'api'                                                                          AS fonte_dados,
  CASE WHEN length(chave) = 4 THEN make_date(CAST(chave AS INT), 1, 1)
       ELSE to_date(chave) END                                                   AS data_referencia,
  meta.tipo_janela                                                               AS tipo_janela,
  meta.run_id                                                                    AS run_id,
  meta.run_id                                                                    AS run_id_ingestao,
  try_cast(meta.baixado_em AS TIMESTAMP)                                         AS baixado_em,
  meta.endpoint                                                                  AS endpoint,
  meta.fanout                                                                    AS fanout,
  meta.sistema_origem                                                            AS sistema_origem,
  meta.regime_legal                                                              AS regime_legal_origem,
  sha2(payload, 256)                                                             AS hash_registro,
  payload,
  parse_json(payload)                                                            AS payload_v
FROM registros
LATERAL VIEW explode(from_json(registros_json, 'array<string>')) r AS payload
WHERE payload IS NOT NULL;
