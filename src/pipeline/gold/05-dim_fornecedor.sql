-- Dimensão de fornecedores (SCD tipo 2)
-- O cadastro dos fornecedores muda com o tempo, e a dim_fornecedor guarda uma versão para cada
-- mudança de razão social, porte, UF, município, situação (ativo e habilitado) ou origem do
-- cadastro. O histórico é montado a partir de todas as consultas ao cadastro avaliadas pela
-- Silver: de cada dia vale a última consulta, e um dia só abre versão nova quando algum desses
-- atributos muda em relação ao dia anterior; os demais atributos ficam como estavam na
-- abertura da versão. Um fornecedor visto em itens ou contratos antes da primeira consulta ao
-- cadastro entra como membro inferido, com o nome usado nas compras, e ganha nova versão
-- quando o cadastro chega; estrangeiros (tipo PE) não são inferidos. A primeira versão de cada
-- fornecedor vale desde 01/01/1900, para cobrir fatos anteriores à primeira carga; cada versão
-- termina na véspera da seguinte, e a vigente termina em 31/12/9999. A chave substituta é
-- derivada do fornecedor e do início da vigência, e o membro desconhecido (sk = -1) recebe as
-- fatos sem fornecedor.

---------- dim_fornecedor ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.dim_fornecedor (
  CONSTRAINT vigencia_valida EXPECT (data_fim_vigencia >= data_inicio_vigencia) ON VIOLATION FAIL UPDATE
)
COMMENT 'Uma versão do cadastro do fornecedor por linha, com início e fim da vigência e a marca da versão atual'
CLUSTER BY (ni_fornecedor)
AS WITH consulta AS (
  SELECT ni_fornecedor, tipo_pessoa, razao_social, porte_id, porte_nome, natureza_juridica_nome,
         uf, municipio, codigo_cnae, nome_cnae, ativo, habilitado_licitar,
         concat_ws('/',
           CASE WHEN ativo THEN 'ativo' WHEN NOT ativo THEN 'inativo' ELSE '?' END,
           CASE WHEN habilitado_licitar THEN 'habilitado'
                WHEN NOT habilitado_licitar THEN 'nao_habilitado' ELSE '?' END)  AS situacao,
         'cadastro'                                                               AS origem_cadastro,
         to_date(data_ingestao)                                                   AS dia,
         row_number() OVER (PARTITION BY ni_fornecedor, to_date(data_ingestao)
                            ORDER BY data_referencia DESC, data_ingestao DESC, hash_registro) AS ordem
  FROM _avaliado_fornecedores
  WHERE size(_violacoes) = 0
),
cadastro AS (
  SELECT ni_fornecedor, tipo_pessoa, razao_social, porte_id, porte_nome, natureza_juridica_nome,
         uf, municipio, codigo_cnae, nome_cnae, ativo, habilitado_licitar, situacao,
         origem_cadastro, dia
  FROM consulta
  WHERE ordem = 1
),
primeira_consulta AS (
  SELECT ni_fornecedor, min(dia) AS dia
  FROM cadastro
  GROUP BY ni_fornecedor
),
primeira_compra AS (
  SELECT ni_fornecedor, min(to_date(data_ingestao)) AS dia
  FROM (
    SELECT ni_fornecedor, tipo_pessoa, data_ingestao FROM _avaliado_itens_compra WHERE size(_violacoes) = 0
    UNION ALL
    SELECT ni_fornecedor, tipo_pessoa, data_ingestao FROM _avaliado_contratos WHERE size(_violacoes) = 0
  )
  WHERE ni_fornecedor IS NOT NULL AND coalesce(tipo_pessoa, '') <> 'PE'
  GROUP BY ni_fornecedor
),
nome_nas_compras AS (
  SELECT ni_fornecedor, min(tipo_pessoa) AS tipo_pessoa, max(nome_fornecedor) AS razao_social
  FROM (
    SELECT ni_fornecedor, tipo_pessoa, nome_fornecedor FROM silver_itens_compra
    UNION ALL
    SELECT ni_fornecedor, tipo_pessoa, nome_fornecedor FROM silver_contratos
  )
  WHERE ni_fornecedor IS NOT NULL AND coalesce(tipo_pessoa, '') <> 'PE'
  GROUP BY ni_fornecedor
),
inferido AS (
  SELECT n.ni_fornecedor, n.tipo_pessoa, n.razao_social,
         CAST(NULL AS INT) AS porte_id, CAST(NULL AS STRING) AS porte_nome,
         CAST(NULL AS STRING) AS natureza_juridica_nome, CAST(NULL AS STRING) AS uf,
         CAST(NULL AS STRING) AS municipio, CAST(NULL AS INT) AS codigo_cnae,
         CAST(NULL AS STRING) AS nome_cnae, CAST(NULL AS BOOLEAN) AS ativo,
         CAST(NULL AS BOOLEAN) AS habilitado_licitar, CAST(NULL AS STRING) AS situacao,
         'inferido' AS origem_cadastro, c.dia
  FROM nome_nas_compras n
  JOIN primeira_compra c ON c.ni_fornecedor = n.ni_fornecedor
  LEFT JOIN primeira_consulta p ON p.ni_fornecedor = n.ni_fornecedor
  WHERE p.dia IS NULL OR c.dia < p.dia
),
eventos AS (
  SELECT *,
         sha2(concat_ws('␟',
           coalesce(CAST(razao_social AS STRING), '␀'), coalesce(CAST(porte_nome AS STRING), '␀'),
           coalesce(CAST(uf AS STRING), '␀'), coalesce(CAST(municipio AS STRING), '␀'),
           coalesce(CAST(situacao AS STRING), '␀'), coalesce(CAST(origem_cadastro AS STRING), '␀')), 256) AS hash_atributos
  FROM (SELECT * FROM cadastro UNION ALL SELECT * FROM inferido)
),
mudancas AS (
  SELECT *,
         lag(hash_atributos) OVER (PARTITION BY ni_fornecedor ORDER BY dia)        AS hash_anterior
  FROM eventos
),
versoes AS (
  SELECT *,
         row_number() OVER (PARTITION BY ni_fornecedor ORDER BY dia)              AS numero_versao,
         lead(dia) OVER (PARTITION BY ni_fornecedor ORDER BY dia)                 AS inicio_seguinte
  FROM mudancas
  WHERE hash_anterior IS NULL OR hash_anterior <> hash_atributos
),
vigencia AS (
  SELECT *,
         CASE WHEN numero_versao = 1 THEN DATE'1900-01-01' ELSE dia END            AS data_inicio_vigencia
  FROM versoes
)
SELECT
  CASE WHEN xxhash64(ni_fornecedor, data_inicio_vigencia) = -1 THEN -2
       ELSE xxhash64(ni_fornecedor, data_inicio_vigencia) END                      AS sk_fornecedor,
  ni_fornecedor, tipo_pessoa, razao_social, porte_id, porte_nome, natureza_juridica_nome,
  uf, municipio, codigo_cnae, nome_cnae, ativo, habilitado_licitar, situacao, origem_cadastro,
  hash_atributos,
  data_inicio_vigencia,
  coalesce(date_sub(inicio_seguinte, 1), DATE'9999-12-31')                         AS data_fim_vigencia,
  inicio_seguinte IS NULL                                                          AS registro_atual
FROM vigencia
UNION ALL
SELECT -1, 'DESCONHECIDO', NULL, 'Fornecedor não identificado', NULL, NULL, NULL, NULL, NULL,
       NULL, NULL, NULL, NULL, NULL, 'sistema', NULL, DATE'1900-01-01', DATE'9999-12-31', true;
