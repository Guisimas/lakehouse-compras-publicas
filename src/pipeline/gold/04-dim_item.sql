-- Dimensão de itens do catálogo
-- Cada item do catálogo da Silver (material ou serviço) vira um membro da dim_item, com
-- grupo, classe e PDM. A chave natural é o tipo e o código ("M:150000"); a chave substituta é
-- estável, derivada dela. O membro desconhecido (sk = -1) recebe os itens comprados sem
-- código de catálogo ou com um código ausente do catálogo.

---------- dim_item ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.dim_item (
  CONSTRAINT chave_preenchida EXPECT (item_chave IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Um item do catálogo por linha (material ou serviço), com grupo, classe e PDM'
AS WITH item AS (
  SELECT
    CASE WHEN xxhash64(concat_ws(':', tipo_item, codigo_item)) = -1 THEN -2
         ELSE xxhash64(concat_ws(':', tipo_item, codigo_item)) END                 AS sk_item,
    concat_ws(':', tipo_item, codigo_item)                                         AS item_chave,
    tipo_item,
    CASE tipo_item WHEN 'M' THEN 'Material' WHEN 'S' THEN 'Serviço' END             AS nome_tipo_item,
    codigo_item,
    descricao,
    codigo_grupo,
    nome_grupo,
    codigo_classe,
    nome_classe,
    codigo_subclasse_pdm,
    nome_subclasse_pdm,
    ativo
  FROM silver_catalogo
  UNION ALL
  SELECT -1, 'desconhecido', NULL, NULL, NULL, 'Item não catalogado', NULL, NULL, NULL, NULL,
         NULL, NULL, CAST(NULL AS BOOLEAN)
)
SELECT *,
       sha2(concat_ws('␟',
         coalesce(CAST(tipo_item AS STRING), '␀'), coalesce(CAST(nome_tipo_item AS STRING), '␀'),
         coalesce(CAST(codigo_item AS STRING), '␀'), coalesce(CAST(descricao AS STRING), '␀'),
         coalesce(CAST(codigo_grupo AS STRING), '␀'), coalesce(CAST(nome_grupo AS STRING), '␀'),
         coalesce(CAST(codigo_classe AS STRING), '␀'), coalesce(CAST(nome_classe AS STRING), '␀'),
         coalesce(CAST(codigo_subclasse_pdm AS STRING), '␀'), coalesce(CAST(nome_subclasse_pdm AS STRING), '␀'),
         coalesce(CAST(ativo AS STRING), '␀')), 256)                               AS hash_atributos
FROM item;
