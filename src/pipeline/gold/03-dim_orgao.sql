-- Dimensão de órgãos
-- Cada UASG da Silver vira um membro da dim_orgao, com o órgão e o órgão superior a que
-- pertence. A esfera (F, E, M, D) e o poder (E, L, J) chegam como códigos de uma letra e são
-- traduzidos para o nome; um código fora da lista passa como veio. A chave substituta é
-- estável, derivada do código da UASG, e o membro desconhecido (sk = -1) recebe as fatos sem
-- órgão.

---------- dim_orgao ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.dim_orgao (
  CONSTRAINT uasg_preenchida EXPECT (codigo_uasg IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Uma UASG por linha, com o órgão, o órgão superior, a esfera e o poder'
AS WITH orgao AS (
  SELECT
    CASE WHEN xxhash64(codigo_uasg) = -1 THEN -2 ELSE xxhash64(codigo_uasg) END   AS sk_orgao,
    codigo_uasg,
    nome_uasg,
    uf,
    municipio,
    codigo_orgao,
    nome_orgao,
    codigo_orgao_superior,
    nome_orgao_superior,
    CASE upper(trim(esfera)) WHEN 'F' THEN 'Federal' WHEN 'E' THEN 'Estadual'
                             WHEN 'M' THEN 'Municipal' WHEN 'D' THEN 'Distrital'
                             ELSE esfera END                                       AS esfera,
    CASE upper(trim(poder)) WHEN 'E' THEN 'Executivo' WHEN 'L' THEN 'Legislativo'
                            WHEN 'J' THEN 'Judiciário' ELSE poder END              AS poder,
    tipo_administracao,
    uso_sisg,
    ativo
  FROM silver_orgaos
  UNION ALL
  SELECT -1, '-1', 'Desconhecido', NULL, NULL, NULL, 'Desconhecido', NULL, 'Desconhecido',
         NULL, NULL, NULL, CAST(NULL AS BOOLEAN), CAST(NULL AS BOOLEAN)
)
SELECT *,
       sha2(concat_ws('␟',
         coalesce(CAST(nome_uasg AS STRING), '␀'), coalesce(CAST(uf AS STRING), '␀'),
         coalesce(CAST(municipio AS STRING), '␀'), coalesce(CAST(codigo_orgao AS STRING), '␀'),
         coalesce(CAST(nome_orgao AS STRING), '␀'), coalesce(CAST(codigo_orgao_superior AS STRING), '␀'),
         coalesce(CAST(nome_orgao_superior AS STRING), '␀'), coalesce(CAST(esfera AS STRING), '␀'),
         coalesce(CAST(poder AS STRING), '␀'), coalesce(CAST(tipo_administracao AS STRING), '␀'),
         coalesce(CAST(uso_sisg AS STRING), '␀'), coalesce(CAST(ativo AS STRING), '␀')), 256) AS hash_atributos
FROM orgao;
