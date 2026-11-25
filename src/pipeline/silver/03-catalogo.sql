-- Catálogo de materiais e serviços
-- Os catálogos de materiais (CATMAT) e de serviços (CATSER) são unidos num só, identificado pelo
-- tipo do item (M ou S) e pelo código. Cada item tem um único registro: o snapshot mais
-- recente substitui o anterior.

---------- validos_catalogo ----------
CREATE TEMPORARY VIEW validos_catalogo AS
SELECT tipo_item,
       codigo_item,
       sistema_origem,
       descricao,
       codigo_grupo,
       nome_grupo,
       codigo_classe,
       nome_classe,
       codigo_subclasse_pdm,
       nome_subclasse_pdm,
       ativo,
       data_atualizacao,
       prioridade_origem,
       ano_mes,
       hash_linha,
       arquivo_origem,
       hash_registro,
       run_id_ingestao_bronze,
       ultima_alteracao_run_id,
       data_processamento,
       struct(-prioridade_origem                                  AS prioridade,
              coalesce(data_atualizacao, TIMESTAMP'1900-01-01')   AS atualizacao,
              coalesce(inicio_run, TIMESTAMP'1900-01-01')         AS run,
              data_referencia,
              translate(hash_registro, '0123456789abcdef',
                        'fedcba9876543210')                       AS desempate) AS sequencia
FROM STREAM(_avaliado_catalogo)
WHERE size(_violacoes) = 0;

---------- silver_catalogo ----------
CREATE OR REFRESH STREAMING TABLE silver_catalogo
COMMENT 'Um item de catálogo por linha (CATMAT ou CATSER), na versão mais recente, com grupo, classe e PDM';

CREATE FLOW silver_catalogo_versao_vencedora AS AUTO CDC INTO silver_catalogo
FROM STREAM(validos_catalogo)
KEYS (tipo_item, codigo_item)
SEQUENCE BY sequencia
COLUMNS * EXCEPT (sequencia)
STORED AS SCD TYPE 1;
