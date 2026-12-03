-- Órgãos e UASGs
-- O cadastro de UASGs chega como snapshot. Cada UASG tem um único registro na Silver: a versão
-- mais recente substitui a anterior, e os atributos do órgão (nome, órgão superior, esfera,
-- poder) vêm do endpoint de órgãos pela carga mais recente. Uma UASG que some do cadastro
-- permanece na Silver, como no restante do lakehouse.

---------- validos_orgaos ----------
CREATE TEMPORARY VIEW validos_orgaos AS
SELECT codigo_uasg,
       sistema_origem,
       nome_uasg,
       uf,
       municipio,
       codigo_orgao,
       uso_sisg,
       ativo,
       data_atualizacao,
       nome_orgao,
       codigo_orgao_superior,
       nome_orgao_superior,
       esfera,
       poder,
       tipo_administracao,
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
FROM STREAM(_avaliado_orgaos)
WHERE size(_violacoes) = 0;

---------- silver_orgaos ----------
CREATE OR REFRESH STREAMING TABLE silver_orgaos
COMMENT 'Uma UASG por linha, a versão mais recente do cadastro do SIASG, com os atributos do órgão a que pertence';

CREATE FLOW silver_orgaos_versao_vencedora AS AUTO CDC INTO silver_orgaos
FROM STREAM(validos_orgaos)
KEYS (codigo_uasg)
SEQUENCE BY sequencia
COLUMNS * EXCEPT (sequencia)
STORED AS SCD TYPE 1;
