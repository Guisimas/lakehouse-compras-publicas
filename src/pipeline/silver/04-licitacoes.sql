-- Licitações e compras diretas
-- As compras pela Lei 14.133 (PNCP) e pela Lei 8.666 (Legado e compras sem licitação) chegam com
-- campos e formatos distintos e são mapeadas para o mesmo schema. Quando a mesma compra vem de
-- mais de uma fonte, vence a de maior prioridade (PNCP, depois Legado, depois CSV) e, entre
-- versões da mesma fonte, a de atualização mais recente; no empate vence o run mais recente da
-- ingestão e, no mesmo run, o menor hash do registro, como no job atual. Nenhuma compra é apagada: a exclusão
-- na fonte fica na coluna excluido.

---------- validos_licitacoes ----------
CREATE TEMPORARY VIEW validos_licitacoes AS
SELECT id_compra,
       sistema_origem,
       regime_legal,
       codigo_uasg,
       codigo_modalidade,
       nome_modalidade,
       numero_processo,
       objeto,
       situacao,
       srp,
       valor_total_estimado,
       valor_total_homologado,
       data_publicacao,
       data_atualizacao,
       excluido,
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
FROM STREAM(_avaliado_licitacoes)
WHERE size(_violacoes) = 0;

---------- silver_licitacoes ----------
CREATE OR REFRESH STREAMING TABLE silver_licitacoes
COMMENT 'Uma compra por linha (licitação ou compra direta), das Leis 14.133 e 8.666, na versão vencedora'
CLUSTER BY (ano_mes);

CREATE FLOW silver_licitacoes_versao_vencedora AS AUTO CDC INTO silver_licitacoes
FROM STREAM(validos_licitacoes)
KEYS (id_compra)
SEQUENCE BY sequencia
COLUMNS * EXCEPT (sequencia)
STORED AS SCD TYPE 1;
