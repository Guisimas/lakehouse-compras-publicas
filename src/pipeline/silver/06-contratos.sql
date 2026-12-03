-- Contratos
-- Os contratos da varredura semanal por órgão chegam repetidos a cada semana; cada contrato tem um
-- único registro na Silver, na versão de atualização mais recente (inclusão ou exclusão).
-- Contratos que deixam de aparecer na varredura permanecem na Silver.

---------- validos_contratos ----------
CREATE TEMPORARY VIEW validos_contratos AS
SELECT id_contrato,
       numero_contrato,
       sistema_origem,
       regime_legal,
       codigo_orgao,
       nome_orgao,
       codigo_uasg,
       codigo_uasg_compra,
       id_compra,
       numero_compra,
       codigo_modalidade,
       nome_modalidade,
       tipo_contrato,
       categoria,
       ni_fornecedor,
       nome_fornecedor,
       objeto,
       processo,
       data_vigencia_inicio,
       data_vigencia_fim,
       valor_global,
       valor_parcela,
       numero_parcelas,
       valor_acumulado,
       data_inclusao,
       data_atualizacao,
       excluido,
       tipo_pessoa,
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
FROM STREAM(_avaliado_contratos)
WHERE size(_violacoes) = 0;

---------- silver_contratos ----------
CREATE OR REFRESH STREAMING TABLE silver_contratos
COMMENT 'Um contrato por linha, com vigência, valores, órgão, fornecedor e compra de origem'
CLUSTER BY (ano_mes);

CREATE FLOW silver_contratos_versao_vencedora AS AUTO CDC INTO silver_contratos
FROM STREAM(validos_contratos)
KEYS (id_contrato)
SEQUENCE BY sequencia
COLUMNS * EXCEPT (sequencia)
STORED AS SCD TYPE 1;
