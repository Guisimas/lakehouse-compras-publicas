-- Itens das compras
-- Os itens das compras pelas duas leis são mapeados para o mesmo schema, com o fornecedor
-- identificado por CNPJ (só dígitos) ou CPF mascarado, e o valor unitário ou total completado
-- quando a fonte só traz um dos dois. Quando o mesmo item vem de mais de uma fonte, vence a de
-- maior prioridade e, entre versões da mesma fonte, a de atualização mais recente; no empate
-- vence o run mais recente da ingestão e, no mesmo run, o menor hash do registro.

---------- validos_itens_compra ----------
CREATE TEMPORARY VIEW validos_itens_compra AS
SELECT id_compra_item,
       id_compra,
       sistema_origem,
       regime_legal,
       numero_item,
       tipo_item,
       codigo_item_catalogo,
       descricao,
       unidade,
       quantidade,
       valor_unitario_estimado,
       valor_total_estimado,
       quantidade_homologada,
       valor_unitario_homologado,
       valor_total_homologado,
       ni_fornecedor,
       nome_fornecedor,
       codigo_uasg,
       codigo_modalidade,
       data_item,
       data_resultado,
       data_atualizacao,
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
FROM STREAM(_avaliado_itens_compra)
WHERE size(_violacoes) = 0;

---------- silver_itens_compra ----------
CREATE OR REFRESH STREAMING TABLE silver_itens_compra
COMMENT 'Um item de compra por linha, com quantidade, valores estimado e homologado, fornecedor e catálogo'
CLUSTER BY (ano_mes);

CREATE FLOW silver_itens_compra_versao_vencedora AS AUTO CDC INTO silver_itens_compra
FROM STREAM(validos_itens_compra)
KEYS (id_compra_item)
SEQUENCE BY sequencia
COLUMNS * EXCEPT (sequencia)
STORED AS SCD TYPE 1;
