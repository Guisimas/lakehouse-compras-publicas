-- Fornecedores
-- O cadastro de fornecedores é consultado por CNPJ a cada janela; cada fornecedor tem um único
-- registro na Silver, na consulta mais recente. O histórico das mudanças cadastrais fica na
-- dim_fornecedor, montada a partir de todas as consultas avaliadas.

---------- validos_fornecedores ----------
CREATE TEMPORARY VIEW validos_fornecedores AS
SELECT ni_fornecedor,
       sistema_origem,
       razao_social,
       porte_id,
       porte_nome,
       natureza_juridica_id,
       natureza_juridica_nome,
       uf,
       municipio,
       codigo_cnae,
       nome_cnae,
       ativo,
       habilitado_licitar,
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
FROM STREAM(_avaliado_fornecedores)
WHERE size(_violacoes) = 0;

---------- silver_fornecedores ----------
CREATE OR REFRESH STREAMING TABLE silver_fornecedores
COMMENT 'Um fornecedor por linha (CNPJ ou CPF mascarado), com porte, natureza jurídica, endereço e situação';

CREATE FLOW silver_fornecedores_versao_vencedora AS AUTO CDC INTO silver_fornecedores
FROM STREAM(validos_fornecedores)
KEYS (ni_fornecedor)
SEQUENCE BY sequencia
COLUMNS * EXCEPT (sequencia)
STORED AS SCD TYPE 1;
