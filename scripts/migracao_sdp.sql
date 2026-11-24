-- Migração para o pipeline declarativo (uma vez por catálogo)
-- As tabelas da Bronze, da Silver e da Gold eram gravadas pelas tasks do job; agora pertencem ao
-- pipeline compras_medalhao, que não assume tabelas criadas fora dele. Antes do primeiro run do
-- pipeline, as tabelas antigas são renomeadas com o sufixo _legado (para a comparação em
-- sql/comparacao_legado.sql) e as tabelas de staging, que deixaram de existir, são apagadas. A
-- quarentena, o dq_resultados e as tabelas de controle continuam onde estão. Troque o catálogo
-- na primeira instrução (dev_compras ou prd_compras) e rode com:
--   python scripts/run_sql.py scripts/migracao_sdp.sql --profile DEFAULT

---------- catalogo ----------
USE CATALOG dev_compras;

---------- bronze ----------
ALTER TABLE IF EXISTS bronze.bronze_orgaos RENAME TO bronze.bronze_orgaos_legado;
ALTER TABLE IF EXISTS bronze.bronze_catalogo RENAME TO bronze.bronze_catalogo_legado;
ALTER TABLE IF EXISTS bronze.bronze_licitacoes RENAME TO bronze.bronze_licitacoes_legado;
ALTER TABLE IF EXISTS bronze.bronze_itens_compra RENAME TO bronze.bronze_itens_compra_legado;
ALTER TABLE IF EXISTS bronze.bronze_contratos RENAME TO bronze.bronze_contratos_legado;
ALTER TABLE IF EXISTS bronze.bronze_fornecedores RENAME TO bronze.bronze_fornecedores_legado;

---------- silver ----------
ALTER TABLE IF EXISTS silver.silver_orgaos RENAME TO silver.silver_orgaos_legado;
ALTER TABLE IF EXISTS silver.silver_catalogo RENAME TO silver.silver_catalogo_legado;
ALTER TABLE IF EXISTS silver.silver_licitacoes RENAME TO silver.silver_licitacoes_legado;
ALTER TABLE IF EXISTS silver.silver_itens_compra RENAME TO silver.silver_itens_compra_legado;
ALTER TABLE IF EXISTS silver.silver_contratos RENAME TO silver.silver_contratos_legado;
ALTER TABLE IF EXISTS silver.silver_fornecedores RENAME TO silver.silver_fornecedores_legado;
DROP TABLE IF EXISTS silver._stg_orgaos;
DROP TABLE IF EXISTS silver._stg_catalogo;
DROP TABLE IF EXISTS silver._stg_licitacoes;
DROP TABLE IF EXISTS silver._stg_itens_compra;
DROP TABLE IF EXISTS silver._stg_contratos;
DROP TABLE IF EXISTS silver._stg_fornecedores;

---------- gold ----------
ALTER TABLE IF EXISTS gold.dim_data RENAME TO gold.dim_data_legado;
ALTER TABLE IF EXISTS gold.dim_modalidade RENAME TO gold.dim_modalidade_legado;
ALTER TABLE IF EXISTS gold.dim_orgao RENAME TO gold.dim_orgao_legado;
ALTER TABLE IF EXISTS gold.dim_item RENAME TO gold.dim_item_legado;
ALTER TABLE IF EXISTS gold.dim_fornecedor RENAME TO gold.dim_fornecedor_legado;
ALTER TABLE IF EXISTS gold.fato_compras RENAME TO gold.fato_compras_legado;
ALTER TABLE IF EXISTS gold.fato_contratos RENAME TO gold.fato_contratos_legado;
DROP TABLE IF EXISTS gold._stg_fato_compras;
DROP TABLE IF EXISTS gold._stg_fato_contratos;
