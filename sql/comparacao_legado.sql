-- Comparação entre as tabelas antigas (_legado) e as do pipeline declarativo
-- Depois do primeiro run completo do pipeline, estas consultas comparam, camada a camada, as
-- tabelas renomeadas pela migração com as novas: linhas por entidade na Silver, linhas e valor
-- por ano_mes nas fatos, versões da dim_fornecedor e quarentena aberta por regra. Cada
-- diferença precisa de uma explicação na regra de negócio; nenhum número é ajustado à mão.
--   python scripts/run_sql.py sql/comparacao_legado.sql --profile DEFAULT

---------- catalogo ----------
USE CATALOG dev_compras;

---------- silver ----------
SELECT 'orgaos' AS entidade,
       (SELECT count(*) FROM silver.silver_orgaos_legado) AS legado,
       (SELECT count(*) FROM silver.silver_orgaos) AS novo
UNION ALL
SELECT 'catalogo' AS entidade,
       (SELECT count(*) FROM silver.silver_catalogo_legado) AS legado,
       (SELECT count(*) FROM silver.silver_catalogo) AS novo
UNION ALL
SELECT 'licitacoes' AS entidade,
       (SELECT count(*) FROM silver.silver_licitacoes_legado) AS legado,
       (SELECT count(*) FROM silver.silver_licitacoes) AS novo
UNION ALL
SELECT 'itens_compra' AS entidade,
       (SELECT count(*) FROM silver.silver_itens_compra_legado) AS legado,
       (SELECT count(*) FROM silver.silver_itens_compra) AS novo
UNION ALL
SELECT 'contratos' AS entidade,
       (SELECT count(*) FROM silver.silver_contratos_legado) AS legado,
       (SELECT count(*) FROM silver.silver_contratos) AS novo
UNION ALL
SELECT 'fornecedores' AS entidade,
       (SELECT count(*) FROM silver.silver_fornecedores_legado) AS legado,
       (SELECT count(*) FROM silver.silver_fornecedores) AS novo;

---------- fato_compras ----------
SELECT coalesce(l.ano_mes, n.ano_mes) AS ano_mes, l.linhas AS linhas_legado, n.linhas AS linhas_novo,
       l.valor AS valor_legado, n.valor AS valor_novo
FROM (SELECT ano_mes, count(*) AS linhas, sum(valor_total_item) AS valor FROM gold.fato_compras_legado GROUP BY ano_mes) l
FULL OUTER JOIN (SELECT ano_mes, count(*) AS linhas, sum(valor_total_item) AS valor FROM gold.fato_compras GROUP BY ano_mes) n
  ON l.ano_mes = n.ano_mes
WHERE l.linhas IS DISTINCT FROM n.linhas OR l.valor IS DISTINCT FROM n.valor
ORDER BY 1;

---------- fato_contratos ----------
SELECT coalesce(l.ano_mes, n.ano_mes) AS ano_mes, l.linhas AS linhas_legado, n.linhas AS linhas_novo,
       l.valor AS valor_legado, n.valor AS valor_novo
FROM (SELECT ano_mes, count(*) AS linhas, sum(valor_global) AS valor FROM gold.fato_contratos_legado GROUP BY ano_mes) l
FULL OUTER JOIN (SELECT ano_mes, count(*) AS linhas, sum(valor_global) AS valor FROM gold.fato_contratos GROUP BY ano_mes) n
  ON l.ano_mes = n.ano_mes
WHERE l.linhas IS DISTINCT FROM n.linhas OR l.valor IS DISTINCT FROM n.valor
ORDER BY 1;

---------- dim_fornecedor ----------
SELECT 'legado' AS versao, count(*) AS versoes, count(DISTINCT ni_fornecedor) AS fornecedores,
       count_if(registro_atual) AS vigentes
FROM gold.dim_fornecedor_legado
UNION ALL
SELECT 'novo', count(*), count(DISTINCT ni_fornecedor), count_if(registro_atual)
FROM gold.dim_fornecedor;

---------- dimensoes ----------
SELECT 'dim_orgao' AS dimensao, (SELECT count(*) FROM gold.dim_orgao_legado) AS legado, (SELECT count(*) FROM gold.dim_orgao) AS novo
UNION ALL SELECT 'dim_item', (SELECT count(*) FROM gold.dim_item_legado), (SELECT count(*) FROM gold.dim_item)
UNION ALL SELECT 'dim_modalidade', (SELECT count(*) FROM gold.dim_modalidade_legado), (SELECT count(*) FROM gold.dim_modalidade)
UNION ALL SELECT 'dim_data', (SELECT count(*) FROM gold.dim_data_legado), (SELECT count(*) FROM gold.dim_data);

---------- quarentena ----------
SELECT 'itens_compra' AS entidade, regra, count(*) AS abertas
FROM quality.quarentena_itens_compra LATERAL VIEW explode(regra_violada) r AS regra
WHERE NOT resolvido
GROUP BY regra
ORDER BY regra;
