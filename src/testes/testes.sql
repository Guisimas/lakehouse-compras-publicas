-- Testes de qualidade da Silver e da Gold
-- Depois do pipeline e do registro da qualidade, dez verificações confirmam que a limpeza e a
-- modelagem preservaram os dados: cada chave natural aparece uma única vez na Silver e nas
-- fatos, nenhuma fato tem chave substituta nula, os itens da Silver estão todos na
-- fato_compras ou entre as rejeitadas, os contratos da Silver estão todos na fato_contratos,
-- cada fornecedor tem exatamente uma versão vigente sem sobreposição de vigências, toda
-- dimensão tem o membro desconhecido e a quarentena só cita regras do catálogo. Cada linha
-- traz o esperado, o obtido e onde olhar. Havendo qualquer falha, a tarefa é interrompida com
-- raise_error(), indicando os testes que falharam.

---------- catalogo ----------
USE CATALOG IDENTIFIER(:catalogo);

---------- testes ----------
CREATE OR REPLACE TEMPORARY VIEW testes AS
SELECT 1 AS numero, 'chaves únicas na Silver' AS teste, '0 chaves repetidas nas 6 entidades' AS esperado,
       concat(sum(repetidas), ' chaves repetidas') AS obtido,
       sum(repetidas) = 0 AS passou,
       'src/pipeline/silver/0*.sql: KEYS do AUTO CDC' AS onde_olhar
FROM (
  SELECT count(*) - count(DISTINCT id_compra) AS repetidas FROM silver.silver_licitacoes
  UNION ALL SELECT count(*) - count(DISTINCT id_compra_item) FROM silver.silver_itens_compra
  UNION ALL SELECT count(*) - count(DISTINCT id_contrato) FROM silver.silver_contratos
  UNION ALL SELECT count(*) - count(DISTINCT ni_fornecedor) FROM silver.silver_fornecedores
  UNION ALL SELECT count(*) - count(DISTINCT codigo_uasg) FROM silver.silver_orgaos
  UNION ALL SELECT count(*) - count(DISTINCT tipo_item, codigo_item) FROM silver.silver_catalogo
)

UNION ALL
SELECT 2, 'itens únicos na fato_compras', '0 itens repetidos',
       concat(count(*) - count(DISTINCT id_compra_item), ' itens repetidos'),
       count(*) = count(DISTINCT id_compra_item),
       'src/pipeline/gold/06-fato_compras.sql: junção com a dim_fornecedor (vigências sobrepostas)'
FROM gold.fato_compras

UNION ALL
SELECT 3, 'contratos únicos na fato_contratos', '0 contratos repetidos',
       concat(count(*) - count(DISTINCT id_contrato), ' contratos repetidos'),
       count(*) = count(DISTINCT id_contrato),
       'src/pipeline/gold/07-fato_contratos.sql: junções com as dimensões'
FROM gold.fato_contratos

UNION ALL
SELECT 4, 'nenhuma chave substituta nula na fato_compras', '0 linhas',
       concat(count(*), ' linhas'),
       count(*) = 0,
       'src/pipeline/gold/06-fato_compras.sql: coalesce(..., -1) das chaves'
FROM gold.fato_compras
WHERE sk_data_publicacao IS NULL OR sk_data_resultado IS NULL OR sk_orgao IS NULL
   OR sk_fornecedor IS NULL OR sk_item IS NULL OR sk_modalidade IS NULL

UNION ALL
SELECT 5, 'nenhuma chave substituta nula na fato_contratos', '0 linhas',
       concat(count(*), ' linhas'),
       count(*) = 0,
       'src/pipeline/gold/07-fato_contratos.sql: coalesce(..., -1) das chaves'
FROM gold.fato_contratos
WHERE sk_data_inicio_vigencia IS NULL OR sk_data_fim_vigencia IS NULL OR sk_orgao IS NULL
   OR sk_fornecedor IS NULL OR sk_modalidade IS NULL

UNION ALL
SELECT 6, 'itens da Silver = fato_compras + rejeitadas', 'diferença 0',
       concat('silver=', s.n, ' fato=', f.n, ' rejeitadas=', r.n),
       s.n = f.n + r.n,
       'src/pipeline/gold/06-fato_compras.sql: itens_com_compra e itens_avaliados'
FROM (SELECT count(*) AS n FROM silver.silver_itens_compra i
      LEFT JOIN silver.silver_licitacoes l ON i.id_compra = l.id_compra
      WHERE coalesce(l.data_publicacao, i.data_item, CAST(i.data_atualizacao AS DATE)) IS NOT NULL) s
CROSS JOIN (SELECT count(*) AS n FROM gold.fato_compras) f
CROSS JOIN (SELECT count(*) AS n FROM quality._rejeitadas_fato_compras) r

UNION ALL
SELECT 7, 'contratos da Silver = fato_contratos', 'diferença 0',
       concat('silver=', s.n, ' fato=', f.n),
       s.n = f.n,
       'src/pipeline/gold/07-fato_contratos.sql'
FROM (SELECT count(*) AS n FROM silver.silver_contratos) s
CROSS JOIN (SELECT count(*) AS n FROM gold.fato_contratos) f

UNION ALL
SELECT 8, 'uma versão vigente por fornecedor', '0 fornecedores com 0 ou 2+ versões vigentes',
       concat(count(*), ' fornecedores'),
       count(*) = 0,
       'src/pipeline/gold/05-dim_fornecedor.sql: lead() da vigência'
FROM (SELECT ni_fornecedor FROM gold.dim_fornecedor
      GROUP BY ni_fornecedor HAVING count_if(registro_atual) <> 1)

UNION ALL
SELECT 9, 'membro desconhecido (-1) em todas as dimensões', '5 dimensões com o membro -1',
       concat(count(*), ' dimensões'),
       count(*) = 5,
       'src/pipeline/gold/0*-dim_*.sql: UNION ALL do membro -1'
FROM (
  SELECT 'dim_data' AS dim FROM gold.dim_data WHERE sk_data = -1
  UNION ALL SELECT 'dim_modalidade' FROM gold.dim_modalidade WHERE sk_modalidade = -1
  UNION ALL SELECT 'dim_orgao' FROM gold.dim_orgao WHERE sk_orgao = -1
  UNION ALL SELECT 'dim_item' FROM gold.dim_item WHERE sk_item = -1
  UNION ALL SELECT 'dim_fornecedor' FROM gold.dim_fornecedor WHERE sk_fornecedor = -1
)

UNION ALL
SELECT 10, 'quarentena só com regras do catálogo', '0 regras desconhecidas',
       concat(count(*), ' regras desconhecidas'),
       count(*) = 0,
       'src/compras/quality/results.py: CATALOGO'
FROM (
  SELECT explode(regra_violada) AS regra FROM quality.quarentena_licitacoes
  UNION ALL SELECT explode(regra_violada) FROM quality.quarentena_itens_compra
  UNION ALL SELECT explode(regra_violada) FROM quality.quarentena_contratos
  UNION ALL SELECT explode(regra_violada) FROM quality.quarentena_fornecedores
  UNION ALL SELECT explode(regra_violada) FROM quality.quarentena_orgaos
  UNION ALL SELECT explode(regra_violada) FROM quality.quarentena_catalogo
)
WHERE regra NOT IN ('DQ-02', 'DQ-03', 'DQ-04', 'DQ-05', 'DQ-06', 'DQ-07', 'DQ-08', 'DQ-10', 'DQ-11');

---------- resultado ----------
SELECT numero, teste, esperado, obtido, passou, onde_olhar
FROM testes
ORDER BY numero;

---------- falhas ----------
SELECT CASE
         WHEN count_if(NOT passou) > 0 THEN raise_error(concat(
           'Testes de qualidade com falha: ',
           array_join(collect_list(CASE WHEN NOT passou
             THEN concat(numero, ' ', teste, ' (esperado ', esperado, ', obtido ', obtido, '; veja ', onde_olhar, ')') END), ' | ')))
         ELSE 'testes de qualidade: 10 de 10 passaram'
       END AS testes_de_qualidade
FROM testes;
