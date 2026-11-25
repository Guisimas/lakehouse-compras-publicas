-- Comparação entre o job atual e o pipeline declarativo
-- Os dois rodam lado a lado: o job compras-semanal (e o backfill) grava em prd_compras, e o
-- job compras-medalhao-sdp lê o mesmo landing e grava em dev_compras_sdp. Estas consultas
-- comparam, camada a camada, a Silver chave a chave (pelo hash_linha), as fatos por ano_mes
-- (linhas e valor) e coluna a coluna, as dimensões, as versões da dim_fornecedor e a quarentena
-- aberta por regra. Só aparecem as linhas com diferença. Cada diferença precisa de uma
-- explicação na regra de negócio; nenhum número é ajustado à mão. Os meses do landing que o job
-- atual ainda não processou aparecem só do lado do pipeline. Em órgãos e catálogo,
-- data_atualizacao fica fora: no job atual ela foi gravada só com a data pelo primeiro run do
-- backfill (13/11/2026) e nunca regravada; o pipeline grava data e hora, como o código atual.
-- Na troca, substitua dev_compras_sdp por prd_compras_sdp.
--   python scripts/run_sql.py sql/comparacao_sdp.sql --profile <perfil da CLI>

---------- silver_orgaos ----------
SELECT 'orgaos' AS entidade,
       count_if(a.hash_linha IS NULL) AS so_no_pipeline,
       count_if(n.hash_linha IS NULL) AS so_no_job_atual,
       count_if(a.hash_linha IS NOT NULL AND n.hash_linha IS NOT NULL
                AND (NOT a.sistema_origem <=> n.sistema_origem OR NOT a.nome_uasg <=> n.nome_uasg OR NOT a.uf <=> n.uf OR NOT a.municipio <=> n.municipio OR NOT a.codigo_orgao <=> n.codigo_orgao OR NOT a.uso_sisg <=> n.uso_sisg OR NOT a.ativo <=> n.ativo OR NOT a.nome_orgao <=> n.nome_orgao OR NOT a.codigo_orgao_superior <=> n.codigo_orgao_superior OR NOT a.nome_orgao_superior <=> n.nome_orgao_superior OR NOT a.esfera <=> n.esfera OR NOT a.poder <=> n.poder OR NOT a.tipo_administracao <=> n.tipo_administracao)) AS versao_diferente
FROM prd_compras.silver.silver_orgaos a
FULL OUTER JOIN dev_compras_sdp.silver.silver_orgaos n USING (codigo_uasg);

---------- silver_catalogo ----------
SELECT 'catalogo' AS entidade,
       count_if(a.hash_linha IS NULL) AS so_no_pipeline,
       count_if(n.hash_linha IS NULL) AS so_no_job_atual,
       count_if(a.hash_linha IS NOT NULL AND n.hash_linha IS NOT NULL
                AND (NOT a.sistema_origem <=> n.sistema_origem OR NOT a.descricao <=> n.descricao OR NOT a.codigo_grupo <=> n.codigo_grupo OR NOT a.nome_grupo <=> n.nome_grupo OR NOT a.codigo_classe <=> n.codigo_classe OR NOT a.nome_classe <=> n.nome_classe OR NOT a.codigo_subclasse_pdm <=> n.codigo_subclasse_pdm OR NOT a.nome_subclasse_pdm <=> n.nome_subclasse_pdm OR NOT a.ativo <=> n.ativo)) AS versao_diferente
FROM prd_compras.silver.silver_catalogo a
FULL OUTER JOIN dev_compras_sdp.silver.silver_catalogo n USING (tipo_item, codigo_item);

---------- silver_licitacoes ----------
SELECT 'licitacoes' AS entidade,
       count_if(a.hash_linha IS NULL) AS so_no_pipeline,
       count_if(n.hash_linha IS NULL) AS so_no_job_atual,
       count_if(a.hash_linha <> n.hash_linha) AS versao_diferente
FROM prd_compras.silver.silver_licitacoes a
FULL OUTER JOIN dev_compras_sdp.silver.silver_licitacoes n USING (id_compra);

---------- silver_itens_compra ----------
SELECT 'itens_compra' AS entidade,
       count_if(a.hash_linha IS NULL) AS so_no_pipeline,
       count_if(n.hash_linha IS NULL) AS so_no_job_atual,
       count_if(a.hash_linha <> n.hash_linha) AS versao_diferente
FROM prd_compras.silver.silver_itens_compra a
FULL OUTER JOIN dev_compras_sdp.silver.silver_itens_compra n USING (id_compra_item);

---------- silver_contratos ----------
SELECT 'contratos' AS entidade,
       count_if(a.hash_linha IS NULL) AS so_no_pipeline,
       count_if(n.hash_linha IS NULL) AS so_no_job_atual,
       count_if(a.hash_linha <> n.hash_linha) AS versao_diferente
FROM prd_compras.silver.silver_contratos a
FULL OUTER JOIN dev_compras_sdp.silver.silver_contratos n USING (id_contrato);

---------- silver_fornecedores ----------
SELECT 'fornecedores' AS entidade,
       count_if(a.hash_linha IS NULL) AS so_no_pipeline,
       count_if(n.hash_linha IS NULL) AS so_no_job_atual,
       count_if(a.hash_linha <> n.hash_linha) AS versao_diferente
FROM prd_compras.silver.silver_fornecedores a
FULL OUTER JOIN dev_compras_sdp.silver.silver_fornecedores n USING (ni_fornecedor);

---------- fato_compras ----------
SELECT coalesce(a.ano_mes, n.ano_mes) AS ano_mes, a.linhas AS linhas_job_atual, n.linhas AS linhas_pipeline,
       a.valor AS valor_job_atual, n.valor AS valor_pipeline
FROM (SELECT ano_mes, count(*) AS linhas, sum(valor_total_item) AS valor FROM prd_compras.gold.fato_compras GROUP BY ano_mes) a
FULL OUTER JOIN (SELECT ano_mes, count(*) AS linhas, sum(valor_total_item) AS valor FROM dev_compras_sdp.gold.fato_compras GROUP BY ano_mes) n
  ON a.ano_mes = n.ano_mes
WHERE a.linhas IS DISTINCT FROM n.linhas OR a.valor IS DISTINCT FROM n.valor
ORDER BY 1;

---------- fato_contratos ----------
SELECT coalesce(a.ano_mes, n.ano_mes) AS ano_mes, a.linhas AS linhas_job_atual, n.linhas AS linhas_pipeline,
       a.valor AS valor_job_atual, n.valor AS valor_pipeline
FROM (SELECT ano_mes, count(*) AS linhas, sum(valor_global) AS valor FROM prd_compras.gold.fato_contratos GROUP BY ano_mes) a
FULL OUTER JOIN (SELECT ano_mes, count(*) AS linhas, sum(valor_global) AS valor FROM dev_compras_sdp.gold.fato_contratos GROUP BY ano_mes) n
  ON a.ano_mes = n.ano_mes
WHERE a.linhas IS DISTINCT FROM n.linhas OR a.valor IS DISTINCT FROM n.valor
ORDER BY 1;

---------- colunas_da_fato_compras ----------
SELECT count(*) AS itens_comuns,
       count_if(NOT a.valor_total_item <=> n.valor_total_item) AS valor,
       count_if(NOT a.quantidade <=> n.quantidade) AS quantidade,
       count_if(NOT a.sk_orgao <=> n.sk_orgao) AS orgao,
       count_if(NOT a.sk_item <=> n.sk_item) AS item,
       count_if(NOT a.sk_modalidade <=> n.sk_modalidade) AS modalidade,
       count_if(NOT a.sk_fornecedor <=> n.sk_fornecedor) AS fornecedor
FROM prd_compras.gold.fato_compras a
JOIN dev_compras_sdp.gold.fato_compras n USING (id_compra_item);

---------- chaves_das_fatos ----------
SELECT 'fato_compras' AS fato,
       (SELECT count(*) FROM prd_compras.gold.fato_compras a LEFT ANTI JOIN dev_compras_sdp.gold.fato_compras n USING (id_compra_item)) AS so_no_job_atual,
       (SELECT count(*) FROM dev_compras_sdp.gold.fato_compras n LEFT ANTI JOIN prd_compras.gold.fato_compras a USING (id_compra_item)) AS so_no_pipeline
UNION ALL
SELECT 'fato_contratos',
       (SELECT count(*) FROM prd_compras.gold.fato_contratos a LEFT ANTI JOIN dev_compras_sdp.gold.fato_contratos n USING (id_contrato)),
       (SELECT count(*) FROM dev_compras_sdp.gold.fato_contratos n LEFT ANTI JOIN prd_compras.gold.fato_contratos a USING (id_contrato));

---------- dimensoes ----------
SELECT * FROM (
  SELECT 'dim_orgao' AS dimensao, (SELECT count(*) FROM prd_compras.gold.dim_orgao) AS job_atual, (SELECT count(*) FROM dev_compras_sdp.gold.dim_orgao) AS pipeline
  UNION ALL SELECT 'dim_item', (SELECT count(*) FROM prd_compras.gold.dim_item), (SELECT count(*) FROM dev_compras_sdp.gold.dim_item)
  UNION ALL SELECT 'dim_modalidade', (SELECT count(*) FROM prd_compras.gold.dim_modalidade), (SELECT count(*) FROM dev_compras_sdp.gold.dim_modalidade)
  UNION ALL SELECT 'dim_data', (SELECT count(*) FROM prd_compras.gold.dim_data), (SELECT count(*) FROM dev_compras_sdp.gold.dim_data)
)
WHERE job_atual <> pipeline;

---------- dim_fornecedor ----------
SELECT 'job_atual' AS lado, count(*) AS versoes, count(DISTINCT ni_fornecedor) AS fornecedores,
       count_if(registro_atual) AS vigentes, count_if(origem_cadastro = 'inferido') AS inferidas
FROM prd_compras.gold.dim_fornecedor
UNION ALL
SELECT 'pipeline', count(*), count(DISTINCT ni_fornecedor), count_if(registro_atual),
       count_if(origem_cadastro = 'inferido')
FROM dev_compras_sdp.gold.dim_fornecedor;

---------- quarentena ----------
SELECT coalesce(a.regra, n.regra) AS regra, a.abertas AS abertas_job_atual, n.abertas AS abertas_pipeline
FROM (SELECT regra, count(*) AS abertas FROM prd_compras.quality.quarentena_itens_compra
      LATERAL VIEW explode(regra_violada) r AS regra WHERE NOT resolvido GROUP BY regra) a
FULL OUTER JOIN (SELECT regra, count(*) AS abertas FROM dev_compras_sdp.quality.quarentena_itens_compra
      LATERAL VIEW explode(regra_violada) r AS regra WHERE NOT resolvido GROUP BY regra) n
  ON a.regra = n.regra
ORDER BY 1;
