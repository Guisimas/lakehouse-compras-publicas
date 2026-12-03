-- Fato de contratos
-- O grão é um contrato. Fica separada da fato_compras porque o valor do contrato e o valor dos
-- itens não podem ser somados na mesma tabela sem contar o mesmo dinheiro duas vezes. O
-- ano_mes é o do início da vigência. O órgão é a unidade gestora do contrato, a modalidade é a
-- da licitação de origem (ou "indefinido:<código>") e o fornecedor é a versão da
-- dim_fornecedor vigente no início do contrato; referência ausente vira sk = -1, e contrato sem
-- fornecedor identificado é só aviso (DQ-12). Antes de publicar, a checagem por ano_mes
-- confere chaves nulas (DQ-13), soma do valor global (DQ-14) e contagem de linhas (DQ-15)
-- contra a Silver; qualquer divergência interrompe a atualização.

---------- _stg_fato_contratos ----------
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW _stg_fato_contratos
COMMENT 'Fato de contratos montada, antes das checagens de reconciliação'
AS SELECT
  coalesce(CAST(year(c.data_vigencia_inicio) * 10000 + month(c.data_vigencia_inicio) * 100
                + dayofmonth(c.data_vigencia_inicio) AS INT), -1)                  AS sk_data_inicio_vigencia,
  coalesce(CAST(year(c.data_vigencia_fim) * 10000 + month(c.data_vigencia_fim) * 100
                + dayofmonth(c.data_vigencia_fim) AS INT), -1)                     AS sk_data_fim_vigencia,
  CAST(coalesce(o.sk_orgao, -1) AS BIGINT)                                         AS sk_orgao,
  CAST(coalesce(f.sk_fornecedor, -1) AS BIGINT)                                    AS sk_fornecedor,
  CAST(coalesce(m.sk_modalidade, -1) AS BIGINT)                                    AS sk_modalidade,
  c.id_contrato,
  c.numero_contrato,
  c.id_compra,
  coalesce(mc.regime_legal, c.regime_legal)                                        AS regime_legal,
  c.tipo_contrato,
  c.categoria,
  c.excluido,
  c.valor_global,
  c.valor_parcela,
  c.numero_parcelas,
  c.valor_acumulado,
  datediff(c.data_vigencia_fim, c.data_vigencia_inicio)                            AS prazo_dias,
  c.arquivo_origem,
  c.ultima_alteracao_run_id                                                        AS run_id,
  c.ano_mes
FROM silver_contratos c
LEFT JOIN modalidade_dos_contratos mc
  ON mc.id_contrato = c.id_contrato
LEFT JOIN ${catalog}.gold.dim_orgao o
  ON o.codigo_uasg = c.codigo_uasg
LEFT JOIN ${catalog}.gold.dim_modalidade m
  ON m.modalidade_chave = mc.modalidade_chave
LEFT JOIN ${catalog}.gold.dim_fornecedor f
  ON f.ni_fornecedor = c.ni_fornecedor
 AND coalesce(c.data_vigencia_inicio, current_date()) BETWEEN f.data_inicio_vigencia AND f.data_fim_vigencia;

---------- _checagem_fato_contratos ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.quality._checagem_fato_contratos (
  CONSTRAINT dq13_sem_sk_nula      EXPECT (sks_nulas = 0)                        ON VIOLATION FAIL UPDATE,
  CONSTRAINT dq14_soma_reconciliada EXPECT (abs(v_base - v_gold) <= 0.01)        ON VIOLATION FAIL UPDATE,
  CONSTRAINT dq15_linhas_conferem  EXPECT (n_base = n_gold)                      ON VIOLATION FAIL UPDATE
)
COMMENT 'Reconciliação Silver ↔ Gold da fato_contratos por ano_mes: linhas, valores e chaves nulas'
AS WITH base AS (
  SELECT ano_mes, count(*) AS n_base, coalesce(sum(valor_global), 0) AS v_base
  FROM silver_contratos GROUP BY ano_mes
),
gold AS (
  SELECT ano_mes, count(*) AS n_gold, coalesce(sum(valor_global), 0) AS v_gold,
         count_if(sk_data_inicio_vigencia IS NULL OR sk_data_fim_vigencia IS NULL OR sk_orgao IS NULL
                  OR sk_fornecedor IS NULL OR sk_modalidade IS NULL)          AS sks_nulas
  FROM _stg_fato_contratos GROUP BY ano_mes
)
SELECT ano_mes,
       coalesce(n_base, 0)    AS n_base,
       0                      AS n_rej,
       coalesce(n_gold, 0)    AS n_gold,
       coalesce(v_base, 0)    AS v_base,
       0                      AS v_rej,
       coalesce(v_gold, 0)    AS v_gold,
       coalesce(sks_nulas, 0) AS sks_nulas
FROM base
FULL OUTER JOIN gold USING (ano_mes);

---------- fato_contratos ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.fato_contratos
COMMENT 'Um contrato por linha, com órgão, fornecedor, modalidade, vigência, prazo e valores'
CLUSTER BY (ano_mes, sk_orgao, sk_fornecedor)
AS SELECT s.*
FROM _stg_fato_contratos s
CROSS JOIN (SELECT count(*) AS meses_conferidos FROM ${catalog}.quality._checagem_fato_contratos) c;
