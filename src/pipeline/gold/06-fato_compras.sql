-- Fato de compras
-- O grão é um item de uma licitação ou compra direta. Cada item da Silver recebe os atributos
-- da compra a que pertence (regime legal, UASG, modalidade, exclusão e data de publicação, que
-- define o ano_mes); sem a compra, valem os do próprio item. Item sem compra válida (DQ-11) ou
-- com compra de UASG ausente da dim_orgao (DQ-10) não entra na fato e vai para
-- quality._rejeitadas_fato_compras, de onde segue para a quarentena depois do pipeline. As
-- demais referências ausentes (item de catálogo, modalidade, fornecedor) viram sk = -1. O
-- fornecedor é a versão da dim_fornecedor vigente na data do resultado, ou na data do evento.
-- Quantidade e valores são os homologados, quando há resultado, e os estimados, quando não
-- há. Antes de publicar, a checagem por ano_mes confere que nenhuma chave substituta é nula
-- (DQ-13), que a soma dos valores na fato é a da Silver menos as rejeitadas (DQ-14) e que as
-- linhas da Silver são as da fato mais as rejeitadas (DQ-15); qualquer divergência interrompe
-- a atualização e a fato publicada não muda.

---------- itens_com_compra ----------
CREATE TEMPORARY VIEW itens_com_compra AS
WITH juntado AS (
  SELECT i.id_compra_item, i.id_compra, i.numero_item, i.tipo_item, i.codigo_item_catalogo,
         i.unidade, i.quantidade, i.valor_unitario_estimado, i.valor_total_estimado,
         i.quantidade_homologada, i.valor_unitario_homologado, i.valor_total_homologado,
         i.ni_fornecedor, i.sistema_origem, i.data_resultado, i.arquivo_origem, i.hash_registro,
         i.ultima_alteracao_run_id,
         l.id_compra                                                              AS l_id_compra,
         l.ultima_alteracao_run_id                                                AS l_run_id,
         coalesce(l.regime_legal, i.regime_legal)                                 AS regime_legal_compra,
         coalesce(l.codigo_uasg, i.codigo_uasg)                                   AS uasg_compra,
         coalesce(l.codigo_modalidade, i.codigo_modalidade)                       AS modalidade_compra,
         coalesce(l.excluido, false)                                              AS compra_excluida,
         coalesce(l.data_publicacao, i.data_item, CAST(i.data_atualizacao AS DATE)) AS data_evento
  FROM silver_itens_compra i
  LEFT JOIN silver_licitacoes l ON i.id_compra = l.id_compra
)
SELECT *,
       CAST(year(data_evento) * 100 + month(data_evento) AS INT)                  AS ano_mes,
       coalesce(valor_total_homologado, valor_total_estimado)                     AS valor_base
FROM juntado
WHERE data_evento IS NOT NULL;

---------- itens_avaliados ----------
CREATE TEMPORARY VIEW itens_avaliados AS
SELECT b.*,
       o.sk_orgao,
       filter(array(
         CASE WHEN b.l_id_compra IS NULL
              THEN named_struct('regra', 'DQ-11', 'motivo', 'item sem compra válida na Silver') END,
         CASE WHEN o.sk_orgao IS NULL
              THEN named_struct('regra', 'DQ-10', 'motivo', 'compra sem órgão (UASG) válido na dim_orgao') END
       ), x -> x IS NOT NULL)                                                     AS _violacoes
FROM itens_com_compra b
LEFT JOIN (SELECT codigo_uasg, sk_orgao FROM ${catalog}.gold.dim_orgao WHERE sk_orgao <> -1) o
  ON b.uasg_compra = o.codigo_uasg;

---------- _rejeitadas_fato_compras ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.quality._rejeitadas_fato_compras
COMMENT 'Itens que não entram na fato_compras (sem compra válida ou sem órgão), com as regras violadas, para a quarentena'
AS SELECT
  id_compra_item                                                                   AS chave_registro,
  id_compra,
  _violacoes,
  sistema_origem                                                                   AS endpoint,
  arquivo_origem,
  hash_registro,
  data_evento                                                                      AS data_referencia,
  ano_mes,
  valor_base,
  ultima_alteracao_run_id,
  l_run_id,
  to_json(struct(id_compra_item, id_compra, numero_item, tipo_item, codigo_item_catalogo, unidade,
                 quantidade, valor_unitario_estimado, valor_total_estimado, quantidade_homologada,
                 valor_unitario_homologado, valor_total_homologado, ni_fornecedor, sistema_origem,
                 data_resultado, arquivo_origem, hash_registro, l_id_compra, regime_legal_compra,
                 uasg_compra, modalidade_compra, compra_excluida, data_evento, ano_mes)) AS payload
FROM itens_avaliados
WHERE size(_violacoes) > 0;

---------- _stg_fato_compras ----------
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW _stg_fato_compras
COMMENT 'Fato de compras montada, antes das checagens de reconciliação'
AS WITH valida AS (
  SELECT *,
         concat_ws(':', tipo_item, codigo_item_catalogo)                          AS item_chave,
         CASE WHEN regexp_replace(trim(modalidade_compra), '^0+(?=.)', '') IS NOT NULL
                   AND trim(modalidade_compra) <> ''
              THEN concat_ws(':', coalesce(regime_legal_compra, 'indefinido'),
                             regexp_replace(trim(modalidade_compra), '^0+(?=.)', '')) END AS modalidade_chave,
         coalesce(data_resultado, data_evento, current_date())                    AS data_fornecedor
  FROM itens_avaliados
  WHERE size(_violacoes) = 0
)
SELECT
  CAST(year(v.data_evento) * 10000 + month(v.data_evento) * 100 + dayofmonth(v.data_evento) AS INT) AS sk_data_publicacao,
  coalesce(CAST(year(v.data_resultado) * 10000 + month(v.data_resultado) * 100
                + dayofmonth(v.data_resultado) AS INT), -1)                       AS sk_data_resultado,
  CAST(v.sk_orgao AS BIGINT)                                                       AS sk_orgao,
  CAST(coalesce(f.sk_fornecedor, -1) AS BIGINT)                                    AS sk_fornecedor,
  CAST(coalesce(it.sk_item, -1) AS BIGINT)                                         AS sk_item,
  CAST(coalesce(m.sk_modalidade, -1) AS BIGINT)                                    AS sk_modalidade,
  v.id_compra_item,
  v.id_compra,
  v.numero_item,
  upper(CASE WHEN trim(v.unidade) = '' THEN NULL ELSE trim(v.unidade) END)         AS unidade,
  v.regime_legal_compra                                                            AS regime_legal,
  v.sistema_origem,
  v.compra_excluida,
  coalesce(v.quantidade_homologada, v.quantidade)                                  AS quantidade,
  coalesce(v.valor_unitario_homologado, v.valor_unitario_estimado)                 AS valor_unitario,
  coalesce(v.valor_total_homologado, v.valor_total_estimado)                       AS valor_total_item,
  v.valor_total_estimado                                                           AS valor_estimado,
  v.valor_total_homologado                                                         AS valor_homologado,
  v.valor_total_homologado IS NULL                                                 AS valor_eh_estimado,
  v.arquivo_origem,
  v.ultima_alteracao_run_id                                                        AS run_id,
  v.ano_mes
FROM valida v
LEFT JOIN ${catalog}.gold.dim_item it
  ON it.item_chave = v.item_chave
LEFT JOIN ${catalog}.gold.dim_modalidade m
  ON m.modalidade_chave = v.modalidade_chave
LEFT JOIN ${catalog}.gold.dim_fornecedor f
  ON f.ni_fornecedor = v.ni_fornecedor
 AND v.data_fornecedor BETWEEN f.data_inicio_vigencia AND f.data_fim_vigencia;

---------- _checagem_fato_compras ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.quality._checagem_fato_compras (
  CONSTRAINT dq13_sem_sk_nula      EXPECT (sks_nulas = 0)                                ON VIOLATION FAIL UPDATE,
  CONSTRAINT dq14_soma_reconciliada EXPECT (abs((v_base - v_rej) - v_gold) <= 0.01)      ON VIOLATION FAIL UPDATE,
  CONSTRAINT dq15_linhas_conferem  EXPECT (n_base = n_gold + n_rej)                      ON VIOLATION FAIL UPDATE
)
COMMENT 'Reconciliação Silver ↔ Gold da fato_compras por ano_mes: linhas, valores e chaves nulas'
AS WITH base AS (
  SELECT ano_mes, count(*) AS n_base, coalesce(sum(valor_base), 0) AS v_base
  FROM itens_avaliados GROUP BY ano_mes
),
rejeitadas AS (
  SELECT ano_mes, count(*) AS n_rej, coalesce(sum(valor_base), 0) AS v_rej
  FROM itens_avaliados WHERE size(_violacoes) > 0 GROUP BY ano_mes
),
gold AS (
  SELECT ano_mes, count(*) AS n_gold, coalesce(sum(valor_total_item), 0) AS v_gold,
         count_if(sk_data_publicacao IS NULL OR sk_data_resultado IS NULL OR sk_orgao IS NULL
                  OR sk_fornecedor IS NULL OR sk_item IS NULL OR sk_modalidade IS NULL) AS sks_nulas
  FROM _stg_fato_compras GROUP BY ano_mes
)
SELECT ano_mes,
       coalesce(n_base, 0)    AS n_base,
       coalesce(n_rej, 0)     AS n_rej,
       coalesce(n_gold, 0)    AS n_gold,
       coalesce(v_base, 0)    AS v_base,
       coalesce(v_rej, 0)     AS v_rej,
       coalesce(v_gold, 0)    AS v_gold,
       coalesce(sks_nulas, 0) AS sks_nulas
FROM base
FULL OUTER JOIN rejeitadas USING (ano_mes)
FULL OUTER JOIN gold USING (ano_mes);

---------- fato_compras ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.fato_compras
COMMENT 'Um item de compra por linha, com órgão, fornecedor, item, modalidade, datas, quantidade e valores'
CLUSTER BY (ano_mes, sk_orgao, sk_fornecedor, sk_item)
AS SELECT s.*
FROM _stg_fato_compras s
CROSS JOIN (SELECT count(*) AS meses_conferidos FROM ${catalog}.quality._checagem_fato_compras) c;
