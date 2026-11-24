-- Dimensão de datas
-- A dim_data é gerada, e não lida de uma fonte: um dia por linha de 2010 a 2035, com ano,
-- trimestre, mês, dia da semana em português e o ano fiscal, que no governo federal é o ano
-- civil. A chave é a data no formato yyyymmdd. O membro desconhecido (sk_data = -1) recebe as
-- fatos sem data.

---------- dim_data ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.dim_data (
  CONSTRAINT sk_data_unica EXPECT (sk_data IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Um dia por linha, de 2010 a 2035, mais o membro desconhecido (sk_data = -1)'
AS WITH dias AS (
  SELECT explode(sequence(DATE'2010-01-01', DATE'2035-12-31', INTERVAL 1 DAY)) AS data
)
SELECT
  CAST(year(data) * 10000 + month(data) * 100 + dayofmonth(data) AS INT)        AS sk_data,
  data,
  year(data)                                                                     AS ano,
  quarter(data)                                                                  AS trimestre,
  month(data)                                                                    AS mes,
  element_at(array('janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho',
                   'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'), month(data)) AS nome_mes,
  CAST(year(data) * 100 + month(data) AS INT)                                    AS ano_mes,
  dayofmonth(data)                                                               AS dia,
  dayofweek(data)                                                                AS dia_semana,
  element_at(array('domingo', 'segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado'),
             dayofweek(data))                                                    AS nome_dia_semana,
  dayofweek(data) IN (1, 7)                                                      AS fim_de_semana,
  year(data)                                                                     AS ano_fiscal
FROM dias
UNION ALL
SELECT -1, CAST(NULL AS DATE), CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT),
       'desconhecido', CAST(NULL AS INT), CAST(NULL AS INT), CAST(NULL AS INT),
       'desconhecido', CAST(NULL AS BOOLEAN), CAST(NULL AS INT);
