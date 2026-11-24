-- Dimensão de modalidades
-- A modalidade é identificada pelo regime legal e pelo código do SIASG ("14133:5" é o pregão
-- pela Lei 14.133). A tabela de códigos do SIASG dá o nome e o grupo de cada código; pela Lei
-- 14.133 só existem concorrência, pregão, dispensa e inexigibilidade. Às modalidades previstas
-- somam-se as que aparecem na Silver, com o nome usado pela fonte, que prevalece sobre o da
-- tabela. A modalidade de um contrato é a da licitação de origem, quando ela existe; senão o
-- regime fica "indefinido", porque o módulo de contratos não o informa. O código é comparado
-- sem zeros à esquerda. Dispensa, inexigibilidade e inaplicabilidade são compras sem
-- licitação. O membro desconhecido (sk = -1) recebe as fatos sem modalidade.

---------- modalidades_siasg ----------
CREATE TEMPORARY VIEW modalidades_siasg AS
SELECT * FROM VALUES
  ('1',  'Convite',                                         'Convite'),
  ('2',  'Tomada de Preços',                                'Tomada de preços'),
  ('3',  'Concorrência',                                    'Concorrência'),
  ('4',  'Concorrência Internacional',                      'Concorrência'),
  ('5',  'Pregão',                                          'Pregão'),
  ('6',  'Dispensa de Licitação',                           'Dispensa'),
  ('7',  'Inexigibilidade de Licitação',                    'Inexigibilidade'),
  ('20', 'Concurso',                                        'Concurso'),
  ('22', 'Tomada de Preços por Técnica e Preço',            'Tomada de preços'),
  ('33', 'Concorrência por Técnica e Preço',                'Concorrência'),
  ('44', 'Concorrência Internacional por Técnica e Preço',  'Concorrência'),
  ('99', 'RDC',                                             'RDC')
AS t(codigo, nome, grupo);

---------- modalidade_dos_contratos ----------
CREATE TEMPORARY VIEW modalidade_dos_contratos AS
WITH contrato AS (
  SELECT c.id_contrato,
         c.nome_modalidade,
         coalesce(l.regime_legal,
                  CASE WHEN c.regime_legal <> 'indefinido' THEN c.regime_legal END,
                  'indefinido')                                                  AS regime_legal,
         coalesce(l.codigo_modalidade, c.codigo_modalidade)                      AS codigo_bruto
  FROM silver_contratos c
  LEFT JOIN silver_licitacoes l ON c.id_compra = l.id_compra
),
normalizado AS (
  SELECT *,
         CASE WHEN trim(codigo_bruto) IS NULL OR trim(codigo_bruto) = '' THEN NULL
              ELSE regexp_replace(trim(codigo_bruto), '^0+(?=.)', '') END        AS codigo
  FROM contrato
)
SELECT id_contrato,
       CASE WHEN codigo IS NOT NULL THEN concat_ws(':', regime_legal, codigo) END AS modalidade_chave,
       regime_legal,
       codigo,
       nome_modalidade
FROM normalizado;

---------- dim_modalidade ----------
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.dim_modalidade (
  CONSTRAINT chave_preenchida EXPECT (modalidade_chave IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Uma modalidade de compra por linha (regime legal e código), com nome, grupo e se é compra sem licitação'
AS WITH seed AS (
  SELECT concat(r.regime, ':', m.codigo)                                          AS modalidade_chave,
         r.regime                                                                 AS regime_legal,
         m.codigo,
         m.nome,
         m.grupo,
         m.grupo IN ('Dispensa', 'Inexigibilidade', 'Inaplicabilidade')           AS sem_licitacao
  FROM modalidades_siasg m
  CROSS JOIN VALUES ('14133'), ('8666'), ('indefinido') AS r(regime)
  WHERE r.regime <> '14133' OR m.codigo IN ('3', '5', '6', '7')
),
licitacao AS (
  SELECT regime_legal,
         CASE WHEN trim(codigo_modalidade) IS NULL OR trim(codigo_modalidade) = '' THEN NULL
              ELSE regexp_replace(trim(codigo_modalidade), '^0+(?=.)', '') END    AS codigo,
         nome_modalidade                                                          AS nome
  FROM silver_licitacoes
),
observada AS (
  SELECT modalidade_chave,
         min(regime_legal)                                                        AS regime_legal,
         min(codigo)                                                              AS codigo,
         max(nome)                                                                AS nome
  FROM (
    SELECT CASE WHEN codigo IS NOT NULL
                THEN concat_ws(':', coalesce(regime_legal, 'indefinido'), codigo) END AS modalidade_chave,
           regime_legal, codigo, nome
    FROM licitacao
    UNION ALL
    SELECT modalidade_chave, regime_legal, codigo, nome_modalidade
    FROM modalidade_dos_contratos
  )
  WHERE modalidade_chave IS NOT NULL
  GROUP BY modalidade_chave
),
modalidade AS (
  SELECT
    CASE WHEN xxhash64(modalidade_chave) = -1 THEN -2 ELSE xxhash64(modalidade_chave) END AS sk_modalidade,
    modalidade_chave,
    coalesce(s.regime_legal, o.regime_legal)                                      AS regime_legal,
    coalesce(s.codigo, o.codigo)                                                  AS codigo,
    coalesce(o.nome, s.nome, concat('Modalidade ', o.codigo))                     AS nome,
    coalesce(s.grupo, 'Outras')                                                   AS grupo,
    coalesce(s.sem_licitacao, false)                                              AS sem_licitacao,
    CASE WHEN s.modalidade_chave IS NOT NULL THEN 'seed' ELSE 'observada' END     AS origem
  FROM seed s
  FULL OUTER JOIN observada o USING (modalidade_chave)
  UNION ALL
  SELECT -1, 'desconhecido', NULL, NULL, 'Desconhecida', 'Desconhecida', NULL, 'sistema'
)
SELECT *,
       sha2(concat_ws('␟',
         coalesce(CAST(nome AS STRING), '␀'), coalesce(CAST(grupo AS STRING), '␀'),
         coalesce(CAST(sem_licitacao AS STRING), '␀'), coalesce(CAST(regime_legal AS STRING), '␀'),
         coalesce(CAST(codigo AS STRING), '␀'), coalesce(CAST(origem AS STRING), '␀')), 256) AS hash_atributos
FROM modalidade;
