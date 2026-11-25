-- Cópia do histórico de qualidade e de controle para o catálogo do pipeline declarativo
-- Na troca para o pipeline, o histórico que o job atual acumulou em prd_compras passa para prd_compras_sdp:
-- o resultado de cada regra (dq_resultados, que alimenta o alerta e a página de qualidade do
-- dashboard), a quarentena de cada entidade com as datas de resolução e o watermark que guia o
-- planejamento das janelas. Roda uma vez, antes do primeiro run do job compras-medalhao-sdp em
-- produção. Cada tabela é criada com a estrutura da original quando ainda não existe, e só
-- recebe as linhas se estiver vazia, então rodar de novo não duplica nada. O log da ingestão
-- não entra: ele é reconstruído a partir dos arquivos de controle do landing.
--   python scripts/run_sql.py scripts/copiar_qualidade.sql --profile <perfil da CLI>

---------- dq_resultados ----------
CREATE TABLE IF NOT EXISTS prd_compras_sdp.quality.dq_resultados LIKE prd_compras.quality.dq_resultados;
INSERT INTO prd_compras_sdp.quality.dq_resultados
SELECT * FROM prd_compras.quality.dq_resultados
WHERE NOT EXISTS (SELECT 1 FROM prd_compras_sdp.quality.dq_resultados);

---------- quarentena_orgaos ----------
CREATE TABLE IF NOT EXISTS prd_compras_sdp.quality.quarentena_orgaos LIKE prd_compras.quality.quarentena_orgaos;
INSERT INTO prd_compras_sdp.quality.quarentena_orgaos
SELECT * FROM prd_compras.quality.quarentena_orgaos
WHERE NOT EXISTS (SELECT 1 FROM prd_compras_sdp.quality.quarentena_orgaos);

---------- quarentena_catalogo ----------
CREATE TABLE IF NOT EXISTS prd_compras_sdp.quality.quarentena_catalogo LIKE prd_compras.quality.quarentena_catalogo;
INSERT INTO prd_compras_sdp.quality.quarentena_catalogo
SELECT * FROM prd_compras.quality.quarentena_catalogo
WHERE NOT EXISTS (SELECT 1 FROM prd_compras_sdp.quality.quarentena_catalogo);

---------- quarentena_licitacoes ----------
CREATE TABLE IF NOT EXISTS prd_compras_sdp.quality.quarentena_licitacoes LIKE prd_compras.quality.quarentena_licitacoes;
INSERT INTO prd_compras_sdp.quality.quarentena_licitacoes
SELECT * FROM prd_compras.quality.quarentena_licitacoes
WHERE NOT EXISTS (SELECT 1 FROM prd_compras_sdp.quality.quarentena_licitacoes);

---------- quarentena_itens_compra ----------
CREATE TABLE IF NOT EXISTS prd_compras_sdp.quality.quarentena_itens_compra LIKE prd_compras.quality.quarentena_itens_compra;
INSERT INTO prd_compras_sdp.quality.quarentena_itens_compra
SELECT * FROM prd_compras.quality.quarentena_itens_compra
WHERE NOT EXISTS (SELECT 1 FROM prd_compras_sdp.quality.quarentena_itens_compra);

---------- quarentena_contratos ----------
CREATE TABLE IF NOT EXISTS prd_compras_sdp.quality.quarentena_contratos LIKE prd_compras.quality.quarentena_contratos;
INSERT INTO prd_compras_sdp.quality.quarentena_contratos
SELECT * FROM prd_compras.quality.quarentena_contratos
WHERE NOT EXISTS (SELECT 1 FROM prd_compras_sdp.quality.quarentena_contratos);

---------- quarentena_fornecedores ----------
CREATE TABLE IF NOT EXISTS prd_compras_sdp.quality.quarentena_fornecedores LIKE prd_compras.quality.quarentena_fornecedores;
INSERT INTO prd_compras_sdp.quality.quarentena_fornecedores
SELECT * FROM prd_compras.quality.quarentena_fornecedores
WHERE NOT EXISTS (SELECT 1 FROM prd_compras_sdp.quality.quarentena_fornecedores);

---------- ctl_watermark ----------
CREATE TABLE IF NOT EXISTS prd_compras_sdp.ctl.ctl_watermark LIKE prd_compras.ctl.ctl_watermark;
INSERT INTO prd_compras_sdp.ctl.ctl_watermark
SELECT * FROM prd_compras.ctl.ctl_watermark
WHERE NOT EXISTS (SELECT 1 FROM prd_compras_sdp.ctl.ctl_watermark);
