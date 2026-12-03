# Landing → Bronze: carga histórica em CSV
# Os arquivos csv__<nome>.csv gravados pela CLI (compras-ingest csv) entram na mesma tabela da
# Bronze de cada entidade, por um fluxo de anexação próprio. Cada arquivo chega com separador
# e codificação próprios (ponto e vírgula ou vírgula; UTF-8 ou ISO-8859-1), detectados na
# primeira linha, e cada linha vira um payload JSON com os campos preenchidos. O endpoint é o
# prefixo do nome do arquivo e a janela é o ano da pasta data_referencia=<YYYY>.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from compras.common.csv_historico import linhas_como_json
from compras.config import ENTIDADES

catalogo = spark.conf.get("catalog")  # noqa: F821 (spark é injetado pelo pipeline)
landing = spark.conf.get("landing")  # noqa: F821
csv_para_json = F.udf(linhas_como_json, "array<string>")
CONTROLE_ANTES_DO_HASH = (
    "data_ingestao",
    "arquivo_origem",
    "fonte_dados",
    "data_referencia",
    "tipo_janela",
    "run_id",
    "run_id_ingestao",
    "baixado_em",
    "endpoint",
    "fanout",
    "sistema_origem",
    "regime_legal_origem",
)


def _fluxo_csv(entidade: str) -> None:
    @dp.append_flow(target=f"{catalogo}.bronze.bronze_{entidade}", name=f"csv_{entidade}")
    def _csv():
        arquivos = (
            spark.readStream.format("cloudFiles")  # noqa: F821
            .option("cloudFiles.format", "binaryFile")
            .option("pathGlobFilter", "csv__*.csv")
            .option("recursiveFileLookup", "true")
            .option("cloudFiles.allowOverwrites", "true")
            .load(f"{landing}/{entidade}/")
        )
        chave = F.regexp_extract(F.url_decode("path"), r"data_referencia=([^/]+)/", 1)
        nome = F.regexp_extract(F.url_decode("path"), r"/([^/]+)$", 1)
        return arquivos.select(
            F.current_timestamp().alias("data_ingestao"),
            F.col("path").alias("arquivo_origem"),
            F.lit("csv").alias("fonte_dados"),
            F.make_date(chave.cast("int"), F.lit(1), F.lit(1)).alias("data_referencia"),
            F.lit("ano").alias("tipo_janela"),
            F.lit(None).cast("string").alias("run_id"),
            F.lit(None).cast("string").alias("run_id_ingestao"),
            F.lit(None).cast("timestamp").alias("baixado_em"),
            F.split(nome, "__").getItem(0).alias("endpoint"),
            F.lit("csv").alias("fanout"),
            F.lit("csv").alias("sistema_origem"),
            F.lit(None).cast("string").alias("regime_legal_origem"),
            F.explode(csv_para_json("content")).alias("payload"),
        ).select(
            *CONTROLE_ANTES_DO_HASH,
            F.sha2("payload", 256).alias("hash_registro"),
            "payload",
            F.parse_json("payload").alias("payload_v"),
        )


for _entidade in ENTIDADES:
    _fluxo_csv(_entidade)
