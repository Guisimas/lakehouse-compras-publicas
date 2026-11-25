"""Avaliação Bronze → Silver, usada pelo pipeline declarativo (``src/pipeline/silver``).

Funções puras de DataFrame (sem escrita), aplicadas a cada lote de registros da Bronze:

1. DQ-01: confere se os campos de origem esperados vêm preenchidos em cada endpoint.
2. Mapeia cada endpoint para o schema canônico, converte tipos e normaliza (CNPJ, CPF
   mascarado, UASG com 6 dígitos).
3. Aplica DQ-02..DQ-08 e devolve ``_violacoes`` (vazio = registro válido).

A escolha da versão vencedora por chave (prioridade da fonte e atualização mais recente) é
do ``AUTO CDC`` em ``src/pipeline/silver/*.sql``; a quarentena e o ``dq_resultados`` são
gravados depois do pipeline, em ``compras.quality.pos_pipeline``.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from compras.common import exprs
from compras.silver.ordem import ORDEM_SILVER  # noqa: F401
from compras.silver.rules import RAW, aplicar_regras, regras_da_entidade
from compras.silver.schemas import (
    ORGAO_ATRIBUTOS,
    EntidadeSilver,
    resolver,
)
from compras.silver.schemas import (
    FonteVariante as Fonte,
)

LINHAGEM = (
    "endpoint",
    "fonte_dados",
    "data_referencia",
    "arquivo_origem",
    "hash_registro",
    "payload",
    "data_ingestao",
)

COLUNAS_TECNICAS = StructType(
    [
        StructField("prioridade_origem", IntegerType()),
        StructField("ano_mes", IntegerType()),
        StructField("hash_linha", StringType()),
        StructField("arquivo_origem", StringType()),
        StructField("hash_registro", StringType()),
        StructField("run_id_ingestao_bronze", StringType()),
        StructField("ultima_alteracao_run_id", StringType()),
        StructField("data_processamento", TimestampType()),
    ]
)

# Colunas do lote avaliado que não vão para a Silver (linhagem e resultado das regras).
COLUNAS_AVALIACAO = (
    "endpoint",
    "fonte_dados",
    "data_referencia",
    "data_ingestao",
    "payload",
    "chave_registro",
    "_violacoes",
)


# ------------------------------------------------------------------ schema da Silver
def tipo_spark(tipo: str) -> DataType:
    simples = {
        "date": DateType(),
        "timestamp": TimestampType(),
        "int": IntegerType(),
        "long": LongType(),
        "boolean": BooleanType(),
    }
    if tipo in simples:
        return simples[tipo]
    if tipo.startswith("decimal("):
        p, s = tipo[len("decimal(") : -1].split(",")
        return DecimalType(int(p), int(s))
    raise ValueError(f"Tipo desconhecido: {tipo}")


def schema_silver(ent: EntidadeSilver) -> StructType:
    tipos = {
        "string": StringType(),
        "texto": StringType(),
        "uasg": StringType(),
        "ni": StringType(),
    }
    campos = [StructField(c.nome, tipos.get(c.tipo) or tipo_spark(c.tipo)) for c in ent.colunas]
    if ent.tem_fornecedor:
        campos.append(StructField("tipo_pessoa", StringType()))
    if ent.nome == "orgaos":
        campos.extend(StructField(n, StringType()) for n in ORGAO_ATRIBUTOS if n != "codigo_orgao")
    return StructType(campos + COLUNAS_TECNICAS.fields)


def colunas_negocio(ent: EntidadeSilver) -> list[str]:
    extras = ["tipo_pessoa"] if ent.tem_fornecedor else []
    if ent.nome == "orgaos":
        extras += [n for n in ORGAO_ATRIBUTOS if n != "codigo_orgao"]
    return ent.nomes + extras


# ------------------------------------------------------------------ DQ-01
def checar_origem(bronze: DataFrame, ent: EntidadeSilver) -> DataFrame:
    """DQ-01: uma linha por endpoint do último run da Bronze, com ``falhou`` e o motivo.

    Endpoint sem mapeamento para a Silver também falha (exceto ``orgao``, que só enriquece
    as UASGs, e ``csv``).
    """
    fonte = Fonte()
    ultimo = (
        bronze.where(F.col("run_id_ingestao").isNotNull())
        .groupBy("run_id_ingestao")
        .agg(F.max("data_ingestao").alias("_quando"))
        .orderBy(F.col("_quando").desc())
        .limit(1)
        .select(F.col("run_id_ingestao").alias("_run"))
    )
    lote = bronze.join(ultimo, F.col("run_id_ingestao") == F.col("_run")).where(
        F.col("endpoint") != "csv"
    )
    partes = []
    endpoints = set(ent.obrigatorias_origem) | set(ent.mapeamentos)
    for endpoint in sorted(endpoints):
        obrigatorias = ent.obrigatorias_origem.get(endpoint, ())
        sub = lote.where(F.col("endpoint") == endpoint)
        vazias = [F.when(F.count(fonte.c(c)) == 0, F.lit(c)) for c in obrigatorias] or [
            F.lit(None).cast("string")
        ]
        partes.append(
            sub.groupBy()
            .agg(
                F.count("*").alias("linhas"),
                F.max("run_id_ingestao").alias("run_id"),
                F.filter(F.array(*vazias), lambda x: x.isNotNull()).alias("problemas"),
            )
            .where(F.col("linhas") > 0)
            .select(F.lit(endpoint).alias("endpoint"), "run_id", "linhas", "problemas")
        )
    conhecidos = list(endpoints | ({"orgao"} if ent.nome == "orgaos" else set()))
    sem_mapa = (
        lote.where(~F.col("endpoint").isin(conhecidos))
        .groupBy("endpoint")
        .agg(F.count("*").alias("linhas"), F.max("run_id_ingestao").alias("run_id"))
        .select(
            "endpoint",
            "run_id",
            "linhas",
            F.array(F.lit("sem mapeamento para a Silver")).alias("problemas"),
        )
    )
    out = sem_mapa
    for p in partes:
        out = out.unionByName(p)
    return out.select(
        F.lit(ent.nome).alias("entidade"),
        "endpoint",
        "run_id",
        "linhas",
        "problemas",
        (F.size("problemas") > 0).alias("falhou"),
        F.when(
            F.size("problemas") > 0,
            F.concat(
                F.col("endpoint"),
                F.lit(": colunas ausentes/vazias "),
                F.array_join("problemas", ", "),
            ),
        )
        .otherwise(F.col("endpoint"))
        .alias("detalhe"),
    )


# ------------------------------------------------------------------ complementos
_ID_CONTRATACAO_PNCP = r"^(\d{14})-\d+-(\d+)/(\d{4})$"


def _compra_pncp(id_contratacao: Column) -> Column:
    """``cnpj-1-seq/ano`` → ``cnpj-ano-seq``, o mesmo fan-out que a ingestão grava."""

    def parte(n: int) -> Column:
        return F.regexp_extract(id_contratacao, _ID_CONTRATACAO_PNCP, n)

    return F.when(
        id_contratacao.rlike(_ID_CONTRATACAO_PNCP),
        F.concat_ws("-", parte(1), parte(3), exprs.inteiro(parte(2)).cast("string")),
    )


def catalogo_pncp(bronze_itens: DataFrame) -> DataFrame:
    """Código do catálogo vindo da API do PNCP, por ``id_compra_item``.

    O endpoint de itens do dadosabertos manda o código vazio desde mai/2026. O complemento
    ``pncp_itens_catalogo`` chega por compra (fan-out ``cnpj-ano-seq``) e casa com o item pelo
    número do item na compra.
    """
    fonte = Fonte()
    complemento = (
        bronze_itens.where(F.col("endpoint") == "pncp_itens_catalogo")
        .select(
            F.col("fanout").alias("_compra"),
            exprs.inteiro(fonte.c("numeroItem")).alias("_numero"),
            exprs.texto(fonte.c("catalogoCodigoItem")).alias("_codigo"),
        )
        .where(F.col("_codigo").isNotNull())
    )
    return (
        bronze_itens.where(F.col("endpoint") == "pncp_itens")
        .select(
            fonte.c("idCompraItem").alias("id_compra_item"),
            _compra_pncp(fonte.c("idContratacaoPNCP")).alias("_compra"),
            exprs.inteiro(fonte.c("numeroItemPncp", "numeroItemCompra")).alias("_numero"),
        )
        .join(complemento, on=["_compra", "_numero"])
        .groupBy("id_compra_item")
        .agg(F.max("_codigo").alias("_codigo_pncp"))
    )


def orgao_atributos(bronze_orgaos: DataFrame) -> DataFrame:
    """Atributos do órgão (endpoint ``orgao``), na carga mais recente de cada código."""
    fonte = Fonte()
    orgaos = bronze_orgaos.where(F.col("endpoint") == "orgao").select(
        *[resolver(v, fonte).cast("string").alias(k) for k, v in ORGAO_ATRIBUTOS.items()],
        F.col("data_referencia").alias("_dr"),
        F.col("data_ingestao").alias("_di"),
    )
    w = Window.partitionBy("codigo_orgao").orderBy(F.col("_dr").desc(), F.col("_di").desc())
    return (
        orgaos.where(F.col("codigo_orgao").isNotNull())
        .withColumn("_rn", F.row_number().over(w))
        .where("_rn = 1")
        .drop("_rn", "_dr", "_di")
    )


def inicio_dos_runs(*bronzes: DataFrame) -> DataFrame:
    """Início e fim de cada run da ingestão (primeiro e último download).

    No job atual, uma versão empatada (mesma fonte e mesma atualização) que chega num run
    posterior substitui a anterior; o início do run reproduz essa ordem no ``SEQUENCE BY``.
    O fim do run é o dia da carga da ``dim_fornecedor`` (o ``data_carga`` do job atual), que
    não muda quando o pipeline é reprocessado.
    """
    partes = [b.select("run_id_ingestao", "baixado_em") for b in bronzes]
    todos = partes[0]
    for p in partes[1:]:
        todos = todos.unionByName(p)
    return (
        todos.where(F.col("run_id_ingestao").isNotNull())
        .groupBy(F.col("run_id_ingestao").alias("run_id_ingestao_bronze"))
        .agg(F.min("baixado_em").alias("inicio_run"), F.max("baixado_em").alias("fim_run"))
    )


# ------------------------------------------------------------------ etapas
def mapear(bronze: DataFrame, ent: EntidadeSilver) -> DataFrame:
    """Une os endpoints no schema canônico (ainda texto) + linhagem + prioridade."""
    fonte = Fonte()
    partes = []
    for endpoint, mapa in ent.mapeamentos.items():
        sub = bronze.where(F.col("endpoint") == endpoint)
        selecao = [
            resolver(mapa[c], fonte).cast("string").alias(c)
            if c in mapa
            else F.lit(None).cast("string").alias(c)
            for c in ent.nomes
            if c != "sistema_origem"
        ]
        partes.append(
            sub.select(
                *selecao,
                F.coalesce(F.col("sistema_origem"), F.lit(endpoint)).alias("sistema_origem"),
                F.lit(ent.prioridade.get(endpoint, 9)).alias("prioridade_origem"),
                F.col("run_id_ingestao").alias("run_id_ingestao_bronze"),
                *LINHAGEM,
            )
        )
    out = partes[0]
    for p in partes[1:]:
        out = out.unionByName(p)
    return out


def tipar(df: DataFrame, ent: EntidadeSilver) -> DataFrame:
    """Guarda o texto original em ``_raw_*`` e converte cada coluna para o tipo canônico."""
    for c in ent.colunas:
        df = df.withColumn(RAW + c.nome, F.col(c.nome))
    if ent.tem_fornecedor:
        df = df.withColumn("tipo_pessoa", exprs.tipo_pessoa(F.col("ni_fornecedor")))
    for c in ent.colunas:
        df = df.withColumn(c.nome, exprs.converter(F.col(c.nome), c.tipo))
    if ent.nome == "itens_compra":
        # Completa unitário/total quando a fonte só traz um dos dois.
        df = (
            df.withColumn(
                "valor_total_estimado",
                F.coalesce(
                    "valor_total_estimado",
                    (F.col("quantidade") * F.col("valor_unitario_estimado")).cast("decimal(18,2)"),
                ),
            )
            .withColumn(
                "valor_unitario_estimado",
                F.coalesce(
                    "valor_unitario_estimado",
                    F.when(
                        F.col("quantidade") > 0,
                        (F.col("valor_total_estimado") / F.col("quantidade")).cast("decimal(18,4)"),
                    ),
                ),
            )
            .withColumn(
                "valor_total_homologado",
                F.coalesce(
                    "valor_total_homologado",
                    (F.col("quantidade_homologada") * F.col("valor_unitario_homologado")).cast(
                        "decimal(18,2)"
                    ),
                ),
            )
        )
    if ent.data_evento:
        evt = F.coalesce(F.col(ent.data_evento).cast("date"), F.col("data_referencia"))
        df = df.withColumn("ano_mes", (F.year(evt) * 100 + F.month(evt)).cast("int"))
    else:
        df = df.withColumn("ano_mes", F.lit(None).cast("int"))
    return df


def chave_registro(ent: EntidadeSilver) -> Column:
    partes = [F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in ent.chave]
    chave = F.concat_ws("|", *partes)
    todas_nulas = F.lit(True)
    for c in ent.chave:
        todas_nulas = todas_nulas & F.col(c).isNull()
    return F.when(todas_nulas, F.concat(F.lit("hash:"), F.col("hash_registro"))).otherwise(chave)


def avaliar(
    bronze: DataFrame,
    ent: EntidadeSilver,
    valor_maximo: int,
    catalogo: DataFrame | None = None,
    orgaos: DataFrame | None = None,
    runs: DataFrame | None = None,
) -> DataFrame:
    """Lote da Bronze → lote avaliado: colunas da Silver + linhagem + ``_violacoes``.

    ``payload`` só é mantido nos registros reprovados (é o que a quarentena guarda);
    ``inicio_run`` (de ``inicio_dos_runs``) entra no desempate entre versões.
    """
    mapeado = mapear(bronze, ent)
    if runs is not None:
        mapeado = mapeado.join(runs, on="run_id_ingestao_bronze", how="left")
    else:
        mapeado = mapeado.withColumn("inicio_run", F.lit(None).cast("timestamp")).withColumn(
            "fim_run", F.lit(None).cast("timestamp")
        )
    if ent.nome == "orgaos" and orgaos is not None:
        mapeado = mapeado.join(orgaos, on="codigo_orgao", how="left")
    if ent.nome == "orgaos" and orgaos is None:
        for n in ORGAO_ATRIBUTOS:
            if n != "codigo_orgao":
                mapeado = mapeado.withColumn(n, F.lit(None).cast("string"))
    if ent.nome == "itens_compra" and catalogo is not None:
        mapeado = (
            mapeado.join(catalogo, on="id_compra_item", how="left")
            .withColumn(
                "codigo_item_catalogo",
                F.when(
                    F.col("endpoint") == "pncp_itens",
                    F.coalesce(F.col("codigo_item_catalogo"), F.col("_codigo_pncp")),
                ).otherwise(F.col("codigo_item_catalogo")),
            )
            .drop("_codigo_pncp")
        )
    tipado = tipar(mapeado, ent).withColumn("chave_registro", chave_registro(ent))
    regras = regras_da_entidade(ent, valor_maximo)
    avaliado = aplicar_regras(tipado, regras)
    schema = schema_silver(ent)
    tecnicas = {"hash_linha", "ultima_alteracao_run_id", "data_processamento"}
    return avaliado.select(
        *[
            F.col(f.name).cast(f.dataType).alias(f.name)
            for f in schema.fields
            if f.name not in tecnicas
        ],
        exprs.hash_colunas(*colunas_negocio(ent)).alias("hash_linha"),
        F.col("run_id_ingestao_bronze").alias("ultima_alteracao_run_id"),
        F.current_timestamp().alias("data_processamento"),
        "endpoint",
        "fonte_dados",
        F.col("data_referencia").cast("date").alias("data_referencia"),
        "data_ingestao",
        "inicio_run",
        "fim_run",
        F.when(F.size("_violacoes") > 0, F.col("payload")).alias("payload"),
        "chave_registro",
        "_violacoes",
    )
