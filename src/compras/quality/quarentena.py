"""Quarentena: MERGE dos registros reprovados e resolução quando chegam corrigidos.

Uma linha por registro reprovado (``chave_registro`` + ``hash_registro`` + camada), com
todas as regras violadas. Repetir o run não duplica linhas; o registro que volta a ser
reprovado é reaberto; o que chega válido é marcado ``resolvido = true``.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from compras.config import Settings


def gravar_quarentena(
    spark: SparkSession,
    settings: Settings,
    entidade: str,
    reprovados: DataFrame,
    camada: str,
    run_id: str,
) -> None:
    """MERGE por (chave_registro, hash_registro): repetir o run não duplica linhas."""
    linhas = reprovados.select(
        "chave_registro",
        F.transform("_violacoes", lambda v: v.regra).alias("regra_violada"),
        F.array_join(
            F.transform("_violacoes", lambda v: F.concat(v.regra, F.lit(": "), v.motivo)), "; "
        ).alias("motivo_rejeicao"),
        F.lit(camada).alias("camada_origem"),
        F.current_timestamp().alias("data_processamento"),
        F.lit(run_id).alias("run_id"),
        F.col("data_referencia").cast("date").alias("data_referencia"),
        "endpoint",
        "arquivo_origem",
        "hash_registro",
        "payload",
        F.lit(False).alias("resolvido"),
        F.lit(None).cast("timestamp").alias("data_resolucao"),
    ).dropDuplicates(["chave_registro", "hash_registro"])
    (
        DeltaTable.forName(spark, settings.quarentena(entidade))
        .alias("t")
        .merge(
            linhas.alias("s"),
            "t.chave_registro = s.chave_registro AND t.hash_registro = s.hash_registro "
            "AND t.camada_origem = s.camada_origem",
        )
        .whenMatchedUpdate(
            set={
                "regra_violada": "s.regra_violada",
                "motivo_rejeicao": "s.motivo_rejeicao",
                "data_processamento": "s.data_processamento",
                "run_id": "s.run_id",
                "resolvido": "false",
                "data_resolucao": "CAST(NULL AS TIMESTAMP)",
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def resolver_quarentena(
    spark: SparkSession, settings: Settings, entidade: str, chaves_validas: DataFrame, camada: str
) -> None:
    """Registro que chegou corrigido sai da quarentena (``resolvido = true``)."""
    (
        DeltaTable.forName(spark, settings.quarentena(entidade))
        .alias("t")
        .merge(
            chaves_validas.select("chave_registro").distinct().alias("s"),
            f"t.chave_registro = s.chave_registro AND t.resolvido = false "
            f"AND t.camada_origem = '{camada}'",
        )
        .whenMatchedUpdate(set={"resolvido": "true", "data_resolucao": "current_timestamp()"})
        .execute()
    )
