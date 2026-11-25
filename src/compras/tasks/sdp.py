"""Tasks do job do pipeline declarativo (``compras-medalhao-sdp``).

Ordem do job, seguindo o projeto modelo::

    planejar → ingestao → medalhao (pipeline) → qualidade_sdp → testes_de_qualidade → otimizar_sdp

``planejar`` e ``ingestao`` são as mesmas do job atual. Bronze, Silver e Gold ficam no
pipeline ``compras_medalhao`` (``src/pipeline``); aqui ficam as etapas imperativas que dependem
de estado entre execuções.
"""

from __future__ import annotations

import argparse
import logging

from compras.common.runtime import hoje_brt, parse_data
from compras.config import Settings

log = logging.getLogger("compras.tasks")

SKS_FATOS = {
    "fato_compras": [
        "sk_data_publicacao",
        "sk_data_resultado",
        "sk_orgao",
        "sk_fornecedor",
        "sk_item",
        "sk_modalidade",
    ],
    "fato_contratos": [
        "sk_data_inicio_vigencia",
        "sk_data_fim_vigencia",
        "sk_orgao",
        "sk_fornecedor",
        "sk_modalidade",
    ],
}


def _bool(v: str | bool) -> bool:
    return v if isinstance(v, bool) else str(v).strip().lower() in ("1", "true", "sim", "yes", "s")


def _janelas(texto: str | None) -> list:
    if not texto:
        return []
    return sorted({parse_data(t.strip()) for t in texto.split(",") if t.strip()})


def etapa_qualidade_sdp(args: argparse.Namespace, settings: Settings) -> None:
    """Depois do pipeline: quarentena, dq_resultados, DQ-16/17 e watermark do pipeline."""
    from pyspark.sql import functions as F

    from compras.bronze.controle import gravar_watermark, sincronizar_controle
    from compras.common.delta import tabela_existe
    from compras.common.spark import obter_spark
    from compras.ingestion.control import Controle
    from compras.ingestion.storage import LocalStorage
    from compras.quality import pos_pipeline
    from compras.quality.operational import checar_atualidade, checar_volume
    from compras.quality.reconciliation import checar_sks
    from compras.quality.results import RegistradorDQ

    spark = obter_spark()
    sincronizar_controle(spark, settings, Controle(LocalStorage(), settings.landing))
    dq = RegistradorDQ(spark, settings, args.run_id)
    pos_pipeline.processar(spark, settings, dq, args.run_id, hoje_brt())
    janelas = _janelas(args.janelas)
    resultados = checar_atualidade(spark, settings)
    resultados += checar_volume(spark, settings, janelas, vigente=True)
    # DQ-13 na tabela inteira, depois da publicação
    for nome, sks in SKS_FATOS.items():
        if tabela_existe(spark, settings.gold(nome)):
            resultados.append(checar_sks(spark.table(settings.gold(nome)), nome, sks, "*"))
    for r in resultados:
        dq.registrar(r)
    dq.falhar_se_critico(resultados)
    if janelas:
        gravar_watermark(spark, settings, "pipeline", "gold", max(janelas), args.run_id)
    avisos = (
        spark.table(settings.dq_resultados)
        .where(F.col("run_id") == args.run_id)
        .where(F.col("status").isin("aviso", "quarentena"))
        .count()
    )
    log.info("Run %s concluído com %s resultados de aviso/quarentena", args.run_id, avisos)
    if avisos and _bool(args.falhar_em_aviso):
        raise RuntimeError(f"{avisos} regras de aviso/quarentena reprovadas neste run")


def etapa_otimizar_sdp(args: argparse.Namespace, settings: Settings) -> None:
    from compras.common.spark import obter_spark
    from compras.maintenance.optimize import otimizar_sdp

    if not _bool(args.otimizar):
        log.info("Otimização desligada neste run (--otimizar false)")
        return
    otimizar_sdp(
        obter_spark(),
        settings,
        vacuum=_bool(args.vacuum),
        intervalo_dias=int(args.intervalo_otimizacao),
    )
