"""Entrypoint das tasks do Databricks Workflows (``compras-task <etapa> ...``).

Ordem do job semanal::

    planejar → ingestao → medalhao (pipeline) → qualidade → testes_de_qualidade → otimizar

Bronze, Silver e Gold ficam no pipeline declarativo ``compras_medalhao`` (``src/pipeline``);
aqui ficam as etapas imperativas. Cada etapa é idempotente. ``planejar`` decide as janelas do
run e as publica como task value (``janelas``); ingestão e qualidade recebem
``--janelas {{tasks.planejar.values.janelas}}``. O ``run_id`` é o id do run do job, gravado
pela ingestão em cada página e levado pelo pipeline até a Gold.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date, timedelta

from compras.common.runtime import hoje_brt, novo_run_id, parse_data, planejar_janelas
from compras.config import ENTIDADES, Settings
from compras.silver.ordem import ORDEM_SILVER  # noqa: F401 (usado pelos testes)

log = logging.getLogger("compras.tasks")


def _bool(v: str | bool) -> bool:
    return v if isinstance(v, bool) else str(v).strip().lower() in ("1", "true", "sim", "yes", "s")


def _janelas(texto: str | None) -> list[date]:
    if not texto:
        return []
    return sorted({parse_data(t.strip()) for t in texto.split(",") if t.strip()})


def _set_task_value(chave: str, valor: str) -> None:
    try:
        from databricks.sdk.runtime import dbutils

        dbutils.jobs.taskValues.set(key=chave, value=valor)
    except Exception as exc:  # fora do Databricks
        log.info("taskValue %s=%s (não publicado: %s)", chave, valor, exc)


# ====================================================================== etapas
def etapa_planejar(args: argparse.Namespace, settings: Settings) -> None:
    from compras.common.spark import obter_spark
    from compras.common.tabelas import criar_estrutura
    from compras.quality.controle import ler_watermark

    spark = obter_spark()
    criar_estrutura(spark, settings)
    ultima = ler_watermark(spark, settings, "pipeline", "gold")
    reprocessar = [int(d) for d in str(args.dias_reprocessar or "").split(",") if d.strip()]
    janelas = planejar_janelas(
        data_inicio=args.data_inicio,
        data_fim=args.data_fim,
        ultima_janela_ok=ultima,
        dias_reprocessar=reprocessar,
    )
    valor = ",".join(j.isoformat() for j in janelas)
    log.info("Janelas do run: %s (watermark pipeline=%s)", valor, ultima)
    _set_task_value("janelas", valor)
    print(f"janelas={valor}")


def etapa_ingestao(args: argparse.Namespace, settings: Settings) -> None:
    from compras.ingestion.endpoints import eh_snapshot, eh_varredura, refresh_dias
    from compras.ingestion.landing import Landing, janela_de_chave
    from compras.ingestion.runner import executar_ingestao, resumo
    from compras.ingestion.storage import LocalStorage

    janelas = _janelas(args.janelas)
    storage = LocalStorage()  # /Volumes/... é acessível como sistema de arquivos no Databricks
    if not _bool(args.ingestao_no_job):
        # Free Edition sem saída para a internet: a ingestão roda fora (CLI) e grava no
        # Volume. Aqui só conferimos o que chegou; falta de dado vira aviso (DQ-16).
        landing = Landing(storage, settings.landing)
        for ent in args.entidades:
            if eh_snapshot(ent):
                continue
            if eh_varredura(ent):
                chaves = landing.chaves(ent)
                ultima = janela_de_chave(chaves[-1]) if chaves else None
                limite = max(janelas) - timedelta(days=refresh_dias(ent)) if janelas else None
                if limite and (ultima is None or ultima < limite):
                    log.warning("Varredura de %s atrasada: a última é de %s", ent, ultima)
                continue
            faltando = [j for j in janelas if j.isoformat() not in landing.chaves(ent)]
            if faltando:
                log.warning(
                    "Landing sem %s para %s janela(s): %s", ent, len(faltando), faltando[:10]
                )
        return
    resultados = executar_ingestao(
        settings=settings,
        storage=storage,
        entidades=args.entidades,
        janelas=janelas,
        hoje=hoje_brt(),
        run_id=args.run_id,
        modo=args.modo,
        forcar=_bool(args.forcar),
    )
    print(resumo(resultados))
    falhas = [r for r in resultados if r.status != "sucesso"]
    if falhas:  # retry da task retoma da última página gravada
        raise RuntimeError(
            f"{len(falhas)} ingestões falharam: "
            + "; ".join(f"{r.entidade}/{r.janela}: {r.erro}" for r in falhas[:5])
        )


def etapa_qualidade(args: argparse.Namespace, settings: Settings) -> None:
    """Depois do pipeline: quarentena, dq_resultados, DQ-16/17 e watermark do pipeline."""
    from pyspark.sql import functions as F

    from compras.common.delta import tabela_existe
    from compras.common.spark import obter_spark
    from compras.ingestion.control import Controle
    from compras.ingestion.storage import LocalStorage
    from compras.quality import pos_pipeline
    from compras.quality.controle import gravar_watermark, sincronizar_controle
    from compras.quality.operational import checar_atualidade, checar_volume
    from compras.quality.reconciliation import checar_sks
    from compras.quality.results import RegistradorDQ

    spark = obter_spark()
    sincronizar_controle(spark, settings, Controle(LocalStorage(), settings.landing))
    dq = RegistradorDQ(spark, settings, args.run_id)
    pos_pipeline.processar(spark, settings, dq, args.run_id, hoje_brt())
    janelas = _janelas(args.janelas)
    resultados = checar_atualidade(spark, settings) + checar_volume(spark, settings, janelas)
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


def etapa_otimizar(args: argparse.Namespace, settings: Settings) -> None:
    from compras.common.spark import obter_spark
    from compras.maintenance.optimize import otimizar

    if not _bool(args.otimizar):
        # Backfill antes do benchmark: as tabelas ficam sem OPTIMIZE para a medição "antes".
        log.info("Otimização desligada neste run (--otimizar false)")
        return
    otimizar(
        obter_spark(),
        settings,
        vacuum=_bool(args.vacuum),
        intervalo_dias=int(args.intervalo_otimizacao),
    )


def etapa_benchmark(args: argparse.Namespace, settings: Settings) -> None:
    from compras.common.spark import obter_spark
    from compras.maintenance.benchmark import executar_benchmark

    executar_benchmark(obter_spark(), settings, args.rotulo)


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

ETAPAS = {
    "planejar": etapa_planejar,
    "ingestao": etapa_ingestao,
    "qualidade": etapa_qualidade,
    "otimizar": etapa_otimizar,
    "benchmark": etapa_benchmark,
}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="compras-task")
    p.add_argument("etapa", choices=list(ETAPAS))
    p.add_argument("--catalog")
    p.add_argument("--landing-root")
    p.add_argument("--run-id")
    p.add_argument("--janelas", help="Datas separadas por vírgula (saída de 'planejar')")
    p.add_argument("--data-inicio", type=lambda s: parse_data(s) if s else None)
    p.add_argument("--data-fim", type=lambda s: parse_data(s) if s else None)
    p.add_argument("--dias-reprocessar", default="14,30,60,90")
    p.add_argument("--entidades", default=",".join(ENTIDADES))
    p.add_argument("--modo", choices=("incremental", "historico"), default="incremental")
    p.add_argument("--ingestao-no-job", default="true")
    p.add_argument("--forcar", default="false")
    p.add_argument(
        "--completo",
        default="false",
        help="Sem efeito desde o pipeline declarativo (a Gold é recalculada pelo motor)",
    )
    p.add_argument("--vacuum", default="true")
    p.add_argument("--otimizar", default="true", help="false pula a task otimizar")
    p.add_argument(
        "--intervalo-otimizacao",
        default="6",
        help="Dias desde o último OPTIMIZE para otimizar de novo (0 = sempre)",
    )
    p.add_argument("--falhar-em-aviso", default="false")
    p.add_argument("--rotulo", default="antes", help="Benchmark: 'antes' ou 'depois'")
    args = p.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    if args.catalog:
        os.environ["COMPRAS_CATALOG"] = args.catalog
    if args.landing_root:
        os.environ["COMPRAS_LANDING_ROOT"] = args.landing_root
    settings = Settings()
    # parâmetros vazios vindos do job ("") viram None
    args.run_id = args.run_id or novo_run_id()
    # "+" também separa: no `bundle run --params` a vírgula já separa os parâmetros
    args.entidades = [e.strip() for e in args.entidades.replace("+", ",").split(",") if e.strip()]
    desconhecidas = set(args.entidades) - set(ENTIDADES)
    if desconhecidas:
        p.error(f"Entidades desconhecidas: {sorted(desconhecidas)}")
    log.info("Etapa %s | run_id=%s | catálogo=%s", args.etapa, args.run_id, settings.catalog)

    ETAPAS[args.etapa](args, settings)
    return 0


if __name__ == "__main__":
    sys.exit(main())
