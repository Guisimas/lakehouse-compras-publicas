"""Entrypoint das tasks do Databricks Workflows (``compras-task <etapa> ...``).

Etapas do job ``compras-medalhao-sdp``::

    planejar → ingestao → medalhao (pipeline) → qualidade_sdp → testes_de_qualidade → otimizar_sdp

Bronze, Silver e Gold ficam no pipeline declarativo (``src/pipeline``). ``planejar`` decide as
janelas do run e as publica como task value (``janelas``); as demais recebem
``--janelas {{tasks.planejar.values.janelas}}``. ``benchmark`` mede as consultas de negócio.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date, timedelta

from compras.common.runtime import hoje_brt, novo_run_id, parse_data, planejar_janelas
from compras.config import ENTIDADES, Settings
from compras.tasks import sdp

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
    from compras.bronze.controle import ler_watermark
    from compras.common.spark import obter_spark
    from compras.common.tabelas import criar_estrutura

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


def etapa_benchmark(args: argparse.Namespace, settings: Settings) -> None:
    from compras.common.spark import obter_spark
    from compras.maintenance.benchmark import executar_benchmark

    executar_benchmark(obter_spark(), settings, args.rotulo)


ETAPAS = {
    "planejar": etapa_planejar,
    "ingestao": etapa_ingestao,
    "qualidade_sdp": sdp.etapa_qualidade_sdp,
    "otimizar_sdp": sdp.etapa_otimizar_sdp,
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
    p.add_argument("--vacuum", default="true")
    p.add_argument("--otimizar", default="true", help="false pula a task otimizar_sdp")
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
