"""Qualidade depois do pipeline: quarentena, ``dq_resultados`` e corte do processamento.

O pipeline declarativo (``src/pipeline``) avalia as regras e barra a publicação quando uma
regra crítica falha. O que ele não faz, porque depende de estado entre execuções, fica aqui:

- quarentena ``bronze->silver`` (registros reprovados em ``silver._avaliado_<entidade>``) e
  ``silver->gold`` (itens em ``quality._rejeitadas_fato_compras``), com ``resolvido = true``
  quando o registro chega válido;
- uma linha por regra em ``quality.dq_resultados``, como antes da migração;
- SCHEMA-NOVA-COLUNA, comparando os campos dos registros novos com os já conhecidos.

Só os registros processados depois do último corte entram (``ctl_watermark`` com entidade
``qualidade``). O corte só avança no fim: se a task falhar, o próximo run refaz o trecho
(os MERGEs da quarentena são idempotentes).
"""

from __future__ import annotations

import logging
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from compras.bronze.controle import gravar_watermark
from compras.common.delta import garantir_tabela, tabela_existe
from compras.config import ENTIDADES, Settings
from compras.quality.quarentena import gravar_quarentena, resolver_quarentena
from compras.quality.results import RegistradorDQ, Resultado
from compras.silver.avaliacao import ORDEM_SILVER
from compras.silver.rules import regras_da_entidade
from compras.silver.schemas import COLUNAS_CONTROLE, ENTIDADES_SILVER

log = logging.getLogger(__name__)

# Campos do registro já vistos por entidade (SCHEMA-NOVA-COLUNA).
CHAVES_CONHECIDAS = StructType(
    [
        StructField("entidade", StringType()),
        StructField("chave", StringType()),
        StructField("primeira_vez", TimestampType()),
        StructField("run_id", StringType()),
    ]
)

ENTIDADE_CORTE = "qualidade"
CAMADA_CORTE = "pos_pipeline"


# ------------------------------------------------------------------ corte
def ler_corte(spark: SparkSession, settings: Settings) -> datetime | None:
    if not tabela_existe(spark, settings.ctl_watermark):
        return None
    linhas = (
        spark.table(settings.ctl_watermark)
        .where((F.col("entidade") == ENTIDADE_CORTE) & (F.col("camada") == CAMADA_CORTE))
        .select("atualizado_em")
        .collect()
    )
    return linhas[0].atualizado_em if linhas else None


def _apos(df: DataFrame, coluna: str, corte: datetime | None) -> DataFrame:
    return df if corte is None else df.where(F.col(coluna) > F.lit(corte))


def _rotulo(datas: list[str]) -> str:
    return ",".join(datas[:5]) + ("…" if len(datas) > 5 else "") or "-"


# ------------------------------------------------------------------ Bronze → Silver
def registrar_silver(
    spark: SparkSession,
    settings: Settings,
    dq: RegistradorDQ,
    run_id: str,
    corte: datetime | None,
) -> datetime | None:
    """DQ-01..09 e DQ-18 + quarentena ``bronze->silver``. Devolve o maior processamento visto."""
    maior: datetime | None = None
    for nome in ORDEM_SILVER:
        tabela = settings.tabela("silver", f"_avaliado_{nome}")
        if not tabela_existe(spark, tabela):
            continue
        ent = ENTIDADES_SILVER[nome]
        avaliado = _apos(spark.table(tabela), "data_processamento", corte)
        resumo = avaliado.agg(
            F.count("*").alias("n"), F.max("data_processamento").alias("ate")
        ).first()
        if not resumo.n:
            log.info("Silver %s: nada novo desde o último corte", nome)
            continue
        maior = resumo.ate if maior is None else max(maior, resumo.ate)
        datas = sorted(
            r.d
            for r in avaliado.select(F.col("data_referencia").cast("string").alias("d"))
            .distinct()
            .collect()
            if r.d
        )
        rotulo = _rotulo(datas)

        checagem = settings.tabela("silver", f"_checagem_origem_{nome}")
        if tabela_existe(spark, checagem):
            for r in spark.table(checagem).collect():
                dq.registrar(
                    Resultado(
                        "DQ-01",
                        nome,
                        rotulo,
                        "bronze->silver",
                        int(r.linhas),
                        int(r.linhas) if r.falhou else 0,
                        r.detalhe,
                    )
                )

        reprovados = avaliado.where(F.size("_violacoes") > 0)
        por_regra = {
            r.regra: r["count"]
            for r in reprovados.select(
                F.explode(F.array_distinct(F.transform("_violacoes", lambda v: v.regra))).alias(
                    "regra"
                )
            )
            .groupBy("regra")
            .count()
            .collect()
        }
        regras = regras_da_entidade(ent, settings.valor_maximo)
        for regra_id in sorted({r.id for r in regras}):
            motivos = sorted({r.motivo for r in regras if r.id == regra_id})
            dq.registrar(
                Resultado(
                    regra_id,
                    nome,
                    rotulo,
                    "bronze->silver",
                    int(resumo.n),
                    por_regra.get(regra_id, 0),
                    "; ".join(motivos)[:500],
                )
            )

        for r in (
            avaliado.groupBy(F.col("data_referencia").cast("string").alias("j"))
            .agg(
                F.count("*").alias("n"),
                F.sum(F.when(F.size("_violacoes") > 0, 1).otherwise(0)).alias("q"),
            )
            .collect()
        ):
            pct = (r.q / r.n) if r.n else 0.0
            dq.registrar(
                Resultado(
                    "DQ-18",
                    nome,
                    r.j,
                    "bronze->silver",
                    r.n,
                    r.q if pct > settings.max_pct_rejeitados else 0,
                    f"{pct:.2%} rejeitados (limite {settings.max_pct_rejeitados:.0%})",
                )
            )

        if por_regra:
            gravar_quarentena(spark, settings, nome, reprovados, "bronze->silver", run_id)
        resolver_quarentena(
            spark,
            settings,
            nome,
            avaliado.where(F.size("_violacoes") == 0).select("chave_registro"),
            "bronze->silver",
        )

        silver = spark.table(settings.silver(nome))
        total = silver.count()
        distintas = silver.select(*ent.chave).distinct().count()
        dq.registrar(
            Resultado("DQ-09", nome, "*", "silver", total, total - distintas, f"chave {ent.chave}")
        )
    return maior


# ------------------------------------------------------------------ Silver → Gold
def _meses(df: DataFrame) -> list[int]:
    return sorted(r[0] for r in df.select("ano_mes").distinct().collect() if r[0] is not None)


def _reconciliacao(
    spark: SparkSession, tabela: str, nome: str, meses: list[int]
) -> list[Resultado]:
    resultados = []
    for r in spark.table(tabela).where(F.col("ano_mes").isin(meses)).orderBy("ano_mes").collect():
        janela = str(r.ano_mes)
        resultados.append(
            Resultado(
                "DQ-15",
                nome,
                janela,
                "silver->gold",
                int(r.n_base),
                abs(int(r.n_base) - (int(r.n_gold) + int(r.n_rej))),
                f"silver={r.n_base} gold={r.n_gold} rejeitadas={r.n_rej}",
            )
        )
        v_base = r.v_base - r.v_rej
        dif = abs(v_base - r.v_gold)
        resultados.append(
            Resultado(
                "DQ-14",
                nome,
                janela,
                "silver->gold",
                int(r.n_gold),
                int(r.n_gold) if dif > 0.01 else 0,
                f"silver={v_base:.2f} gold={r.v_gold:.2f} diferença={dif:.2f}",
            )
        )
        resultados.append(
            Resultado("DQ-13", nome, janela, "gold", int(r.n_gold), int(r.sks_nulas), "sks da fato")
        )
    return resultados


def registrar_gold(
    spark: SparkSession,
    settings: Settings,
    dq: RegistradorDQ,
    run_id: str,
    corte: datetime | None,
) -> None:
    """DQ-10..15, DIM-DESCONHECIDO e quarentena ``silver->gold`` dos meses afetados."""
    fato = settings.gold("fato_compras")
    rejeitadas_t = settings.tabela("quality", "_rejeitadas_fato_compras")
    if tabela_existe(spark, fato) and tabela_existe(spark, rejeitadas_t):
        itens = _apos(spark.table(settings.silver("itens_compra")), "data_processamento", corte)
        compras = _apos(spark.table(settings.silver("licitacoes")), "data_processamento", corte)
        ids_itens = itens.select("id_compra_item")
        ids_compras = compras.select("id_compra")
        fc = spark.table(fato)
        rej = spark.table(rejeitadas_t)
        afetadas = (
            fc.join(ids_itens, "id_compra_item", "left_semi")
            .select("ano_mes")
            .union(fc.join(ids_compras, "id_compra", "left_semi").select("ano_mes"))
            .union(
                rej.join(
                    ids_itens.withColumnRenamed("id_compra_item", "chave_registro"),
                    "chave_registro",
                    "left_semi",
                ).select("ano_mes")
            )
            .union(rej.join(ids_compras, "id_compra", "left_semi").select("ano_mes"))
        )
        meses = _meses(afetadas)
        if meses:
            janela = f"{meses[0]}..{meses[-1]}"
            checagem = settings.tabela("quality", "_checagem_fato_compras")
            for r in _reconciliacao(spark, checagem, "fato_compras", meses):
                dq.registrar(r)
            n_base = (
                spark.table(checagem)
                .where(F.col("ano_mes").isin(meses))
                .agg(F.sum("n_base"))
                .first()[0]
                or 0
            )
            rej_m = rej.where(F.col("ano_mes").isin(meses))
            n_rej = {
                r.regra: r["count"]
                for r in rej_m.select(
                    F.explode(F.transform("_violacoes", lambda v: v.regra)).alias("regra")
                )
                .groupBy("regra")
                .count()
                .collect()
            }
            for regra in ("DQ-10", "DQ-11"):
                dq.registrar(
                    Resultado(
                        regra,
                        "itens_compra",
                        janela,
                        "silver->gold",
                        int(n_base),
                        n_rej.get(regra, 0),
                    )
                )
            fc_m = fc.where(F.col("ano_mes").isin(meses))
            total = fc_m.count()
            for sk in ("sk_fornecedor", "sk_item", "sk_modalidade"):
                n = fc_m.where(F.col(sk) == -1).count()
                dq.registrar(
                    Resultado("DIM-DESCONHECIDO", "fato_compras", janela, "gold", total, n, sk)
                )
            if n_rej:
                gravar_quarentena(spark, settings, "itens_compra", rej_m, "silver->gold", run_id)
            resolver_quarentena(
                spark,
                settings,
                "itens_compra",
                fc_m.select(F.col("id_compra_item").alias("chave_registro")),
                "silver->gold",
            )

    fato = settings.gold("fato_contratos")
    if tabela_existe(spark, fato):
        contratos = _apos(spark.table(settings.silver("contratos")), "data_processamento", corte)
        fct = spark.table(fato)
        meses = _meses(fct.join(contratos.select("id_contrato"), "id_contrato", "left_semi"))
        if meses:
            janela = f"{meses[0]}..{meses[-1]}"
            checagem = settings.tabela("quality", "_checagem_fato_contratos")
            for r in _reconciliacao(spark, checagem, "fato_contratos", meses):
                dq.registrar(r)
            fct_m = fct.where(F.col("ano_mes").isin(meses))
            total = fct_m.count()
            dq.registrar(
                Resultado(
                    "DQ-12",
                    "contratos",
                    janela,
                    "silver->gold",
                    total,
                    fct_m.where(F.col("sk_fornecedor") == -1).count(),
                    "contratos sem fornecedor na dim_fornecedor",
                )
            )
            for sk in ("sk_orgao", "sk_modalidade"):
                n = fct_m.where(F.col(sk) == -1).count()
                dq.registrar(
                    Resultado("DIM-DESCONHECIDO", "fato_contratos", janela, "gold", total, n, sk)
                )


# ------------------------------------------------------------------ schema da fonte
def registrar_colunas_novas(
    spark: SparkSession, settings: Settings, dq: RegistradorDQ, run_id: str, corte: datetime | None
) -> None:
    """SCHEMA-NOVA-COLUNA: campo do registro que nunca apareceu antes na entidade.

    Na primeira carga de cada entidade os campos são só registrados, sem aviso.
    """
    tabela_chaves = settings.tabela("quality", "chaves_conhecidas")
    garantir_tabela(
        spark,
        tabela_chaves,
        CHAVES_CONHECIDAS,
        comentario="Campos de cada entidade já vistos na fonte (SCHEMA-NOVA-COLUNA)",
    )
    controle = {c.lower() for c in COLUNAS_CONTROLE}
    for ent in ENTIDADES:
        bronze_t = settings.bronze(ent)
        if not tabela_existe(spark, bronze_t):
            continue
        novos = _apos(spark.table(bronze_t), "data_ingestao", corte)
        janela = F.when(
            F.col("tipo_janela") == "ano", F.year("data_referencia").cast("string")
        ).otherwise(F.col("data_referencia").cast("string"))
        por_janela = novos.select(
            janela.alias("janela"), F.explode(F.json_object_keys("payload")).alias("chave")
        )
        vistas = por_janela.groupBy("janela", "chave").count()
        linhas_janela = {
            r.janela: r["count"] for r in novos.groupBy(janela.alias("janela")).count().collect()
        }
        if not linhas_janela:
            continue
        conhecidas = {
            r.chave.lower()
            for r in spark.table(tabela_chaves).where(F.col("entidade") == ent).collect()
        }
        encontradas: dict[str, set[str]] = {}
        for r in vistas.collect():
            encontradas.setdefault(r.janela, set()).add(r.chave)
        registrar: dict[str, str] = {}
        for jan in sorted(encontradas):
            novas = sorted(
                c
                for c in encontradas[jan]
                if c.lower() not in conhecidas and c.lower() not in controle
            )
            novas_unicas = [c for c in novas if c.lower() not in registrar]
            for c in novas_unicas:
                registrar[c.lower()] = c
            if conhecidas and novas_unicas:
                for c in novas_unicas:
                    log.warning("SCHEMA: campo novo em %s: %s", bronze_t, c)
                dq.registrar(
                    Resultado(
                        "SCHEMA-NOVA-COLUNA",
                        ent,
                        jan,
                        "landing->bronze",
                        int(linhas_janela.get(jan, 0)),
                        len(novas_unicas),
                        ", ".join(novas_unicas),
                    )
                )
        if registrar:
            spark.createDataFrame(
                [(ent, c, run_id) for c in registrar.values()],
                "entidade string, chave string, run_id string",
            ).select(
                "entidade", "chave", F.current_timestamp().alias("primeira_vez"), "run_id"
            ).select(*CHAVES_CONHECIDAS.fieldNames()).write.format("delta").mode(
                "append"
            ).saveAsTable(tabela_chaves)


# ------------------------------------------------------------------ orquestração
def processar(
    spark: SparkSession, settings: Settings, dq: RegistradorDQ, run_id: str, hoje: date
) -> None:
    corte = ler_corte(spark, settings)
    log.info("Qualidade pós-pipeline desde %s", corte or "o início")
    registrar_colunas_novas(spark, settings, dq, run_id, corte)
    novo_corte = registrar_silver(spark, settings, dq, run_id, corte)
    registrar_gold(spark, settings, dq, run_id, corte)
    dq.falhar_se_critico()  # grava tudo; DQ-01/09 reprovadas interrompem antes do corte
    if novo_corte is not None:
        gravar_watermark(
            spark, settings, ENTIDADE_CORTE, CAMADA_CORTE, hoje, run_id, quando=novo_corte
        )
