"""Contrato dos arquivos do pipeline declarativo, do job e dos testes de qualidade.

Confere, sem Spark, o que o Databricks só descobriria no deploy: o estilo dos arquivos (o
mesmo do projeto modelo), as tabelas publicadas pelo pipeline, a ordem das tasks do job e a
presença das regras críticas.
"""

from __future__ import annotations

import itertools
import re
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[2]
PIPELINE = RAIZ / "src" / "pipeline"
ARQUIVOS_SQL = sorted(PIPELINE.rglob("*.sql"))
_CRIACAO = re.compile(
    r"CREATE (?:OR REFRESH )?(?:PRIVATE )?(?:STREAMING TABLE|MATERIALIZED VIEW|TEMPORARY VIEW"
    r"|FLOW)\s+(\S+)"
)


def _sem_comentarios(texto: str) -> str:
    return "\n".join(ln for ln in texto.splitlines() if not ln.lstrip().startswith("--"))


def _publicadas() -> set[str]:
    nomes = set()
    for arq in ARQUIVOS_SQL:
        corpo = _sem_comentarios(arq.read_text(encoding="utf-8"))
        for m in re.finditer(
            r"CREATE OR REFRESH (?:STREAMING TABLE|MATERIALIZED VIEW)\s+(\S+)", corpo
        ):
            nomes.add(m.group(1).replace("${catalog}.", ""))
    return nomes


def test_ha_arquivos_nas_tres_camadas():
    for camada in ("bronze", "silver", "gold"):
        assert list((PIPELINE / camada).glob("*.sql")), camada


@pytest.mark.parametrize("arquivo", ARQUIVOS_SQL, ids=lambda p: p.name)
def test_estilo_do_modelo(arquivo):
    """Título e parágrafo no topo; cada CREATE precedido de ``---------- nome ----------``."""
    linhas = arquivo.read_text(encoding="utf-8").splitlines()
    assert linhas[0].startswith("-- ") and linhas[1].startswith("-- "), "título + parágrafo"
    for i, linha in enumerate(linhas):
        if _CRIACAO.match(linha) and not linha.startswith("CREATE FLOW"):
            anteriores = [x for x in linhas[:i] if x.strip()]
            assert re.fullmatch(r"-{10} \S+ -{10}", anteriores[-1]), (
                f"{arquivo.name}:{i + 1} sem cabeçalho ---------- nome ----------"
            )


@pytest.mark.parametrize("arquivo", ARQUIVOS_SQL, ids=lambda p: p.name)
def test_toda_tabela_tem_comment(arquivo):
    corpo = _sem_comentarios(arquivo.read_text(encoding="utf-8"))
    for bloco in re.split(r";\s*\n", corpo):
        tabela = r"CREATE OR REFRESH (?:PRIVATE )?(?:STREAMING TABLE|MATERIALIZED VIEW)"
        if re.search(tabela, bloco):
            assert "COMMENT '" in bloco, bloco[:120]


def test_tabelas_publicadas():
    entidades = ("orgaos", "catalogo", "licitacoes", "itens_compra", "contratos", "fornecedores")
    esperadas = {f"bronze.bronze_{e}" for e in entidades}
    esperadas |= {f"silver_{e}" for e in entidades}
    esperadas |= {
        f"gold.{n}"
        for n in (
            "dim_data",
            "dim_modalidade",
            "dim_orgao",
            "dim_item",
            "dim_fornecedor",
            "fato_compras",
            "fato_contratos",
        )
    }
    esperadas |= {
        "quality._rejeitadas_fato_compras",
        "quality._checagem_fato_compras",
        "quality._checagem_fato_contratos",
    }
    assert esperadas <= _publicadas()


def test_regras_criticas_barram_a_publicacao_das_fatos():
    for nome in ("06-fato_compras.sql", "07-fato_contratos.sql"):
        texto = (PIPELINE / "gold" / nome).read_text(encoding="utf-8")
        for regra in ("dq13_sem_sk_nula", "dq14_soma_reconciliada", "dq15_linhas_conferem"):
            assert re.search(rf"CONSTRAINT {regra} .*ON VIOLATION FAIL UPDATE", texto), regra
        # a fato só é publicada depois da checagem (dependência no grafo do pipeline)
        assert re.search(r"CROSS JOIN \(SELECT count\(\*\).*_checagem_fato_", texto)
    avaliacao = (PIPELINE / "silver" / "01-avaliacao.py").read_text(encoding="utf-8")
    assert "expect_or_fail" in avaliacao and "_checagem_origem_" in avaliacao


def test_colunas_da_silver_seguem_o_schema_canonico():
    pytest.importorskip("pyspark")
    from compras.silver.avaliacao import schema_silver
    from compras.silver.schemas import ENTIDADES_SILVER

    for nome, ent in ENTIDADES_SILVER.items():
        arq = next((PIPELINE / "silver").glob(f"*-{nome}.sql"))
        texto = arq.read_text(encoding="utf-8")
        selecao = texto[texto.index("SELECT ") + 7 : texto.index("struct(")]
        colunas = [c.strip() for c in selecao.split(",") if c.strip()]
        assert colunas == [f.name for f in schema_silver(ent).fields], nome
        assert f"KEYS ({', '.join(ent.chave)})" in texto


def test_pipeline_yml_inclui_as_tres_camadas():
    texto = (RAIZ / "resources" / "compras_medalhao.pipeline.yml").read_text(encoding="utf-8")
    for camada in ("bronze", "silver", "gold"):
        assert f"include: ../src/pipeline/{camada}/**" in texto
    # sessão em UTC, como no job atual (datas sem fuso lidas do mesmo jeito)
    assert "spark.sql.session.timeZone" not in texto
    assert "serverless: true" in texto


def test_ordem_das_tasks_do_job():
    texto = (RAIZ / "resources" / "compras_sdp.job.yml").read_text(encoding="utf-8")
    tarefas = re.findall(r"^ {8}- task_key: (\w+)$", texto, re.M)
    dependencias = dict(
        re.findall(
            r"^ {8}- task_key: (\w+)\n(?: {10}\S.*\n)*? {10}depends_on:\n {12}- task_key: (\w+)",
            texto,
            re.M,
        )
    )
    ordem = [
        "planejar",
        "ingestao",
        "medalhao",
        "qualidade",
        "testes_de_qualidade",
        "otimizar",
    ]
    assert [t for t in tarefas if t in ordem][: len(ordem)] == ordem
    for antes, depois in itertools.pairwise(ordem):
        assert dependencias[depois] == antes
    assert "pipeline_id: ${resources.pipelines.compras_medalhao.id}" in texto
    assert "${var.catalog_sdp}" in texto


def test_job_atual_nao_usa_o_pipeline():
    """O job atual (compras-semanal e backfill) continua com as tasks Python de antes."""
    texto = (RAIZ / "resources" / "compras.job.yml").read_text(encoding="utf-8")
    for etapa in ("bronze", "silver", "gold", "qualidade", "otimizar"):
        assert re.search(rf"^ {{8}}- task_key: {etapa}$", texto, re.M), etapa
    assert "pipeline_task" not in texto
    assert "catalog_sdp" not in texto


def test_testes_de_qualidade_interrompem_com_raise_error():
    texto = (RAIZ / "src" / "testes" / "testes.sql").read_text(encoding="utf-8")
    assert "raise_error(" in texto
    assert "USE CATALOG IDENTIFIER(:catalogo)" in texto
    numeros = [int(n) for n in re.findall(r"^SELECT (\d+),", texto, re.M)]
    assert [1, *numeros] == list(range(1, len(numeros) + 2))
