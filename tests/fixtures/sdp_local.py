"""Executa o pipeline declarativo (``src/pipeline``) no Spark local, para os testes.

O Spark OSS não tem Auto Loader, ``AUTO CDC`` nem expectations; este executor lê os mesmos
arquivos SQL do pipeline e reproduz a semântica de cada construção:

- ``STREAMING TABLE ... AS SELECT ... FROM STREAM read_files(...)`` (Bronze): lê só os
  arquivos do landing novos ou regravados desde a última atualização e anexa as linhas;
- ``01-avaliacao.py`` (Silver): as mesmas funções de ``compras.silver.avaliacao``, sobre as
  linhas novas da Bronze, anexadas a ``_avaliado_<entidade>``;
- ``AUTO CDC ... STORED AS SCD TYPE 1``: a versão de maior ``SEQUENCE BY`` por chave, sobre
  todo o histórico (o mesmo resultado do processamento incremental);
- ``MATERIALIZED VIEW``: recalculada inteira; ``PRIVATE`` vira view temporária;
- ``CONSTRAINT ... EXPECT (...) ON VIOLATION FAIL UPDATE``: avaliada linha a linha; uma
  violação interrompe a atualização (``FalhaPipeline``), como no Databricks.

Os nomes ``${catalog}.<schema>.<tabela>`` viram os nomes de duas partes do ambiente de teste,
e as tabelas do schema padrão (silver) também ficam acessíveis pelo nome curto.
"""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RAIZ = Path(__file__).resolve().parents[2]
PIPELINE = RAIZ / "src" / "pipeline"


class FalhaPipeline(RuntimeError):
    """Uma expectation com ``FAIL UPDATE`` reprovou: a atualização parou."""


# ------------------------------------------------------------------ SQL
def dividir(sql: str) -> list[str]:
    """Statements de um arquivo, sem os comentários de linha."""
    stmts, atual, aspas, i = [], [], False, 0
    while i < len(sql):
        c = sql[i]
        if not aspas and sql.startswith("--", i):
            fim = sql.find("\n", i)
            i = len(sql) if fim == -1 else fim
            continue
        if c == "'":
            aspas = not aspas
        if c == ";" and not aspas:
            stmts.append("".join(atual))
            atual, i = [], i + 1
            continue
        atual.append(c)
        i += 1
    stmts.append("".join(atual))
    return [s.strip() for s in stmts if s.strip()]


def _fecha(texto: str, inicio: int) -> int:
    """Índice do parêntese que fecha o aberto em ``inicio``."""
    nivel, aspas = 0, False
    for i in range(inicio, len(texto)):
        c = texto[i]
        if c == "'":
            aspas = not aspas
        elif not aspas and c == "(":
            nivel += 1
        elif not aspas and c == ")":
            nivel -= 1
            if nivel == 0:
                return i
    raise ValueError(f"Parêntese sem fechamento em: {texto[inicio : inicio + 80]}")


def restricoes(bloco: str) -> list[tuple[str, str]]:
    """``CONSTRAINT nome EXPECT (expr) ON VIOLATION FAIL UPDATE`` → [(nome, expr)]."""
    saida = []
    for m in re.finditer(r"CONSTRAINT\s+(\w+)\s+EXPECT\s*\(", bloco):
        abre = m.end() - 1
        fecha = _fecha(bloco, abre)
        saida.append((m.group(1), bloco[abre + 1 : fecha]))
    return saida


_CABECALHO = re.compile(
    r"^CREATE OR REFRESH (PRIVATE )?(STREAMING TABLE|MATERIALIZED VIEW)\s+(\S+)", re.S
)
_FLUXO = re.compile(
    r"^CREATE FLOW \w+ AS AUTO CDC INTO (\S+)\s+FROM STREAM\((\w+)\)\s+KEYS \(([^)]*)\)\s+"
    r"SEQUENCE BY (\w+)\s+COLUMNS \* EXCEPT \(([^)]*)\)\s+STORED AS SCD TYPE 1$",
    re.S,
)
_VIEW = re.compile(r"^CREATE TEMPORARY VIEW (\w+) AS\s+(.*)$", re.S)
_READ_FILES = re.compile(r"STREAM read_files\(\s*'\$\{landing\}/(\w+)/'.*?\n\s*\)", re.S)


class PipelineLocal:
    def __init__(self, spark: SparkSession, settings, agora: datetime):
        self.spark = spark
        self.s = settings
        self.agora = agora
        self.novos: dict[str, DataFrame] = {}

    # -------------------------------------------------------------- nomes
    def _nome_completo(self, ref: str) -> str:
        m = re.fullmatch(r"\$\{catalog\}\.(\w+)\.(\w+)", ref)
        if m:
            return self.s.tabela(m.group(1), m.group(2))
        return self.s.tabela("silver", ref)

    def _traduzir(self, sql: str) -> str:
        sql = re.sub(
            r"\$\{catalog\}\.(\w+)\.(\w+)", lambda m: self.s.tabela(m.group(1), m.group(2)), sql
        )
        sql = _READ_FILES.sub(lambda m: f"__landing_{m.group(1)}", sql)
        return re.sub(r"STREAM\((\w+)\)", r"\1", sql)

    def _publicar(self, df: DataFrame, ref: str, modo: str = "overwrite") -> None:
        nome = self._nome_completo(ref)
        df.write.format("delta").mode(modo).option("overwriteSchema", "true").saveAsTable(nome)
        curto = ref.rsplit(".", 1)[-1]
        self.spark.table(nome).createOrReplaceTempView(curto)

    def _conferir(self, df: DataFrame, regras: list[tuple[str, str]], nome: str) -> None:
        for regra, expr in regras:
            n = df.where(f"NOT coalesce(({expr}), false)").count()
            if n:
                raise FalhaPipeline(f"{nome}: expectation {regra} violada por {n} linha(s)")

    # -------------------------------------------------------------- Bronze
    def _arquivos_novos(self, entidade: str) -> list[str]:
        registro = self.s.tabela("ctl", "_sdp_arquivos_lidos")
        base = Path(self.s.landing) / entidade
        if not base.exists():
            return []
        atuais = {
            p.resolve().as_posix(): p.stat().st_mtime_ns
            for p in base.rglob("*.json")
            if not p.name.startswith("_")
        }
        lidos: dict[str, int] = {}
        if self.spark.catalog.tableExists(registro):
            lidos = {r.arquivo: r.mtime for r in self.spark.table(registro).collect()}
        novos = sorted(a for a, t in atuais.items() if lidos.get(a) != t)
        if novos:
            self.spark.createDataFrame(
                [(a, atuais[a]) for a in novos], "arquivo string, mtime long"
            ).write.format("delta").mode("append").saveAsTable(registro)
        return novos

    def _bronze(self) -> None:
        sql = (PIPELINE / "bronze" / "01-landing.sql").read_text(encoding="utf-8")
        # O mesmo literal SQL na gravação e na busca: F.lit(datetime) seria convertido pelo fuso
        # do processo Python, e o TIMESTAMP'…' pelo fuso da sessão Spark (no CI, UTC × BRT).
        agora = f"TIMESTAMP'{self.agora.isoformat(sep=' ')}'"
        sql = sql.replace("current_timestamp()", agora)
        for stmt in dividir(sql):
            m = _CABECALHO.match(stmt)
            ref = m.group(3)
            entidade = ref.rsplit("bronze_", 1)[-1]
            arquivos = self._arquivos_novos(entidade)
            nome = self._nome_completo(ref)
            if not arquivos:
                if self.spark.catalog.tableExists(nome):
                    self.spark.table(nome).createOrReplaceTempView(f"bronze_{entidade}")
                continue
            self.spark.read.text(arquivos, wholetext=True).select(
                "value", "_metadata"
            ).createOrReplaceTempView(f"__landing_{entidade}")
            consulta = self._traduzir(stmt[stmt.index("\nAS ") + 4 :])
            novos = self.spark.sql(consulta)
            self._publicar(novos, ref, "append")
            self.novos[entidade] = self.spark.table(nome).where(
                F.col("data_ingestao") == F.expr(agora)
            )

    # -------------------------------------------------------------- Silver (PySpark)
    def _avaliacao(self) -> None:
        from compras.silver import avaliacao
        from compras.silver.schemas import ENTIDADES_SILVER

        bronze = {e: self.s.bronze(e) for e in avaliacao.ORDEM_SILVER}
        existe = self.spark.catalog.tableExists
        catalogo = orgaos = None
        if existe(bronze["itens_compra"]):
            catalogo = avaliacao.catalogo_pncp(self.spark.table(bronze["itens_compra"]))
            catalogo.createOrReplaceTempView("_catalogo_pncp")
        if existe(bronze["orgaos"]):
            orgaos = avaliacao.orgao_atributos(self.spark.table(bronze["orgaos"]))
        runs = avaliacao.inicio_dos_runs(
            *[self.spark.table(t) for t in bronze.values() if existe(t)]
        )
        for nome in avaliacao.ORDEM_SILVER:
            if not existe(bronze[nome]):
                continue
            ent = ENTIDADES_SILVER[nome]
            checagem = avaliacao.checar_origem(self.spark.table(bronze[nome]), ent)
            self._conferir(checagem, [("dq01_campos_de_origem_preenchidos", "NOT falhou")], nome)
            self._publicar(checagem, f"_checagem_origem_{nome}")
            novos = self.novos.get(nome)
            if novos is None:
                if existe(self.s.tabela("silver", f"_avaliado_{nome}")):
                    self.spark.table(
                        self.s.tabela("silver", f"_avaliado_{nome}")
                    ).createOrReplaceTempView(f"_avaliado_{nome}")
                continue
            avaliado = avaliacao.avaliar(
                novos,
                ent,
                self.s.valor_maximo,
                catalogo if nome == "itens_compra" else None,
                orgaos if nome == "orgaos" else None,
                runs,
            )
            self._publicar(avaliado, f"_avaliado_{nome}", "append")

    # -------------------------------------------------------------- arquivos SQL
    def _executar_sql(self, arquivo: Path) -> None:
        for stmt in dividir(arquivo.read_text(encoding="utf-8")):
            if m := _VIEW.match(stmt):
                self.spark.sql(self._traduzir(m.group(2))).createOrReplaceTempView(m.group(1))
                continue
            if m := _FLUXO.match(stmt):
                alvo, origem, chaves, seq, exceto = m.groups()
                ordem = f"row_number() OVER (PARTITION BY {chaves} ORDER BY {seq} DESC)"
                df = self.spark.sql(f"SELECT *, {ordem} AS __ordem FROM {origem}")
                fora = [c.strip() for c in exceto.split(",")] + ["__ordem"]
                self._publicar(df.where("__ordem = 1").drop(*fora), alvo)
                continue
            m = _CABECALHO.match(stmt)
            if not m:
                raise ValueError(f"Statement não suportado no executor local: {stmt[:80]}")
            privado, _tipo, ref = m.groups()
            resto = stmt[m.end() :].lstrip()
            regras = []
            if resto.startswith("("):
                fecha = _fecha(resto, 0)
                regras = restricoes(resto[: fecha + 1])
            if "\nAS " not in stmt:
                continue  # declaração da tabela de destino de um AUTO CDC
            df = self.spark.sql(self._traduzir(stmt[stmt.index("\nAS ") + 4 :]))
            self._conferir(df, regras, ref)
            if privado:
                df.createOrReplaceTempView(ref)
            else:
                self._publicar(df, ref)

    def atualizar(self) -> None:
        """Uma atualização do pipeline: Bronze → Silver → Gold."""
        self._bronze()
        self._avaliacao()
        for arquivo in sorted((PIPELINE / "silver").glob("*.sql")):
            entidade = arquivo.stem.split("-", 1)[1]
            if self.spark.catalog.tableExists(self.s.tabela("silver", f"_avaliado_{entidade}")):
                self._executar_sql(arquivo)
        for arquivo in sorted((PIPELINE / "gold").glob("*.sql")):
            self._executar_sql(arquivo)
