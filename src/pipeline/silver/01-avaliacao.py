# Avaliação Bronze → Silver
# Para cada entidade, os registros novos da Bronze passam pelo mapeamento de cada endpoint
# para o schema canônico (8.666 e 14.133 no mesmo formato), pela conversão de tipos e pelas
# regras de linha DQ-02 a DQ-08, definidos em compras.silver.schemas e compras.silver.rules.
# O resultado, com a lista de regras violadas de cada registro, fica em _avaliado_<entidade>:
# os válidos alimentam a Silver por AUTO CDC e os reprovados vão para a quarentena depois do
# pipeline. Antes disso, a checagem DQ-01 confere se os campos de origem esperados vieram
# preenchidos no último run de cada endpoint; se não vieram, a atualização para. As UASGs
# recebem os atributos do órgão e os itens do PNCP recebem o código do catálogo, ambos
# vindos de outros endpoints da mesma entidade na Bronze. Cada registro leva também o início do
# run da ingestão que o baixou, usado no desempate entre versões na Silver.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from compras.config import Settings
from compras.silver import avaliacao
from compras.silver.schemas import ENTIDADES_SILVER

catalogo = spark.conf.get("catalog")  # noqa: F821 (spark é injetado pelo pipeline)
VALOR_MAXIMO = Settings().valor_maximo


def _bronze(entidade: str) -> str:
    return f"{catalogo}.bronze.bronze_{entidade}"


@dp.materialized_view(
    name="_catalogo_pncp",
    private=True,
    comment="Código do catálogo de cada item do PNCP, vindo da API do PNCP",
)
def _catalogo_pncp():
    return avaliacao.catalogo_pncp(spark.read.table(_bronze("itens_compra")))  # noqa: F821


@dp.materialized_view(
    name="_orgao_atributos",
    private=True,
    comment="Atributos de cada órgão (nome, órgão superior, esfera, poder) na carga mais recente",
)
def _orgao_atributos():
    return avaliacao.orgao_atributos(spark.read.table(_bronze("orgaos")))  # noqa: F821


@dp.materialized_view(
    name="_inicio_dos_runs",
    private=True,
    comment="Primeiro download de cada run da ingestão, para ordenar as versões empatadas",
)
def _inicio_dos_runs():
    return avaliacao.inicio_dos_runs(
        *[spark.read.table(_bronze(e)) for e in avaliacao.ORDEM_SILVER]  # noqa: F821
    )


def _entidade(nome: str) -> None:
    ent = ENTIDADES_SILVER[nome]

    @dp.materialized_view(
        name=f"_checagem_origem_{nome}",
        comment=f"DQ-01 de {nome}: campos de origem esperados por endpoint no último run",
    )
    @dp.expect_or_fail("dq01_campos_de_origem_preenchidos", "NOT falhou")
    def _checagem():
        return avaliacao.checar_origem(spark.read.table(_bronze(nome)), ent)  # noqa: F821

    @dp.table(
        name=f"_avaliado_{nome}",
        comment=(
            f"Registros de {nome} vindos da Bronze, tipados, com as regras violadas "
            "(vazio = válido) e a linhagem"
        ),
    )
    def _avaliado():
        bronze = spark.readStream.option("skipChangeCommits", "true").table(_bronze(nome))  # noqa: F821
        catalogo_pncp = spark.read.table("_catalogo_pncp") if nome == "itens_compra" else None  # noqa: F821
        orgaos = spark.read.table("_orgao_atributos") if nome == "orgaos" else None  # noqa: F821
        portao = spark.read.table(f"_checagem_origem_{nome}").agg(  # noqa: F821
            F.count("*").alias("_portao_dq01")
        )
        return (
            avaliacao.avaliar(
                bronze,
                ent,
                VALOR_MAXIMO,
                catalogo_pncp,
                orgaos,
                spark.read.table("_inicio_dos_runs"),  # noqa: F821
            )
            .crossJoin(portao)
            .drop("_portao_dq01")
        )


for _nome in avaliacao.ORDEM_SILVER:
    _entidade(_nome)
