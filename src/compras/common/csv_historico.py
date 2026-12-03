"""Leitura dos CSV da carga histórica: separador e codificação detectados por arquivo."""

from __future__ import annotations

import csv
import io
import json

AMOSTRA_BYTES = 65536


def detectar(conteudo: bytes) -> tuple[str, str]:
    """Separador (``;`` ou ``,``) e codificação (UTF-8 ou ISO-8859-1) pela primeira linha."""
    amostra = conteudo[:AMOSTRA_BYTES]
    try:
        primeira = amostra.decode("utf-8").splitlines()[0] if amostra else ""
        encoding = "utf-8"
    except UnicodeDecodeError:
        primeira = amostra.decode("latin-1").splitlines()[0]
        encoding = "latin-1"
    sep = ";" if primeira.count(";") > primeira.count(",") else ","
    return sep, encoding


def linhas_como_json(conteudo: bytes | None) -> list[str]:
    """Uma string JSON por linha do CSV, só com os campos preenchidos (como o ``to_json``)."""
    if not conteudo:
        return []
    sep, encoding = detectar(conteudo)
    texto = conteudo.decode(encoding)
    if texto.startswith("﻿"):
        texto = texto[1:]
    leitor = csv.DictReader(io.StringIO(texto, newline=""), delimiter=sep, quotechar='"')
    return [
        json.dumps(
            {k: v for k, v in linha.items() if k and v not in (None, "")}, ensure_ascii=False
        )
        for linha in leitor
    ]
