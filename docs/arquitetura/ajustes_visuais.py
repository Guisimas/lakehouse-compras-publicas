"""Ajustes visuais aplicados ao pipeline-dataflow.html depois do finalize do archify.

O archify não oferece título centralizado, rótulo centralizado, logo na moldura de uma região nem uma
terceira linha de texto nas caixas, então este script edita o HTML gerado:
- centraliza o título da página;
- dá a mesma altura às colunas Fontes de dados, Databricks e Consumo e centraliza o desenho;
- centraliza o rótulo de cada moldura no topo dela;
- troca o rótulo da moldura do Databricks por um cabeçalho com o logo grande, "Databricks" e, abaixo,
  "Data Lakehouse" em letra menor;
- troca o rótulo da moldura do Lakeflow Jobs por "Lakeflow Jobs" com "Orquestração" menor abaixo;
- deixa as molduras e o bloco do Lakeflow sem fundo e com borda azul clara, com os rótulos sem fundo
  sem contorno, em letra maior e na mesma fonte do cabeçalho do Databricks;
- pinta Bronze, Silver e Gold nas cores do nome e o consumo (frontend) de violeta;
- desenha o bloco do Lakeflow Jobs com o ícone do Lakeflow (lakeflow-icone.png) e as setas de orquestração;
- acrescenta Raw, Cleaned e Enriched, menores, abaixo dos textos da Bronze, Silver e Gold.

Ao final, exporta o SVG em tema claro com o export-svg do archify, repete nele as mesmas regras de cor,
o converte em SVG estático (svg_estatico.mjs), com as cores gravadas em cada elemento, e o fotografa no
Chrome, sobre fundo branco e em escala 2, como PNG. Só o PNG fica no repositório; o SVG é
intermediário. Rode sempre que o diagrama for regenerado a partir do pipeline-dataflow.json:

    python docs/arquitetura/ajustes_visuais.py          # gera etapa2-pipeline-sdp.png

Com o argumento ``antes``, faz o mesmo com o pipeline-antes.html (a etapa 1, com tasks Python e a
ingestão fora do Databricks). Nele a seta entre a ingestão e o Lakeflow Jobs já vem do archify (o
script local dispara o job), então só a seta para o Databricks é desenhada aqui:

    python docs/arquitetura/ajustes_visuais.py antes    # gera etapa1-tasks-python.png
"""
import base64
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ANTES = sys.argv[1:] == ["antes"]
ARQUIVO = Path(__file__).with_name("pipeline-antes.html" if ANTES else "pipeline-dataflow.html")
SAIDA = ARQUIVO.with_name("etapa1-tasks-python.png" if ANTES else "etapa2-pipeline-sdp.png")
REGIAO = "Databricks Data Lakehouse"
JOBS = "Lakeflow Jobs"
SEM_ALTURA_FIXA = {"Camada de ingestão", "Consumo", JOBS}
CAMADAS = {"bronze": "Raw", "silver": "Cleaned", "gold": "Enriched"}
LOGO = 44
CABECALHO = 56
CABECALHO_JOBS = 34
LOGO_DATABRICKS = (
    "M.95 14.184L12 20.403l9.919-5.55v2.21L12 22.662l-10.484-5.96-.565.308v.77L12 24l11.05-6.218v-4.317"
    "l-.515-.309L12 19.118l-9.867-5.653v-2.21L12 16.805l11.05-6.218V6.32l-.515-.308L12 11.974 2.647 "
    "6.681 12 1.388l7.76 4.368.668-.411v-.566L12 0 .95 6.27v.72L12 13.207l9.919-5.55v2.26L12 15.52 "
    "1.516 9.56l-.565.308Z"
)
NL = "\n"
EXPORTADOR = Path(os.environ.get("ARCHIFY_EXPORT_SVG", Path.home() / ".claude/skills/archify/bin/export-svg.mjs"))
ICONE_LAKEFLOW = base64.b64encode(Path(__file__).with_name("lakeflow-icone.png").read_bytes()).decode()

s = ARQUIVO.read_text(encoding="utf-8")
if "data-ajustes-visuais" in s:
    raise SystemExit("o HTML já foi ajustado; gere de novo com o finalize antes de rodar este script")

ESCURO = ':root:not([data-theme="light"]),[data-theme="dark"]'
CLARO = '[data-theme="light"]'
CAMADA_CORES = {"bronze": ("#cd7f32", "#a05a1c"), "silver": ("#c0c7d0", "#6b7280"), "gold": ("#f5c542", "#b7860b")}
REGRAS = (f'{ESCURO}{{--database-stroke:#c0c7d0!important;--database-fill:rgba(192,199,208,.14)!important;'
       '--frontend-stroke:#a78bfa!important;--frontend-fill:rgba(167,139,250,.15)!important;--moldura:#bae6fd}'
       f'{CLARO}{{--database-stroke:#6b7280!important;--database-fill:rgba(107,114,128,.12)!important;'
       '--frontend-stroke:#7c3aed!important;--frontend-fill:rgba(167,139,250,.16)!important;--moldura:#38bdf8}'
       'rect.c-region{stroke:var(--moldura)!important;stroke-opacity:.75}'
       'rect.c-region{fill:none!important}'
       'rect[data-graph-role="structural-frame-label-mask"]{fill:none!important;stroke:var(--moldura)!important;stroke-width:1!important}'
       '[data-graph-role="structural-frame-label"] text.t-cloud{fill:#f8fafc!important}'
       f'{CLARO} [data-graph-role="structural-frame-label"] text.t-cloud{{fill:#000!important}}'
       '[data-node-id="lakeflow"] > rect{fill:none!important}'
       '[data-node-id="lakeflow"] > rect:not(.c-mask){stroke:var(--moldura)!important;stroke-opacity:.75}')
REGRAS += ''.join(f'{CLARO} [data-edge-id="{seta}"] text{{fill:#000!important}}'
                  for seta in ("f-dispara", "f-alerta"))
for no, (escuro, claro) in CAMADA_CORES.items():
    alvo = f'[data-node-id="{no}"] > rect:not(.c-mask)'
    REGRAS += (f'{alvo}{{stroke:{escuro}!important;fill:color-mix(in srgb,{escuro} 16%,var(--mask))!important}}'
            f'{CLARO} {alvo}{{stroke:{claro}!important;fill:color-mix(in srgb,{escuro} 14%,var(--mask))!important}}'
            f'[data-node-id="{no}"] .semantic-sigil{{color:{escuro};stroke:{escuro}}}'
            f'[data-node-id="{no}"] text[data-camada-nome]{{fill:{escuro}!important}}'
            f'{CLARO} [data-node-id="{no}"] text[data-camada-nome]{{fill:{claro}!important}}')
css = ('<style id="titulo-centralizado" data-ajustes-visuais="">.header-row{justify-content:center;'
       'text-align:center}@media (min-width:1100px){html:not([data-present="true"]) .header'
       '{padding-left:0;padding-right:0;padding-top:3.25rem}}' + REGRAS + '</style>')
s = s.replace("</head>", css + NL + "</head>", 1)
SEM_FUNDO = ('svg[data-theme] > rect:not([class]):not([data-graph-role]){display:none!important}'
             'svg[data-theme] > rect[fill="url(#grid)"]{display:none!important}')
abertura = re.search(r'<svg[^>]*aria-labelledby="archify-diagram-title[^>]*>', s)
s = (s[:abertura.end()] + NL + f'<style data-ajustes-visuais-svg=""><![CDATA[{REGRAS}{SEM_FUNDO}]]></style>'
     + s[abertura.end():])

FRAME = (r'<rect data-graph-role="structural-frame"[^>]*?data-composition-frame-label="([^"]*)" '
         r'x="([\d.]+)" y="([\d.]+)" width="([\d.]+)" height="([\d.]+)"')
molduras = {m[0]: [float(v) for v in m[1:]] for m in re.findall(FRAME, s)}
colunas = [k for k in molduras if k not in SEM_ALTURA_FIXA]
topo = min(min(molduras[k][1] for k in colunas) - 8,
           molduras.get("Consumo", [0, 1e9])[1] - 12 - 24)
base = max(molduras[k][1] + molduras[k][3] for k in colunas)
for nome in colunas:
    molduras[nome][1], molduras[nome][3] = topo, base - topo
for nome, folga in (("Camada de ingestão", 22), ("Consumo", 20)):
    if nome in molduras:
        molduras[nome][1] -= folga
        molduras[nome][3] += folga
if JOBS in molduras:
    molduras[JOBS][1] -= CABECALHO_JOBS
    molduras[JOBS][3] += CABECALHO_JOBS


def redesenha(m):
    x, y, w, h = molduras[m.group(1)]
    return re.sub(r'x="[\d.]+" y="[\d.]+" width="[\d.]+" height="[\d.]+"',
                  f'x="{x:g}" y="{y:g}" width="{w:g}" height="{h:g}"', m.group(0))


s = re.sub(FRAME, redesenha, s)


def cabecalho_databricks(x, y, w):
    largura_texto = 10 * 18 * 0.6
    inicio = x + w / 2 - (LOGO + 14 + largura_texto) / 2
    y_logo = y + 18
    tx = inicio + LOGO + 14
    return (
        f'<g data-graph-role="structural-frame-label" data-composition-frame-label="{REGIAO}">' + NL
        + f'<rect x="{inicio:.1f}" y="{y_logo:.1f}" width="{LOGO}" height="{LOGO}" rx="10" fill="#ffffff"/>' + NL
        + f'<path d="{LOGO_DATABRICKS}" fill="#FF3621" '
          f'transform="translate({inicio + 8:.1f} {y_logo + 8:.1f}) scale({(LOGO - 16) / 24:.4f})"/>' + NL
        + f'<text x="{tx:.1f}" y="{y_logo + 20:.1f}" class="t-primary" font-size="18" font-weight="700">Databricks</text>' + NL
        + f'<text x="{tx:.1f}" y="{y_logo + 37:.1f}" class="t-muted" font-size="11" font-weight="500">Data Lakehouse</text>' + NL
        + '</g>'
    )


def cabecalho_jobs(x, y, w):
    cx = x + w / 2
    return (
        f'<g data-graph-role="structural-frame-label" data-composition-frame-label="{JOBS}">' + NL
        + f'<text x="{cx:.1f}" y="{y + 22:.1f}" class="t-primary" font-size="15" font-weight="700" '
          f'text-anchor="middle">Lakeflow Jobs</text>' + NL
        + f'<text x="{cx:.1f}" y="{y + 36:.1f}" class="t-muted" font-size="10" font-weight="500" '
          f'text-anchor="middle">Orquestração</text>' + NL
        + '</g>'
    )


def centraliza_rotulo(m):
    nome, corpo = m.group(1), m.group(0)
    x, y, w, _ = molduras[nome]
    if nome == REGIAO:
        return cabecalho_databricks(x, y, w)
    if nome == JOBS:
        return cabecalho_jobs(x, y, w)
    return (
        f'<g data-graph-role="structural-frame-label" data-composition-frame-label="{nome}">' + NL
        + f'<text data-boundary-label="" x="{x + w / 2:.1f}" y="{y + 24:g}" class="t-primary" font-size="13" '
          f'font-weight="700" text-anchor="middle">{nome}</text>' + NL
        + '</g>'
    )


s = re.sub(r'<g data-graph-role="structural-frame-label"[^>]*data-composition-frame-label="([^"]*)">.*?</g>',
           centraliza_rotulo, s, flags=re.S)


def sobe(m):
    return f'{m.group(1)}{float(m.group(2)) - 7:g}"'


for no, apelido in CAMADAS.items():
    ini = s.index(f'<g id="node-{no}"')
    fim = s.index("</g>" + NL + NL, ini)
    corpo = s[ini:fim]
    rx, _, rw, _ = (float(v) for v in re.search(
        r'<rect x="([\d.]+)" y="([\d.]+)" width="([\d.]+)" height="([\d.]+)"', corpo).groups())
    corpo = re.sub(r'(<text data-node-label=""[^>]*? y=")([\d.]+)"', sobe, corpo)
    corpo = re.sub(r'(<text data-detail="context"[^>]*? y=")([\d.]+)"', sobe, corpo)
    y3 = float(re.search(r'<text data-detail="context"[^>]*? y="([\d.]+)"', corpo).group(1)) + 15
    corpo += (f'  <text x="{rx + rw / 2:g}" y="{y3:g}" class="t-cloud" font-size="10" font-weight="600" '
              f'text-anchor="middle" data-camada-nome="">{apelido}</text>' + NL + "        ")
    s = s[:ini] + corpo + s[fim:]

if '<g id="node-lakeflow"' in s:
    ini = s.index('<g id="node-lakeflow"')
    fim = s.index("</g>" + NL + NL, ini)
    corpo = s[ini:fim]
    lx, ly, lw, lh = (float(v) for v in re.search(
        r'<rect x="([\d.]+)" y="([\d.]+)" width="([\d.]+)" height="([\d.]+)" rx="[\d.]+" class="c-cloud"',
        corpo).groups())
    corpo = re.sub(r'<g aria-hidden="true" data-semantic-sigil=.*?</g>\s*', '', corpo, count=1, flags=re.S)
    icone, icone_w, largura_texto = 40, 40, 13 * 16 * 0.6
    inicio = lx + lw / 2 - (icone_w + 14 + largura_texto) / 2
    iy = ly + (lh - icone) / 2
    tx = inicio + icone_w + 14
    corpo = re.sub(r'<text data-node-label=""[^>]*>Lakeflow Jobs</text>',
                   f'<text data-node-label="" data-detail-anchor="" x="{tx:.1f}" y="{ly + 29:g}" class="t-primary" '
                   f'font-size="16" font-weight="700">Lakeflow Jobs</text>', corpo)
    corpo = re.sub(r'<text data-detail="context"[^>]*>Orquestração</text>',
                   f'<text data-detail="context" x="{tx:.1f}" y="{ly + 44:g}" class="t-muted" '
                   f'font-size="10" font-weight="500">Orquestração</text>', corpo)
    corpo += ('  <g data-lakeflow-icone="">'
              + f'<rect x="{inicio:.1f}" y="{iy:.1f}" width="{icone_w}" height="{icone}" rx="8" fill="#ffffff"/>'
              + f'<image href="data:image/png;base64,{ICONE_LAKEFLOW}" x="{inicio + 2:.1f}" y="{iy + 2:.1f}" '
                f'width="{icone_w - 4}" height="{icone - 4}" preserveAspectRatio="xMidYMid meet"/>'
              + '</g>' + NL + '        ')
    setas = []
    for alvo in (REGIAO,) if ANTES else ("Camada de ingestão", REGIAO):
        fx, fy, fw, fh = molduras[alvo]
        cx = fx + fw / 2
        setas.append(f'<path data-orquestracao="" d="M {cx:g} {ly:g} L {cx:g} {fy + fh + 4:g}" class="a-dashed" '
                     f'stroke-width="1.5" fill="none" marker-end="url(#arrowhead-dashed)"/>')
    s = s[:ini] + corpo + s[fim:]
    s = s.replace('<g id="node-lakeflow"', NL.join(setas) + NL + '        <g id="node-lakeflow"', 1)

vb = re.search(r'(<svg[^>]*?viewBox=")([-\d.]+) ([-\d.]+) ([\d.]+) ([\d.]+)"', s)
esquerda = min(x for x, _, _, _ in molduras.values())
direita = float(vb.group(4)) - max(x + w for x, _, w, _ in molduras.values())
corte = max(topo - 24, 0)
s = (s[:vb.start()] + f'{vb.group(1)}{-(direita - esquerda) / 2:g} {float(vb.group(3)) + corte:g} '
     f'{vb.group(4)} {float(vb.group(5)) - corte:g}"' + s[vb.end():])

ARQUIVO.write_text(s, encoding="utf-8")
print("ajustes aplicados em", ARQUIVO)



def chrome():
    candidatos = [os.environ.get("ARCHIFY_CHROME"), shutil.which("chrome"), shutil.which("google-chrome"),
                  r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                  r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe"]
    for c in candidatos:
        if c and Path(c).exists():
            return c
    raise SystemExit("Chrome não encontrado; defina ARCHIFY_CHROME")


with tempfile.TemporaryDirectory() as pasta:
    pasta = Path(pasta)
    svg_final = pasta / "diagrama.svg"
    subprocess.run(["node", str(EXPORTADOR), str(ARQUIVO), str(svg_final), "light"], check=True)
    svg = svg_final.read_text(encoding="utf-8")
    svg = svg.replace("</svg>", f'<style data-ajustes-visuais=""><![CDATA[{REGRAS}{SEM_FUNDO}]]></style></svg>', 1)
    temporario = pasta / "diagrama.tmp.svg"
    temporario.write_text(svg, encoding="utf-8")
    subprocess.run(["node", str(Path(__file__).with_name("svg_estatico.mjs")), str(temporario), str(svg_final)],
                   check=True)
    cabeca = svg_final.read_text(encoding="utf-8")[:2000]
    largura = int(float(re.search(r'<svg[^>]*?\swidth="([\d.]+)', cabeca).group(1)))
    altura = int(float(re.search(r'<svg[^>]*?\sheight="([\d.]+)', cabeca).group(1)))
    pagina = pasta / "pagina.html"
    pagina.write_text(f'<!DOCTYPE html><html><body style="margin:0;background:#fff"><img src="{svg_final.as_uri()}" '
                      f'width="{largura}" height="{altura}" style="display:block"></body></html>', encoding="utf-8")
    SAIDA.unlink(missing_ok=True)
    subprocess.run([chrome(), "--headless=new", "--disable-gpu", "--allow-file-access-from-files",
                    "--force-device-scale-factor=2", "--default-background-color=FFFFFFFF", "--hide-scrollbars",
                    f"--window-size={largura},{altura}", f"--screenshot={SAIDA}", pagina.as_uri()],
                   check=True, stderr=subprocess.DEVNULL)
    if not SAIDA.exists():
        raise SystemExit(f"o Chrome não gerou {SAIDA}")
    print("png exportado em", SAIDA)
