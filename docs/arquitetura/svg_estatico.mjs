// Converte um SVG exportado pelo archify num SVG estático: abre o arquivo no Chrome, desliga as
// animações, calcula o estilo final de cada elemento (cores, bordas, fontes) e grava esses valores
// como atributos. O resultado não depende de CSS, variáveis ou color-mix e fica igual em qualquer
// visualizador (navegador, Figma, PowerPoint, Inkscape).
//
// Uso: node svg_estatico.mjs ENTRADA.svg SAIDA.svg
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const archify = process.env.ARCHIFY_BIN || path.join(os.homedir(), '.claude/skills/archify/bin');
const { ChromeVisualBrowser, findChrome } = await import(pathToFileURL(path.join(archify, 'visual-check.mjs')).href);

const [entrada, saida] = process.argv.slice(2);
if (!entrada || !saida) throw new Error('Uso: node svg_estatico.mjs ENTRADA.svg SAIDA.svg');

const chrome = findChrome();
if (!chrome) throw new Error('Chrome não encontrado; defina ARCHIFY_CHROME');
const browser = new ChromeVisualBrowser(chrome);
try {
  const session = await browser.sessionPromise;
  const carregou = browser.cdp.waitFor('Page.loadEventFired', session);
  await browser.cdp.send('Page.navigate', { url: pathToFileURL(path.resolve(entrada)).href }, session);
  await carregou;
  const resultado = await browser.cdp.send('Runtime.evaluate', {
    expression: `(async () => {
      const svg = document.documentElement;
      const parar = document.createElementNS('http://www.w3.org/2000/svg', 'style');
      parar.textContent = '*{animation:none!important;transition:none!important}';
      svg.appendChild(parar);
      if (document.fonts && document.fonts.ready) await document.fonts.ready;
      await new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r)));
      const props = ['fill', 'fill-opacity', 'stroke', 'stroke-opacity', 'stroke-width', 'stroke-dasharray',
        'opacity', 'font-family', 'font-size', 'font-weight', 'text-anchor', 'visibility', 'display'];
      const fixos = new Map();
      for (const el of svg.querySelectorAll('*')) {
        if (['style', 'title', 'desc', 'metadata', 'stop'].includes(el.localName)) continue;
        const cs = getComputedStyle(el);
        fixos.set(el, props.map(p => [p, cs.getPropertyValue(p)]));
      }
      const cor = v => {
        let m = v.match(/^color\\(srgb ([\\d.e-]+) ([\\d.e-]+) ([\\d.e-]+)(?: \\/ ([\\d.e-]+))?\\)$/);
        if (m) return [\`rgb(\${[m[1], m[2], m[3]].map(x => Math.round(Math.min(1, Math.max(0, +x)) * 255)).join(', ')})\`, m[4] === undefined ? 1 : +m[4]];
        m = v.match(/^rgba\\((\\d+), (\\d+), (\\d+), ([\\d.]+)\\)$/);
        if (m) return [\`rgb(\${m[1]}, \${m[2]}, \${m[3]})\`, +m[4]];
        m = v.match(/^url\\("?([^")]*)"?\\)$/);
        if (m) return [\`url(\${m[1]})\`, 1];
        return [v, 1];
      };
      for (const [el, valores] of fixos) {
        const mapa = Object.fromEntries(valores);
        for (const pintura of ['fill', 'stroke']) {
          const [valor, alfa] = cor(mapa[pintura] || '');
          mapa[pintura] = valor;
          mapa[pintura + '-opacity'] = String((parseFloat(mapa[pintura + '-opacity']) || 1) * alfa);
        }
        for (const [p, v] of Object.entries(mapa)) {
          if (v === '' || v == null) continue;
          if (p === 'display' && v !== 'none') continue;
          if (p === 'visibility' && v === 'visible') continue;
          el.setAttribute(p, v);
        }
        el.removeAttribute('style');
        el.removeAttribute('class');
      }
      for (const m of svg.querySelectorAll('marker *')) {
        const cs = getComputedStyle(m);
        m.setAttribute('fill', cs.fill); m.setAttribute('stroke', cs.stroke);
      }
      const fontes = [...svg.querySelectorAll('style')].map(s => s.textContent.match(/@font-face\\s*{[^}]*}/g) || []).flat();
      svg.querySelectorAll('style').forEach(s => s.remove());
      if (fontes.length) {
        const s = document.createElementNS('http://www.w3.org/2000/svg', 'style');
        s.textContent = fontes.join('\\n');
        svg.insertBefore(s, svg.firstChild);
      }
      svg.removeAttribute('style');
      return new XMLSerializer().serializeToString(svg);
    })()`,
    awaitPromise: true, returnByValue: true,
  }, session);
  if (resultado.exceptionDetails) throw new Error(resultado.exceptionDetails.exception?.description || resultado.exceptionDetails.text);
  fs.writeFileSync(saida, '<?xml version="1.0" encoding="UTF-8"?>\n' + resultado.result.value, 'utf8');
  console.log('svg estático em', saida);
} finally {
  await browser.close();
}
