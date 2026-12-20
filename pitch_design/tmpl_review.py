"""3-page Season Pitch Review in several design themes.

    python review.py                 -> Lab Report (the standard design)
    python review.py all             -> every theme
    python review.py telemetry       -> one theme

Page 1 season overview · Page 2 count-by-count · Page 3 pitch-shape deviation (misses + sub-clusters).
Data: injected per request by render.py as the `pitcher` module (engine.compute output + textgen constants).
"""
import base64, html, json, math, pathlib, re, subprocess, sys

import pitcher as PX
from pitcher import D, COUNTS, SHAPES, FOLLOW

HERE = pathlib.Path(__file__).parent
LOGO = base64.b64encode((HERE / 'pwrx_logo_nobg.png').read_bytes()).decode()
DOCS = {}                        # name -> finished HTML document (render.py collects these)
L, NAME, COLOR = D.LABEL, D.NAME, D.COLOR
esc = html.escape
# Movement charts are drawn from the PITCHER's view: arm side sits on his throwing-hand side (left for a LHP).
# Data x is always '+ = arm side'; PV mirrors it onto the page.
PV = -1 if D.META.get('throws', 'LHP').startswith('L') else 1
ARM_TXT = 'LHP: run = left, cut = right' if PV < 0 else 'RHP: run = right, cut = left'
HAND = 'LHP' if PV < 0 else 'RHP'


def hand_tag(x, y, fs=6.4):
    """Small square 'LHP' / 'RHP' tag for the top-left corner of a pitcher's-view chart."""
    w, h = fs * 3.3, fs * 1.6
    return (f'<rect x="{x}" y="{y}" width="{w:.1f}" height="{h:.1f}" style="fill:var(--ink)"/>'
            f'<text x="{x + w / 2:.1f}" y="{y + h * .72:.1f}" text-anchor="middle" style="fill:var(--bg);font:800 {fs}px var(--body);letter-spacing:.6px">{HAND}</text>')

# ------------------------------------------------------------------ themes
THEMES = {
    'lab': dict(
        title='Lab Report', file='A_Lab_Report',
        vars=dict(bg='#FBFAF6', ink='#17191C', sub='#4A4F57', muted='#8B8F96', line='#CFCAC0', line2='#E9E5DC',
                  card='#FBFAF6', cardline='#DDD8CD', accent='#E2701C', good='#1F7A52', bad='#B3302A',
                  kpibg='#FBFAF6', kpiink='#17191C', plot='#F3F1EB', grid='#E1DDD3', axis='#A29D92',
                  display="Georgia, 'Times New Roman', serif", body="'Segoe UI', Arial, sans-serif", mono='Consolas, monospace'),
        css="""
.hdr-top { display:flex; justify-content:space-between; font:600 7px var(--body); letter-spacing:1.6px; text-transform:uppercase; color:var(--muted);
           border-bottom:1px solid var(--ink); padding-bottom:3px; }
.hdr { display:flex; align-items:flex-end; gap:14px; padding:7px 0 6px; border-bottom:3px double var(--ink); }
.hdr .name { font:700 23px/1.05 var(--display); letter-spacing:-.2px; }
.hdr .name i { font-weight:400; color:var(--sub); }
.hdr .meta { margin-left:auto; text-align:right; font-size:7.6px; color:var(--sub); line-height:1.5 }
.hdr img { height:32px; }
.sec { font:700 10.5px var(--display); margin:9px 0 4px; display:flex; align-items:baseline; gap:6px; border-bottom:1px solid var(--line); padding-bottom:2px; }
.sec .n { color:var(--accent); font-style:italic; }
.sec small { font:italic 400 7.6px var(--display); color:var(--muted); margin-left:auto; }
.kpi { border-top:2px solid var(--ink); padding:3px 2px 0; }
.kpi .v { font:700 16px var(--display); }
.kpi .l { font:600 6.4px var(--body); letter-spacing:1px; text-transform:uppercase; color:var(--muted) }
.kpi.hl .v { color:var(--accent) }
.card { border:1px solid var(--cardline); padding:5px 7px; }
.card { border-radius:0 }
.chip { border-radius:0; min-width:18px; padding:0 3px; line-height:10px; letter-spacing:.3px }
.mt, .mt2, .grade { border-radius:0 }
table.fgrid td.fg { border-radius:0 } .fleg .sw { border-radius:0 }
.cap { font:italic 7.2px var(--display); color:var(--sub); margin-top:2px }
.cap b { font-style:normal; color:var(--ink) }
th { font-family:var(--body); }
"""),
    'telemetry': dict(
        title='Telemetry', file='B_Telemetry',
        vars=dict(bg='#0E1116', ink='#E8EBF0', sub='#B6BDC9', muted='#7C8596', line='#2A313C', line2='#1C222B',
                  card='#151A22', cardline='#232A35', accent='#FF8A3D', good='#3BD995', bad='#FF5D6E',
                  kpibg='#151A22', kpiink='#E8EBF0', plot='#11161D', grid='#222934', axis='#4A5363',
                  display="Bahnschrift, 'Segoe UI', sans-serif", body="'Segoe UI', Arial, sans-serif", mono='Consolas, monospace'),
        css="""
.hdr { display:flex; align-items:center; gap:14px; padding:2px 0 8px; border-bottom:1px solid var(--line); }
.hdr img { height:30px; filter:brightness(0) invert(1); opacity:.92 }
.hdr .name { font:600 22px/1 var(--display); letter-spacing:.6px; text-transform:uppercase; }
.hdr .name i { font-style:normal; color:var(--accent); font-weight:400; font-size:12px; letter-spacing:2px; display:block; margin-bottom:2px }
.hdr .meta { margin-left:auto; text-align:right; font:7.4px/1.6 var(--mono); color:var(--muted) }
.sec { font:600 9px var(--mono); letter-spacing:1.6px; text-transform:uppercase; margin:9px 0 4px; display:flex; align-items:center; gap:7px; color:var(--ink) }
.sec .n { color:var(--accent); }
.sec::after { content:''; flex:1; height:1px; background:linear-gradient(90deg, var(--line), transparent); }
.sec small { order:3; font:400 6.8px var(--body); letter-spacing:0; text-transform:none; color:var(--muted); }
.kpi { background:var(--card); border:1px solid var(--cardline); border-radius:6px; padding:5px 7px; }
.kpi .v { font:600 16px var(--display); letter-spacing:.3px }
.kpi .l { font:600 6.2px var(--mono); letter-spacing:1px; text-transform:uppercase; color:var(--muted) }
.kpi.hl { border-color:var(--accent); box-shadow:inset 0 0 0 1px rgba(255,138,61,.25) }
.kpi.hl .v { color:var(--accent) }
.card { background:var(--card); border:1px solid var(--cardline); border-radius:7px; padding:6px 8px; }
.cap { font:6.8px var(--mono); color:var(--muted); margin-top:2px }
.cap b { color:var(--ink) }
"""),
    'editorial': dict(
        title='Editorial', file='C_Editorial',
        vars=dict(bg='#FFFFFF', ink='#111111', sub='#3A3A3A', muted='#8C8C8C', line='#111111', line2='#E7E7E7',
                  card='#F3F2EE', cardline='#F3F2EE', accent='#F47B20', good='#178A55', bad='#D23A2E',
                  kpibg='#111111', kpiink='#FFFFFF', plot='#F3F2EE', grid='#E2E0DA', axis='#9C9A94',
                  display="Bahnschrift, 'Arial Narrow', sans-serif", body="'Segoe UI', Arial, sans-serif", mono='Consolas, monospace'),
        css="""
.hdr { display:grid; grid-template-columns: auto 1fr auto; align-items:end; gap:12px; padding-bottom:6px; border-bottom:4px solid var(--ink); }
.hdr .tag { background:var(--accent); color:#fff; font:700 9px var(--display); letter-spacing:1.5px; padding:4px 7px 3px; text-transform:uppercase; align-self:start }
.hdr .name { font:700 30px/0.92 var(--display); text-transform:uppercase; letter-spacing:-.3px }
.hdr .name i { display:block; font:400 9.5px var(--body); font-style:normal; letter-spacing:0; text-transform:none; color:var(--sub); margin-top:4px }
.hdr .meta { text-align:right; font-size:7.4px; color:var(--sub); line-height:1.5 }
.hdr img { height:28px; display:block; margin-left:auto; margin-bottom:4px }
.sec { font:700 11px var(--display); text-transform:uppercase; letter-spacing:.6px; margin:9px 0 4px; display:flex; align-items:center; gap:6px; }
.sec .n { background:var(--ink); color:#fff; font-size:8.5px; padding:2px 5px 1px; letter-spacing:.5px }
.sec small { font:400 7px var(--body); text-transform:none; letter-spacing:0; color:var(--muted); margin-left:4px }
.kpi { background:var(--kpibg); color:var(--kpiink); padding:5px 7px; }
.kpi .v { font:700 18px var(--display) }
.kpi .l { font:600 6.2px var(--body); letter-spacing:1px; text-transform:uppercase; color:#BDBDBD }
.kpi.hl { background:var(--accent) } .kpi.hl .l { color:#FFE7D4 }
.card { background:var(--card); padding:6px 8px; }
.cap { font:600 6.8px var(--body); color:var(--muted); margin-top:2px; text-transform:uppercase; letter-spacing:.6px }
.cap b { color:var(--ink) }
"""),
}

BASE_CSS = """
@page { size: letter; margin: 0; }
* { box-sizing: border-box; }
html, body { margin:0; background:var(--bg); }
body { font-family:var(--body); color:var(--ink); font-size:7.9px; line-height:1.3; -webkit-print-color-adjust:exact; print-color-adjust:exact; }
.page { width:8.5in; height:11in; padding:.34in .38in .3in; overflow:hidden; page-break-after:always; position:relative; background:var(--bg); }
.page:last-child { page-break-after:auto; }
.kpis { display:grid; grid-template-columns:repeat(8,1fr); gap:5px; margin:7px 0 2px; }
.mono, td { font-variant-numeric: tabular-nums; }
table { border-collapse:collapse; width:100%; }
th { white-space:nowrap; font-size:6.4px; text-transform:uppercase; letter-spacing:.4px; color:var(--muted); font-weight:700; text-align:right; padding:2px 3px; border-bottom:1px solid var(--line); }
td { padding:1.7px 3px; text-align:right; border-bottom:1px solid var(--line2); }
th:first-child, td:first-child { text-align:left; }
.chip { display:inline-block; min-width:17px; text-align:center; color:#fff; font:800 6.8px var(--body); border-radius:2px; padding:0 2px; line-height:9.5px; }
.arrow { color:var(--muted); margin:0 1px; font-weight:700 }
.row { display:flex; gap:9px; }
.muted { color:var(--muted) } .sub { color:var(--sub) }
.good { color:var(--good); font-weight:700 } .bad { color:var(--bad); font-weight:700 } .neu { color:var(--sub); font-weight:600 }
.lbl { font-weight:800; font-size:6.8px; letter-spacing:.5px; text-transform:uppercase; margin-bottom:1px; }
.foot { position:absolute; left:.38in; right:.38in; bottom:.22in; font-size:6.2px; color:var(--muted); border-top:1px solid var(--line2); padding-top:3px; line-height:1.35 }
ul.take { margin:2px 0 0; padding-left:11px; } ul.take li { margin-bottom:2.6px; break-inside:avoid; }
.heat td.h { text-align:center; font:700 6.8px var(--mono); padding:2.2px 1px; border-bottom:1px solid var(--bg); }
.mt { font:700 5.8px var(--body); color:var(--accent); border:1px solid var(--accent); border-radius:2px; padding:0 2px; margin-left:3px; text-transform:uppercase; letter-spacing:.4px; white-space:nowrap }
.mt2 { font:600 5.8px var(--body); color:var(--muted); border:1px solid var(--line); border-radius:2px; padding:0 2px; margin-left:3px; text-transform:uppercase; letter-spacing:.4px }
.pgno { position:absolute; right:.38in; top:.16in; font:600 6.4px var(--mono); color:var(--muted); letter-spacing:1px }
"""


def css_for(theme):
    v = THEMES[theme]['vars']
    root = ':root{' + ''.join(f'--{k}:{val};' for k, val in v.items()) + '}'
    return root + BASE_CSS + FOLLOW_CSS + SBAND_CSS + GLOSS_CSS + THEMES[theme]['css']


# ------------------------------------------------------------------ small helpers
def f3(v):
    if v is None:
        return '—'
    s = f'{v:.3f}'
    return s[1:] if s.startswith('0') else s


def pct(v, d=0):
    return '—' if v is None else f'{v:.{d}f}%'


def rv(v):
    if v is None:
        return '—'
    c = 'good' if v > 0.5 else 'bad' if v < -0.5 else 'neu'
    return f'<span class="{c}">{v:+.1f}</span>'


def wo(v, good=.260, bad=.340):
    if v is None:
        return '<span class="muted">—</span>'
    c = 'good' if v <= good else 'bad' if v >= bad else 'neu'
    return f'<span class="{c}">{f3(v)}</span>'


def chip(t):
    return f'<span class="chip" style="background:{COLOR[t]}">{L[t]}</span>'


def seqchips(s):
    return '<span class="arrow">›</span>'.join(chip(t) for t in s.split('>'))


def rgba(hexc, a):
    h = hexc.lstrip('#')
    return f'rgba({int(h[0:2],16)},{int(h[2:4],16)},{int(h[4:6],16)},{a:.2f})'


def heat_cell(t, v, cap=60):
    if not v:
        return '<td class="h" style="color:var(--line)">·</td>'
    a = min(v / cap, 1) * .9 + .08
    ink = '#fff' if a > .45 else 'var(--ink)'
    return f'<td class="h" style="background:{rgba(COLOR[t], a)};color:{ink}">{v:.0f}</td>'


def sec(theme, n, title, sub=''):
    num = {'lab': f'§{n}', 'telemetry': f'{n:02d} //', 'editorial': f'{n:02d}'}[theme]
    return f'<div class="sec"><span class="n">{num}</span>{esc(title)}{f"<small>{sub}</small>" if sub else ""}</div>'


def fig(theme, n, text):
    pre = {'lab': f'<b>Figure {n}.</b> ', 'telemetry': f'<b>FIG.{n:02d}</b> · ', 'editorial': f'<b>Fig {n}</b> — '}[theme]
    return f'<div class="cap">{pre}{text}</div>'


def header(theme, page_title, small=False):
    m = D.META
    if theme == 'lab':
        top = f'<div class="hdr-top"><span>PitchingWRX Pitch Lab · Pitch-Design Series</span><span>{page_title}</span></div>'
        size = 'style="font-size:17px"' if small else ''
        return top + f"""<div class="hdr"><div><div class="name" {size}>{m['name']} <i>— {m['season']} Season</i></div>
          <div class="sub" style="font-size:8.6px;margin-top:2px">{m['throws']} · {m['team']} · {PX.LEVEL_TXT} · {m['span']}</div></div>
          <div class="meta">{m['games']} games · {m['pitches']:,} pitches · {m['pa']} PA<br>{m['pa_r']} vs RHH · {m['pa_l']} vs LHH</div>
          <img src="data:image/png;base64,{LOGO}"></div>"""
    if theme == 'telemetry':
        return f"""<div class="hdr"><img src="data:image/png;base64,{LOGO}">
          <div class="name"><i>{page_title}</i>{m['name']}</div>
          <div class="meta">{m['throws']} · {m['team'].upper()}<br>{PX.LEVEL_SHORT} {m['season']} · {m['span'].upper()}<br>{m['pitches']:,} PITCHES · {m['pa']} PA</div></div>"""
    return f"""<div class="hdr"><div class="tag">{page_title}</div>
      <div class="name" {'style="font-size:22px"' if small else ''}>{m['name']}<i>{m['throws']} · {m['team']} · {m['season']} {PX.LEVEL_TXT} · {m['span']}</i></div>
      <div><img src="data:image/png;base64,{LOGO}"><div class="meta">{m['games']} games · {m['pitches']:,} pitches · {m['pa']} PA</div></div></div>"""


# ------------------------------------------------------------------ charts
def ellipse_params(sdx, sdy, rho, k=1.0):
    a, c, b = sdx * sdx, sdy * sdy, rho * sdx * sdy
    tr, dif = (a + c) / 2, math.sqrt(((a - c) / 2) ** 2 + b * b)
    l1, l2 = tr + dif, tr - dif
    ang = 0.5 * math.degrees(math.atan2(2 * b, a - c))
    return k * math.sqrt(l1), k * math.sqrt(max(l2, 0.01)), ang


def shape_chart(size=246, R=24):
    """Symmetric pitch-shape chart: same extent every direction from (0,0). Catcher view."""
    pad = 18
    pw = size - 2 * pad
    s = pw / (2 * R)
    cx0, cy0 = pad + pw / 2, pad + pw / 2
    X = lambda x: cx0 + PV * x * s
    Y = lambda y: cy0 - y * s
    g = [f'<rect x="{pad}" y="{pad}" width="{pw}" height="{pw}" style="fill:var(--plot)"/>']
    for r in (6, 12, 18, 24):
        g.append(f'<circle cx="{cx0}" cy="{cy0}" r="{r*s:.1f}" style="fill:none;stroke:var(--grid);stroke-width:.7" {"stroke-dasharray=\"2 2\"" if r != 24 else ""}/>')
    for v in range(-R, R + 1, 6):
        g.append(f'<line x1="{X(v):.1f}" y1="{pad}" x2="{X(v):.1f}" y2="{pad+pw}" style="stroke:var(--grid);stroke-width:.35"/>')
        g.append(f'<line x1="{pad}" y1="{Y(v):.1f}" x2="{pad+pw}" y2="{Y(v):.1f}" style="stroke:var(--grid);stroke-width:.35"/>')
    g.append(f'<line x1="{cx0}" y1="{pad}" x2="{cx0}" y2="{pad+pw}" style="stroke:var(--axis);stroke-width:.9"/>')
    g.append(f'<line x1="{pad}" y1="{cy0}" x2="{pad+pw}" y2="{cy0}" style="stroke:var(--axis);stroke-width:.9"/>')
    for v in (-24, -12, 12, 24):
        g.append(f'<text x="{X(v):.1f}" y="{pad+pw+8}" style="fill:var(--muted);font:6px var(--mono)" text-anchor="middle">{abs(v)}</text>')
        g.append(f'<text x="{pad-3}" y="{Y(v)+2:.1f}" style="fill:var(--muted);font:6px var(--mono)" text-anchor="end">{v:+d}</text>')
    lab = 'fill:var(--sub);font:700 6.4px var(--body);letter-spacing:.8px'
    g.append(f'<text x="{cx0}" y="{pad-5}" style="{lab}" text-anchor="middle">▲ RIDE</text>')
    g.append(f'<text x="{cx0}" y="{pad+pw+16}" style="{lab}" text-anchor="middle">▼ DROP</text>')
    g.append(hand_tag(pad + 3, pad + 3))
    rt, lt = ('GLOVE SIDE ►', '◄ ARM SIDE') if PV < 0 else ('ARM SIDE ►', '◄ GLOVE SIDE')
    g.append(f'<text x="{pad+pw}" y="{pad-5}" style="{lab}" text-anchor="end">{rt}</text>')
    g.append(f'<text x="{pad}" y="{pad-5}" style="{lab}">{lt}</text>')
    sd = COUNTS['sd']
    order = sorted(D.TYPES, key=lambda t: -D.ARSENAL[t]['use'])
    for t in order:
        x, y = -sd[t]['hb'][0], sd[t]['ivb'][0]
        rho = SHAPES[t]['rho'] if t in SHAPES else 0
        rx, ry, ang = ellipse_params(sd[t]['hb'][1], sd[t]['ivb'][1], rho)
        g.append(f'<ellipse cx="{X(x):.1f}" cy="{Y(y):.1f}" rx="{rx*s:.1f}" ry="{ry*s:.1f}" transform="rotate({-PV*ang:.1f} {X(x):.1f} {Y(y):.1f})" '
                 f'fill="{rgba(COLOR[t], .18)}" stroke="{COLOR[t]}" stroke-width=".9"/>')
    for t in order:
        x, y = -sd[t]['hb'][0], sd[t]['ivb'][0]
        if t in LEADER:  # sits on top of another pitch: small dot + label pulled out with a leader line
            lx, ly = X(LEADER[t][0]), Y(LEADER[t][1])
            g.append(f'<line x1="{X(x):.1f}" y1="{Y(y):.1f}" x2="{lx-9*PV:.1f}" y2="{ly:.1f}" stroke="{COLOR[t]}" stroke-width=".8"/>')
            g.append(f'<circle cx="{X(x):.1f}" cy="{Y(y):.1f}" r="2.4" fill="{COLOR[t]}"/>')
            g.append(f'<rect x="{lx-9:.1f}" y="{ly-5.5:.1f}" width="18" height="11" fill="{COLOR[t]}"/>')
            g.append(f'<text x="{lx:.1f}" y="{ly+2.4:.1f}" style="fill:#fff;font:800 6.6px var(--body)" text-anchor="middle">{L[t]}</text>')
            continue
        r = 7.2 if D.ARSENAL[t]['use'] > 5 else 6.2
        g.append(f'<circle cx="{X(x):.1f}" cy="{Y(y):.1f}" r="{r}" fill="{COLOR[t]}" style="stroke:var(--bg);stroke-width:1.2"/>')
        g.append(f'<text x="{X(x):.1f}" y="{Y(y)+2.4:.1f}" style="fill:#fff;font:800 6.6px var(--body)" text-anchor="middle">{L[t]}</text>')
    return f'<svg width="{size}" height="{size+6}" viewBox="0 0 {size} {size+6}">{"".join(g)}</svg>'


def density_chart(t, size=150, span=7.5):
    """Zoomed, symmetric window around one pitch's average shape: density squares + core ellipse + direction guides."""
    sh = SHAPES[t]
    mx, my = sh['mx'], sh['my']
    pad = 13
    pw = size - 2 * pad
    s = pw / (2 * span)
    X = lambda x: pad + (span + PV * (x - mx)) * s
    Y = lambda y: pad + ((my + span) - y) * s
    g = [f'<rect x="{pad}" y="{pad}" width="{pw}" height="{pw}" style="fill:var(--plot)"/>']
    cells = [tuple(map(float, c.split(','))) for c in sh['grid'].split()]
    mxn = max(c[2] for c in cells)
    for x, y, n in cells:
        if abs(x - mx) > span or abs(y - my) > span:
            continue
        a = .12 + .85 * (n / mxn) ** .7
        g.append(f'<rect x="{min(X(x-.5), X(x+.5)):.1f}" y="{Y(y+.5):.1f}" width="{s:.1f}" height="{s:.1f}" fill="{rgba(COLOR[t], a)}"/>')
    # direction guides (z-space diagonals)
    k = sh['sdy'] / sh['sdx']
    for sign in (1, -1):
        x1, x2 = mx - span, mx + span
        g.append(f'<line x1="{X(x1):.1f}" y1="{Y(my + sign*k*(x1-mx)):.1f}" x2="{X(x2):.1f}" y2="{Y(my + sign*k*(x2-mx)):.1f}" '
                 f'style="stroke:var(--axis);stroke-width:.5" stroke-dasharray="2 2"/>')
    rx, ry, ang = ellipse_params(sh['sdx'], sh['sdy'], sh['rho'], 1.25)
    g.append(f'<ellipse cx="{X(mx):.1f}" cy="{Y(my):.1f}" rx="{rx*s:.1f}" ry="{ry*s:.1f}" transform="rotate({-PV*ang:.1f} {X(mx):.1f} {Y(my):.1f})" '
             f'style="fill:none;stroke:var(--ink);stroke-width:1"/>')
    g.append(f'<circle cx="{X(mx):.1f}" cy="{Y(my):.1f}" r="1.8" style="fill:var(--ink)"/>')
    # direction result tags at the edges
    grp = sh['groups']
    pos = {'More ride': (X(mx), pad + 8, 'middle'), 'Less ride': (X(mx), pad + pw - 3, 'middle'),
           'More arm-side': (pad + pw - 2, Y(my) + 2, 'end'), 'More glove-side': (pad + 2, Y(my) + 2, 'start')}
    if PV < 0:
        pos['More arm-side'], pos['More glove-side'] = (pad + 2, Y(my) + 2, 'start'), (pad + pw - 2, Y(my) + 2, 'end')
    for k2, (x, y, anc) in pos.items():
        gg = grp[k2]
        cls = 'good' if gg['rv'] > .5 else 'bad' if gg['rv'] < -.5 else 'neu'
        col = {'good': 'var(--good)', 'bad': 'var(--bad)', 'neu': 'var(--sub)'}[cls]
        g.append(f'<text x="{x:.1f}" y="{y:.1f}" text-anchor="{anc}" style="fill:{col};font:800 6.6px var(--mono);paint-order:stroke;stroke:var(--plot);stroke-width:2.4">'
                 f'{gg["rv"]:+.1f}</text>')
    # direction descriptors outside the plot (pitch-aware; arm side follows the pitcher's view)
    g.append(hand_tag(pad + 2, pad + 2, 5.4))
    nm = lambda k2: short_label(t, k2).split(' ', 1)[-1].upper()
    lab = 'fill:var(--sub);font:700 5.4px var(--body);letter-spacing:.6px'
    arm_x, glv_x = (pad - 4, pad + pw + 4) if PV < 0 else (pad + pw + 4, pad - 4)
    g.append(f'<text x="{X(mx):.1f}" y="{pad-3}" text-anchor="middle" style="{lab}">▲ {nm("More ride")}</text>')
    g.append(f'<text x="{X(mx):.1f}" y="{pad+pw+7}" text-anchor="middle" style="{lab}">▼ {nm("Less ride")}</text>')
    for k2, xx in (('More arm-side', arm_x), ('More glove-side', glv_x)):
        g.append(f'<text x="{xx:.1f}" y="{Y(my):.1f}" text-anchor="middle" transform="rotate(-90 {xx:.1f} {Y(my):.1f})" style="{lab}">{nm(k2)}</text>')
    return f'<svg width="{size}" height="{size}" viewBox="0 0 {size} {size}">{"".join(g)}</svg>'


# ------------------------------------------------------------------ page 1 pieces
STUFF = getattr(D, 'STUFF', None) or {}          # {type: {'n', 'stuff'}} from the Stuff+ model, when the service has it


def sp_th():
    return '<th>Stuff+</th>' if STUFF else ''


def sp_td(t):
    if not STUFF:
        return ''
    v = STUFF.get(t)
    if not v:
        return '<td class="muted">—</td>'
    c = 'good' if v['stuff'] >= 105 else ('bad' if v['stuff'] <= 95 else '')
    return f'<td><b class="{c}">{v["stuff"]:.0f}</b></td>'


def arsenal_table():
    rows = []
    for t in D.TYPES:
        a = D.ARSENAL[t]
        rows.append(f"""<tr><td style="white-space:nowrap">{chip(t)} {NAME[t]}{mistag_tag(t)}</td><td><b>{a['use']:.1f}</b></td><td>{a['useR']:.0f}</td><td>{a['useL']:.0f}</td>
        <td>{a['vel']:.1f}</td><td>{a['spin']}</td><td>{a['ivb']:+.1f}</td><td>{-a['hb']:+.1f}</td><td>{a['vaa']:.1f}</td>
        <td>{pct(a['whiff'])}</td><td>{pct(a['csw'])}</td><td>{pct(a['chase'])}</td>
        <td>{wo(a['wR'])}</td><td>{wo(a['wL'])}</td><td>{rv(a['rv100'])}</td>{sp_td(t)}</tr>""")
    return f"""<table><tr><th>Pitch</th><th>Use</th><th>Use R</th><th>Use L</th><th>Velo</th><th>Spin</th><th>IVB</th><th>HB</th>
    <th>VAA</th><th>Whiff</th><th>CSW</th><th>Chase</th><th>wOBA R</th><th>wOBA L</th><th>RV/100</th>{sp_th()}</tr>{''.join(rows)}</table>"""


def split_band():
    """The one place hitter-side results live: vs RHH | vs LHH, side by side under the KPIs."""
    def half(h):
        x = D.SPLIT[h]
        cells = [(f"{f3(x['avg'])}/{f3(x['obp'])}/{f3(x['slg'])}", 'AVG / OBP / SLG', 'wide'), (wo(x['woba'], .28, .31), 'wOBA', ''),
                 (f"{x['k']}%", 'K', ''), (f"{x['bb']}%", 'BB', ''), (f"{x['whiff']}%", 'Whiff', ''), (str(x['hr']), 'HR', ''),
                 (f"{x['hard']}%", 'Hard-hit', ''), (f"{x['gb']}%", 'GB', '')]
        cc = ''.join(f'<div class="sbc {c}"><div class="v">{v}</div><div class="l">{l}</div></div>' for v, l, c in cells)
        return (f'<div class="sbh"><div class="sbn"><b>vs {"RHH" if h == "R" else "LHH"}</b><span>{x["pa"]} PA</span></div>{cc}</div>')
    return f'<div class="sband">{half("R")}{half("L")}</div>'


SBAND_CSS = """
.sband { display:flex; gap:10px; margin:5px 0 0 }
.sbh { flex:1; display:flex; align-items:stretch; border:1px solid var(--cardline); background:var(--card) }
.sbn { padding:3px 7px; border-right:1px solid var(--cardline); display:flex; flex-direction:column; justify-content:center; white-space:nowrap; background:var(--plot) }
.sbn b { font:700 10px var(--display) } .sbn span { font:600 6.4px var(--body); color:var(--muted); letter-spacing:.5px; text-transform:uppercase }
.sbc { flex:1; padding:3px 2px 2px; text-align:center; white-space:nowrap } .sbc.wide { flex:2.3 }
.sbc .v { font:700 9px var(--mono) } .sbc .l { font:600 5.6px var(--body); color:var(--muted); letter-spacing:.5px; text-transform:uppercase }
"""


def usage_grid(hand):
    names = [('First', '1st pitch'), ('Ahead', 'Ahead'), ('Even', 'Even'), ('Behind', 'Behind'), ('2K', '2 strikes')]
    types = [t for t in D.TYPES if any(D.USAGE_COUNT[hand][b][t] >= 1 for b, _ in names)]
    head = ''.join(f'<th style="text-align:center">{chip(t)}</th>' for t in types)
    body = ''.join(f'<tr><td class="sub" style="width:44px">{lab}</td>' + ''.join(heat_cell(t, D.USAGE_COUNT[hand][b][t]) for t in types) + '</tr>'
                   for b, lab in names)
    return f'<table class="heat"><tr><th></th>{head}</tr>{body}</table>'


def loc_lines(hand):
    good, bad = [], []
    for t, regs in D.REGIONS[hand].items():
        items = sorted(regs.items(), key=lambda kv: -kv[1][4])
        if not items:
            continue
        b, w = items[0], items[-1]
        if b[1][4] > 2:
            good.append(f'{chip(t)} {b[0]} <span class="muted">{b[1][3]:.0f}% CSW · {f3(b[1][5])}</span>')
        if w[1][4] < -2:
            bad.append(f'{chip(t)} {w[0]} <span class="muted">{f3(w[1][5])} wOBA</span>')
    return good, bad


def hand_card(hand):
    s = D.SPLIT[hand]
    good, bad = loc_lines(hand)
    return f"""<div class="card" style="flex:1">
      <div style="margin-bottom:3px"><b style="font-size:8.8px">vs {'Right' if hand=='R' else 'Left'}-Handed Hitters</b></div>
      <div class="row" style="gap:8px">
        <div style="flex:1.25"><div class="lbl muted">Usage by count (%)</div>{usage_grid(hand)}</div>
        <div style="flex:1"><div class="lbl good">Where it wins</div>{'<br>'.join(good)}
          <div class="lbl bad" style="margin-top:3px">Where it gets hit</div>{'<br>'.join(bad)}</div>
      </div></div>"""


def mini(title, rows, cols, cls=''):
    hdr = ''.join(f'<th>{c}</th>' for c in cols)
    body = ''.join('<tr>' + ''.join(f'<td>{c}</td>' for c in r) + '</tr>' for r in rows)
    return f'<div style="flex:1"><div class="lbl {cls}">{title}</div><table><tr>{hdr}</tr>{body}</table></div>'


FTYPES = []
# ---- per-pitcher layout knobs (empty defaults; textgen supplies every UPPERCASE name per pitcher)
LEADER = {}                       # shape-chart labels pulled out with a leader line (arm-side x, IVB)
SEQ_EXCLUDE = []                              # pitch tags left out of the best-3-pitch strings
SEQ3_MIN = 0
P1_CHART = 0                                    # page-1 movement chart size (px)
FOLLOW_MIN_ROW = 0                                # hide next-pitch rows with fewer pitches than this
SEQ_SUB = ''
P3_PANELS = []              # page-3 shape panels, in order
FAMILY_PANEL = ''                               # this type's panel uses the folded-tag depth table (fc_family_panel)
SHAPE_TYPES = []            # sub-shape (k-means) table + Standard shape table
BP_TYPES = []   # bullpen usage-target rows
WINDOW_TYPES = []     # dashed season ovals on the shape-pen window chart
WIN_LABEL_ARM = []                            # window labels placed past the arm-side edge (others past the glove side)
TTO_LABEL = ''
VELO_LABEL = ''
SHAPE_READ_P1 = ('')
FOOT_P1 = ('')


def _fcell(d, best, tot):
    if not d:
        return '<td class="fg na">·</td>'
    n, wh, w, r = d[0], d[1], d[2], d[3]
    small = n < 15
    if small or abs(r) < .5:
        bg = 'transparent'
    else:
        a = min(abs(r) / 6, 1) * .55 + .06
        bg = rgba('#1F7A52' if r > 0 else '#B3302A', a)
    star = '<span class="star">★</span>' if best else ''
    w_s = '—' if w is None else f3(w)
    wh_s = '—' if wh is None else f'{wh}%'
    return (f'<td class="fg{" sm" if small else ""}{" best" if best else ""}" style="background:{bg}">{star}'
            f'<div class="sh">{round(n / tot * 100)}%</div>'
            f'<div class="ln"><b>{wh_s}</b> whiff</div><div class="ln"><b>{w_s}</b> wOBA</div></td>')


def follow_legend():
    sw = lambda c, a: f'<span class="sw" style="background:{rgba(c, a)}"></span>'
    return f"""<div class="fleg">
      <span><b>How to read:</b> find the pitch he just threw on the left, then read across to see what came next.</span>
      <span><b>Big %</b> = how often it came next</span>
      <span>{sw('#1F7A52', .5)}{sw('#1F7A52', .2)} worked for him &nbsp;{sw('#B3302A', .2)}{sw('#B3302A', .5)} got hit</span>
      <span><span class="sw bx"></span>★ best follow-up</span>
      <span><span class="sw ds"></span>small sample (under 15)</span></div>"""


def follow_grid(hand, three=True, tight=False):
    F = FOLLOW[hand]
    rows = []
    for A in FTYPES:
        if A not in F or F[A]['tot'] < FOLLOW_MIN_ROW:
            continue
        c = F[A]['c']
        ok = [(B, v) for B, v in c.items() if v[0] >= 15]
        best = max(ok, key=lambda kv: kv[1][3])[0] if ok else None
        cells = ''.join(_fcell(c.get(B), B == best, F[A]['tot']) for B in FTYPES)
        rows.append(f'<tr><td class="fa"><span class="af">After</span> {chip(A)}<div class="muted">{F[A]["tot"]} pitches</div></td>{cells}</tr>')
    heads = ''.join(f'<th>{chip(t)}</th>' for t in FTYPES)
    extra = ''
    if three:
        s3 = [x for x in sorted(D.SEQ3[hand], key=lambda x: -x[4]) if x[1] >= SEQ3_MIN and not any(e in x[0] for e in SEQ_EXCLUDE)][:2]
        extra = ('<div class="b3"><span class="lbl good" style="display:inline;margin-right:4px">Best 3-pitch strings</span>'
                 + ' &nbsp; '.join(f'{seqchips(x[0])} <span class="muted">({x[1]} pitches)</span> {wo(x[3])}' for x in s3) + '</div>')
    return f"""<div class="card" style="flex:1">
      <table class="fgrid{' tight' if tight else ''}"><tr><th class="corner"><b>vs {'RHH' if hand == 'R' else 'LHH'}</b><span>next →</span></th>{heads}</tr>{''.join(rows)}</table>{extra}</div>"""


FOLLOW_CSS = """
table.fgrid { width:100%; border-collapse:separate; border-spacing:2px; margin-top:2px; table-layout:fixed }
table.fgrid th { text-align:center; padding:0 0 1px; font-weight:600 }
table.fgrid th.corner { text-align:left; white-space:nowrap; padding-right:4px }
table.fgrid th.corner b { font:700 8.6px var(--body); color:var(--ink); text-transform:none; letter-spacing:0 }
table.fgrid th.corner span { margin-left:5px; font:600 6px var(--body); color:var(--muted); letter-spacing:.03em; text-transform:uppercase; padding-top:2px }
table.fgrid td.fa { text-align:left; white-space:nowrap; font-size:7px; padding:1px 3px 1px 0; width:17% }
table.fgrid td.fa .af { font-weight:600; color:var(--ink) }
table.fgrid td.fa .muted { font-size:6px; margin-top:1px }
table.fgrid td.fg { position:relative; text-align:center; padding:2px 1px; border:1px solid var(--line); border-radius:3px; line-height:1.15 }
table.fgrid td.fg .sh { font:700 8.8px var(--mono) }
table.fgrid td.fg .ln { font:500 6.2px var(--body); color:var(--ink); white-space:nowrap }
table.fgrid td.fg .ln b { font:700 6.4px var(--mono) }
table.fgrid td.fg.sm { border-style:dashed } table.fgrid td.fg.sm .sh, table.fgrid td.fg.sm .ln, table.fgrid td.fg.sm .ln b { color:var(--muted); font-weight:500 }
table.fgrid td.fg.best { border:1.4px solid var(--ink) }
table.fgrid td.na { color:var(--line); border:none; text-align:center }
table.fgrid .star { position:absolute; top:0; right:2px; font-size:6.4px }
.b3 { margin-top:3px; font-size:7px; line-height:1.5; white-space:nowrap }
.fleg { display:flex; flex-wrap:wrap; gap:3px 12px; align-items:center; font-size:6.8px; color:var(--muted); margin:0 0 4px }
.fleg b { color:var(--ink) }
.fleg .sw { display:inline-block; width:9px; height:7px; border-radius:2px; vertical-align:-1px; margin-right:1px; border:1px solid var(--line) }
.fleg .sw.bx { border:1.4px solid var(--ink); margin-right:3px } .fleg .sw.ds { border:1px dashed var(--muted); margin-right:3px }
table.fgrid.tight { border-spacing:1.5px } table.fgrid.tight td.fg { padding:1px 1px 0; line-height:1.0 }
table.fgrid.tight td.fg .sh { font-size:8px }
"""


def seq_block(hand):
    return follow_grid(hand, three=False, tight=True)


def strip_block():
    fp = D.FIRST_PITCH
    tto = ''.join(f'<tr><td>{t["t"]}</td><td>{t["pa"]}</td><td>{t["k"]}%</td><td>{t["whiff"]}%</td><td>{wo(t["woba"])}</td></tr>' for t in D.TTO)
    velo = ''.join(f'<tr><td>{a}</td><td>{v}</td><td>{w}%</td></tr>' for a, v, w in D.VELO_PC)
    twok = []
    for h in 'RL':
        for x in sorted(D.TWOK[h], key=lambda x: -x[1])[:2]:
            twok.append([f'{h} ' + seqchips(x[0]), x[1], pct(x[2]), pct(x[3]), wo(x[4])])
    return f"""<div class="row" style="gap:7px">
      <div style="flex:1.05"><div class="lbl sub">Strike one</div><table><tr><th>After</th><th>PA</th><th>K%</th><th>BB%</th><th>wOBA</th></tr>
        <tr><td>0-1</td><td>{fp['after01']['pa']}</td><td>{fp['after01']['k']}%</td><td>{fp['after01']['bb']}%</td><td>{wo(fp['after01']['woba'])}</td></tr>
        <tr><td>1-0</td><td>{fp['after10']['pa']}</td><td>{fp['after10']['k']}%</td><td>{fp['after10']['bb']}%</td><td>{wo(fp['after10']['woba'])}</td></tr></table>
        <div class="muted" style="margin-top:2px">F-strike {fp['fps']}% (R {fp['fpsR']} · L {fp['fpsL']})</div></div>
      <div style="flex:1.2"><div class="lbl sub">{TTO_LABEL}</div><table><tr><th></th><th>PA</th><th>K%</th><th>Whiff</th><th>wOBA</th></tr>{tto}</table></div>
      <div style="flex:.85"><div class="lbl sub">{VELO_LABEL}</div><table><tr><th>#</th><th>Velo</th><th>Whiff</th></tr>{velo}</table></div>
    </div><div style="margin-top:5px">{mini('2-strike finishers (setup › putaway)', twok, ['Hand / Seq','Pitches','Whiff','K%','wOBA'], 'sub')}</div>"""


TAKEAWAYS = []


def page1(theme):
    o = D.OVERALL
    kpis = [('K%', f"{o['k']}"), ('BB%', f"{o['bb']}"), ('Opp slash', f"{f3(o['avg'])}/{f3(o['obp'])}/{f3(o['slg'])}"),
            ('wOBA', f3(o['woba'])), ('Whiff%', f"{o['whiff']}"), ('CSW%', f"{o['csw']}"), ('F-strike%', f"{o['fps']}"), ('Runs saved', f"+{o['rv']}")]
    kp = ''.join(f'<div class="kpi{" hl" if i in (0, 7) else ""}"><div class="v" style="{"font-size:11px;padding-top:3px" if "/" in v else ""}">{v}</div><div class="l">{k}</div></div>'
                 for i, (k, v) in enumerate(kpis))
    take = ''.join(f'<li><b>{esc(a)}</b> <span class="sub">{esc(b)}</span></li>' for a, b in TAKEAWAYS)
    return f"""<div class="page"><span class="pgno">1 / 3</span>
{header(theme, 'Season Pitch Review')}
<div class="kpis">{kp}</div>
{split_band()}
{sec(theme, 1, 'Arsenal & pitch shapes', 'wOBA green = good for him · RV/100 = runs saved per 100 pitches')}
<div class="row" style="align-items:flex-start;gap:12px">
  <div>{shape_chart(P1_CHART)}{fig(theme, 1, f"Pitcher's view ({ARM_TXT}). Rings every 6 in. Oval = ±1 SD.")}</div>
  <div style="flex:1">{arsenal_table()}
    <div class="card" style="margin-top:6px;padding:4px 7px"><div class="lbl sub">Shape read</div>
      <span class="sub">{esc(SHAPE_READ_P1)}</span></div>
  </div>
</div>
{sec(theme, 2, 'Platoon splits', 'usage cells shaded by share · best and worst location lane per pitch')}
<div class="row">{hand_card('R')}{hand_card('L')}</div>
{sec(theme, 3, 'What he throws next, and how it worked', SEQ_SUB)}
{follow_legend()}
<div class="row">{seq_block('R')}{seq_block('L')}</div>
<div class="row">
 <div style="flex:1.05">{sec(theme, 4, 'Count leverage & stamina')}<div class="card">{strip_block()}</div></div>
 <div style="flex:1">{sec(theme, 5, 'What the data says')}<div class="card"><ul class="take">{take}</ul></div></div>
</div>
<div class="foot">{FOOT_P1}</div>
</div>"""


# ------------------------------------------------------------------ page 2: counts
COUNT_GROUPS = [('First', ['0-0']), ('Ahead', ['0-1', '0-2', '1-2']), ('Even', ['1-1', '2-2']),
                ('Behind', ['1-0', '2-0', '2-1', '3-0', '3-1']), ('Full', ['3-2'])]

COUNT_NOTES = []


def _bw_pitch(byT):
    c = sorted([(t, v) for t, v in byT.items() if v['n'] >= 8], key=lambda kv: -kv[1]['rv'])
    if not c:
        return '<span class="muted">—</span>', '<span class="muted">—</span>'
    f = lambda kv: f"{chip(kv[0])} {rv(kv[1]['rv'])}"
    return f(c[0]), (f(c[-1]) if len(c) > 1 else '<span class="muted">—</span>')


def _bw_seq(seq, first):
    if first:
        return '<span class="muted">first pitch</span>', ''
    if not seq:
        return '<span class="muted">—</span>', '<span class="muted">—</span>'
    s2 = sorted(seq, key=lambda x: -x[3])
    f = lambda x: f"{seqchips(x[0])} {rv(x[3])}<span class='muted' style='font-size:5.8px'> {x[1]}</span>"
    return f(s2[0]), (f(s2[-1]) if len(s2) > 1 else '<span class="muted">—</span>')


def count_table(hand):
    rows = []
    for g, counts in COUNT_GROUPS:
        for i, c in enumerate(counts):
            d = COUNTS['counts'][c][hand]
            band = f'<td rowspan="{len(counts)}" class="band"><span>{g}</span></td>' if i == 0 else ''
            r = d['res']
            ev = d['evs']
            hits = sum(ev.get(k, 0) for k in ('1B', '2B', '3B', 'HR'))
            bp, wp = _bw_pitch(d['byT'])
            bs, ws = _bw_seq(d['seq'], c == '0-0')
            cells = ''.join(heat_cell(t, d['use'].get(t, 0), 70) for t in D.TYPES)
            last = ' class="gend"' if i == len(counts) - 1 else ''
            rows.append(f"""<tr{last}>{band}<td class="cnt">{c}</td><td>{d['n']}</td>{cells}
              <td>{r['ball']:.0f}</td><td>{r['cs']:.0f}</td><td>{r['wh']:.0f}</td><td>{r['bip']:.0f}</td>
              <td>{wo(d['thruWoba'], .26, .33)}</td><td class="kbh">{ev.get('K',0)}·{ev.get('BB',0)}·{hits}</td>
              <td class="l">{bp}</td><td class="l">{wp}</td><td class="l">{bs}</td><td class="l">{ws}</td></tr>""")
    pitch_heads = ''.join(f'<th style="text-align:center">{chip(t)}</th>' for t in D.TYPES)
    return f"""<table class="ctab heat"><tr><th></th><th>Count</th><th>Pitches</th>{pitch_heads}
      <th>Ball</th><th>CStr</th><th>SwM</th><th>Play</th><th>PA wOBA</th><th>K·BB·H</th>
      <th class="l">Best pitch</th><th class="l">Worst pitch</th><th class="l">Best into it</th><th class="l">Worst into it</th></tr>{''.join(rows)}</table>"""


# ------------------------------------------------------------------ glossary (end of page 2)
GLOSS_RESULTS = [
    ('K% / BB%', 'Strikeouts / walks per plate appearance.'),
    ('AVG / OBP / SLG', "Hitters' batting average, on-base % and slugging against him."),
    ('wOBA', 'Weighted on-base average: every PA result valued by how many runs it is worth (HR most, walk least). Lower is better for him; MLB average is about .315.'),
    ('Whiff%', 'Swings and misses ÷ total swings.'),
    ('CSW%', 'Called strikes + whiffs ÷ all pitches. Around 30% is good.'),
    ('Chase%', 'Swings at pitches outside the zone ÷ pitches outside the zone.'),
    ('F-strike%', 'Share of PAs where the first pitch was a strike.'),
    ('Hard-hit% / GB%', 'Balls in play hit 95+ mph / balls in play hit on the ground.'),
    ('RV/100 · Runs saved', 'Run value: runs he saved (+) or gave up (−) based on how each pitch changed the count or ended the PA. Shown per 100 pitches, or as a season total.'),
]
GLOSS_SHAPE = []
GLOSS_COUNTS = [
    ('PA wOBA', 'wOBA of every PA that passed through that count, however it ended.'),
    ('Ball · CStr · SwM · Play', 'What happened on the pitch: ball, called strike, swinging miss, put in play (% of pitches).'),
    ('K·BB·H', 'Strikeouts, walks and hits on PAs that ended in that count.'),
    ('Into it', 'The previous pitch › the pitch thrown in that count.'),
    ('Sub-shapes (p. 3)', 'Each pitch split into its two most distinct versions by velo and movement. Gap = how far apart the two are, in SD.'),
]
GLOSS_NEXT = [('What he throws next', 'Row = the pitch he just threw; % = how often each pitch came next in the same PA. Stats are on that second pitch.')]


def glossary(full=False):
    items = GLOSS_RESULTS + GLOSS_SHAPE + (GLOSS_COUNTS if full else []) + GLOSS_NEXT
    li = ''.join(f'<div class="gi"><b>{esc(k)}</b> <span class="sub">{esc(v)}</span></div>' for k, v in items)
    return f'<div class="sec"><span class="n">¶</span>Glossary<small>what the numbers mean</small></div><div class="card gloss">{li}</div>'


GLOSS_CSS = """
.gloss { columns:3; column-gap:14px; font-size:7px; line-height:1.35; padding:5px 8px }
.gloss .gi { break-inside:avoid; margin-bottom:3px }
.gloss .gi b { font-weight:700; color:var(--ink) }
"""


def page2(theme):
    notes = ''.join(f'<li><b>{esc(a)}</b> <span class="sub">{esc(b)}</span></li>' for a, b in COUNT_NOTES)
    legend = ('Pitch columns = usage % in that count (darker = more). Ball / CStr / SwM / Play = what happened on the pitch (% of pitches). '
              'PA wOBA = final result of every PA that reached the count. K·BB·H = PAs that ended in this count. Best/worst pitch: RV/100, 8+ pitches. '
              '"Into it" = previous pitch › pitch in this count, 6+ pitches (small number = pitches).')
    return f"""<div class="page"><span class="pgno">2 / 3</span>
{header(theme, 'Count-by-Count', small=True)}
<div class="cap" style="margin:5px 0 0">{legend}</div>
{sec(theme, 6, 'vs Right-handed hitters', f"{D.META['pa_r']} PA")}
{count_table('R')}
{sec(theme, 7, 'vs Left-handed hitters', f"{D.META['pa_l']} PA")}
{count_table('L')}
{sec(theme, 8, 'Count notes')}
<div class="card"><ul class="take" style="columns:2;column-gap:16px">{notes}</ul></div>
{glossary(full=True)}
<div class="foot">Counts grouped from the pitcher's view: Ahead = more strikes than balls. The four counts not on the original list (1-0, 2-0, 3-0, 3-1) are included under Behind. Many cells are small samples, so treat them as directional.</div>
</div>"""


# ------------------------------------------------------------------ page 3: shape deviation
SHAPE_READ = {}
DESIGN_TAKEAWAYS = []
GROUP_ORDER = ['Core', 'More ride', 'Less ride', 'More arm-side', 'More glove-side']


SHORT = {'Core': 'Core', 'More ride': '↑ More ride', 'Less ride': '↓ Less ride', 'More arm-side': '→ More run', 'More glove-side': '← More cut'}
SHORT_BREAK = {'Core': 'Core', 'More ride': '↑ More ride', 'Less ride': '↓ Less ride', 'More arm-side': '→ Less cut', 'More glove-side': '← More cut'}
SHORT_SWEEP = {'Core': 'Core', 'More ride': '↑ More ride', 'Less ride': '↓ More depth', 'More arm-side': '→ Less sweep', 'More glove-side': '← More sweep'}
SHORT_CB = {'Core': 'Core', 'More ride': '↑ Less depth', 'Less ride': '↓ More depth', 'More arm-side': '→ Less break', 'More glove-side': '← More break'}


def short_label(t, g):
    lab = (SHORT_CB if t in ('CU', 'KC') or t.startswith('CU') else SHORT_SWEEP if t == 'ST' else SHORT_BREAK if t in ('FC', 'SL') else SHORT)[g]
    if PV < 0:  # arrows follow the pitcher's-view charts: arm side points left for a LHP
        lab = lab.translate(str.maketrans('←→', '→←'))
    return lab



def mistag_tag(t):
    m = SHAPES.get('mistag', {}).get(t)
    if not m:
        return ''
    if m['verdict'] == 'likely':
        return f' <span class="mt" title="{m["inside"]}% inside {L[m["parent"]]} shape">possible {L[m["parent"]]} tag</span>'
    return ' <span class="mt2">small sample</span>'


def fc_family_panel(theme):
    fam = SHAPES['FC_family']
    rows = ''.join(f"""<tr{' style="font-weight:700"' if b['l'] in ('2 to 4', '6 to 8') else ''}><td style="white-space:nowrap">{b['l'].replace(' to ', '–')}{'' if b['n'] >= 30 else ' <span class="muted" style="font-size:5.8px">small sample</span>'}</td>
        <td>{b['n']}</td><td>{b['sl']}%</td><td>{b['vel']:.1f}</td><td>{b['ivb']:+.1f}</td><td>{-b['hb']:+.1f}</td><td>{pct(b['wh'])}</td><td>{pct(b['csw'])}</td>
        <td>{wo(b['wo'], .26, .34)}</td><td>{b['hard']}%</td><td>{rv(b['rv'])}</td></tr>""" for b in fam['depth'])
    head, body = SHAPE_READ['FC']
    m = SHAPES['mistag']['SL']
    return f"""<div class="card" style="margin-bottom:4px;padding:4px 8px"><div class="row" style="gap:10px;align-items:center">
      <div>{density_chart('FC', 130)}</div>
      <div style="flex:1.45"><div style="display:flex;align-items:center;gap:5px;margin-bottom:2px">{chip('FC')}<b style="font-size:9px">Cutter family</b>
        <span class="muted mono">CT + SL tags · {fam['all']['n']} pitches · by depth (IVB)</span></div>
        <table><tr><th>IVB</th><th>Pitches</th><th>SL tag</th><th>Velo</th><th>IVB</th><th>HB</th><th>Whiff</th><th>CSW</th><th>wOBA</th><th>Hard</th><th>RV/100</th></tr>{rows}</table>
        <div class="muted" style="font-size:6.4px;margin-top:2px">Mistag check: {m['inside']}% of SL-tagged pitches sit inside his cutter's 2-SD shape ({m['dist']} SD from the CT average vs {m['next_dist']}+ from anything else).</div></div>
      <div style="flex:1;align-self:stretch;border-left:2px solid {COLOR['FC']};padding-left:8px;display:flex;flex-direction:column;justify-content:center">
        <div style="font:700 9.4px var(--display);margin-bottom:3px">{esc(head)}</div><div class="sub">{esc(body)}</div></div>
    </div></div>"""


def shape_panel(theme, t, n):
    sh = SHAPES[t]
    rows = []
    for gname in GROUP_ORDER:
        g = sh['groups'][gname]
        core = gname == 'Core'
        small = '' if g['n'] >= 30 else ' <span class="muted" style="font-size:5.8px">small sample</span>'
        rows.append(f"""<tr{' style="font-weight:700"' if core else ''}><td style="white-space:nowrap">{short_label(t, gname)}{small}</td><td>{g['n']}</td><td>{g['n']/sh['n']*100:.0f}%</td><td>{g['vel']:.1f}</td>
          <td>{g['ivb']:+.1f}</td><td>{-g['hb']:+.1f}</td><td>{pct(g['wh'])}</td><td>{pct(g['csw'])}</td><td>{wo(g['wo'], .26, .34)}</td>
          <td>{'—' if g['hard'] is None else str(g['hard'])+'%'}</td><td>{rv(g['rv'])}</td></tr>""")
    head, body = SHAPE_READ[t]
    return f"""<div class="card" style="margin-bottom:4px;padding:4px 8px"><div class="row" style="gap:10px;align-items:center">
      <div>{density_chart(t, 130)}</div>
      <div style="flex:1.45"><div style="display:flex;align-items:center;gap:5px;margin-bottom:2px">{chip(t)}<b style="font-size:9px">{NAME[t]}</b>
        <span class="muted mono">{sh['n']} pitches · avg {sh['my']:+.1f} IVB / {sh['mx']:+.1f} HB</span></div>
        <table><tr><th>Shape</th><th>Pitches</th><th>Share</th><th>Velo</th><th>IVB</th><th>HB</th><th>Whiff</th><th>CSW</th><th>wOBA</th><th>Hard</th><th>RV/100</th></tr>{''.join(rows)}</table></div>
      <div style="flex:1;align-self:stretch;border-left:2px solid {COLOR[t]};padding-left:8px;display:flex;flex-direction:column;justify-content:center">
        <div style="font:700 9.4px var(--display);margin-bottom:3px">{esc(head)}</div><div class="sub">{esc(body)}</div></div>
    </div></div>"""


def cluster_table():
    rows = []
    for t in SHAPE_TYPES:
        km = SHAPES[t]['km']
        for i, key in enumerate(('a', 'b')):
            c = km[key]
            first = f'<td rowspan="2">{chip(t)}</td>' if i == 0 else ''
            other = km['b' if key == 'a' else 'a']
            better = c['rv'] > other['rv'] + .5
            tag = '<span class="good">lean in</span>' if better else ('<span class="bad">watch</span>' if c['rv'] < other['rv'] - .5 else '<span class="neu">even</span>')
            rows.append(f"""<tr{' class="gend"' if i else ''}>{first}<td style="text-align:left"><b>{c['name']}</b></td><td>{c['n']}</td><td>{c['vel']:.1f}</td><td>{c['ivb']:+.1f}</td>
              <td>{-c['hb']:+.1f}</td><td>{c['spin']}</td><td>{c['relz']:.1f}</td><td>{c['gpc']}</td><td>{pct(c['wh'])}</td><td>{pct(c['csw'])}</td>
              <td>{wo(c['wo'], .26, .34)}</td><td>{rv(c['rv'])}</td><td>{tag}</td>{f'<td rowspan="2" class="muted">{km["sep"]:.2f} SD</td>' if i == 0 else ''}</tr>""")
    return f"""<table class="ktab"><tr><th></th><th style="text-align:left">Sub-shape</th><th>Pitches</th><th>Velo</th><th>IVB</th><th>HB</th><th>Spin</th><th>Slot in</th>
      <th>Avg pitch #</th><th>Whiff</th><th>CSW</th><th>wOBA</th><th>RV</th><th>Verdict</th><th>Gap</th></tr>{''.join(rows)}</table>"""


def page3(theme):
    tk = ''.join(f'<li><b>{esc(a)}</b> <span class="sub">{esc(b)}</span></li>' for a, b in DESIGN_TAKEAWAYS)
    method = ("Each pitch type is compared against its own average shape. <b>Core</b> = within 1.25 SD (Mahalanobis, the ellipse). "
              "Pitches outside it are grouped by the direction they missed: more/less ride, more arm-/glove-side. Edge numbers on each plot = RV/100 of that miss direction. "
              "<b>Sub-shapes</b> = a 2-cluster k-means on velo + movement, which finds the version of the pitch he actually throws in two ways.")
    return f"""<div class="page"><span class="pgno">3 / 3</span>
{header(theme, 'Pitch-Shape Deviation', small=True)}
<div class="cap" style="margin:5px 0 0;text-transform:none;letter-spacing:0">{method}</div>
{sec(theme, 9, 'Misses off the main shape', 'does the miss help or hurt?')}
{''.join(fc_family_panel(theme) if t == FAMILY_PANEL else shape_panel(theme, t, i + 1) for i, t in enumerate(P3_PANELS))}
{sec(theme, 10, 'Hidden sub-shapes', 'k-means, 2 clusters per pitch · Gap = distance between the two in SD units')}
<div class="card">{cluster_table()}</div>
{sec(theme, 11, 'Pitch-design takeaways')}
<div class="card"><ul class="take" style="columns:2;column-gap:16px">{tk}</ul></div>
<div class="foot">{FOOT_P3.format(ARM_TXT=ARM_TXT)}</div>
</div>"""


PAGE_CSS = """
.ctab td, .ctab th { padding:3.3px 2.6px; } .ctab td { font-size:8.2px } .ctab.heat td.h { padding:3.3px 1px; font-size:7.4px }
.ctab td.l, .ctab th.l { text-align:left; white-space:nowrap; }
.ctab td.cnt { font:700 9px var(--mono); text-align:left !important; }
.ctab td.kbh { font:600 6.8px var(--mono); color:var(--sub) }
.ctab td.band { width:12px; padding:0; border-bottom:2px solid var(--bg); background:var(--line2); position:relative }
.ctab td.band span { position:absolute; left:50%; top:50%; transform:translate(-50%,-50%) rotate(-90deg); font:800 5.8px var(--body); letter-spacing:.8px; text-transform:uppercase; color:var(--sub); white-space:nowrap }
.ctab tr.gend td { border-bottom:1.5px solid var(--line); }
.ktab td, .ktab th { padding:2px 3px; } .ktab tr.gend td { border-bottom:1.5px solid var(--line); }
"""


# ------------------------------------------------------------------ bullpen plan
TARGETS, TARGET_WHY, SCRIPT = {}, {}, []          # set per pitcher by apply_text

LEAN = []
AVOID = []
SHAPE_TARGETS = []


def target_bar(cur, tgt, col):
    w = 58
    sc = w / 50
    return (f'<svg width="{w}" height="9"><rect x="0" y="2" width="{w}" height="5" style="fill:var(--line2)"/>'
            f'<rect x="0" y="2" width="{cur*sc:.1f}" height="5" fill="{rgba(col, .45)}"/>'
            f'<line x1="{tgt*sc:.1f}" y1="0" x2="{tgt*sc:.1f}" y2="9" style="stroke:var(--ink);stroke-width:1.6"/></svg>')


SCR_HEAD = '<tr><th>#</th><th>Hitter</th><th>Count</th><th>Pitch</th><th>Target</th><th>Why (2026 data)</th><th style="text-align:center">✓ ~ ✗</th></tr>'


def bullpen_page(theme, script=None, pen=None):
    script = script or SCRIPT
    def delta(cur, tgt):
        d = tgt - cur
        if abs(d) < 2:
            return '<span class="muted">hold</span>'
        return f'<span class="{"good" if d > 0 else "bad"}">{"▲" if d > 0 else "▼"}{abs(d):.0f}</span>'

    tg = {h: {t: (c, g) for t, c, g in TARGETS[h]} for h in 'RL'}
    trows = []
    for t in BP_TYPES:
        cells = ''
        for h in 'RL':
            if t in tg[h]:
                c, g = tg[h][t]
                cells += f'<td class="sep">{c:.0f}%</td><td><b>{g}%</b></td><td>{delta(c, g)}</td><td>{target_bar(c, g, COLOR[t])}</td>'
            else:
                cells += '<td class="sep muted">—</td><td></td><td></td><td></td>'
        trows.append(f'<tr><td style="text-align:left;white-space:nowrap">{chip(t)} {NAME[t]}</td>{cells}</tr>')
    why = ''.join(f'<tr><td style="width:22px">{chip(t)}</td><td style="text-align:left" class="sub">{esc(w)}</td></tr>' for t, w in TARGET_WHY.items())

    def li(xs):
        cell = lambda h, x, v: (f'<div class="it"><span class="muted">{h}HH</span> {seqchips(x) if ">" in x else esc(x)}'
                                f'<span class="v">{esc(v)}</span></div>')
        return '<div class="grid2">' + ''.join(cell(*x) for x in xs) + '</div>'

    shape = ''.join(f'<div class="card" style="flex:1;padding:4px 6px"><div>{chip(t)} <b class="mono">{esc(a)}</b></div>'
                    f'<div class="sub" style="margin-top:1px">{esc(b)}</div></div>' for t, a, b in SHAPE_TARGETS)
    blocks, n = [], 0
    for bi, (code, title, items) in enumerate(script):
        rows = []
        for h, cnt, t, loc, note in items:
            n += 1
            rows.append(f'<tr><td class="muted">{n}</td><td>{h}HH</td><td class="mono"><b>{cnt}</b></td><td>{chip(t)}</td><td><b>{loc}</b></td>'
                        f'<td class="sub">{esc(note)}</td><td class="box"><span></span><span></span><span></span></td></tr>')
        blocks.append(f"""<div class="blk"><div class="bh"><span class="bl">{code}</span>{esc(title)}<span class="muted" style="margin-left:auto;font-weight:400">{len(items)} pitches</span></div>
          <table class="scr"><colgroup><col style="width:16px"><col style="width:32px"><col style="width:30px"><col style="width:28px"><col style="width:78px"><col><col style="width:50px"></colgroup>
          {SCR_HEAD if bi == 0 else ''}{''.join(rows)}</table></div>""")
    return f"""<div class="page bp">
{pen_head(theme, 'Bullpen · Execution', *pen) if pen else header(theme, 'Bullpen Plan', small=True)}
{sec(theme, 1, 'Usage targets', '2026 actual → suggested starting point · bar = 2026 share, tick = target · scale 0–50%')}
<div class="row" style="align-items:flex-start">
 <div style="flex:1.05"><table class="tgt"><tr><th></th><th colspan="4" class="sep" style="text-align:left">vs RHH · 2026 → target</th><th colspan="4" class="sep" style="text-align:left">vs LHH · 2026 → target</th></tr>{''.join(trows)}</table></div>
 <div style="flex:.95"><table class="why">{why}</table></div>
</div>
<div class="row" style="margin-top:6px">
 <div class="card" style="flex:1"><div class="lbl good">Rep these (lean into)</div>{li(LEAN)}</div>
 <div class="card" style="flex:1"><div class="lbl bad">Train these out</div>{li(AVOID)}</div>
</div>
{sec(theme, 2, 'Shape check', 'TrackMan targets from the shape-deviation page · log any pitch that misses them')}
<div class="row" style="gap:6px">{shape}</div>
{sec(theme, 3, f'The pen: {n} pitches in 4 blocks', 'scale to the day’s volume in his throwing program · under 25 pitches: Blocks A and D first')}
{''.join(blocks)}
<div class="card" style="margin-top:6px"><b>How to run it.</b> <span class="sub">{BP_HOWTO}</span></div>
<div class="foot">Targets are a coaching starting point from 2026 results, not a fixed prescription. Adjust them to his offseason pitch-design priorities and in-gym TrackMan.
Lanes are hitter-relative (In/Away from the hitter's view; "Above zone" and "Chase-Low" are just outside the zone). RV = runs saved per 100 pitches (estimated). Sequences under 20 are directional.</div>
</div>"""


BP_CSS = """
.bp table.tgt td { padding:2.6px 3px; } .bp table.tgt .sep { border-left:1px solid var(--line); padding-left:6px }
.bp table.why td { padding:2.4px 3px; vertical-align:top }
.bp table.scr { table-layout:fixed; } .bp table.scr td, .bp table.scr th { text-align:left; padding:.9px 3px; }
.bp .blk { margin-top:4px; } .bp .grid2 { display:grid; grid-template-columns:1fr 1fr; gap:2px 12px; } .bp .it { display:flex; align-items:center; gap:4px; border-bottom:1px solid var(--line2); padding:1px 0 } .bp .it .v { margin-left:auto; color:var(--sub); font-variant-numeric:tabular-nums } .bp .card table td { padding:1.2px 3px }
.bp .bh { display:flex; align-items:center; gap:6px; font:700 8.6px var(--display); border-bottom:1px solid var(--ink); padding-bottom:1px; }
.bp .bl { font:italic 700 12px var(--display); color:var(--accent); }
.bp td.box { text-align:center; } .bp td.box span { display:inline-block; width:8px; height:8px; border:1px solid var(--muted); margin:0 1.5px; vertical-align:middle }
"""


def build_bullpen(theme='lab'):
    doc = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>PITCHER Bullpen Plan</title>
<style>{css_for(theme)}{PAGE_CSS}{BP_CSS}</style></head><body>{bullpen_page(theme)}
<script>document.body.setAttribute('data-ovf',[...document.querySelectorAll('.page')].map(p=>p.scrollHeight-p.clientHeight).join(','))</script></body></html>"""
    finish('PITCHER_Bullpen_Plan' + ('' if theme == 'lab' else '_' + THEMES[theme]['file']), doc)


def finish(name, doc):
    name = name.replace('PITCHER', PX.PREFIX)
    doc = doc.replace('<title>PITCHER', f'<title>{PX.PREFIX}')
    DOCS[name] = doc


def build(theme):
    doc = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>PITCHER 2026 Season Pitch Review — {THEMES[theme]['title']}</title>
<style>{css_for(theme)}{PAGE_CSS}</style></head><body>
{page1(theme)}{page2(theme)}{page3(theme)}
<script>document.body.setAttribute('data-ovf',[...document.querySelectorAll('.page')].map(p=>p.scrollHeight-p.clientHeight).join(','))</script>
</body></html>"""
    finish(f"PITCHER_2026_Review_{THEMES[theme]['file']}", doc)


# ================================================================== round 4: one-page summary + 3 pen formats
VELO = {}

GRADES = []
KEEP = []
CHANGE = []
SHAPE_SIMPLE = []
PLATOON_SIMPLE = {}


def simple_page(theme):
    o = D.OVERALL
    kp = ''.join(f'<div class="kpi{" hl" if hl else ""}"><div class="v">{v}</div><div class="l">{k}</div></div>' for k, v, hl in
                 [('Strikeout %', o['k'], 1), ('Walk %', o['bb'], 0), ('Opp. wOBA', f3(o['woba']), 0), ('Whiff %', o['whiff'], 0), ('Runs saved', f"+{o['rv']}", 1)])
    grades = ''.join(f"""<tr><td style="white-space:nowrap">{chip(t)} <b>{NAME[t]}</b></td><td>{D.ARSENAL[t]['use']:.0f}%</td><td>{D.ARSENAL[t]['vel']:.1f}</td>
        <td><span class="grade {c}">{g}</span></td><td class="sub" style="text-align:left">{esc(n)}</td></tr>""" for t, g, c, n in GRADES)
    lst = lambda xs, c: ''.join(f'<div class="pt"><div class="dot {c}"></div><div><b>{esc(a)}</b><br><span class="sub">{esc(b)}</span></div></div>' for a, b in xs)
    shape = ''.join(f'<div class="pt">{chip(t)}<div class="sub">{esc(x)}</div></div>' for t, x in SHAPE_SIMPLE)

    def plat(h):
        p, s = PLATOON_SIMPLE[h], D.SPLIT[h]
        cmb = lambda xs, c: ' '.join(f'<span class="cmb">{seqchips(q)} <b class="{c}">{v}</b></span>' for q, v in xs)
        return f"""<div class="card" style="flex:1"><div style="display:flex;justify-content:space-between;align-items:baseline">
          <b style="font:700 11px var(--display)">vs {'Righties' if h == 'R' else 'Lefties'}</b>
          </div>
          <table class="pl"><tr><td>First pitch</td><td>{esc(p['first'])}</td></tr><tr><td>Put-away</td><td>{esc(p['put'])}</td></tr>
          <tr><td>Go to</td><td>{cmb(p['best'], 'good')}</td></tr><tr><td>Avoid</td><td>{cmb(p['avoid'], 'bad')}</td></tr></table></div>"""

    return f"""<div class="page simple">
{header(theme, 'Season Review · Short Version')}
<div class="kpis" style="grid-template-columns:repeat(5,1fr)">{kp}</div>
{split_band()}
<div class="row" style="align-items:flex-start;gap:12px;margin-top:4px">
  <div>{sec(theme, 1, 'His pitches')}{shape_chart(236)}{fig(theme, 1, f"Movement, pitcher's view ({ARM_TXT}).")}</div>
  <div style="flex:1">{sec(theme, 2, 'Arsenal at a glance')}
    <table class="gr"><tr><th>Pitch</th><th>Use</th><th>Velo</th><th>Grade</th><th style="text-align:left">In one line</th></tr>{grades}</table>
    {sec(theme, 3, 'Shape: what to chase')}<div class="card">{shape}</div></div>
</div>
<div class="row" style="margin-top:2px">
  <div style="flex:1">{sec(theme, 4, 'Keep doing')}<div class="card">{lst(KEEP, 'g')}</div></div>
  <div style="flex:1">{sec(theme, 5, 'Change')}<div class="card">{lst(CHANGE, 'b')}</div></div>
</div>
{sec(theme, 6, 'Game plan by hitter')}
<div class="row">{plat('R')}{plat('L')}</div>
<div class="foot">{D.META['season']} {PX.LEVEL_TXT}, TruMedia pitch data. wOBA = what hitters did (lower is better for him; green good, red bad). The full 3-page review has every number behind this page.</div>
</div>"""


SIMPLE_CSS = """
.simple { font-size:9px; line-height:1.38; }
.simple .kpi .v { font-size:21px }
.simple table.gr td { padding:4px 4px; font-size:9px } .simple table.gr th { font-size:7px }
.grade { white-space:nowrap; font:700 7.6px var(--body); text-transform:uppercase; letter-spacing:.8px; padding:1px 5px; border:1px solid currentColor; border-radius:2px }
.simple .pt { display:flex; gap:7px; align-items:flex-start; padding:4px 0; border-bottom:1px solid var(--line2) } .simple .pt:last-child { border:0 }
.simple .dot { width:8px; height:8px; border-radius:50%; margin-top:3px; flex:none } .dot.g { background:var(--good) } .dot.b { background:var(--bad) }
.simple table.pl td { padding:4px 3px; text-align:left; font-size:8.8px; vertical-align:top } .simple table.pl td:first-child { width:64px; color:var(--muted); font-weight:700; font-size:7px; text-transform:uppercase; letter-spacing:.6px; padding-top:5px }
.simple .cmb { margin-right:10px; white-space:nowrap }
.simple .card { padding:6px 9px }
"""


# ------------------------------------------------------------------ pen pages (shared bits)
def pen_head(theme, title, n, focus):
    return f"""{header(theme, title, small=True)}
<div class="penbar"><div class="pn">{n}</div><div><b>pitches</b></div><div class="pf">{focus}</div></div>"""


def log_box(k=3, w=26):
    return ''.join(f'<span class="lg" style="width:{w}px"></span>' for _ in range(k))


PEN_CSS = """
.penbar { display:flex; align-items:center; gap:8px; margin:7px 0 2px; padding:5px 0; border-bottom:1px solid var(--line) }
.penbar .pn { font:700 26px/1 var(--display); color:var(--accent) } .penbar b { font:700 8px var(--body); text-transform:uppercase; letter-spacing:1px; color:var(--muted) }
.penbar .pf { margin-left:10px; font:italic 9.6px var(--display); color:var(--sub); flex:1 }
table.pen td, table.pen th { text-align:left; padding:3.4px 4px; vertical-align:middle } table.pen td { font-size:8.4px }
table.pen tr.gend td { border-bottom:1.5px solid var(--line) }
.lg { display:inline-block; height:12px; border-bottom:1px solid var(--muted); margin-right:5px; vertical-align:bottom }
.ck { display:inline-block; width:10px; height:10px; border:1px solid var(--muted); vertical-align:middle }
.phase { font:italic 700 8.4px var(--display); color:var(--accent) }
.pen .bl { font:italic 700 13px var(--display); color:var(--accent); margin-right:4px }
.pen td.blkc { vertical-align:top; padding-top:5px; padding-right:10px; border-right:1px solid var(--line2) }
table.win td, table.win th { text-align:left; padding:3px 4px; vertical-align:top } table.win td.mono { white-space:nowrap }
.velo table.pen td { padding:5.6px 4px }
"""


# ------------------------------------------------------------------ pen 1: velo ladder
LADDER = []


def ladder_chart(w=250, h=215):
    lo, hi = 82, 101
    pad_l, pad_b, pad_t = 24, 16, 8
    pw, ph = w - pad_l - 6, h - pad_b - pad_t
    Y = lambda v: pad_t + (hi - v) / (hi - lo) * ph
    bw = pw / len(LADDER)
    g = [f'<rect x="{pad_l}" y="{pad_t}" width="{pw}" height="{ph}" style="fill:var(--plot)"/>']
    for v in range(84, 101, 4):
        g.append(f'<line x1="{pad_l}" x2="{pad_l+pw}" y1="{Y(v):.1f}" y2="{Y(v):.1f}" style="stroke:var(--grid);stroke-width:.5"/>'
                 f'<text x="{pad_l-3}" y="{Y(v)+2:.1f}" text-anchor="end" style="fill:var(--muted);font:6px var(--mono)">{v}</text>')
    for i, (ph_, eff, rng, _) in enumerate(LADDER):
        top = float(re.findall(r'[\d.]+', rng)[-1]) if '–' in rng else float(re.findall(r'[\d.]+', rng)[0])
        col = {'Build': rgba(COLOR['FA'], .35 + .5 * eff / 100), 'Max': COLOR['FA'], 'Hold': rgba(COLOR['FA'], .55)}[ph_]
        x = pad_l + i * bw + 1.5
        g.append(f'<rect x="{x:.1f}" y="{Y(top):.1f}" width="{bw-3:.1f}" height="{Y(lo)-Y(top):.1f}" fill="{col}"/>')
        g.append(f'<text x="{x+(bw-3)/2:.1f}" y="{h-5}" text-anchor="middle" style="fill:var(--muted);font:5.8px var(--mono)">{i+1}</text>')
    for v, lab in ((VELO['FA']['avg'], f"season avg {VELO['FA']['avg']}"), (VELO['FA']['top10'], f"top 10% · {VELO['FA']['top10']}"), (VELO['FA']['max'], f"max {VELO['FA']['max']}")):
        g.append(f'<line x1="{pad_l}" x2="{pad_l+pw}" y1="{Y(v):.1f}" y2="{Y(v):.1f}" style="stroke:var(--ink);stroke-width:.8" stroke-dasharray="3 2"/>'
                 f'<text x="{pad_l+pw-3}" y="{Y(v)-2:.1f}" text-anchor="end" style="fill:var(--ink);font:600 6px var(--mono);paint-order:stroke;stroke:var(--plot);stroke-width:2.4">{lab}</text>')
    return f'<svg width="{w}" height="{h}" viewBox="0 0 {w} {h}">{"".join(g)}</svg>'


def pen_velo(theme):
    rows = []
    for i, (ph_, eff, rng, rest) in enumerate(LADDER):
        nxt = LADDER[i + 1][0] if i + 1 < len(LADDER) else None
        rows.append(f"""<tr{' class="gend"' if nxt != ph_ else ''}><td class="muted">{i+1}</td><td><span class="phase">{ph_}</span></td><td>{chip('FA')}</td>
          <td class="mono"><b>{eff}%</b></td><td class="mono"><b>{rng}</b></td><td class="muted">{rest}</td>
          <td>{log_box(1, 34)}</td><td>{log_box(1, 26)}</td><td>{log_box(1, 26)}</td><td><span class="ck"></span></td></tr>""")
    v = VELO['FA']
    return f"""<div class="page pen velo">
{pen_head(theme, 'Bullpen · Velo Day Ladder', 15, VELO_FOCUS)}
<div class="row" style="align-items:flex-start;gap:12px;margin-top:4px">
 <div style="flex:1.35">{sec(theme, 1, 'The ladder', 'four-seam only · target mph from his 2026 in-game velo')}
  <table class="pen"><tr><th>#</th><th>Phase</th><th>Pitch</th><th>Effort</th><th>Target mph</th><th>Rest after</th><th>Velo</th><th>IVB</th><th>HB</th><th>Hit</th></tr>{''.join(rows)}</table></div>
 <div style="flex:1">{sec(theme, 2, 'Where the targets come from')}
  <div class="card">{ladder_chart()}{fig(theme, 1, 'Bar = top of each rung’s target. Dashed lines = his 2026 in-game four-seam.')}</div>
  <div class="card" style="margin-top:6px"><table>
   <tr><td>Season average</td><td class="mono"><b>{v['avg']}</b></td></tr><tr><td>Best game average</td><td class="mono"><b>{v['best_game']}</b></td></tr>
   <tr><td>Top 10% of his 4S</td><td class="mono"><b>{v['top10']}</b></td></tr><tr><td>Season max</td><td class="mono"><b>{v['max']}</b></td></tr></table>
   <div class="sub" style="margin-top:4px">{VELO_NOTE}</div></div>
  {sec(theme, 3, 'Rules')}
  <div class="card"><ul class="take">
{VELO_RULES}  </ul></div>
 </div>
</div>
<div class="foot">Mph targets are set against his {D.META['season']} {PX.LEVEL_SHORT} in-game four-seam. Expect offseason pen velo to run below in-game early in the build, so use the effort % column first and the mph column as a guide.
The pen fits inside the day's throwing program volume.</div>
</div>"""


# ------------------------------------------------------------------ pen 2: shape emphasis
WINDOWS = []
SHAPE_SCRIPT = []


def window_chart(size=228, R=21):
    pad = 16
    pw = size - 2 * pad
    s = pw / (2 * R)
    c0 = pad + pw / 2
    X = lambda x: c0 + PV * x * s
    Y = lambda y: c0 - y * s
    g = [f'<rect x="{pad}" y="{pad}" width="{pw}" height="{pw}" style="fill:var(--plot)"/>']
    for v in range(-18, 19, 6):
        g.append(f'<line x1="{X(v):.1f}" y1="{pad}" x2="{X(v):.1f}" y2="{pad+pw}" style="stroke:var(--grid);stroke-width:.4"/>'
                 f'<line x1="{pad}" y1="{Y(v):.1f}" x2="{pad+pw}" y2="{Y(v):.1f}" style="stroke:var(--grid);stroke-width:.4"/>')
    g.append(f'<line x1="{c0}" y1="{pad}" x2="{c0}" y2="{pad+pw}" style="stroke:var(--axis);stroke-width:.9"/><line x1="{pad}" y1="{c0}" x2="{pad+pw}" y2="{c0}" style="stroke:var(--axis);stroke-width:.9"/>')
    for v in (-18, -6, 6, 18):
        g.append(f'<text x="{X(v):.1f}" y="{pad+pw+8}" text-anchor="middle" style="fill:var(--muted);font:5.6px var(--mono)">{abs(v)}</text>'
                 f'<text x="{pad-2}" y="{Y(v)+2:.1f}" text-anchor="end" style="fill:var(--muted);font:5.6px var(--mono)">{v:+d}</text>')
    lab = 'fill:var(--sub);font:700 6px var(--body);letter-spacing:.7px'
    g.append(hand_tag(pad + 3, pad + 3))
    lt, rt = ('◄ ARM SIDE', 'GLOVE ►') if PV < 0 else ('◄ GLOVE', 'ARM SIDE ►')
    g.append(f'<text x="{pad}" y="{pad-4}" style="{lab}">{lt}</text><text x="{pad+pw}" y="{pad-4}" text-anchor="end" style="{lab}">{rt}</text>'
             f'<text x="{c0}" y="{pad-4}" text-anchor="middle" style="{lab}">▲ RIDE</text>')
    sd = COUNTS['sd']
    for t in WINDOW_TYPES:
        x, y = -sd[t]['hb'][0], sd[t]['ivb'][0]
        rho = SHAPES[t]['rho'] if t in SHAPES else 0
        rx, ry, ang = ellipse_params(sd[t]['hb'][1], sd[t]['ivb'][1], rho)
        g.append(f'<ellipse cx="{X(x):.1f}" cy="{Y(y):.1f}" rx="{rx*s:.1f}" ry="{ry*s:.1f}" transform="rotate({-PV*ang:.1f} {X(x):.1f} {Y(y):.1f})" '
                 f'fill="none" stroke="{COLOR[t]}" stroke-width=".7" stroke-dasharray="2 1.5"/>')
    for t, nm, v, (y0, y1), (x0, x1), *_ in WINDOWS:
        g.append(f'<rect x="{min(X(x0), X(x1)):.1f}" y="{Y(y1):.1f}" width="{(x1-x0)*s:.1f}" height="{(y1-y0)*s:.1f}" fill="{rgba(COLOR[t], .55)}" stroke="{COLOR[t]}" stroke-width="1.2"/>')
        # label just outside the window: past the arm-side edge for 4S, else past the glove-side edge
        edge, out = (x1, 1) if t in WIN_LABEL_ARM else (x0, -1)
        lx = X(edge) + 3 * out * PV
        anc = 'start' if out * PV > 0 else 'end'
        g.append(f'<text x="{lx:.1f}" y="{Y((y0+y1)/2)+2:.1f}" text-anchor="{anc}" style="fill:var(--ink);font:800 6.4px var(--body);paint-order:stroke;stroke:var(--plot);stroke-width:2.2">{L[t]}</text>')
    return f'<svg width="{size}" height="{size}" viewBox="0 0 {size} {size}">{"".join(g)}</svg>'


def pen_shape(theme):
    win = {w[0]: w for w in WINDOWS}
    wrows = ''.join(f"""<tr><td style="white-space:nowrap">{chip(t)} <b>{nm}</b></td><td class="mono">{v}</td><td class="mono">{y0:+d} to {y1:+d}</td><td class="mono">{xl}</td>
        <td class="sub">{esc(why)}</td><td class="bad" style="font-weight:600">{esc(av)}</td></tr>""" for t, nm, v, (y0, y1), _, xl, why, av in WINDOWS)
    rows, n = [], 0
    for code, title, seq, note in SHAPE_SCRIPT:
        for i, t in enumerate(seq):
            n += 1
            w = win[t]
            first = (f'<td rowspan="{len(seq)}" class="blkc"><span class="bl">{code}</span><b>{esc(title)}</b><div class="sub" style="margin-top:2px">{esc(note)}</div></td>'
                     if i == 0 else '')
            rows.append(f"""<tr{' class="gend"' if i == len(seq) - 1 else ''}>{first}<td class="muted">{n}</td><td>{chip(t)}</td>
              <td class="mono">{w[2]} · {w[3][0]:+d}/{w[3][1]:+d} · {w[5]}</td>
              <td>{log_box(1, 26)}</td><td>{log_box(1, 22)}</td><td>{log_box(1, 22)}</td><td><span class="ck"></span></td></tr>""")
    return f"""<div class="page pen">
{pen_head(theme, 'Bullpen · Shape Emphasis', 25, 'Throw each pitch into its target window. Location doesn’t matter today. Read the shape after every pitch.')}
<div class="row" style="align-items:flex-start;gap:12px;margin-top:4px">
 <div>{sec(theme, 1, 'Target windows')}{window_chart()}{fig(theme, 1, f"Pitcher's view ({ARM_TXT}). Filled box = target window. Dashed oval = his 2026 spread for that pitch.")}</div>
 <div style="flex:1">{sec(theme, 2, 'Which shape, and why', 'windows from his 2026 sub-clusters')}
  <table class="win"><tr><th>Shape</th><th>Velo</th><th>IVB</th><th>HB</th><th>Why this one</th><th>Miss to avoid</th></tr>{wrows}</table>
  <div class="card" style="margin-top:6px"><b>How to run it.</b> <span class="sub">{SHAPE_HOWTO}</span></div></div>
</div>
{sec(theme, 3, 'The script', 'velo · IVB low/high · HB window')}
<table class="pen"><tr><th style="width:150px">Block</th><th>#</th><th>Pitch</th><th>Window</th><th>Velo</th><th>IVB</th><th>HB</th><th>In</th></tr>{''.join(rows)}</table>
<div class="foot">{FOOT_SHAPE.format(ARM_TXT=ARM_TXT)}</div>
</div>"""


# ------------------------------------------------------------------ pen 3: execution (25)
def _pick(block, idx):
    items = [x for x in SCRIPT if x[0] == block][0][2]
    return [items[i] for i in idx]


SCRIPT25 = []                     # set per pitcher by apply_text


def pen_execution(theme):
    return bullpen_page(theme, SCRIPT25, pen=(25, 'Lanes, scripted at-bats and fix-it reps, scored pitch by pitch. Usage targets on top set the mix.'))


def build_round4(theme='lab'):
    base = f'<style>{css_for(theme)}{PAGE_CSS}{BP_CSS}{SIMPLE_CSS}{PEN_CSS}</style>'
    ovf = "<script>document.body.setAttribute('data-ovf',[...document.querySelectorAll('.page')].map(p=>p.scrollHeight-p.clientHeight).join(','))</script>"
    doc = lambda t, body: f'<!DOCTYPE html><html><head><meta charset="utf-8"><title>{t}</title>{base}</head><body>{body}{ovf}</body></html>'
    finish('PITCHER_2026_Review_Short', doc('PITCHER 2026 Review — Short', simple_page(theme)))
    finish('PITCHER_Pen_1_Velo_Ladder', doc('PITCHER Pen — Velo Day Ladder', pen_velo(theme)))
    finish('PITCHER_Pen_2_Shape_Emphasis', doc('PITCHER Pen — Shape Emphasis', pen_shape(theme)))
    finish('PITCHER_Pen_3_Execution', doc('PITCHER Pen — Execution', pen_execution(theme)))


# ================================================================== standard (2-page) version
MID_TAKE = []
MID_COUNTS = [('First', ['0-0']), ('Ahead', ['0-1', '0-2', '1-2']), ('Even', ['1-1', '2-2']), ('Behind', ['1-0', '2-0', '2-1', '3-1']), ('Full', ['3-2'])]
MID_SHAPE_SUGGEST = {}


def mid_arsenal():
    gr = {t: (g, c) for t, g, c, _ in GRADES}
    rows = ''.join(f"""<tr><td style="white-space:nowrap">{chip(t)} {NAME[t]}{mistag_tag(t)}</td><td><b>{a['use']:.0f}%</b></td><td>{a['useR']:.0f}</td><td>{a['useL']:.0f}</td>
        <td>{a['vel']:.1f}</td><td>{a['ivb']:+.1f}</td><td>{-a['hb']:+.1f}</td><td>{pct(a['whiff'])}</td><td>{wo(a['wR'])}</td><td>{wo(a['wL'])}</td><td>{rv(a['rv100'])}</td>{sp_td(t)}
        <td style="text-align:center"><span class="grade {gr[t][1]}">{gr[t][0]}</span></td></tr>""" for t, a in ((t, D.ARSENAL[t]) for t in D.TYPES))
    return f"""<table class="ma"><tr><th>Pitch</th><th>Use</th><th>Use R</th><th>Use L</th><th>Velo</th><th>IVB</th><th>HB</th><th>Whiff</th><th>wOBA R</th><th>wOBA L</th><th>RV/100</th>{sp_th()}
      <th style="text-align:center">Read</th></tr>{rows}</table>"""


def mid_seq(hand):
    return follow_grid(hand, three=False)


def mid_count_table(hand):
    rows = []
    for g, counts in MID_COUNTS:
        for i, c in enumerate(counts):
            d = COUNTS['counts'][c][hand]
            band = f'<td rowspan="{len(counts)}" class="band"><span>{g}</span></td>' if i == 0 else ''
            bp, wp = _bw_pitch(d['byT'])
            cells = ''.join(heat_cell(t, d['use'].get(t, 0), 70) for t in D.TYPES)
            last = ' class="gend"' if i == len(counts) - 1 else ''
            rows.append(f'<tr{last}>{band}<td class="cnt">{c}</td><td class="muted">{d["n"]}</td>{cells}<td>{wo(d["thruWoba"], .26, .33)}</td>'
                        f'<td class="l">{bp}</td><td class="l">{wp}</td></tr>')
    heads = ''.join(f'<th style="text-align:center">{chip(t)}</th>' for t in D.TYPES)
    return f"""<div class="card" style="flex:1;padding:5px 6px"><b style="font-size:8.8px">vs {'RHH' if hand == 'R' else 'LHH'}</b>
      <table class="ctab heat mc"><tr><th></th><th>Count</th><th>Pitches</th>{heads}<th>PA wOBA</th><th class="l">Best</th><th class="l">Worst</th></tr>{''.join(rows)}</table></div>"""


def mid_shape_table():
    rows = []
    for t in SHAPE_TYPES:
        G = SHAPES[t]['groups']
        core = G['Core']
        miss = [(k, v) for k, v in G.items() if k != 'Core' and v['n'] >= MID_MISS_MIN]
        cell = lambda kv: f"<b>{short_label(t, kv[0])}</b><br>{wo(kv[1]['wo'], .26, .34)} · {rv(kv[1]['rv'])} <span class='muted'>({kv[1]['n']} pitches)</span>"
        if not miss:
            rows.append(f"""<tr><td style="white-space:nowrap">{chip(t)} <b>{NAME[t]}</b></td>
          <td>{core['n']} · {wo(core['wo'], .26, .34)} · {rv(core['rv'])}</td><td colspan="2"><span class="muted">misses too small to split (under {MID_MISS_MIN} pitches each)</span></td><td class="sub">{esc(MID_SHAPE_SUGGEST[t])}</td></tr>""")
            continue
        hb = max(miss, key=lambda kv: kv[1]['rv'])
        hw = min(miss, key=lambda kv: kv[1]['rv'])
        hurt = cell(hw) if hw[1]['rv'] < core['rv'] and hw is not hb else '<span class="muted">none: every miss beat his normal shape</span>'
        if hb[1]['rv'] <= core['rv']:
            hb_none = '<span class="muted">none: every miss did worse than his normal shape</span>'
        else:
            hb_none = None
        if t == FAMILY_PANEL:
            dp = {b['l']: b for b in SHAPES['FC_family']['depth']}
            fam = SHAPES['FC_family']['all']
            dcell = lambda b, lab: f"<b>{lab}</b><br>{wo(b['wo'], .26, .34)} · {rv(b['rv'])} <span class='muted'>({b['n']} pitches)</span>"
            core = dict(n=438, wo=fam['wo'], rv=fam['rv'])
            hb_html, hurt = dcell(dp['2 to 4'], '↓ Deeper (2–4 IVB)'), dcell(dp['6 to 8'], 'Middle (6–8 IVB)')
            rows.append(f"""<tr><td style="white-space:nowrap">{chip(t)} <b>Cutter</b><div class="muted" style="font-size:6.4px">+ SL tags</div></td>
          <td>438 · {wo(core['wo'], .26, .34)} · {rv(core['rv'])}</td><td>{hb_html}</td><td>{hurt}</td><td class="sub">{esc(MID_SHAPE_SUGGEST[t])}</td></tr>""")
            continue
        rows.append(f"""<tr><td style="white-space:nowrap">{chip(t)} <b>{NAME[t]}</b></td>
          <td>{core['n']} · {wo(core['wo'], .26, .34)} · {rv(core['rv'])}</td><td>{hb_none or cell(hb)}</td><td>{hurt if hb_none is None else cell(hw)}</td><td class="sub">{esc(MID_SHAPE_SUGGEST[t])}</td></tr>""")
    return f"""<table class="ms"><tr><th>Pitch</th><th>Normal shape (pitches · wOBA · RV)</th><th>Miss that helped</th><th>Miss that hurt</th><th>Suggestion</th></tr>{''.join(rows)}</table>"""


def mid_page1(theme):
    o = D.OVERALL
    kpis = [('K%', f"{o['k']}"), ('BB%', f"{o['bb']}"), ('Opp slash', f"{f3(o['avg'])}/{f3(o['obp'])}/{f3(o['slg'])}"),
            ('wOBA', f3(o['woba'])), ('Whiff%', f"{o['whiff']}"), ('CSW%', f"{o['csw']}"), ('F-strike%', f"{o['fps']}"), ('Runs saved', f"+{o['rv']}")]
    kp = ''.join(f'<div class="kpi{" hl" if i in (0, 7) else ""}"><div class="v" style="{"font-size:11px;padding-top:3px" if "/" in v else ""}">{v}</div><div class="l">{k}</div></div>'
                 for i, (k, v) in enumerate(kpis))
    take = ''.join(f'<li><b>{esc(a)}</b> <span class="sub">{esc(b)}</span></li>' for a, b in MID_TAKE)
    return f"""<div class="page mid"><span class="pgno">1 / 2</span>
{header(theme, 'Season Pitch Review · Standard')}
<div class="kpis">{kp}</div>
{split_band()}
{sec(theme, 1, 'Arsenal & pitch shapes', 'wOBA green = good for him · RV/100 = runs saved per 100 pitches')}
<div class="row" style="align-items:flex-start;gap:12px">
  <div>{shape_chart(226)}{fig(theme, 1, f"Movement from (0,0), pitcher's view ({ARM_TXT}).")}</div>
  <div style="flex:1">{mid_arsenal()}</div>
</div>
{sec(theme, 2, 'Platoon splits', 'usage by count · best and worst location lane per pitch')}
<div class="row">{hand_card('R')}{hand_card('L')}</div>
{sec(theme, 3, 'What he throws next, and how it worked', SEQ_SUB)}
{follow_legend()}
<div class="row">{mid_seq('R')}{mid_seq('L')}</div>
{sec(theme, 4, 'What the data says')}
<div class="card"><ul class="take" style="columns:2;column-gap:16px">{take}</ul></div>
<div class="foot">{FOOT_MID1}</div>
</div>"""


def mid_page2(theme):
    notes = ''.join(f'<li><b>{esc(a)}</b> <span class="sub">{esc(b)}</span></li>' for a, b in COUNT_NOTES)
    sug = ''.join(f'<li><b>{esc(a)}</b> <span class="sub">{esc(b)}</span></li>' for a, b in DESIGN_TAKEAWAYS)
    return f"""<div class="page mid"><span class="pgno">2 / 2</span>
{header(theme, 'Counts & Shape', small=True)}
{sec(theme, 5, 'Usage and results by count', 'pitch columns = usage % · PA wOBA = how PAs through that count ended · best/worst = RV/100, 8+ pitches')}
<div class="row">{mid_count_table('R')}{mid_count_table('L')}</div>
{sec(theme, 6, 'Count notes')}
<div class="card"><ul class="take" style="columns:2;column-gap:16px">{notes}</ul></div>
{sec(theme, 7, 'Shape: when the pitch misses its normal shape', f'normal = within 1.25 SD of his average · misses grouped by direction · {MID_MISS_MIN}+ pitches')}
<div class="card">{mid_shape_table()}</div>
{sec(theme, 8, 'Pitch-design suggestions')}
<div class="card"><ul class="take" style="columns:2;column-gap:16px">{sug}</ul></div>
{glossary()}
<div class="foot">{FOOT_MID2.format(ARM_TXT=ARM_TXT)}</div>
</div>"""


MID_CSS = """
.mid table.ma td { padding:2.6px 3px } .mid table.ma th { padding:2px 3px }
.mid .mc td, .mid .mc th { padding:3.6px 2.4px } .mid .mc td.h { padding:3.6px 1px }
.mid table.ms td, .mid table.ms th { text-align:left; padding:5px 6px; vertical-align:top } .mid table.ms td { font-size:8.2px; white-space:nowrap } .mid table.ms td:last-child { white-space:normal }
.mid ul.take li { margin-bottom:4px }
"""


def build_mid(theme='lab'):
    doc = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>PITCHER 2026 Season Pitch Review — Standard</title>
<style>{css_for(theme)}{PAGE_CSS}{SIMPLE_CSS}{MID_CSS}</style></head><body>{mid_page1(theme)}{mid_page2(theme)}
<script>document.body.setAttribute('data-ovf',[...document.querySelectorAll('.page')].map(p=>p.scrollHeight-p.clientHeight).join(','))</script></body></html>"""
    finish('PITCHER_2026_Review_Standard', doc)


# ================================================================== shape-miss visual options (comparison page)
def _rvbg(r, small=False):
    if small or abs(r) < .5:
        return 'transparent'
    return rgba('#1F7A52' if r > 0 else '#B3302A', min(abs(r) / 5, 1) * .55 + .08)


def miss_tiles(t):
    """Option B: 3x3 tile map. Center = normal shape, sides = the four miss directions, pitcher's view."""
    G = SHAPES[t]['groups']
    N = SHAPES[t]['n']
    nm = lambda k: short_label(t, k).split(' ', 1)[-1]
    arm, glv = ('More arm-side', 'More glove-side') if PV > 0 else ('More glove-side', 'More arm-side')
    lay = [[None, 'More ride', None], [glv, 'Core', arm], [None, 'Less ride', None]]

    def tile(k):
        if k is None:
            return '<td class="mx e"></td>'
        g = G[k]
        small = g['n'] < 30
        arrow = '' if k == 'Core' else short_label(t, k).split(' ', 1)[0] + ' '
        return (f'<td class="mx{" sm" if small else ""}{" core" if k == "Core" else ""}" style="background:{_rvbg(g["rv"], small)}">'
                f'<div class="k">{arrow}{"Normal" if k == "Core" else nm(k)}</div><div class="w">{"—" if g["wo"] is None else f3(g["wo"])}</div>'
                f'<div class="r">{g["rv"]:+.1f} RV · {g["n"] / N * 100:.0f}%</div></td>')
    rows = ''.join('<tr>' + ''.join(tile(k) for k in r) + '</tr>' for r in lay)
    return f'<table class="mxt">{rows}</table>'


def miss_compass(t, w=210, h=170):
    """Option C: compass. Arrows out of the normal shape; color = run value, thickness = share of pitches."""
    G = SHAPES[t]['groups']
    N = SHAPES[t]['n']
    cx, cy = w / 2, h / 2
    nm = lambda k: short_label(t, k).split(' ', 1)[-1].upper()
    g = [f'<rect x="0" y="0" width="{w}" height="{h}" style="fill:var(--plot)"/>']
    dirs = {'More ride': (0, -1), 'Less ride': (0, 1), 'More arm-side': (PV, 0), 'More glove-side': (-PV, 0)}
    for k, (dx, dy) in dirs.items():
        gg = G[k]
        small = gg['n'] < 30
        col = '#8B8F96' if abs(gg['rv']) < .5 else ('#1F7A52' if gg['rv'] > 0 else '#B3302A')
        L0, L1 = 20, (40 if dy else 46)
        sw = 3 + 14 * gg['n'] / N
        x0, y0, x1, y1 = cx + dx * L0, cy + dy * L0, cx + dx * L1, cy + dy * L1
        dash = ' stroke-dasharray="3 2"' if small else ''
        g.append(f'<line x1="{x0}" y1="{y0}" x2="{x1}" y2="{y1}" stroke="{col}" stroke-width="{sw:.1f}"{dash} opacity=".85"/>')
        # arrow head
        hx, hy = cx + dx * (L1 + 8), cy + dy * (L1 + 8)
        px, py = -dy, dx
        hw = sw / 2 + 3
        g.append(f'<polygon points="{hx},{hy} {x1 + px*hw},{y1 + py*hw} {x1 - px*hw},{y1 - py*hw}" fill="{col}" opacity=".85"/>')
        wtxt = '—' if gg['wo'] is None else f3(gg['wo'])
        if dy:  # labels above / below
            ty = cy + dy * (L1 + 17) + (3 if dy > 0 else 0)
            g.append(f'<text x="{cx}" y="{ty - (0 if dy > 0 else 7)}" text-anchor="middle" style="fill:var(--sub);font:700 5.6px var(--body);letter-spacing:.5px">{nm(k)}</text>'
                     f'<text x="{cx}" y="{ty + (7 if dy > 0 else 0)}" text-anchor="middle" style="fill:{col};font:700 7px var(--mono)">{wtxt} · {gg["rv"]:+.1f}</text>')
        else:
            tx = cx + dx * (L1 + 12)
            anc = 'start' if dx > 0 else 'end'
            g.append(f'<text x="{tx}" y="{cy - 3}" text-anchor="{anc}" style="fill:var(--sub);font:700 5.6px var(--body);letter-spacing:.5px">{nm(k)}</text>'
                     f'<text x="{tx}" y="{cy + 6}" text-anchor="{anc}" style="fill:{col};font:700 7px var(--mono)">{wtxt} · {gg["rv"]:+.1f}</text>')
    c = G['Core']
    g.append(f'<circle cx="{cx}" cy="{cy}" r="17" fill="{rgba(COLOR[t], .9)}" style="stroke:var(--bg);stroke-width:1.5"/>')
    g.append(f'<text x="{cx}" y="{cy - 2}" text-anchor="middle" style="fill:#fff;font:800 5.4px var(--body);letter-spacing:.5px">NORMAL</text>'
             f'<text x="{cx}" y="{cy + 6}" text-anchor="middle" style="fill:#fff;font:700 7px var(--mono)">{f3(c["wo"])}</text>')
    return f'<svg width="{w}" height="{h}" viewBox="0 0 {w} {h}">{"".join(g)}</svg>'


OPT_CSS = """
.opt .colh { font:700 9.4px var(--display); } .opt .colh span { display:block; font:400 7px var(--body); color:var(--sub); margin-top:1px }
table.opts { width:100%; border-collapse:separate; border-spacing:0 6px } table.opts td { border:none; vertical-align:middle; text-align:center; padding:0 4px }
table.opts td.pn { text-align:left; width:70px; white-space:nowrap } table.opts td.pn b { display:block; font-size:8.6px; margin-top:3px }
table.opts tr.r td { border-top:1px solid var(--line2); padding-top:6px }
table.mxt { width:186px; margin:0 auto; border-collapse:separate; border-spacing:2px; table-layout:fixed }
table.mxt td.mx { height:50px; border:1px solid var(--line); text-align:center; vertical-align:middle; padding:1px; line-height:1.15 }
table.mxt td.mx.e { border:none; background:transparent }
table.mxt td.mx.core { border:1.6px solid var(--ink) }
table.mxt td.mx.sm { border-style:dashed }
table.mxt .k { font:700 6px var(--body); text-transform:uppercase; letter-spacing:.4px; color:var(--sub) }
table.mxt .w { font:700 10px var(--mono) } table.mxt .r { font:500 6px var(--mono); color:var(--sub) }
"""


def shape_options_page(theme):
    rows = ''
    for i, t in enumerate(['FA', 'SI', 'FC', 'CU']):
        rows += (f'<tr class="{"r" if i else ""}"><td class="pn">{chip(t)}<b>{NAME[t]}</b><span class="muted">{SHAPES[t]["n"]} pitches</span></td>'
                 f'<td>{density_chart(t, 160)}</td><td>{miss_tiles(t)}</td><td>{miss_compass(t)}</td></tr>')
    return f"""<div class="page opt">
{header(theme, 'Shape-miss visual options', small=True)}
<div class="cap" style="margin:6px 0 4px">Same data three ways: where each pitch misses its normal shape, and whether that miss helped or hurt. All three are drawn from the pitcher's view ({ARM_TXT} for this LHP; a RHP flips automatically). Numbers = wOBA · RV/100. Green = helped him, red = got hit, dashed = under 30 pitches.</div>
<table class="opts"><tr><td></td>
  <td><div class="colh">A · Density map <span>current page 3: every pitch plotted, ellipse = normal shape</span></div></td>
  <td><div class="colh">B · Miss map <span>one tile per direction, normal shape in the middle</span></div></td>
  <td><div class="colh">C · Compass <span>arrow color = result, thickness = how often it missed that way</span></div></td></tr>
{rows}</table>
<div class="foot">Cutter shown as CT tags only (the page-3 cutter-family depth table stays as is). Shape groups: within 1.25 SD of his average = normal; everything else grouped by the direction it missed most.</div>
</div>"""


def build_options(theme='lab'):
    doc = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>PITCHER — Shape-miss visual options</title>
<style>{css_for(theme)}{PAGE_CSS}{OPT_CSS}</style></head><body>{shape_options_page(theme)}
<script>document.body.setAttribute('data-ovf',[...document.querySelectorAll('.page')].map(p=>p.scrollHeight-p.clientHeight).join(','))</script></body></html>"""
    finish('PITCHER_Shape_Visual_Options', doc)


# ---- more per-pitcher text (empty defaults; textgen supplies them)
FOOT_P3 = ''
BP_HOWTO = ''
VELO_NOTE = ''
VELO_RULES = ''
VELO_FOCUS = ''
SHAPE_HOWTO = ''
FOOT_SHAPE = ''
MID_MISS_MIN = 0
FOOT_MID1 = ''
FOOT_MID2 = ''

PX.apply_text(globals())

