"""One-page before/after report around a pitch change on a date (e.g. a new curveball grip).

config['compare'] = {'date': '2026-08-24', 'from': 'CU', 'to': 'CU2', 'focus': 'FA', 'title': 'Curveball grip change'}
  from / to : the pitch codes before and after (they can be the same code for a shape change with no relabel)
  focus     : the pitch to dig into (default: his primary fastball)

findings(g, out) registers the written lines (called from textgen.generate); render() builds the page with the
template module's helpers (header, sec, chip, css ...).
"""
from . import engine as C
from .textgen import f3, sg, p0, n1, F, fastball, ctx_of, cap

MON = ['', 'Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']


def fmtd(d):
    return f'{MON[int(d[5:7])]} {int(d[8:])}'


class Split:
    def __init__(self, out):
        cmp = out['meta']['compare']
        self.cut, self.old, self.new = cmp['date'], cmp['from'], cmp['to']
        x = ctx_of(out)
        self.focus = cmp.get('focus') or fastball(x)
        self.title = cmp.get('title') or 'Pitch change'
        PA = out['PA']
        self.PER = {'b': [a for a in PA if a['date'] < self.cut], 'a': [a for a in PA if a['date'] >= self.cut]}
        self.PS = {k: [q for a in v for q in a['p']] for k, v in self.PER.items()}
        self.DATES = {k: sorted({a['date'] for a in v}) for k, v in self.PER.items()}
        self.OV = {k: dict(ln=C.line(v), s=self.st(self.PS[k])) for k, v in self.PER.items()}
        both = [t for t in out['data']['TYPES'] if t not in (self.old, self.new)
                and len(self.typ('b', t)) >= 10 and len(self.typ('a', t)) >= 10]
        self.types = both
        self.newp = [t for t in out['data']['TYPES'] if t not in (self.old, self.new) and t not in both
                     and self.use('b', t) < 1.5 and len(self.typ('a', t)) >= 15]
        self.ok = bool(self.PS['b']) and bool(self.PS['a']) and bool(self.typ('b', self.old)) and bool(self.typ('a', self.new))

    def st(self, ps):
        s = C.pst(ps, hard_min=4) if ps else dict(n=0, vel=None, ivb=None, hb=None, spin=None, wh=None, csw=None, chase=None, zone=None, wo=None, rv=None, hard=None)
        ev = [q['ev'] for q in ps if q['c'].get('bip') and q['ev'] is not None]
        s['evm'] = round(sum(ev) / len(ev), 1) if len(ev) >= 4 else None
        return s

    def typ(self, k, t):
        return [q for q in self.PS[k] if q['t'] == t]

    def use(self, k, t):
        return 100 * len(self.typ(k, t)) / len(self.PS[k]) if self.PS[k] else 0

    def two_k_share(self, k, t):
        tk = [q for q in self.PS[k] if q['s'] == 2]
        return 100 * len([q for q in tk if q['t'] == t]) / len(tk) if tk else 0


# ------------------------------------------------------------------ written lines
def findings(g, out):
    if 'compare' not in out['meta']:
        return {}
    S = Split(out)
    if not S.ok:
        return {}
    N, L = out['data']['NAME'], out['data']['LABEL']
    ob, oa = S.st(S.typ('b', S.old)), S.st(S.typ('a', S.new))
    what = {}
    for t in S.types:
        b, a = S.st(S.typ('b', t)), S.st(S.typ('a', t))
        bits = []
        if b['wh'] is not None and a['wh'] is not None and abs(a['wh'] - b['wh']) >= 5:
            bits.append(f"whiff {p0(b['wh'])} → {p0(a['wh'])}")
        if b['wo'] is not None and a['wo'] is not None and abs(a['wo'] - b['wo']) >= .040:
            bits.append(f"wOBA {f3(b['wo'])} → {f3(a['wo'])}")
        txt = '; '.join(bits) or 'About the same'
        txt = cap(txt)
        what[t] = g.add(f'ba.what.{t}', 'ba:1', 'Every pitch', 'fact', txt)
    what['_chg'] = g.add('ba.what.changed', 'ba:1', 'Every pitch', 'fact', f"Whiff {p0(ob['wh'])} → {p0(oa['wh'])}; wOBA {f3(ob['wo'])} → {f3(oa['wo'])}")
    card = g.add('ba.card', 'ba:1', 'The pitch that changed', 'fact',
                 f"After {fmtd(S.cut)}: {n1(oa['vel'])} mph (was {n1(ob['vel'])}), {n1(oa['ivb'])} IVB (was {n1(ob['ivb'])}), "
                 f"{p0(oa['chase'])} chase (was {p0(ob['chase'])}), {p0(oa['wh'])} whiff (was {p0(ob['wh'])}).")
    lb, la = S.OV['b']['ln'], S.OV['a']['ln']
    fb, fa = S.st(S.typ('b', S.focus)), S.st(S.typ('a', S.focus))
    take = [g.add('ba.take.overall', 'ba:1', 'What it means', 'fact',
                  f"K% {n1(lb['kp'])} → {n1(la['kp'])}, wOBA {f3(lb['woba'])} → {f3(la['woba'])}. Share of 2-strike pitches on the {L[S.new]}: "
                  f"{p0(S.two_k_share('b', S.old))} → {p0(S.two_k_share('a', S.new))}.", title='The overall line after the change.'),
            g.add('ba.take.focus', 'ba:1', 'What it means', 'fact',
                  f"Whiff {p0(fb['wh'])} → {p0(fa['wh'])}, hard-hit {p0(fb['hard'])} → {p0(fa['hard'])}, wOBA {f3(fb['wo'])} → {f3(fa['wo'])}. "
                  f"Share of 2-strike pitches: {p0(S.two_k_share('b', S.focus))} → {p0(S.two_k_share('a', S.focus))}.",
                  title=f"The {N[S.focus].lower()} after the change.")]
    focus_read = g.add('ba.focus.read', 'ba:1', f'The {N[S.focus].lower()}', 'fact',
                       f"{L[S.focus]} shape: {n1(fb['vel'])} mph, {n1(fb['ivb'])} IVB before; {n1(fa['vel'])} mph, {n1(fa['ivb'])} IVB after.")
    newp = {}
    for t in S.newp:
        s = S.st(S.typ('a', t))
        newp[t] = g.add(f'ba.new.{t}', 'ba:1', f'New pitch: {N[t].lower()}', 'fact',
                        f"{s['n']} pitches after {fmtd(S.cut)}: {n1(s['vel'])} mph, {n1(s['ivb'])} IVB, {p0(s['wh'])} whiff, {f3(s['wo'])} wOBA.")
    return dict(BA=dict(WHAT=what, CARD=card, TAKE=[(t_, t_) for t_ in take], FOCUS_READ=focus_read, NEWP=newp))


# ------------------------------------------------------------------ page
def arrow(b, a, kind, better='up'):
    fm = {'pct': lambda v: '—' if v is None else f'{v:.0f}%', 'pct1': lambda v: '—' if v is None else f'{v:.1f}%',
          'w': f3, 'rv': lambda v: '—' if v is None else f'{v:+.1f}', 'num': lambda v: '—' if v is None else f'{v:.1f}'}[kind]
    if b is None or a is None:
        c = 'neu'
    else:
        d = a - b
        tol = {'pct': 2, 'pct1': 2, 'w': .025, 'rv': 1.5, 'num': .4}[kind]
        c = 'neu' if abs(d) < tol else ('good' if (d > 0) == (better == 'up') else 'bad')
    return f'<span class="muted">{fm(b)}</span><span class="ar">→</span><b class="{c}">{fm(a)}</b>'


def _shape(ps):
    xs = [q['arm'] for q in ps if q['arm'] is not None and q['ivb'] is not None]
    ys = [q['ivb'] for q in ps if q['arm'] is not None and q['ivb'] is not None]
    n = len(xs); mx, my = sum(xs) / n, sum(ys) / n
    sx = (sum((x - mx) ** 2 for x in xs) / n) ** .5; sy = (sum((y - my) ** 2 for y in ys) / n) ** .5
    rho = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / n / (sx * sy) if sx and sy else 0
    return mx, my, sx, sy, rho


def chart(R, S, size=206, Rr=24):
    pad = 16; pw = size - 2 * pad; s = pw / (2 * Rr)
    cx0 = cy0 = pad + pw / 2
    X = lambda x: cx0 + R.PV * x * s
    Y = lambda y: cy0 - y * s
    g = [f'<rect x="{pad}" y="{pad}" width="{pw}" height="{pw}" style="fill:var(--plot)"/>']
    for r in (6, 12, 18, 24):
        g.append(f'<circle cx="{cx0}" cy="{cy0}" r="{r*s:.1f}" style="fill:none;stroke:var(--grid);stroke-width:.7" {"stroke-dasharray=\"2 2\"" if r != 24 else ""}/>')
    g.append(f'<line x1="{cx0}" y1="{pad}" x2="{cx0}" y2="{pad+pw}" style="stroke:var(--axis);stroke-width:.9"/>')
    g.append(f'<line x1="{pad}" y1="{cy0}" x2="{pad+pw}" y2="{cy0}" style="stroke:var(--axis);stroke-width:.9"/>')
    lab = 'fill:var(--sub);font:700 6px var(--body);letter-spacing:.6px'
    g.append(f'<text x="{cx0}" y="{pad-4}" style="{lab}" text-anchor="middle">▲ RIDE</text>')
    g.append(f'<text x="{cx0}" y="{pad+pw+10}" style="{lab}" text-anchor="middle">▼ DROP</text>')
    rt, lt = ('CUT ►', '◄ RUN') if R.PV < 0 else ('RUN ►', '◄ CUT')
    g.append(f'<text x="{pad+pw}" y="{pad-4}" style="{lab}" text-anchor="end">{rt}</text><text x="{pad}" y="{pad-4}" style="{lab}">{lt}</text>')
    g.append(R.hand_tag(pad + 3, pad + 3, 6))
    pts = {}
    for k, t in [('b', t) for t in S.types + [S.old]] + [('a', t) for t in S.types + [S.new] + S.newp]:
        v = S.typ(k, t)
        if len(v) < 10:
            continue
        mx, my, sx, sy, rho = _shape(v)
        rx, ry, ang = R.ellipse_params(sx, sy, rho)
        col = R.COLOR[t]
        style = (f'fill="none" stroke="{col}" stroke-width="1" stroke-dasharray="2.2 1.6"' if k == 'b'
                 else f'fill="{R.rgba(col, .22)}" stroke="{col}" stroke-width=".9"')
        g.append(f'<ellipse cx="{X(mx):.1f}" cy="{Y(my):.1f}" rx="{rx*s:.1f}" ry="{ry*s:.1f}" transform="rotate({-R.PV*ang:.1f} {X(mx):.1f} {Y(my):.1f})" {style}/>')
        pts[(k, t)] = (X(mx), Y(my))
    if ('b', S.old) in pts and ('a', S.new) in pts:
        (x0, y0), (x1, y1) = pts[('b', S.old)], pts[('a', S.new)]
        g.append('<defs><marker id="ah" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto"><path d="M0,0 L6,3 L0,6 z" style="fill:var(--ink)"/></marker></defs>')
        g.append(f'<line x1="{x0:.1f}" y1="{y0:.1f}" x2="{x0+(x1-x0)*.82:.1f}" y2="{y0+(y1-y0)*.82:.1f}" style="stroke:var(--ink);stroke-width:1.1" marker-end="url(#ah)"/>')
    for (k, t), (x, y) in pts.items():
        if k == 'a' or t == S.old:
            w = 17 if len(R.L[t]) > 2 else 13
            g.append(f'<rect x="{x-w/2:.1f}" y="{y-4.5:.1f}" width="{w}" height="10" fill="{R.COLOR[t]}"/>'
                     f'<text x="{x:.1f}" y="{y+2.3:.1f}" text-anchor="middle" style="fill:#fff;font:800 6.2px var(--body)">{R.L[t]}</text>')
    return f'<svg width="{size}" height="{size}" viewBox="0 0 {size} {size}">{"".join(g)}</svg>'


CSS = """
.ba .intro { display:flex; gap:10px; margin:4px 0 2px; font-size:8px }
.ba .intro .pd { flex:1; border-left:3px solid var(--line); padding:2px 6px } .ba .intro .pd.a { border-color:var(--accent) }
.ba .intro .pd b { font:700 8.4px var(--display) }
.ba .bks { display:grid; grid-template-columns:repeat(7,1fr); gap:6px; margin:6px 0 2px }
.ba .bk { border-top:2px solid var(--ink); padding-top:3px } .ba .bk .v { font:600 11.5px var(--mono) } .ba .bk .v .muted { font-size:9px }
.ba .bk .l { font:700 6.2px var(--body); text-transform:uppercase; letter-spacing:.7px; color:var(--sub); margin-top:1px }
.ba .ar { color:var(--muted); margin:0 3px; font-weight:400 }
.ba table td, .ba table th { padding:2.8px 4px; text-align:right } .ba table .l { text-align:left; white-space:nowrap }
.ba table.cbt td, .ba table.cbt th { padding:2.6px 4px; font-size:8.2px }
.ba .fac { display:grid; grid-template-columns:repeat(4,1fr); gap:5px }
.ba .fc { border:1px solid var(--line); padding:4px 5px } .ba .fc .v { font:600 10px var(--mono) } .ba .fc .v .muted { font-size:8.4px }
.ba .fc .l { font:700 5.9px var(--body); text-transform:uppercase; letter-spacing:.6px; color:var(--sub); margin-top:2px }
.ba .take li { margin-bottom:2px }
"""


def render(out, gen, state, mode, R, consts):
    if 'BA' not in consts:
        return None
    S = Split(out)
    if not S.ok:
        return None
    T = consts['BA']
    N, L = out['data']['NAME'], out['data']['LABEL']
    b, a = S.OV['b'], S.OV['a']
    kp = [('K%', b['ln']['kp'], a['ln']['kp'], 'pct1', 'up'), ('BB%', b['ln']['bbp'], a['ln']['bbp'], 'pct1', 'down'),
          ('wOBA', b['ln']['woba'], a['ln']['woba'], 'w', 'down'), ('Whiff%', b['s']['wh'], a['s']['wh'], 'pct1', 'up'),
          ('CSW%', b['s']['csw'], a['s']['csw'], 'pct1', 'up'), ('Hard-hit%', b['s']['hard'], a['s']['hard'], 'pct', 'down'),
          ('Avg EV', b['s']['evm'], a['s']['evm'], 'num', 'down')]
    kpis = '<div class="bks">' + ''.join(f'<div class="bk"><div class="v">{arrow(x, y, k, d)}</div><div class="l">{lab}</div></div>' for lab, x, y, k, d in kp) + '</div>'
    ob, oa = S.st(S.typ('b', S.old)), S.st(S.typ('a', S.new))
    zb = lambda v: round(sum(q['pz'] for q in v if q['hasLoc']) / max(1, len([q for q in v if q['hasLoc']])), 1)
    spec = [('Pitches', ob['n'], oa['n'], None), ('Velo (mph)', ob['vel'], oa['vel'], None), ('IVB (in)', ob['ivb'], oa['ivb'], None),
            ('HB (in, + = arm side)', None if ob['hb'] is None else -ob['hb'], None if oa['hb'] is None else -oa['hb'], None),
            ('Spin (rpm)', ob['spin'], oa['spin'], None), ('Avg height at plate (ft)', zb(S.typ('b', S.old)), zb(S.typ('a', S.new)), None),
            ('Chase%', ob['chase'], oa['chase'], ('pct', 'up')), ('Whiff%', ob['wh'], oa['wh'], ('pct', 'up')),
            ('CSW%', ob['csw'], oa['csw'], ('pct', 'up')), ('wOBA', ob['wo'], oa['wo'], ('w', 'down')), ('RV/100', ob['rv'], oa['rv'], ('rv', 'up'))]
    rows = []
    for lab, x, y, how in spec:
        if how:
            cell = arrow(x, y, *how)
        else:
            fm = lambda v: '—' if v is None else (f'{v:.0f}' if isinstance(v, int) else f'{v:.1f}')
            cell = f'<span class="muted">{fm(x)}</span><span class="ar">→</span><b>{fm(y)}</b>'
        rows.append(f'<tr><td class="l">{lab}</td><td>{cell}</td></tr>')
    cbt = (f'<table class="cbt"><tr><th class="l"></th><th>{R.chip(S.old)} before <span class="ar">→</span> {R.chip(S.new)} after</th></tr>{"".join(rows)}</table>')
    ar = []
    for t in S.types + ['_chg']:
        tb, ta = (S.old, S.new) if t == '_chg' else (t, t)
        x, y = S.st(S.typ('b', tb)), S.st(S.typ('a', ta))
        name = (f'{R.chip(S.old)}<span class="ar">→</span>{R.chip(S.new)} {N[S.new]}' if t == '_chg' else f'{R.chip(t)} {N[t]}')
        ar.append(f"""<tr><td class="l">{name}</td><td>{arrow(S.use('b', tb), S.use('a', ta), 'pct')}</td><td>{arrow(x['vel'], y['vel'], 'num', 'up')}</td>
          <td>{arrow(x['wh'], y['wh'], 'pct', 'up')}</td><td>{arrow(x['chase'], y['chase'], 'pct', 'up')}</td><td>{arrow(x['hard'], y['hard'], 'pct', 'down')}</td>
          <td>{arrow(x['wo'], y['wo'], 'w', 'down')}</td><td>{arrow(x['rv'], y['rv'], 'rv', 'up')}</td><td class="l sub">{R.esc(T['WHAT'].get(t, ''))}</td></tr>""")
    for t in S.newp:
        y = S.st(S.typ('a', t))
        ar.append(f"""<tr><td class="l">{R.chip(t)} {N[t]} <span class="muted">new</span></td><td>{arrow(S.use('b', t), S.use('a', t), 'pct')}</td><td><b>{n1(y['vel'])}</b></td>
          <td><b>{p0(y['wh'])}</b></td><td><b>{p0(y['chase'])}</b></td><td><b>{p0(y['hard'])}</b></td><td><b>{f3(y['wo'])}</b></td><td><b>{sg(y['rv'])}</b></td><td class="l sub">{y['n']} pitches</td></tr>""")
    arsenal = ('<table class="bat"><tr><th class="l">Pitch</th><th>Use</th><th>Velo</th><th>Whiff</th><th>Chase</th><th>Hard-hit</th><th>wOBA</th><th>RV/100</th>'
               f'<th class="l">What changed</th></tr>{"".join(ar)}</table>')
    fb, fa = S.st(S.typ('b', S.focus)), S.st(S.typ('a', S.focus))
    f2b = S.st([q for q in S.typ('b', S.focus) if q['s'] == 2]); f2a = S.st([q for q in S.typ('a', S.focus) if q['s'] == 2])
    cards = [('Whiff%', arrow(fb['wh'], fa['wh'], 'pct1', 'up')), ('Hard-hit%', arrow(fb['hard'], fa['hard'], 'pct', 'down')),
             ('Avg exit velo', arrow(fb['evm'], fa['evm'], 'num', 'down')), ('Share of 2-strike pitches', arrow(S.two_k_share('b', S.focus), S.two_k_share('a', S.focus), 'pct', 'down')),
             ('wOBA with 2 strikes', arrow(f2b['wo'], f2a['wo'], 'w', 'down')), ('wOBA overall', arrow(fb['wo'], fa['wo'], 'w', 'down')),
             ('Chase%', arrow(fb['chase'], fa['chase'], 'pct', 'up')), ('Velo', arrow(fb['vel'], fa['vel'], 'num', 'up'))]
    fac = '<div class="fac">' + ''.join(f'<div class="fc"><div class="v">{v}</div><div class="l">{l}</div></div>' for l, v in cards) + '</div>'
    newsec = ''
    if S.newp:
        newsec = R.sec('lab', 4, 'New pitch' + ('es' if len(S.newp) > 1 else ''), 'thrown after the change only · small samples') + \
                 '<div class="card">' + ''.join(f'<div>{R.chip(t)} <span class="sub">{R.esc(T["NEWP"].get(t, ""))}</span></div>' for t in S.newp) + '</div>'
    take = ''.join(f'<li><b>{R.esc(x)}</b> <span class="sub">{R.esc(y)}</span></li>' for x, y in T['TAKE'])
    pd = lambda k, lab, cls: (f'<div class="pd {cls}"><b>{lab}</b> <span class="sub">{fmtd(S.DATES[k][0])} – {fmtd(S.DATES[k][-1])} · {len(S.DATES[k])} games · '
                              f'{len(S.PS[k])} pitches · {S.OV[k]["ln"]["pa"]} PA</span></div>')
    ns = 5 if S.newp else 4
    page = f"""<div class="page ba">
{R.header('lab', S.title + ' · Before / After')}
<div class="intro">{pd('b', 'Before ' + fmtd(S.cut), '')}{pd('a', 'From ' + fmtd(S.cut), 'a')}</div>
{kpis}
{R.sec('lab', 1, 'The pitch that changed', "pitcher's view · dashed = before, filled = after")}
<div class="row" style="align-items:flex-start;gap:12px">
  <div>{chart(R, S)}{R.fig('lab', 1, f"Pitcher's view ({R.ARM_TXT}). Arrow = the pitch before → after.")}</div>
  <div style="flex:1">{cbt}<div class="card" style="margin-top:5px;padding:4px 7px"><span class="sub">{R.esc(T['CARD'])}</span></div></div>
</div>
{R.sec('lab', 2, 'Every pitch, before → after', 'grey = before · bold = after · green / red = moved the right / wrong way')}
{arsenal}
{R.sec('lab', 3, f'The {N[S.focus].lower()}', 'before → after the change')}
{fac}<div class="sub" style="font-size:7.6px;margin-top:4px">{R.esc(T['FOCUS_READ'])}</div>
{newsec}
{R.sec('lab', ns, 'What it means')}
<div class="card"><ul class="take">{take}</ul></div>
<div class="foot">TruMedia pitch-by-pitch data. Before = {fmtd(S.DATES['b'][0])}–{fmtd(S.DATES['b'][-1])} ({len(S.DATES['b'])} games), after = {fmtd(S.DATES['a'][0])} – {fmtd(S.DATES['a'][-1])} ({len(S.DATES['a'])} games): small samples, so read these as directional.
Hard-hit = exit velo 95+ (shown when 4+ balls in play). RV/100 = count-based run value per 100 pitches. Whiff = per swing.</div>
</div>"""
    title = f"{out['data']['META']['name']} — {S.title} Before/After"
    return (f'<!DOCTYPE html><html><head><meta charset="utf-8"><title>{R.esc(title)}</title><style>{R.css_for("lab")}{R.PAGE_CSS}{CSS}</style></head>'
            f'<body>{page}</body></html>')
