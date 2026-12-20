"""Pitch-design compute engine (ported from the local pitch_design/compute.py, same definitions).

    from pitch_design import engine
    out = engine.compute(config, rows)      # rows = canonical pitch dicts (rows_from_db / rows_from_csv)

Definitions:
  * PAs rebuilt from uniq_pitch_id (game-pa-pitch); counts rebuilt from pitch order.
  * Zone = |px| <= 1.0 and 1.45 <= pz <= 3.55 (px/pz = catcher's view, TruMedia/Statcast convention).
  * RV = count-based linear weights (pitcher's view, + = runs saved).
  * hb is stored so that  -hb = arm side  (templates print -hb). Shape x (mx, grid) is arm side directly.
  * Regions are hitter-relative: In = the hitter's side of the plate (px < 0 vs RHH, px > 0 vs LHH).
"""
import csv, json, math, pathlib, random, sys
from collections import defaultdict

CRV = {'0-0': 0, '1-0': .035, '2-0': .09, '3-0': .17, '0-1': -.04, '1-1': -.01, '2-1': .035, '3-1': .12,
       '0-2': -.085, '1-2': -.065, '2-2': -.035, '3-2': .045}
EVW = {'BB': .31, 'HBP': .33, 'CI': .33, '1B': .46, '2B': .77, '3B': 1.05, 'HR': 1.40, 'OUT': -.27, 'K': -.27, 'FC': -.25,
       'DP': -.75, 'SF': -.10, 'SH': -.10, 'ROE': .46}
W = {'BB': .69, 'HBP': .72, '1B': .89, '2B': 1.27, '3B': 1.62, 'HR': 2.10}
NO_DEN = ('SH', 'CI')            # not in the wOBA denominator
COUNTS12 = ['0-0', '1-0', '2-0', '3-0', '0-1', '1-1', '2-1', '3-1', '0-2', '1-2', '2-2', '3-2']
LABEL_ALL = {'FA': '4S', 'SI': 'SI', 'FC': 'CT', 'CU': 'CB', 'SL': 'SL', 'ST': 'SW', 'CH': 'CH', 'KC': 'KC', 'FS': 'SP'}
NAME_ALL = {'FA': 'Four-Seam', 'SI': 'Sinker', 'FC': 'Cutter', 'CU': 'Curveball', 'SL': 'Slider', 'ST': 'Sweeper',
            'CH': 'Changeup', 'KC': 'Knuckle Curve', 'FS': 'Splitter'}
COLOR_ALL = {'FA': '#D22D49', 'SI': '#FE9D00', 'FC': '#933F2C', 'CU': '#00D1ED', 'SL': '#C9B400', 'ST': '#DDB33A',
             'CH': '#1DBE3A', 'KC': '#6236CD', 'FS': '#3BACAC'}
# ST colour: Savant's sweeper gold, nudged darker than SL so both can sit on one chart.
COLOR_ALL['ST'] = '#B8860B'


def r1(v): return None if v is None else round(v * 10) / 10
def r3(v): return None if v is None else round(v * 1000) / 1000
def mean(a): return sum(a) / len(a) if a else None
def fnum(s):
    try:
        v = float(s)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def cls(res):
    if res.startswith('Ball'): return dict(k='ball')
    if res == 'Walk': return dict(k='end', ev='BB')
    if res == 'Hit By Pitch': return dict(k='end', ev='HBP')
    if res == 'Catcher Interference': return dict(k='end', ev='CI')
    if res.startswith('Strikeout'): return dict(k='end', ev='K', sw='Swing' in res, cs='Look' in res)
    if res == 'Strike Looking': return dict(k='cs')
    if res in ('Strike Swinging', 'Missed Bunt', 'Foul Tip'): return dict(k='ss')
    if res.startswith('Foul'): return dict(k='foul')
    ev = 'OUT'
    if res.startswith('Home Run'): ev = 'HR'
    elif 'Double Play' in res or 'Triple Play' in res: ev = 'DP'
    elif res.startswith('Single'): ev = '1B'
    elif res.startswith('Double'): ev = '2B'
    elif res.startswith('Triple'): ev = '3B'
    elif 'Sac Fly' in res: ev = 'SF'
    elif 'Sac Bunt' in res: ev = 'SH'
    elif 'Error' in res: ev = 'ROE'
    elif 'Fielder' in res: ev = 'FC'
    return dict(k='end', ev=ev, bip=True)


def in_zone(x, z): return abs(x) <= 1.0 and 1.45 <= z <= 3.55


# ------------------------------------------------------------------ input rows
ROW_NUM = ('vel', 'spin', 'ivb', 'hb', 'relx', 'relz', 'ext', 'vaa', 'px', 'pz', 'ev', 'la')
DB_MAP = dict(vel='vel', spin='spin', ivb='ivb', hb='hb', relx='rel_x', relz='rel_z', ext='extension', vaa='vert_appr_angle',
              px='px', pz='pz', ev='exit_vel', la='launch_ang')


def rows_from_db(records, level=None):
    """`pitches` table rows (as /pitches/season returns them) -> canonical rows. One level only (e.g. 'MLB')."""
    out = []
    for x in records:
        if level and x.get('level') != level:
            continue
        uid = x.get('uniq_pitch_id')
        if not uid:
            continue
        r = {k: fnum(x.get(src)) for k, src in DB_MAP.items()}
        for k in ('px', 'pz'):                       # same 3-decimal rounding as the browser export the reports were built on
            if r[k] is not None:
                r[k] = float(f'{r[k]:.3f}')
        inn = ''.join(ch for ch in str(x.get('inning') or '') if ch.isdigit())
        r.update(uid=uid, bh=x.get('batter_hand'), pt=x.get('pitch_type'), res=x.get('pitch_result') or '', inn=int(inn or 0),
                 game=str(x.get('game_id')), date=str(x.get('game_date'))[:10], opp=x.get('opponent') or '')
        out.append(r)
    out.sort(key=lambda r: tuple(map(int, r['uid'].split('-'))))
    return out


def rows_from_csv(text):
    """The compact raw.csv export (#RES / #GAMES header lines) -> canonical rows."""
    lines = text.splitlines()
    res_list = json.loads(lines[0][5:])
    games = {g.split('|')[0]: g.split('|')[1:] for g in json.loads(lines[1][7:])}
    out = []
    for r in csv.DictReader(lines[2:]):
        q = {k: fnum(r[k]) for k in ROW_NUM}
        g = r['uid'].split('-')[0]
        q.update(uid=r['uid'], bh=r['bh'], pt=r['pt'], res=res_list[int(r['res'])], inn=int(r['inn']), game=g,
                 date=games[g][0], opp=games[g][1])
        out.append(q)
    return out


def rule_match(rule, q, arm):
    a = None if q['hb'] is None else arm * q['hb']
    if 'arm_lt' in rule and (a is None or not a < rule['arm_lt']): return False
    if 'arm_ge' in rule and (a is None or not a >= rule['arm_ge']): return False
    if 'date_lt' in rule and not q['date'] < rule['date_lt']: return False
    if 'date_ge' in rule and not q['date'] >= rule['date_ge']: return False
    if 'vel_ge' in rule and (q['vel'] is None or not q['vel'] >= rule['vel_ge']): return False
    if 'vel_lt' in rule and (q['vel'] is None or not q['vel'] < rule['vel_lt']): return False
    if 'ivb_ge' in rule and (q['ivb'] is None or not q['ivb'] >= rule['ivb_ge']): return False
    if 'ivb_lt' in rule and (q['ivb'] is None or not q['ivb'] < rule['ivb_lt']): return False
    return True


def load(meta, rows):
    """canonical rows + pitcher config -> per-pitch dicts with relabelled pitch types."""
    arm = 1 if meta['throws'].startswith('R') else -1          # arm side = arm * TruMedia hb
    P = []
    for r in rows:
        q = {k: r[k] for k in ROW_NUM}
        q['t'] = r['pt']
        q['uid'] = r['uid']
        g, pa, pn = map(int, r['uid'].split('-'))
        q.update(g=g, pa=pa, pn=pn, hand=r['bh'], inn=r['inn'], res=r['res'], date=r['date'], opp=r['opp'])
        P.append(q)
    q_re = []
    for rule in meta.get('reclass', []):           # rules run in order (e.g. FC->SL before 9/6, then SL->FC by shape)
        for q in P:
            if q['t'] == rule['from'] and rule_match(rule, q, arm):
                q['tag'] = q.get('tag', q['t'])
                q['t'] = rule['to']
                q_re.append((rule['from'], rule['to']))
    # data hygiene: movement/velo that is physically impossible for the tag -> blank the shape fields
    for q in P:
        if q['vel'] is not None and q['t'] not in ('FA', 'SI') and q['vel'] > 97:
            for k in ('vel', 'spin', 'ivb', 'hb', 'vaa'):
                q[k] = None
    for q in P:
        q['arm'] = None if q['hb'] is None else arm * q['hb']     # + = arm side
        q['hbS'] = None if q['arm'] is None else -q['arm']         # stored hb: -hbS = arm side
    return P, q_re


def build_pas(P):
    pas = defaultdict(list)
    for q in P:
        pas[(q['g'], q['pa'])].append(q)
    PA = []
    for (g, pa), ps in sorted(pas.items()):
        ps.sort(key=lambda q: q['pn'])
        PA.append(dict(g=g, pa=pa, hand=ps[0]['hand'], date=ps[0]['date'], p=ps, ev=None))
    # per-game order
    gidx, gpc = defaultdict(int), defaultdict(int)
    for a in PA:
        gidx[a['g']] += 1
        a['idx'] = gidx[a['g']]
        b = s = 0
        for q in a['p']:
            gpc[a['g']] += 1
            q['gpc'] = gpc[a['g']]
            c = cls(q['res'])
            q['c'], q['b'], q['s'], q['cnt'] = c, b, s, f'{b}-{s}'
            q['hasLoc'] = q['px'] is not None and q['pz'] is not None
            q['iz'] = q['hasLoc'] and in_zone(q['px'], q['pz'])
            q['swing'] = c['k'] in ('ss', 'foul') or c.get('bip', False) or (c['k'] == 'end' and c.get('sw', False))
            q['whiff'] = c['k'] == 'ss' or (c['k'] == 'end' and c.get('sw', False))
            q['csw'] = q['whiff'] or c['k'] == 'cs' or (c['k'] == 'end' and c.get('cs', False))
            if c['k'] == 'end':
                after = EVW[c['ev']]
                a['ev'] = c['ev']
            else:
                if c['k'] == 'ball': b += 1
                elif c['k'] in ('cs', 'ss'): s += 1
                elif c['k'] == 'foul' and s < 2: s += 1
                b, s = min(b, 3), min(s, 2)
                after = CRV[f'{b}-{s}']
            q['rv'] = -(after - CRV.get(q['cnt'], 0))
            inside = (q['px'] < 0) if a['hand'] == 'R' else (q['px'] > 0) if q['hasLoc'] else None
            if not q['hasLoc']:
                q['region'] = 'NA'
            elif q['iz']:
                q['region'] = ('Up' if q['pz'] > 2.5 else 'Down') + '-' + ('In' if inside else 'Away')
            else:
                q['region'] = 'Chase-Low' if q['pz'] < 1.45 else 'Chase-High' if q['pz'] > 3.55 else ('Off-In' if inside else 'Off-Away')
    return PA


# ------------------------------------------------------------------ stat helpers
def line(pas):
    ab = h = tb = bb = hbp = sf = k = 0
    w = 0.0
    done = [a for a in pas if a['ev']]
    for a in done:
        e = a['ev']
        if e == 'BB': bb += 1
        elif e == 'HBP': hbp += 1
        elif e == 'SF': sf += 1
        elif e in NO_DEN: pass
        else:
            ab += 1
            if e in ('1B', '2B', '3B', 'HR'):
                h += 1
                tb += {'1B': 1, '2B': 2, '3B': 3, 'HR': 4}[e]
        if e == 'K': k += 1
        w += W.get(e, 0)
    pa = len(done)
    den = ab + bb + sf + hbp
    avg = h / ab if ab else 0
    obp = (h + bb + hbp) / den if den else 0
    slg = tb / ab if ab else 0
    return dict(pa=pa, ab=ab, h=h, k=k, bb=bb, hr=sum(a['ev'] == 'HR' for a in done), avg=r3(avg), obp=r3(obp), slg=r3(slg),
                ops=r3(obp + slg), woba=r3(w / den) if den else None, kp=r1(k / pa * 100) if pa else 0, bbp=r1(bb / pa * 100) if pa else 0)


def bip_ev(ps):
    return [q['ev'] for q in ps if q['c'].get('bip') and q['ev'] is not None]


def bip_la(ps):
    return [q['la'] for q in ps if q['c'].get('bip') and q['la'] is not None]


def pst(ps, wo_min=1, hard_min=1):
    """Generic pitch-group stats."""
    n = len(ps)
    if not n:
        return dict(n=0)
    sw = sum(q['swing'] for q in ps); wh = sum(q['whiff'] for q in ps); csw = sum(q['csw'] for q in ps)
    loc = [q for q in ps if q['hasLoc']]; oz = [q for q in loc if not q['iz']]
    rv = sum(q['rv'] for q in ps)
    ends = [q for q in ps if q['c']['k'] == 'end']
    w = sum(W.get(q['c']['ev'], 0) for q in ends)
    den = sum(q['c']['ev'] not in NO_DEN for q in ends)
    ev = bip_ev(ps); la = bip_la(ps)
    m = lambda k: r1(mean([q[k] for q in ps if q[k] is not None]))
    return dict(n=n, vel=m('vel'), ivb=m('ivb'), hb=m('hbS'), spin=(round(mean([q['spin'] for q in ps if q['spin']])) if any(q['spin'] for q in ps) else None),
                vaa=m('vaa'), relz=r1(mean([q['relz'] for q in ps if q['relz'] is not None])), gpc=round(mean([q['gpc'] for q in ps])),
                wh=r1(wh / sw * 100) if sw else None, csw=r1(csw / n * 100), zone=r1(len([q for q in loc if q['iz']]) / len(loc) * 100) if loc else None,
                chase=r1(sum(q['swing'] for q in oz) / len(oz) * 100) if oz else None, rv=r1(rv / n * 100), rvt=round(rv, 2),
                wo=r3(w / den) if den >= wo_min else None, pa=den, e=len(ends), k=sum(q['c']['ev'] == 'K' for q in ends),
                hard=round(sum(v >= 95 for v in ev) / len(ev) * 100) if len(ev) >= hard_min else None,
                gb=round(sum(v < 10 for v in la) / len(la) * 100) if la else None,
                weak=round(sum(v < 90 for v in ev) / len(ev) * 100) if ev else None, bip=len(ev),
                R=round(sum(q['hand'] == 'R' for q in ps) / n * 100))


# ------------------------------------------------------------------ main structures
def build_data(meta, P, PA, types):
    done = [a for a in PA if a['ev']]
    byH = {h: [q for a in PA if a['hand'] == h for q in a['p']] for h in 'RL'}
    allp = [q for a in PA for q in a['p']]
    ov_line, ov = line(done), pst(allp, hard_min=1)
    fps = lambda pas: r1(sum(a['p'][0]['c']['k'] != 'ball' and a['p'][0]['c'].get('ev') not in ('HBP', 'BB') for a in pas) / len(pas) * 100)
    OVERALL = dict(k=ov_line['kp'], bb=ov_line['bbp'], avg=ov_line['avg'], obp=ov_line['obp'], slg=ov_line['slg'], woba=ov_line['woba'],
                   whiff=ov['wh'], csw=ov['csw'], fps=fps(PA), chase=ov['chase'], zone=ov['zone'], hr=ov_line['hr'],
                   rv=round(sum(q['rv'] for q in allp), 1), hard=ov['hard'], gb=ov['gb'])
    SPLIT = {}
    for h in 'RL':
        ln = line([a for a in done if a['hand'] == h]); s = pst(byH[h])
        SPLIT[h] = dict(pa=ln['pa'], avg=ln['avg'], obp=ln['obp'], slg=ln['slg'], woba=ln['woba'], k=ln['kp'], bb=ln['bbp'], hr=ln['hr'],
                        whiff=s['wh'], csw=s['csw'], chase=s['chase'], rv100=r1(s['rv']) if s['rv'] is None else round(s['rvt'] / s['n'] * 100, 2),
                        hard=s['hard'], gb=s['gb'])
    ARS = {}
    for t in types:
        ps = [q for q in allp if q['t'] == t]
        a, aR, aL = pst(ps), pst([q for q in byH['R'] if q['t'] == t], wo_min=3), pst([q for q in byH['L'] if q['t'] == t], wo_min=3)
        ARS[t] = dict(use=r1(len(ps) / len(allp) * 100), useR=r1(aR['n'] / len(byH['R']) * 100), useL=r1(aL['n'] / len(byH['L']) * 100),
                      vel=a['vel'], spin=a['spin'], ivb=a['ivb'], hb=a['hb'], vaa=a['vaa'], whiff=a['wh'], csw=a['csw'], chase=a['chase'],
                      woba=a['wo'], rv100=round(a['rvt'] / a['n'] * 100, 2), hard=a['hard'], n=a['n'],
                      wR=aR.get('wo'), wL=aL.get('wo'), rvR=round(aR['rvt'] / aR['n'] * 100, 2) if aR['n'] else None,
                      rvL=round(aL['rvt'] / aL['n'] * 100, 2) if aL['n'] else None, nR=aR['n'], nL=aL['n'])

    def bucket(c):
        b, s = map(int, c.split('-'))
        if c == '0-0': return 'First'
        if s == 2: return '2K'
        if s > b: return 'Ahead'
        if b > s: return 'Behind'
        return 'Even'
    UC = {}
    for h in 'RL':
        UC[h] = {}
        for bk in ['First', 'Ahead', 'Even', 'Behind', '2K']:
            sub = [q for q in byH[h] if bucket(q['cnt']) == bk]
            UC[h][bk] = {t: (r1(sum(q['t'] == t for q in sub) / len(sub) * 100) if sub else 0) for t in types}
            UC[h][bk]['_n'] = len(sub)

    def seqs(ln, h, mn):
        m = defaultdict(list)
        for a in PA:
            if a['hand'] != h: continue
            for i in range(ln - 1, len(a['p'])):
                m['>'.join(q['t'] for q in a['p'][i - ln + 1:i + 1])].append(a['p'][i])
        out = []
        for k, v in m.items():
            if len(v) < mn: continue
            s = pst(v)
            out.append((k, s['n'], s['wh'] if s['wh'] is not None else 0.0, s['wo'], round(s['rvt'] / s['n'] * 100, 2)))
        return sorted(out, key=lambda x: -x[1])
    SEQ2 = {h: seqs(2, h, meta.get('min_seq2', 8)) for h in 'RL'}
    SEQ3 = {h: seqs(3, h, meta.get('min_seq3', 5)) for h in 'RL'}

    def openers(h):
        m = defaultdict(list)
        for a in done:
            if a['hand'] == h and len(a['p']) >= 2:
                m['>'.join(q['t'] for q in a['p'][:2])].append(a)
        out = []
        for k, v in m.items():
            ln = line(v)
            ahead = sum(1 for a in v if len(a['p']) > 2 and a['p'][2]['s'] > a['p'][2]['b']) / len(v) * 100
            out.append((k, len(v), ln['woba'], r1(ahead)))
        return sorted(out, key=lambda x: -x[1])[:5]
    OPEN2 = {h: openers(h) for h in 'RL'}

    def twok(h):
        m = defaultdict(list)
        for a in PA:
            if a['hand'] != h: continue
            for i in range(1, len(a['p'])):
                if a['p'][i]['s'] == 2:
                    m[a['p'][i - 1]['t'] + '>' + a['p'][i]['t']].append(a['p'][i])
        out = []
        for k, v in m.items():
            if len(v) < meta.get('min_twok', 6): continue
            s = pst(v)
            out.append((k, s['n'], s['wh'] or 0.0, r1(sum(q['c'].get('ev') == 'K' for q in v) / len(v) * 100), s['wo']))
        return sorted(out, key=lambda x: -x[1])
    TWOK = {h: twok(h) for h in 'RL'}

    def l2(pas):
        ln = line(pas)
        return dict(woba=ln['woba'], k=ln['kp'], bb=ln['bbp'], ops=ln['ops'], pa=ln['pa'])
    FIRST = dict(fps=fps(PA), fpsR=fps([a for a in PA if a['hand'] == 'R']), fpsL=fps([a for a in PA if a['hand'] == 'L']),
                 after01=l2([a for a in done if len(a['p']) > 1 and a['p'][1]['cnt'] == '0-1']),
                 after10=l2([a for a in done if len(a['p']) > 1 and a['p'][1]['cnt'] == '1-0']))
    # stamina: a starter gets times-through-order; a reliever gets batter # in the outing
    reliever = meta.get('role', 'SP') == 'RP'
    if reliever:
        tb = [('1–3', 1, 3), ('4–6', 4, 6), ('7+', 7, 99)]
    else:
        tb = [('1st', 1, 9), ('2nd', 10, 18), ('3rd+', 19, 99)]
    TTO = []
    for lab, lo, hi in tb:
        pas = [a for a in done if lo <= a['idx'] <= hi]
        ln = line(pas); s = pst([q for a in pas for q in a['p']])
        TTO.append(dict(t=lab, pa=ln['pa'], woba=ln['woba'], k=ln['kp'], bb=ln['bbp'], whiff=s.get('wh')))
    vb = [(1, 10), (11, 20), (21, 30), (31, 99)] if reliever else [(1, 25), (26, 50), (51, 75), (76, 999)]
    fb = meta.get('fastball', 'FA')
    VELO = []
    for lo, hi in vb:
        v = [q['vel'] for q in allp if q['t'] == fb and lo <= q['gpc'] <= hi and q['vel']]
        s = pst([q for q in allp if lo <= q['gpc'] <= hi])
        if len(v) >= 5:
            VELO.append((f'{lo}-{hi}' if hi < 99 else f'{lo}+', r1(mean(v)), s['wh']))
    REG = {}
    for h in 'RL':
        REG[h] = {}
        for t in types:
            ps = [q for q in byH[h] if q['t'] == t]
            g = defaultdict(list)
            for q in ps: g[q['region']].append(q)
            REG[h][t] = {k: (len(v), round(len(v) / len(ps) * 100), pst(v)['wh'] or 0.0, pst(v)['csw'], round(pst(v)['rvt'] / len(v) * 100, 2), pst(v)['wo'])
                         for k, v in g.items() if len(v) >= meta.get('min_region', 8) and k != 'NA'}
    # velo profile for the velo-day ladder
    VEL = {}
    for t in types:
        v = sorted(q['vel'] for q in allp if q['t'] == t and q['vel'])
        if len(v) < 20: continue
        top = [q for q in allp if q['t'] == t and q['vel'] and q['vel'] >= v[int(len(v) * .9)]]
        bg = defaultdict(list)
        for q in allp:
            if q['t'] == t and q['vel']: bg[q['g']].append(q['vel'])
        st = pst(top)
        VEL[t] = dict(max=max(v), p95=v[int(len(v) * .95)], p90=v[int(len(v) * .9)], avg=r1(mean(v)), top10=r1(mean([q['vel'] for q in top])),
                      top10_ivb=st['ivb'], top10_arm=None if st['hb'] is None else -st['hb'], top10_whiff=round(st['wh']) if st['wh'] is not None else None,
                      best_game=r1(max(mean(x) for x in bg.values() if len(x) >= 3)), all_ivb=pst([q for q in allp if q['t'] == t])['ivb'],
                      all_whiff=pst([q for q in allp if q['t'] == t])['wh'])
    dates = sorted({q['date'] for q in allp})
    fmt = lambda d: ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][int(d[5:7]) - 1] + ' ' + str(int(d[8:]))
    META = dict(name=meta['name'], throws=meta['throws'], team=meta['team'], season=meta['season'], level=meta['level'],
                role=meta.get('role', 'SP'), level_txt=meta.get('level_txt'), level_short=meta.get('level_short'), span=f'{fmt(dates[0])} - {fmt(dates[-1])}', games=len({q["g"] for q in allp}),
                pitches=len(allp), pa=len(done), pa_r=SPLIT['R']['pa'], pa_l=SPLIT['L']['pa'],
                ip=(lambda o: f'{o // 3}.{o % 3}')(sum(1 if a['ev'] in ('OUT', 'K', 'FC', 'SF', 'SH') else 2 if a['ev'] == 'DP' else 0 for a in done)))
    return dict(META=META, OVERALL=OVERALL, SPLIT=SPLIT, TYPES=types, LABEL={t: meta['_labels'][t] for t in types},
                NAME={t: meta['_names'][t] for t in types}, COLOR={t: meta['_colors'][t] for t in types}, ARSENAL=ARS,  # meta 'labels'/'names'/'colors' add custom types (e.g. a date-split CU2)
                USAGE_COUNT=UC, SEQ2=SEQ2, SEQ3=SEQ3, OPEN2=OPEN2, TWOK=TWOK, FIRST_PITCH=FIRST, TTO=TTO, VELO_PC=VELO,
                REGIONS=REG, VELO=VEL, EV=dict(sorted(defaultdict(int, {e: sum(a['ev'] == e for a in done) for e in {a['ev'] for a in done}}).items())))


def build_counts(PA, types, mn_t=5, mn_seq=5):
    allp = [q for a in PA for q in a['p']]
    sd = {}
    for t in types:
        v = [q for q in allp if q['t'] == t]
        def m(k):
            a = [q[k] for q in v if q[k] is not None]
            mu = mean(a)
            return [r1(mu), r1(math.sqrt(sum((x - mu) ** 2 for x in a) / len(a)))]
        sd[t] = dict(hb=m('hbS'), ivb=m('ivb'), vel=m('vel'))
    out = {}
    small = lambda s: {k: s[k] for k in ('n', 'wh', 'csw', 'rv', 'wo', 'e')}
    for c in COUNTS12:
        out[c] = {}
        for h in 'RL':
            xs = [(q, a['p'][i - 1] if i else None) for a in PA if a['hand'] == h for i, q in enumerate(a['p']) if q['cnt'] == c]
            P = [q for q, _ in xs]
            n = len(P)
            if not n: continue
            use = {t: r1(sum(q['t'] == t for q in P) / n * 100) for t in types if any(q['t'] == t for q in P)}
            ball = sum(q['c']['k'] == 'ball' or q['c'].get('ev') in ('BB', 'HBP') for q in P)
            cs = sum(q['c']['k'] == 'cs' or (q['c']['k'] == 'end' and q['c'].get('cs', False)) for q in P)
            wh = sum(q['whiff'] for q in P); foul = sum(q['c']['k'] == 'foul' for q in P); bip = sum(q['c'].get('bip', False) for q in P)
            ends = [q for q in P if q['c']['k'] == 'end']
            evs = defaultdict(int)
            for q in ends: evs[q['c']['ev']] += 1
            thru = [a for a in PA if a['hand'] == h and a['ev'] and any(q['cnt'] == c for q in a['p'])]
            dd = sum(a['ev'] not in NO_DEN for a in thru); ww = sum(W.get(a['ev'], 0) for a in thru)
            byT = {t: small(pst([q for q in P if q['t'] == t])) for t in types if sum(q['t'] == t for q in P) >= mn_t}
            sm = defaultdict(list)
            for q, pv in xs:
                if pv: sm[pv['t'] + '>' + q['t']].append(q)
            seq = []
            for k, v in sm.items():
                if len(v) >= mn_seq:
                    s = pst(v)
                    seq.append([k, s['n'], s['wh'], s['rv'], s['wo']])
            out[c][h] = dict(n=n, use=use, res=dict(ball=r1(ball / n * 100), cs=r1(cs / n * 100), wh=r1(wh / n * 100), foul=r1(foul / n * 100), bip=r1(bip / n * 100)),
                             ends=len(ends), evs=dict(evs), thruPA=len(thru), thruWoba=r3(ww / dd) if dd else None,
                             all=small(pst(P)), byT=byT, seq=seq)
    return dict(sd=sd, counts=out)


def kmeans2(F, seeds=8, iters=40):
    best = None
    for seed in range(seeds):
        C = [F[(seed * 37) % len(F)], F[(seed * 91 + 13) % len(F)]]
        lab = []
        for _ in range(iters):
            lab = [0 if sum((v - c) ** 2 for v, c in zip(f, C[0])) <= sum((v - c) ** 2 for v, c in zip(f, C[1])) else 1 for f in F]
            newC = []
            for k in (0, 1):
                m = [f for f, l in zip(F, lab) if l == k]
                newC.append([sum(f[j] for f in m) / len(m) for j in range(3)] if m else C[k])
            C = newC
        sse = sum(sum((v - c) ** 2 for v, c in zip(f, C[l])) for f, l in zip(F, lab))
        if best is None or sse < best[0]:
            best = (sse, lab, C)
    return best


def km_name(t, a, b, lbl):
    """Name the two k-means clusters by the dimension that separates them most."""
    dims = [('ivb', a['ivb'] - b['ivb'], 1.5), ('arm', -(a['hb'] - b['hb']), 1.5), ('vel', a['vel'] - b['vel'], 1.2)]
    k, d, _ = max(dims, key=lambda x: abs(x[1]) / x[2])
    breaking = t in ('ST', 'SL', 'CU', 'KC', 'FC') or t.startswith('CU')   # CU2 = date-split curveball
    words = {'ivb': ('Riding', 'Flatter') if t in ('FA',) else ('Firmer-ride', 'Deeper') if breaking or t in ('CH', 'FS', 'SI') else ('Riding', 'Flatter'),
             'arm': ('Shorter', 'Bigger-sweep') if t in ('ST', 'SL') else ('Running', 'Cutting') if t in ('FA', 'SI', 'CH') else ('Less cut', 'More cut'),
             'vel': ('Firm', 'Soft')}
    hi, lo = words[k]
    return (f'{hi} {lbl}', f'{lo} {lbl}') if d > 0 else (f'{lo} {lbl}', f'{hi} {lbl}')


def build_shapes(PA, types, meta):
    allp = [q for a in PA for q in a['p']]
    out = {'_note': f"Per-pitch shape deviation, {meta['season']} {meta['level']}. x = arm side (in), y = IVB. hb fields: -hb = arm side. "
                    "Core = Mahalanobis <= 1.25; else dominant z-direction. km = 2-cluster k-means on z(x), z(y), z(velo)."}
    for t in types:
        ps = [q for q in allp if q['t'] == t and q['arm'] is not None and q['ivb'] is not None]
        if len(ps) < 25: continue
        X = [q['arm'] for q in ps]; Y = [q['ivb'] for q in ps]
        mx, my = mean(X), mean(Y)
        sxx = sum((x - mx) ** 2 for x in X) / len(X); syy = sum((y - my) ** 2 for y in Y) / len(Y)
        sxy = sum((x - mx) * (y - my) for x, y in zip(X, Y)) / len(X)
        det = sxx * syy - sxy * sxy
        sdx, sdy = math.sqrt(sxx), math.sqrt(syy)
        g = defaultdict(list)
        for q, x, y in zip(ps, X, Y):
            dx, dy = x - mx, y - my
            md = math.sqrt((syy * dx * dx - 2 * sxy * dx * dy + sxx * dy * dy) / det)
            zx, zy = dx / sdx, dy / sdy
            q['dir'] = 'Core' if md <= 1.25 else (('More ride' if zy > 0 else 'Less ride') if abs(zy) >= abs(zx) else ('More arm-side' if zx > 0 else 'More glove-side'))
            g[q['dir']].append(q)
        groups = {k: pst(v, wo_min=5, hard_min=5) for k, v in g.items()}
        for k in ('Core', 'More ride', 'Less ride', 'More arm-side', 'More glove-side'):
            groups.setdefault(k, dict(n=0, vel=None, ivb=None, hb=None, wh=None, csw=None, wo=None, hard=None, rv=0))
        V = [q['vel'] for q in ps]
        vv = [v for v in V if v is not None]
        mv = mean(vv); sv = math.sqrt(sum((v - mv) ** 2 for v in vv) / len(vv)) or 1
        F = [[(x - mx) / sdx, (y - my) / sdy, (v - mv) / sv if v is not None else 0] for x, y, v in zip(X, Y, V)]
        sse, lab, C = kmeans2(F)
        tot = sum(sum(v * v for v in f) for f in F)
        c0 = pst([q for q, l in zip(ps, lab) if l == 0], wo_min=5, hard_min=5)
        c1 = pst([q for q, l in zip(ps, lab) if l == 1], wo_min=5, hard_min=5)
        a, b = (c0, c1) if c0['n'] >= c1['n'] else (c1, c0)
        na, nb = km_name(t, a, b, meta['_labels'][t])
        a['name'], b['name'] = na, nb
        G = defaultdict(int)
        for x, y in zip(X, Y): G[(round(x), round(y))] += 1
        out[t] = dict(n=len(ps), mx=r1(mx), my=r1(my), sdx=r1(sdx), sdy=r1(sdy), rho=round(sxy / (sdx * sdy), 2), all=pst(ps, wo_min=5, hard_min=5),
                      groups=groups, km=dict(sep=round(math.sqrt(sum((u - v) ** 2 for u, v in zip(C[0], C[1]))), 2), varExpl=round((1 - sse / tot) * 100), a=a, b=b),
                      grid=' '.join(f'{x},{y},{n}' for (x, y), n in G.items()))
    # mistag check for every pitch under 5% usage (and any pair the meta asks for)
    st = {}
    for t in types:
        v = [q for q in allp if q['t'] == t]
        f = {}
        for k in ('vel', 'ivb', 'arm', 'spin'):
            a = [q[k] for q in v if q[k] is not None]
            mu = mean(a)
            f[k] = (mu, math.sqrt(sum((x - mu) ** 2 for x in a) / len(a)) or 1)
        st[t] = f
    mis = {'_rule': 'pitch types under 5% usage: distance (SD units, velo/IVB/HB/spin, scaled by the other pitch SD) to every other pitch + share inside that pitch 2-SD box (velo/IVB/HB)'}
    for a in types:
        use = sum(q['t'] == a for q in allp) / len(allp) * 100
        if use >= 5 and a not in meta.get('mistag_check', []): continue
        ps = [q for q in allp if q['t'] == a]
        dist = {b: math.sqrt(sum(((st[a][k][0] - st[b][k][0]) / st[b][k][1]) ** 2 for k in ('vel', 'ivb', 'arm', 'spin'))) for b in types if b != a}
        inside = {b: round(sum(all(q[k] is not None and abs((q[k] - st[b][k][0]) / st[b][k][1]) <= 2 for k in ('vel', 'ivb', 'arm')) for q in ps) / len(ps) * 100) for b in dist}
        nb = min(dist, key=dist.get)
        others = sorted(d for b, d in dist.items() if b != nb)
        verdict = 'likely' if inside[nb] >= 50 else 'distinct'
        mis[a] = dict(use=r1(use), nearest=nb, dist=round(dist[nb], 2), inside=inside[nb], next_dist=round(others[0], 2) if others else None,
                      verdict=verdict, parent=nb if verdict == 'likely' else None, all_dist={b: round(d, 2) for b, d in dist.items()}, all_inside=inside)
    out['mistag'] = mis
    return out


def build_follow(PA, types):
    out = {'_fields': ['n', 'whiff', 'woba', 'rv100', 'bip', 'weak'], '_note': 'next pitch after prev pitch, same PA'}
    for h in 'RL':
        out[h] = {}
        for A in types:
            nxt = defaultdict(list); tot = 0
            for a in PA:
                if a['hand'] != h: continue
                for i in range(1, len(a['p'])):
                    if a['p'][i - 1]['t'] == A:
                        nxt[a['p'][i]['t']].append(a['p'][i]); tot += 1
            if not tot: continue
            c = {}
            for B, v in nxt.items():
                s = pst(v)
                c[B] = [s['n'], round(s['wh']) if s['wh'] is not None else None, s['wo'], s['rv'], s['bip'], s['weak']]
            out[h][A] = dict(tot=tot, c=c)
    return out


def labels_for(meta):
    L, N, C = dict(LABEL_ALL), dict(NAME_ALL), dict(COLOR_ALL)
    L.update(meta.get('labels', {})); N.update(meta.get('names', {})); C.update(meta.get('colors', {}))
    # a code a rule invents (CU2) takes its parent's colour, a shade darker, so old and new sit apart on one chart
    import re as _re
    for r in meta.get('reclass', []):
        t = r.get('to')
        if t and t not in C:
            base = C.get(_re.sub(r'\d+$', '', t))
            if base:
                C[t] = '#' + ''.join(f'{int(int(base[i:i + 2], 16) * .62):02X}' for i in (1, 3, 5))
    return L, N, C


def compute(meta, rows):
    """-> dict(data, counts, shapes, follow, PA). meta = pitcher config (name, throws, team, level, season, role, reclass, labels...)."""
    meta = dict(meta)
    meta['_labels'], meta['_names'], meta['_colors'] = labels_for(meta)
    P, re_ = load(meta, rows)
    PA = build_pas(P)
    allp = [q for a in PA for q in a['p']]
    types = meta.get('types') or sorted({q['t'] for q in allp}, key=lambda t: -sum(q['t'] == t for q in allp))
    types = [t for t in types if any(q['t'] == t for q in allp)]
    for t in types:                                  # unknown code (e.g. a custom split) without a label: use the code itself
        meta['_labels'].setdefault(t, t); meta['_names'].setdefault(t, t); meta['_colors'].setdefault(t, '#777777')
    data = build_data(meta, P, PA, types)
    data['RECLASS'] = {f'{a}>{b}': sum(1 for x in re_ if x == (a, b)) for a, b in set(re_)}
    return dict(data=data, counts=build_counts(PA, types), shapes=build_shapes(PA, types, meta), follow=build_follow(PA, types),
                PA=PA, types=types, meta=meta)
