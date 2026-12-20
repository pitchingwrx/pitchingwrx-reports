"""Everything the hand-written pitchers/<slug>/text.py used to hold, generated from the computed data.

    gen = textgen.generate(out)        # out = engine.compute(config, rows)
    gen['consts']    -> layout knobs + plan structures, with Finding objects (F) where written text goes
    gen['findings']  -> {id: finding}  (every sentence a coach can approve / edit / delete / reword)

Finding kinds:
  fact        a statement of what the data shows (no advice words; athlete-facing "Data findings")
  suggestion  a data-based starting point for the coach ("Consider ...")
  plan        a line inside a bullpen plan (why a rep is there)
Every finding carries `nums`: the numbers its sentence is allowed to contain (the writer's guardrail).
"""
import math, re

MINUS = '−'


# ------------------------------------------------------------------ formatting
def f3(v):
    if v is None:
        return '—'
    s = f'{v:.3f}'
    return s[1:] if 0 <= v < 1 else s


def sg(v, d=1):
    """signed with a real minus: +4.4 / −2.0"""
    if v is None:
        return '—'
    s = f'{abs(v):.{d}f}'
    return ('+' if v >= 0 else MINUS) + s


def n1(v):
    return '—' if v is None else f'{v:.1f}'.replace('-', MINUS)


def p0(v):
    return '—' if v is None else f'{v:.0f}%'


NUM_RE = re.compile(r'[+−-]?\d*\.?\d+')


def nums_in(text):
    """numbers in a sentence, normalized (minus signs, leading dots) -> set of floats"""
    out = set()
    for m in NUM_RE.findall(text.replace(',', '')):
        s = m.replace(MINUS, '-')
        try:
            out.add(round(float(s), 3))
            out.add(round(abs(float(s)), 3))
        except ValueError:
            pass
    return out


class F:
    """a slot for one written finding (title optional)."""
    __slots__ = ('id',)

    def __init__(self, fid):
        self.id = fid

    def __repr__(self):
        return f'F({self.id})'


class Gen:
    def __init__(self):
        self.findings = {}

    def add(self, fid, page, section, kind, text, title=None, fact=None):
        fid = re.sub(r'[^a-z0-9_.-]', '_', fid.lower())
        base, i = fid, 2
        while fid in self.findings:
            fid = f'{base}_{i}'; i += 1
        body = (title or '') + ' ' + text
        self.findings[fid] = dict(id=fid, page=page, section=section, kind=kind, title=title, text=text,
                                  original_title=title, original=text, status='pending', fact=fact or {},
                                  nums=sorted(nums_in(body)))
        return F(fid)


# ------------------------------------------------------------------ helpers over the computed data
def ctx_of(out):
    d, c, s, f = out['data'], out['counts'], out['shapes'], out['follow']
    m = out['meta']
    return dict(D=d, C=c, S=s, FW=f, M=m, L=d['LABEL'], N=d['NAME'], A=d['ARSENAL'], types=d['TYPES'])


def usage_order(x):
    return sorted(x['types'], key=lambda t: -x['A'][t]['use'])


def main_types(x, min_use=5.0):
    return [t for t in usage_order(x) if x['A'][t]['use'] >= min_use]


def fastball(x):
    for t in ('FA', 'SI', 'FC'):
        if t in x['types'] and x['A'][t]['use'] >= 5:
            return t
    return usage_order(x)[0]


def cap(s):
    """capitalize a sentence start, but leave stat names that start lower-case (wOBA) alone"""
    return s if not s or s.startswith('wOBA') else s[:1].upper() + s[1:]


def hand_word(h):
    return 'RHH' if h == 'R' else 'LHH'


REG_WORD = {'Up-In': 'up and in', 'Up-Away': 'up and away', 'Down-In': 'down and in', 'Down-Away': 'down and away',
            'Chase-High': 'above the zone', 'Chase-Low': 'below the zone', 'Off-In': 'off the plate inside', 'Off-Away': 'off the plate away'}


def regions(x, h, t, mn=8):
    r = x['D']['REGIONS'].get(h, {}).get(t, {})
    return [(k, v) for k, v in r.items() if v[0] >= mn]


def best_region(x, h, t, mn=8):
    rs = [kv for kv in regions(x, h, t, mn)]
    return max(rs, key=lambda kv: kv[1][4]) if rs else None


def worst_region(x, h, t, mn=8):
    rs = [kv for kv in regions(x, h, t, mn) if kv[1][5] is not None]
    return min(rs, key=lambda kv: kv[1][4]) if rs else None


def seq2(x, h, mn=10):
    return [r for r in x['D']['SEQ2'].get(h, []) if r[1] >= mn]


def chips(x, s):
    return '›'.join(x['L'][t] for t in s.split('>'))


def cnt_byT(x, c, h):
    return (x['C']['counts'].get(c, {}).get(h) or {}).get('byT', {})


# ------------------------------------------------------------------ knobs
def knobs(x):
    S = x['S']
    order = usage_order(x)
    shaped = [t for t in order if t in S and isinstance(S[t], dict) and 'groups' in S[t]]
    main = main_types(x)
    panels = shaped[:4]
    sd = x['C']['sd']
    leader = {}
    for i, a in enumerate(order):                       # two pitch means on top of each other -> pull the smaller one out
        for b in order[:i]:
            if abs(sd[a]['hb'][0] - sd[b]['hb'][0]) < 2.2 and abs(sd[a]['ivb'][0] - sd[b]['ivb'][0]) < 2.2:
                leader[a] = (-sd[a]['hb'][0] - 9, sd[a]['ivb'][0] + 1.5)
                break
    return dict(
        FTYPES=order, LEADER=leader, SEQ_EXCLUDE=[], SEQ3_MIN=7, P1_CHART=200, FOLLOW_MIN_ROW=12, MID_MISS_MIN=20,
        P3_PANELS=panels, FAMILY_PANEL=None, SHAPE_TYPES=panels, BP_TYPES=main,
        WINDOW_TYPES=[t for t in main if t in shaped],
        WIN_LABEL_ARM=[t for t in order if -sd[t]['hb'][0] > 0],
        TTO_LABEL='Batters faced' if x['M'].get('role') == 'RP' else 'Times through order',
        VELO_LABEL=f"{x['L'][fastball(x)]} velo by pitch #",
    )


# ------------------------------------------------------------------ static text (footnotes / glossary / how-to)
def label_notes(x):
    """'CB1 = old-grip curve, CB2 = new grip' style notes from the config."""
    return [n for n in x['M'].get('label_notes', []) if n]


def footers(x):
    M, D = x['M'], x['D']
    src = M.get('source', 'TruMedia')
    lvl = M.get('level_short') or M.get('level', '')
    span = D['META']['span'].replace(' - ', ' – ')
    notes = ' '.join(label_notes(x) + [r['note'] for r in M.get('reclass', []) if r.get('note')])
    small = f"{D['META']['games']} {'starts' if M.get('role', 'SP') == 'SP' else 'games'} ({D['META']['pa']} PA, {D['META']['pa_r']} vs RHH, {D['META']['pa_l']} vs LHH), so most splits are directional."
    foot_p1 = (f"{src} pitch-by-pitch data, {lvl} games only ({span}). Counts rebuilt from pitch order. Zone = fixed box (±1.0 ft, 1.45–3.55 ft), so Chase% runs high vs Statcast.\n"
               f"RV = count-based linear-weights estimate. {notes + ' ' if notes else ''}{small}")
    foot_p3 = ("Charts are from the pitcher's view ({ARM_TXT}); in tables + HB = arm side. "
               "Groups under 30 pitches are directional only, and wOBA is blank under 5 PA. Pair these reads with in-gym TrackMan before calling one a new pitch.")
    foot_mid1 = (f"{src} pitch-by-pitch data, {lvl} games only. Counts rebuilt from pitch order. RV = count-based linear-weights estimate. {notes + ' ' if notes else ''}"
                 f"{small}\nThe full 3-page review has every split behind this summary.")
    foot_mid2 = ("Charts are from the pitcher's view ({ARM_TXT}); in tables + HB = arm side. "
                 "Count cells and shape groups under ~30 pitches are directional.")
    foot_shape = ("Chart is from the pitcher's view ({ARM_TXT}). Run = arm side, cut / break = glove side. Windows come from the version of each pitch "
                  "that performed best this season (see page 3 of the full review).")
    gloss = [('Velo · Spin', 'Release speed (mph) and spin rate (rpm).'),
             ('IVB', 'Induced vertical break: inches of ride (+) or drop (−) compared with a pitch thrown with no spin.'),
             ('HB', 'Horizontal break in inches. + = arm side (run), − = glove side (cut / sweep).'),
             ('VAA', 'Vertical approach angle at the plate. Closer to 0° = flatter, which helps a riding four-seam up in the zone.'),
             ('Use · Use R / L', 'Share of his pitches: overall, and vs right- and left-handed hitters.'),
             ('Normal shape', 'Pitches within 1.25 standard deviations (SD) of his average shape for that pitch. Misses are grouped by the direction they missed.'),
             ('Reading the charts', "Movement charts are from the pitcher's view: for a RHP run goes right and cut goes left; for a LHP it is the other way. "
                                    "Location lanes are from the hitter's side (In = the hitter's side of the plate).")]
    if x['D'].get('STUFF'):
        gloss.append(('Stuff+', 'Our model’s grade of the pitch itself (velo, movement, spin, release, extension) from MLB pitch data. 100 = MLB average for that kind of pitch; '
                                '110 is well above, 90 well below. It ignores location and results.'))
    for code, txt in M.get('glossary_extra', []):
        gloss.append((code, txt))
    seq_sub = 'stats are on the 2nd pitch' + (' · ' + ' · '.join(label_notes(x)) if label_notes(x) else '')
    return dict(FOOT_P1=foot_p1, FOOT_P3=foot_p3, FOOT_MID1=foot_mid1, FOOT_MID2=foot_mid2, FOOT_SHAPE=foot_shape,
                GLOSS_SHAPE=gloss, SEQ_SUB=seq_sub)


# ------------------------------------------------------------------ page 1 findings
def p1_findings(g, x, k):
    A, D, L = x['A'], x['D'], x['L']
    main = k['BP_TYPES']
    take = []
    # best run-saver
    if main:
        t = max(main, key=lambda t: A[t]['rv100'])
        a = A[t]
        if a['rv100'] > 0.5:
            hb = min('RL', key=lambda h: (a['w' + h] if a['w' + h] is not None else 9))
            extra = f" ({f3(a['w' + hb])} vs {hand_word(hb)})" if a['w' + hb] is not None else ''
            take.append(g.add(f'p1.take.runsaver.{t}', 'full:1', 'What the data says', 'fact',
                              f"{sg(a['rv100'])} RV/100 and a {f3(a['woba'])} wOBA{extra}.", title=f"The {x['N'][t].lower()} is his top run-saver.",
                              fact=dict(pitch=t, rv100=a['rv100'], woba=a['woba'])))
        # best whiff pitch
        w = max(main, key=lambda t: A[t]['whiff'] or 0)
        if w != t and (A[w]['whiff'] or 0) >= 28:
            b = A[w]
            take.append(g.add(f'p1.take.whiff.{w}', 'full:1', 'What the data says', 'fact',
                              f"{p0(b['whiff'])} whiff and {p0(b['chase'])} chase, {f3(b['woba'])} wOBA.", title=f"The {x['N'][w].lower()} is his best whiff pitch.",
                              fact=dict(pitch=w, whiff=b['whiff'], chase=b['chase'], woba=b['woba'])))
        # pitch that gets hit
        bad = [t for t in main if A[t]['rv100'] < -0.5 and (A[t]['woba'] or 0) >= .330]
        for t in sorted(bad, key=lambda t: A[t]['rv100'])[:2]:
            a = A[t]
            parts = []
            if t == fastball(x) and t in D['VELO']:
                v = D['VELO'][t]
                parts.append(f"{n1(v['avg'])} avg, {n1(v['max'])} max, but")
            parts.append(f"a {f3(a['woba'])} wOBA" + (f" and {a['hard']}% hard-hit" if a['hard'] is not None else '') + '.')
            br = [best_region(x, h, t) for h in 'RL']
            br = [(h, r) for h, r in zip('RL', br) if r and r[1][5] is not None and r[1][5] < .260]
            if br:
                h, (rk, rv_) = min(br, key=lambda hr: hr[1][1][5])
                parts.append(f"{REG_WORD.get(rk, rk).capitalize()} to {hand_word(h)} it works ({f3(rv_[5])}).")
            body = ' '.join(parts)
            take.append(g.add(f'p1.take.hit.{t}', 'full:1', 'What the data says', 'fact', cap(body),
                              title=f"The {x['N'][t].lower()} has been hit.", fact=dict(pitch=t, woba=a['woba'], hard=a['hard'])))
    # strike one
    fp = D['FIRST_PITCH']
    a01, a10 = fp['after01'], fp['after10']
    if a01['woba'] is not None and a10['woba'] is not None:
        take.append(g.add('p1.take.strike1', 'full:1', 'What the data says', 'fact',
                          f"{n1(fp['fps'])}% F-strike. After 0-1: {f3(a01['woba'])} wOBA, {p0(a01['k'])} K. After 1-0: {f3(a10['woba'])} wOBA, {p0(a10['bb'])} BB.",
                          title='Strike one decides the at-bat.' if a10['woba'] - a01['woba'] >= .1 else 'Strike one.',
                          fact=dict(fps=fp['fps'], w01=a01['woba'], w10=a10['woba'])))
    # stamina / TTO
    tto = [r for r in D['TTO'] if r['pa'] >= 10]
    if len(tto) >= 2 and tto[0]['whiff'] and tto[1]['whiff'] and tto[0]['whiff'] - tto[1]['whiff'] >= 6:
        lab = 'the second time through' if x['M'].get('role', 'SP') == 'SP' else f"batters {tto[1]['t']}"
        body = f"Whiff falls from {p0(tto[0]['whiff'])} to {p0(tto[1]['whiff'])} {lab}."
        if len(tto) >= 3 and tto[2]['woba'] is not None:
            body += f" Third time through: {f3(tto[2]['woba'])} wOBA."
        take.append(g.add('p1.take.tto', 'full:1', 'What the data says', 'fact', body, title=f"Whiffs drop {lab}.",
                          fact=dict(w1=tto[0]['whiff'], w2=tto[1]['whiff'])))
    # platoon gap
    sp = D['SPLIT']
    if sp['R']['woba'] is not None and sp['L']['woba'] is not None and abs(sp['R']['woba'] - sp['L']['woba']) >= .06 and len(take) < 6:
        hi = 'R' if sp['R']['woba'] > sp['L']['woba'] else 'L'
        take.append(g.add('p1.take.platoon', 'full:1', 'What the data says', 'fact',
                          f"{f3(sp[hi]['woba'])} wOBA vs {hand_word(hi)} ({sp[hi]['pa']} PA) and {f3(sp['RL'.replace(hi, '')]['woba'])} vs {hand_word('RL'.replace(hi, ''))}.",
                          title=f"{'Righties' if hi == 'R' else 'Lefties'} have hit him harder.", fact=dict()))
    # shape read (p1 card)
    sd = x['C']['sd']
    bits = []
    fbs = [t for t in ('FA', 'SI') if t in x['types'] and A[t]['use'] >= 5]
    if len(fbs) == 2:
        a, b = sd['FA'], sd['SI']
        bits.append(f"The 4S ({n1(a['vel'][0])}, {a['ivb'][0]:.0f} IVB) and SI ({n1(b['vel'][0])}, {b['ivb'][0]:.0f} IVB) are {abs(a['ivb'][0] - b['ivb'][0]):.0f} in apart in ride.")
    if 'CH' in x['types'] and 'SI' in x['types']:
        c, s_ = sd['CH'], sd['SI']
        if abs(c['ivb'][0] - s_['ivb'][0]) < 3 and abs(c['hb'][0] - s_['hb'][0]) < 3:
            bits.append(f"The CH has the sinker's shape about {s_['vel'][0] - c['vel'][0]:.0f} mph slower.")
    brk = [t for t in k['FTYPES'] if -sd[t]['hb'][0] < 0 and A[t]['use'] >= 5 and t not in ('FA', 'SI', 'CH', 'FS')]
    if len(brk) >= 2:
        a, b = sd[brk[0]], sd[brk[1]]
        bits.append(f"The {L[brk[0]]} and {L[brk[1]]} are {abs(a['ivb'][0] - b['ivb'][0]):.0f} in apart in drop and {abs(a['hb'][0] - b['hb'][0]):.0f} in apart in glove-side break.")
    shape_read = g.add('p1.shape_read', 'full:1', 'Arsenal & pitch shapes', 'fact', ' '.join(bits) or 'Pitch shapes are on the chart.')
    return dict(TAKEAWAYS=[(t, t) for t in take[:6]], SHAPE_READ_P1=shape_read)


# ------------------------------------------------------------------ page 2 (counts)
def p2_findings(g, x, k):
    L = x['L']
    notes = []
    for h in 'RL':
        bt = cnt_byT(x, '0-0', h)
        good = sorted([(t, v) for t, v in bt.items() if v['n'] >= 8], key=lambda kv: -kv[1]['rv'])
        if good and good[0][1]['rv'] > 1:
            t, v = good[0]
            wo_ = f", {f3(v['wo'])} wOBA" if v['wo'] is not None else ''
            notes.append(g.add(f'p2.first.{h}', 'full:2', 'Count notes', 'fact',
                               f"0-0 {L[t]} vs {hand_word(h)}: {sg(v['rv'])} RV/100{wo_} in {v['n']} pitches.",
                               title=f"Strike one vs {'righties' if h == 'R' else 'lefties'}: the {x['N'][t].lower()}.", fact=dict(rv=v['rv'])))
    # two-strike leader per hand
    for h in 'RL':
        uc = x['D']['USAGE_COUNT'][h]['2K']
        t = max((t for t in x['types'] if t in uc), key=lambda t: uc[t], default=None)
        if not t:
            continue
        best = sorted([(c, cnt_byT(x, c, h).get(t)) for c in ('0-2', '1-2', '2-2', '3-2')], key=lambda cv: -(cv[1]['rv'] if cv[1] else -99))
        c, v = best[0]
        if v and v['n'] >= 6:
            notes.append(g.add(f'p2.twok.{h}', 'full:2', 'Count notes', 'fact',
                               f"{L[t]} is {p0(uc[t])} of his 2-strike pitches vs {hand_word(h)}. At {c}: {sg(v['rv'])} RV/100" + (f", {f3(v['wo'])} wOBA." if v['wo'] is not None else '.'),
                               title=f"Two strikes vs {'righties' if h == 'R' else 'lefties'}: the {x['N'][t].lower()}.", fact=dict()))
    # costliest count + pitch
    worst = []
    for c, hv in x['C']['counts'].items():
        for h, cv in hv.items():
            for t, v in cv['byT'].items():
                if v['n'] >= 8 and v['rv'] <= -6:
                    worst.append((v['rv'], c, h, t, v))
    for rv_, c, h, t, v in sorted(worst)[:2]:
        notes.append(g.add(f'p2.leak.{c}.{h}.{t}', 'full:2', 'Count notes', 'fact',
                           f"{c} {L[t]} vs {hand_word(h)}: {sg(rv_)} RV/100" + (f", {f3(v['wo'])} wOBA" if v['wo'] is not None else '') + f" in {v['n']} pitches.",
                           title=f"{c} vs {'righties' if h == 'R' else 'lefties'} has been costly.", fact=dict()))
    return dict(COUNT_NOTES=[(n, n) for n in notes[:4]])


# ------------------------------------------------------------------ page 3 (shapes)
GROUP_WORDS = {'More ride': 'more ride', 'Less ride': 'less ride', 'More arm-side': 'more run', 'More glove-side': 'more cut'}


def group_word(t, gname, x):
    sd = x['C']['sd']
    arm = -sd[t]['hb'][0] > 0
    if gname == 'More arm-side':
        return 'more run' if arm else 'less break'
    if gname == 'More glove-side':
        return 'more cut' if arm else 'more break'
    if t in ('CU', 'KC') or t.startswith('CU'):
        return {'More ride': 'less depth', 'Less ride': 'more depth'}[gname]
    return GROUP_WORDS[gname]


def shape_parts(x, t, mn=10):
    S = x['S'][t]
    core = S['groups']['Core']
    miss = [(gn, gv) for gn, gv in S['groups'].items() if gn != 'Core' and gv['n'] >= mn]
    best = max(miss, key=lambda kv: kv[1]['rv'], default=None)
    worst = min(miss, key=lambda kv: kv[1]['rv'], default=None)
    return S, core, best, worst


def p3_findings(g, x, k):
    L, N = x['L'], x['N']
    reads, design, simple, mid_sug = {}, [], [], {}
    for t in k['P3_PANELS']:
        S, core, best, worst = shape_parts(x, t)
        body = [f"Core {L[t]} ({n1(core['vel'])}, {n1(core['ivb'])} IVB, {abs(core['hb'] or 0):.1f} in of {'run' if -(core['hb'] or 0) > 0 else 'cut'}): "
                f"{f3(core['wo'])} wOBA, {sg(core['rv'])} RV/100" + (f", {core['wh']:.0f}% whiff." if core['wh'] is not None else '.')]
        if best and best[1]['rv'] > core['rv'] + 1:
            gn, gv = best
            body.append(f"{group_word(t, gn, x).capitalize()} ({gv['n']} pitches): {sg(gv['rv'])} RV/100" + (f", {gv['wh']:.0f}% whiff." if gv['wh'] is not None else '.'))
        if worst and worst[1]['rv'] < core['rv'] - 1 and worst != best:
            gn, gv = worst
            body.append(f"{group_word(t, gn, x).capitalize()} ({gv['n']} pitches): {sg(gv['rv'])} RV/100" + (f", {f3(gv['wo'])} wOBA." if gv['wo'] is not None else '.'))
        km = S['km']
        if km['a']['wo'] is not None and km['b']['wo'] is not None:
            body.append(f"Sub-shapes: {km['a']['name']} {f3(km['a']['wo'])} vs {km['b']['name']} {f3(km['b']['wo'])}.")
        core_best = not best or best[1]['rv'] <= core['rv'] + 1
        title = f"The core {L[t]} shape is the good one." if core_best and core['rv'] > 0 else (
            f"The core {L[t]} shape has been hit." if core['rv'] < -0.5 else f"{N[t]}: core shape and misses.")
        reads[t] = (lambda f_: (f_, f_))(g.add(f'p3.read.{t}', 'full:3', 'Misses off the main shape', 'fact', ' '.join(body), title=title))
        # suggestion
        if best and best[1]['rv'] > core['rv'] + 1.5 and best[1]['n'] >= 15:
            gw = group_word(t, best[0], x)
            sug_t, sug_b = (f"Consider training the {L[t]} toward {gw}.",
                            f"{gw.capitalize()} ({best[1]['n']} pitches) has run {sg(best[1]['rv'])} RV/100 vs {sg(core['rv'])} for the core shape.")
            mid = f"Consider training toward {gw}."
        else:
            sug_t, sug_b = (f"{N[t]}: keep the core shape.",
                            f"Core: {f3(core['wo'])} wOBA, {sg(core['rv'])} RV/100" + (
                                f". The miss to avoid is {group_word(t, worst[0], x)} ({sg(worst[1]['rv'])})." if worst and worst[1]['rv'] < core['rv'] - 1 else '.'))
            mid = 'Keep the core shape.'
        design.append(g.add(f'p3.sug.{t}', 'full:3', 'Pitch-design suggestions', 'suggestion', sug_b, title=sug_t))
        mid_sug[t] = g.add(f'std.sug.{t}', 'std:2', 'Shape', 'suggestion', mid)
        simple.append((t, g.add(f'short.shape.{t}', 'short:1', 'Shape', 'fact',
                                f"Core shape: {f3(core['wo'])} wOBA, {sg(core['rv'])} RV/100." + (
                                    f" {group_word(t, best[0], x).capitalize()}: {sg(best[1]['rv'])}." if best and best[1]['rv'] > core['rv'] + 1 else ''))))
    return dict(SHAPE_READ=reads, DESIGN_TAKEAWAYS=[(d, d) for d in design[:4]], MID_SHAPE_SUGGEST=mid_sug, SHAPE_SIMPLE=simple)


# ------------------------------------------------------------------ standard + short
def grade_of(a):
    if a['rv100'] >= 2 and ((a['woba'] or 1) <= .260 or (a['whiff'] or 0) >= 35):
        return 'Weapon', 'good'
    if a['rv100'] >= 0.3:
        return 'Solid', 'good'
    if a['rv100'] <= -1:
        return 'Leak', 'bad'
    return 'Average', 'neu'


def short_findings(g, x, k, p1):
    A, L, N, D = x['A'], x['L'], x['N'], x['D']
    grades = []
    for t in k['FTYPES']:
        a = A[t]
        gw, cls = (tuple(x['M'].get('grade_override', {}).get(t, ())[:2]) or grade_of(a)) if a['use'] >= 5 else ('Small sample', 'neu')
        if a['use'] >= 5:
            bits = [f"{p0(a['whiff'])} whiff, {p0(a['chase'])} chase"]
            sides = [(h, a['rv' + h], a['n' + h]) for h in 'RL' if a['n' + h] >= 25]
            if len(sides) == 2 and abs(sides[0][1] - sides[1][1]) >= 2:
                h, rv_, _ = max(sides, key=lambda z: z[1])
                bits.append(f"better vs {hand_word(h)} ({sg(rv_)})")
            elif len(sides) == 1:
                bits.append(f"mostly vs {hand_word(sides[0][0])}")
            spv = (x['D'].get('STUFF') or {}).get(t)
            if spv:
                bits.append(f"Stuff+ {spv['stuff']:.0f}")
            line = '; '.join(bits) + '.'
            line = cap(line)
        else:
            line = f"{a['n']} pitches."
        if x['M'].get('grade_override', {}).get(t) and len(x['M']['grade_override'][t]) > 2:
            line = x['M']['grade_override'][t][2]
        grades.append((t, gw, cls, g.add(f'short.grade.{t}', 'short:1', 'Arsenal at a glance', 'fact', line)))
    keep, change = [], []
    main = k['BP_TYPES']
    for t in sorted(main, key=lambda t: -A[t]['rv100'])[:2]:
        if A[t]['rv100'] > 0.5:
            keep.append((g.add(f'short.keep.{t}', 'short:1', 'Keep doing', 'fact', f"{sg(A[t]['rv100'])} RV/100, {f3(A[t]['woba'])} wOBA.", title=N[t]), None))
    for h in 'RL':
        s = [r for r in seq2(x, h) if r[3] is not None]
        if s:
            b = min(s, key=lambda r: r[3])
            if b[3] < .200 and len(keep) < 3:
                keep.append((g.add(f'short.keep.seq.{h}', 'short:1', 'Keep doing', 'fact', f"{chips(x, b[0])} vs {hand_word(h)}: {f3(b[3])} wOBA, {sg(b[4])} RV/100.",
                                   title=f"{N[b[0].split('>')[0]]} into {N[b[0].split('>')[1]].lower()}"), None))
    for t in sorted(main, key=lambda t: A[t]['rv100'])[:2]:
        if A[t]['rv100'] < -0.5:
            change.append((g.add(f'short.change.{t}', 'short:1', 'Change', 'suggestion', f"{f3(A[t]['woba'])} wOBA, {sg(A[t]['rv100'])} RV/100.",
                                 title=f"Consider a plan for the {N[t].lower()}"), None))
    tto = [r for r in D['TTO'] if r['pa'] >= 10]
    if len(tto) >= 2 and tto[0]['whiff'] and tto[1]['whiff'] and tto[0]['whiff'] - tto[1]['whiff'] >= 6 and len(change) < 3:
        change.append((g.add('short.change.tto', 'short:1', 'Change', 'suggestion', f"Whiff drops from {p0(tto[0]['whiff'])} to {p0(tto[1]['whiff'])}.",
                             title='Consider a plan for the 2nd time through'), None))
    plat = {}
    for h in 'RL':
        bt = cnt_byT(x, '0-0', h)
        firsts = sorted([(t, v) for t, v in bt.items() if v['n'] >= 8], key=lambda kv: -kv[1]['rv'])[:2]
        first = ' or '.join(f"{N[t].lower()} ({f3(v['wo']) if v['wo'] is not None else sg(v['rv'])})" for t, v in firsts) or '—'
        uc = D['USAGE_COUNT'][h]['2K']
        top2 = sorted((t for t in x['types'] if uc.get(t)), key=lambda t: -uc[t])[:2]
        put_bits = []
        for t in top2:
            br = best_region(x, h, t)
            put_bits.append(f"{N[t].lower()} {REG_WORD.get(br[0], '') if br else ''}".strip())
        s = [r for r in seq2(x, h) if r[3] is not None]
        best = [(r[0], f3(r[3])) for r in sorted(s, key=lambda r: r[3])[:2]]
        avoid = [(r[0], f3(r[3])) for r in sorted(s, key=lambda r: -r[3])[:2]]
        plat[h] = dict(first=g.add(f'short.first.{h}', 'short:1', 'Game plan by hitter', 'fact', first[:1].upper() + first[1:]),
                       put=g.add(f'short.put.{h}', 'short:1', 'Game plan by hitter', 'fact', ('; '.join(put_bits) or '—').capitalize()),
                       best=best, avoid=avoid)
    mid_take = p1['TAKEAWAYS'][:5]
    return dict(GRADES=grades, KEEP=[(k_[0], k_[0]) for k_ in keep][:3], CHANGE=[(c[0], c[0]) for c in change][:3], PLATOON_SIMPLE=plat, MID_TAKE=mid_take)


# ------------------------------------------------------------------ pens
def pen_velo(g, x):
    fb = fastball(x)
    v = x['D']['VELO'].get(fb)
    if not v:
        return {}
    avg, mx, p90, top = v['avg'], v['max'], v['p90'], v['top10']
    rungs = [(60, 10.5, 2), (70, 7.5, 2), (75, 6, 1), (80, 4.5, 2), (85, 3, 1), (90, 2, 1), (95, 0.75, 1.5), (98, -0.5, 1)]
    rests = ['20 s', '20 s', '30 s', '30 s', '30 s', '45 s', '45 s', '60 s']
    ladder = []
    for (eff, d, w), rest in zip(rungs, rests):
        lo = avg - d - w / 2
        ladder.append(('Build', eff, f'{lo:.1f}'.rstrip('0').rstrip('.') + '–' + f'{lo + w:.1f}'.rstrip('0').rstrip('.'), rest))
    maxs = f'{round(p90):.0f}+'
    ladder += [('Max', 100, maxs, '75 s')] * 4 + [('Max', 100, maxs, '90 s')]
    hold_ivb = math.floor(v['all_ivb'] or 0) + 1
    hold = f"{round(top) - 1:.0f}+ · IVB {hold_ivb}+"
    ladder += [('Hold', 100, hold, '90 s'), ('Hold', 100, hold, '—')]
    vp = x['D']['VELO_PC']
    note = f"His hardest {x['N'][fb].lower()}s ({n1(top)} avg) had {n1(v['top10_ivb'])} IVB vs {n1(v['all_ivb'])} overall and a {v['top10_whiff']}% whiff vs {v['all_whiff']:.0f}% overall."
    if len(vp) >= 2:
        note += f" Velo by pitch count: {n1(vp[0][1])} early, {n1(vp[-1][1])} late."
    rules = (f"   <li><b>Every throw gets a velo read.</b> <span class=\"sub\">Call it out so he hears the climb.</span></li>\n"
             f"   <li><b>Rungs 1–8 are a ramp, not a test.</b> <span class=\"sub\">If a rung comes in over its range, hold the next one at the same effort.</span></li>\n"
             f"   <li><b>Max throws: {maxs} is a win, and {n1(mx)} is his in-game max.</b> <span class=\"sub\">Rest 75–90 s between them. End the set if two in a row drop below {math.floor(avg)}.</span></li>\n"
             f"   <li><b>Hold throws (14–15) aim for {hold.replace(' · ', ' with ')}.</b> <span class=\"sub\">Velo that comes from losing ride is a miss.</span></li>\n")
    return dict(VELO={fb: v}, LADDER=ladder, VELO_NOTE=g.add('pen1.note', 'pen1:1', 'Velo ladder', 'fact', note), VELO_RULES=rules,
                VELO_FOCUS=f'Climb to max intent in 8 throws, then 5 max-effort {x["L"][fb]}s, then 2 to prove the shape holds at max.')


def rng(lo, hi):
    a, b = round(lo), round(hi)
    return (min(a, b), max(a, b))


def pen_shape(g, x, k):
    L, N, sd = x['L'], x['N'], x['C']['sd']
    windows, targets = [], []
    for t in k['WINDOW_TYPES']:
        S, core, best, worst = shape_parts(x, t)
        pick, gname = (best[1], best[0]) if best and best[1]['rv'] > core['rv'] + 1.5 and best[1]['n'] >= 12 else (core, 'Core')
        ivb = pick['ivb']; arm = -(pick['hb'] or 0)
        win_ivb, win_x = rng(ivb - 1.5, ivb + 1.5), rng(arm - 1.5, arm + 1.5)
        vel = pick['vel'] or core['vel']
        vlab = f'{vel - 1:.0f}–{vel + 1:.0f}'
        xl = f"{min(abs(win_x[0]), abs(win_x[1]))}–{max(abs(win_x[0]), abs(win_x[1]))} {'run' if arm > 0 else 'cut' if t in ('FC', 'SL') else 'break'}"
        name = f"Core {L[t]}" if gname == 'Core' else f"{group_word(t, gname, x).capitalize()} {L[t]}"
        why = f"{'Core' if gname == 'Core' else group_word(t, gname, x).capitalize()}: {f3(pick['wo'])} wOBA, {sg(pick['rv'])} RV/100"
        av = f"{group_word(t, worst[0], x).capitalize()} ({sg(worst[1]['rv'])})" if worst and worst[1]['rv'] < core['rv'] - 1 else 'Off its normal shape'
        why_f = g.add(f'pen2.why.{t}', 'pen2:1', 'Shape windows', 'plan', why)
        av_f = g.add(f'pen2.avoid.{t}', 'pen2:1', 'Shape windows', 'plan', av)
        windows.append((t, name, vlab, win_ivb, win_x, xl, why_f, av_f))
        targets.append((t, f"{vlab} · {win_ivb[0]} to {win_ivb[1]} IVB · {xl}".replace('-', MINUS), g.add(f'pen3.shape.{t}', 'pen3:1', 'Shape check', 'plan', why)))
    types = [w[0] for w in windows]
    if not types:
        return dict(WINDOWS=[], SHAPE_SCRIPT=[], SHAPE_TARGETS=[])
    A = x['A']
    brk = sorted([t for t in types if -sd[t]['hb'][0] < 0 and t not in ('FA', 'SI')], key=lambda t: -(A[t]['whiff'] or 0))
    fb = [t for t in types if t in ('FA', 'SI')]
    script, used = [], 0
    if brk:
        script.append(('A', N[brk[0]], [brk[0]] * 6, g.add(f'pen2.blk.{brk[0]}', 'pen2:1', 'The pen', 'plan', 'Same grip every rep. A pitch that misses its window is a miss even if it lands.')))
    if fb:
        script.append(('B', N[fb[0]], [fb[0]] * 5, g.add(f'pen2.blk.{fb[0]}', 'pen2:1', 'The pen', 'plan', 'Judge shape only. Read IVB and HB after every pitch.')))
    if fb and brk:
        script.append(('C', 'Tunnel pairs', [fb[0], brk[0]] * 2, g.add('pen2.blk.tunnel', 'pen2:1', 'The pen', 'plan', 'Same arm speed, opposite break.')))
    rest = [t for t in types if t not in (brk[:1] + fb[:1])]
    codes = iter('DEFG')
    for t in rest[:3]:
        script.append((next(codes), N[t], [t] * (5 if t == (rest[0] if rest else None) else 3),
                       g.add(f'pen2.blk.{t}', 'pen2:1', 'The pen', 'plan', 'Land it in its window.')))
    tot = sum(len(b[2]) for b in script)
    if tot < 25 and len(types) >= 2:
        script.append((next(codes, 'H'), 'Finish', [types[0]] * (25 - tot), g.add('pen2.blk.finish', 'pen2:1', 'The pen', 'plan', 'Best shape of the day to finish.')))
    howto = ("TrackMan or Rapsodo on every pitch. Read velo, IVB and HB out loud and write them in. Check the box only if all three land in the window. "
             "After two misses in a row, take a 30-second reset before the next rep. Goal: 60%+ in the window.")
    return dict(WINDOWS=windows, SHAPE_SCRIPT=script, SHAPE_HOWTO=howto, SHAPE_TARGETS=targets[:4])


def pen_exec(g, x, k):
    A, L, N, D = x['A'], x['L'], x['N'], x['D']
    bp = k['BP_TYPES']
    targets, why = {}, {}
    for h in 'RL':
        rows = []
        for t in bp:
            cur = A[t]['use' + h]
            rvh = A[t]['rv' + h]
            shift = 0 if rvh is None or A[t]['n' + h] < 20 else max(-5, min(5, round(rvh / 2)))
            rows.append([t, cur, max(0, cur + shift)])
        tot_c, tot_t = sum(r[1] for r in rows), sum(r[2] for r in rows)
        for r in rows:
            r[2] = round(r[2] * tot_c / tot_t) if tot_t else round(r[1])
        targets[h] = [tuple(r) for r in rows]
    for t in bp:
        bits = []
        for h in 'RL':
            br = best_region(x, h, t)
            if br:
                bits.append(f"{REG_WORD.get(br[0], br[0])} to {hand_word(h)} ({sg(br[1][4])})")
        why[t] = g.add(f'pen3.why.{t}', 'pen3:1', 'Usage targets', 'plan',
                       f"{sg(A[t]['rv100'])} RV/100 overall. Best lanes: " + '; '.join(bits) + '.' if bits else f"{sg(A[t]['rv100'])} RV/100 overall.")
    # lanes block
    lanes = []
    for t in bp[:3]:
        for h in 'LR':
            br = best_region(x, h, t)
            if br and len(lanes) < 6:
                lanes.append((h, '0-0', t, br[0], g.add(f'pen3.lane.{t}.{h}', 'pen3:1', 'The pen', 'plan',
                                                         f"{REG_WORD.get(br[0], br[0]).capitalize()} to {hand_word(h)}: {sg(br[1][4])} RV/100" + (f", {f3(br[1][5])}" if br[1][5] is not None else ''))))

    def ab(h, counts):
        out = []
        for c in counts:
            bt = {t: v for t, v in cnt_byT(x, c, h).items() if t in bp and v['n'] >= 5}
            if not bt:
                continue
            t, v = max(bt.items(), key=lambda kv: kv[1]['rv'])
            br = best_region(x, h, t, mn=5)
            out.append((h, c, t, br[0] if br else 'Zone', g.add(f'pen3.ab.{h}.{c}.{t}', 'pen3:1', 'The pen', 'plan',
                                                               f"{c} {L[t]} vs {hand_word(h)}: {sg(v['rv'])} RV/100" + (f", {f3(v['wo'])}" if v['wo'] is not None else ''))))
        return out
    blkR = ab('R', ['0-0', '0-1', '1-1', '1-2', '1-0', '2-2', '3-2'])
    blkL = ab('L', ['0-0', '0-1', '1-1', '1-2', '2-2', '3-2'])
    worst = []
    for c, hv in x['C']['counts'].items():
        for h, cv in hv.items():
            bt = {t: v for t, v in cv['byT'].items() if t in bp}
            bad = [(v['rv'], t) for t, v in bt.items() if v['n'] >= 8 and v['rv'] <= -4]
            good = [(v['rv'], t) for t, v in bt.items() if v['n'] >= 5 and v['rv'] > 0]
            if bad and good:
                worst.append((min(bad)[0], c, h, min(bad)[1], max(good)[1]))
    fix = []
    for rv_, c, h, tb, tg in sorted(worst)[:4]:
        br = best_region(x, h, tg, mn=5)
        fix.append((h, c, tg, br[0] if br else 'Zone', g.add(f'pen3.fix.{h}.{c}', 'pen3:1', 'The pen', 'plan',
                                                            f"{c} {L[tb]} vs {hand_word(h)}: {sg(rv_)} RV/100. Rep the {L[tg]} here")))
    script = [('A', 'Lane work: best lanes per pitch', lanes),
              ('B', 'Scripted at-bats vs RHH (catcher calls the count)', blkR),
              ('C', 'Scripted at-bats vs LHH', blkL)]
    if fix:
        script.append(('D', 'Fix-it reps: his costliest counts, thrown the right way', fix))
    # exactly 25: top up the lane block with repeat reps of his best lanes, or trim the longest block
    total = sum(len(b[2]) for b in script)
    base, i = list(lanes), 0
    while total < 25 and base:
        lanes.append(base[i % len(base)]); i += 1; total += 1
    while total > 25:
        big = max(script, key=lambda b: len(b[2]))
        big[2].pop(); total -= 1
    lean, avoid = [], []
    for h in 'RL':
        s = [r for r in seq2(x, h) if r[3] is not None]
        for r in sorted(s, key=lambda r: -r[4])[:3]:
            if r[4] > 0:
                lean.append((h, r[0], f"{f3(r[3])} wOBA · {sg(r[4])}"))
        for r in sorted(s, key=lambda r: -r[3])[:3]:
            if r[3] >= .380:
                avoid.append((h, r[0], f"{f3(r[3])} wOBA"))
    howto = ("The catcher calls the count and the hitter side out loud before every pitch, and a stand-in hitter goes in the box for scripted at-bats. "
             "Mark each pitch ✓ (hit the target lane), ~ (near miss in a safe direction) or ✗ (missed to a red zone). Goal: 70%+ ✓ on Blocks A and B before adding volume.")
    return dict(TARGETS=targets, TARGET_WHY=why, SCRIPT25=script, SCRIPT=script, LEAN=lean, AVOID=avoid, BP_HOWTO=howto)


# ------------------------------------------------------------------ main
def generate(out):
    x = ctx_of(out)
    g = Gen()
    k = knobs(x)
    consts = dict(k)
    consts.update(footers(x))
    p1 = p1_findings(g, x, k)
    consts.update(p1)
    consts.update(p2_findings(g, x, k))
    consts.update(p3_findings(g, x, k))
    consts.update(short_findings(g, x, k, p1))
    consts.update(pen_velo(g, x))
    consts.update(pen_shape(g, x, k))
    consts.update(pen_exec(g, x, k))
    from . import before_after
    consts.update(before_after.findings(g, out))
    return dict(consts=consts, findings=g.findings)
