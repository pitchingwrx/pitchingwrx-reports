"""Labelling-rule suggestions for the setup step, found from the raw TruMedia tags (the coach accepts or edits them).

suggest(rows, throws) -> {'tags': [...per original tag summary...], 'rules': [...], 'notes': [...]}

Three things it looks for:
1. A tag whose shape changes on a date and, before that date, matches another tag's later shape
   (Jobe: "FC" before 9/6 had the slider's shape -> FC->SL before 9/6).
2. A tag whose shape changes on a date with no match (a new grip / new pitch) -> split it by date (CU -> CU2 from 8/24).
3. A handful of pitches under one tag with another tag's shape (sliders with cutter shape) -> a velo / IVB rule.
Low-usage tags (<5%) are flagged for a mistag check (fold into the parent, or look for a sub-shape).
"""
from collections import defaultdict
from statistics import mean, pstdev

from .engine import rule_match, LABEL_ALL

MON = ['', 'Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']


def _day(d):
    return f'{MON[int(d[5:7])]} {int(d[8:10])}'

DIMS = ('vel', 'ivb', 'arm')
SCALE = {'vel': 1.5, 'ivb': 2.5, 'arm': 2.5}       # how far apart (mph / in) counts as "a different shape"
NAMES = {'FA': 'four-seam', 'SI': 'sinker', 'FC': 'cutter', 'SL': 'slider', 'ST': 'sweeper', 'CU': 'curveball', 'KC': 'knuckle curve',
         'CH': 'changeup', 'FS': 'splitter', 'SV': 'slurve'}


def _pts(rows, arm):
    out = []
    for r in rows:
        if r['vel'] is None or r['ivb'] is None or r['hb'] is None:
            continue
        out.append(dict(r, arm=arm * r['hb'], t=r['pt']))
    return out


def _center(ps):
    return {d: mean(p[d] for p in ps) for d in DIMS}


def _dist(a, b):
    return max(abs(a[d] - b[d]) / SCALE[d] for d in DIMS)


def _fmt(c):
    return f"{c['vel']:.1f} mph, {c['ivb']:+.1f} IVB, {c['arm']:+.1f} HB"


def _date_break(ps, min_games=2):
    """best single date where a tag's shape shifts; None if it never does"""
    dates = sorted({p['date'] for p in ps})
    best = None
    for i in range(min_games, len(dates) - min_games + 1):
        cut = dates[i]
        b, a = [p for p in ps if p['date'] < cut], [p for p in ps if p['date'] >= cut]
        if len(b) < 10 or len(a) < 10:
            continue
        cb, ca = _center(b), _center(a)
        d = _dist(cb, ca)
        if d >= 2 and (best is None or d > best[0]):
            best = (d, cut, cb, ca, len(b), len(a))
    return best


def suggest(rows, throws):
    arm = 1 if str(throws).upper().startswith('R') else -1
    P = _pts(rows, arm)
    by = defaultdict(list)
    for p in P:
        by[p['t']].append(p)
    total = len(P) or 1
    tags = []
    for t, ps in sorted(by.items(), key=lambda kv: -len(kv[1])):
        c = _center(ps)
        tags.append(dict(tag=t, n=len(ps), use=round(100 * len(ps) / total, 1), first=min(p['date'] for p in ps), last=max(p['date'] for p in ps),
                         vel=round(c['vel'], 1), ivb=round(c['ivb'], 1), hb=round(c['arm'], 1)))
    rules, notes = [], []
    moved = set()
    # 1 + 2: shape changes by date
    for t, ps in by.items():
        if len(ps) < 25:
            continue
        br = _date_break(ps)
        if not br:
            continue
        _, cut, cb, ca, nb, na = br
        match = None
        for u, qs in by.items():
            if u == t:
                continue
            later = [q for q in qs if q['date'] >= cut] or qs
            if len(later) >= 10 and _dist(cb, _center(later)) < 1.2:
                match = u
        if match:
            rules.append(dict(rule={'from': t, 'to': match, 'date_lt': cut}, n=nb,
                              why=f"Before {_day(cut)}, pitches tagged {t} had the {NAMES.get(match, match)}'s shape ({_fmt(cb)}). "
                                  f"From {_day(cut)} they look like a true {NAMES.get(t, t)} ({_fmt(ca)})."))
            moved.add((t, 'b', cut))
        else:
            new = t + '2'
            lab, nm, day = LABEL_ALL.get(t, t), NAMES.get(t, t).capitalize(), _day(cut)
            rules.append(dict(rule={'from': t, 'to': new, 'date_ge': cut}, n=na, labels={t: lab + '1', new: lab + '2'},
                              names={t: f"{nm} (before {day})", new: f"{nm} (from {day})"},
                              why=f"The {NAMES.get(t, t)} changed on {_day(cut)}: {_fmt(cb)} before, {_fmt(ca)} after. "
                                  f"Splitting it keeps the old and new versions apart (a new grip?)."))
            moved.add((t, 'a', cut))
    # apply the date rules, then 3: a few pitches under one tag with another tag's shape
    relabeled = []
    for p in P:
        q = dict(p)
        for r in rules:
            if q['t'] == r['rule']['from'] and rule_match(r['rule'], dict(q, hb=q['arm'] * arm), arm):
                q['t'] = r['rule']['to']
        relabeled.append(q)
    by2 = defaultdict(list)
    for q in relabeled:
        by2[q['t']].append(q)
    cen = {t: _center(v) for t, v in by2.items() if len(v) >= 15}
    sd = {t: {d: max(pstdev([q[d] for q in v]), .5) for d in DIMS} for t, v in by2.items() if len(v) >= 15}
    # 4: two tags with the same shape = one pitch under two names (TruMedia renamed it) -> merge into the newer name
    merges = []
    for t in cen:
        for u in cen:
            if t < u and _dist(cen[t], cen[u]) < 0.8:
                old, new = sorted((t, u), key=lambda z: max(q['date'] for q in by2[z]))
                merges.append(dict(rule={'from': old, 'to': new}, n=len(by2[old]),
                                   why=f"{old} and {new} have the same shape ({old} {_fmt(cen[old])}; {new} {_fmt(cen[new])}). "
                                       f"{old} was last tagged {_day(max(q['date'] for q in by2[old]))}, so it looks like one pitch under two names."))
    pair = {frozenset((m['rule']['from'], m['rule']['to'])) for m in merges}
    for t, ps in by2.items():
        if t not in cen:
            continue
        for u in cen:
            if u == t or frozenset((t, u)) in pair:
                continue
            odd = [q for q in ps if max(abs(q[d] - cen[u][d]) / sd[u][d] for d in DIMS) < 1.25
                   and max(abs(q[d] - cen[t][d]) / sd[t][d] for d in DIMS) > 1.75]
            if len(odd) < 3:
                continue
            # the two dims that separate the shapes best, cut halfway between the centers
            gaps = sorted(DIMS, key=lambda d: -abs(cen[u][d] - cen[t][d]) / sd[t][d])[:2]
            rule = {'from': t, 'to': u}
            for d in gaps:
                mid = round((cen[u][d] + cen[t][d]) / 2, 1)
                key = {'vel': 'vel', 'ivb': 'ivb', 'arm': 'arm'}[d]
                rule[f"{key}_{'ge' if cen[u][d] > cen[t][d] else 'lt'}"] = mid
            n = sum(1 for q in ps if rule_match(rule, dict(q, hb=q['arm'] * arm), arm))
            if n < 5 or n > len(ps) * .25:
                continue
            rules.append(dict(rule=rule, n=n, why=f"{n} pitches tagged {t} have the {NAMES.get(u, u)}'s shape "
                                                    f"({NAMES.get(u, u)} average {_fmt(cen[u])}; {t} average {_fmt(cen[t])})."))
    rules += merges                                  # merges run last, after the shape rules have pulled out the odd pitches
    for x in tags:
        if x['use'] < 5:
            notes.append(f"{x['tag']} is only {x['use']}% of his pitches ({x['n']}). Check it for a mistag: fold it into the pitch it is closest to, "
                         f"or keep it apart if it is a real pitch with its own shape.")
    return dict(tags=tags, rules=rules, notes=notes)
