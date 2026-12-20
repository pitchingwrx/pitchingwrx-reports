"""Render the pitch-design reports to HTML from engine output + generated text + the coach's review state.

    docs = render.render_all(out, gen, state, mode='preview')   # {report_key: html}

mode='preview': every finding is wrapped in <span class="fnd" data-f="id">, deleted ones are shown struck through
                (the app edits these in place); coach notes show as entered.
mode='final'  : approved / edited text only; deleted findings and their list items are dropped.

The templates are tmpl_review.py (the local review.py, unchanged layout) loaded fresh per call with a per-request
`pitcher` module injected, so concurrent requests never share template globals.
"""
import html, importlib.util, json, re, sys, threading, types
import pathlib

from . import textgen
from .textgen import F

HERE = pathlib.Path(__file__).parent
_LOCK = threading.Lock()
esc = html.escape

# report key -> (template builder, doc name suffix, page titles)
REPORTS = {
    'full': ('build', '2026_Review_A_Lab_Report', ['Arsenal, platoon splits & sequencing', 'Count leverage & hitter plan', 'Pitch shapes & misses']),
    'standard': ('build_mid', '2026_Review_Standard', ['Arsenal, platoon & sequencing', 'Counts, shapes & suggestions']),
    'short': ('build_round4', '2026_Review_Short', ['Season summary']),
    'pen1': ('build_round4', 'Pen_1_Velo_Ladder', ['Bullpen: velo day ladder']),
    'pen2': ('build_round4', 'Pen_2_Shape_Emphasis', ['Bullpen: shape emphasis']),
    'pen3': ('build_round4', 'Pen_3_Execution', ['Bullpen: execution']),
    'ba': (None, None, ['Before / after']),
}
REPORT_NAMES = {'full': 'Full Lab Report', 'standard': 'Standard Review', 'short': 'Short Review', 'pen1': 'Pen 1 · Velo Ladder',
                'pen2': 'Pen 2 · Shape Emphasis', 'pen3': 'Pen 3 · Execution', 'ba': 'Before / After'}


# ------------------------------------------------------------------ findings -> constants
class _Del:
    pass


DELETED = _Del()


def _value(f, state, mode, part):
    """final text of one finding. Final mode prints approved / edited findings only (state['include_pending'] also
    prints ones nobody has reviewed yet, for a draft print); deleted never print."""
    st = (state.get('findings') or {}).get(f.id, {})
    gen = (state.get('_gen') or {}).get(f.id, {})
    status = st.get('status', 'pending')
    if mode == 'final':
        if status == 'deleted' or (status == 'pending' and not state.get('include_pending')):
            return DELETED if part == 'text' else ''
        key = 'title' if part == 'title' else 'text'
        v = st.get(key)
        return (gen.get(key) if v is None else v) or ''
    return f'\u27e6{f.id}{"#t" if part == "title" else ""}\u27e7'


def resolve(obj, state, mode):
    """Swap F slots for text (final) or tokens (preview). In a list, an item holding a deleted finding is dropped."""
    if isinstance(obj, F):
        return _value(obj, state, mode, 'text')
    if isinstance(obj, tuple) and len(obj) >= 2 and isinstance(obj[0], F) and obj[0] is obj[1]:   # (title, body) pair
        t, b = _value(obj[0], state, mode, 'title'), _value(obj[0], state, mode, 'text')
        if b is DELETED:
            return DELETED
        t = t or None if t == '' else t
        return (t, b) + tuple(resolve(v, state, mode) for v in obj[2:])
    if isinstance(obj, (list, tuple)):
        items = [resolve(v, state, mode) for v in obj]
        if isinstance(obj, list):        # a list item (tuple) holding a deleted finding is dropped
            return [v for v in items if v is not DELETED and not (isinstance(v, tuple) and any(z is DELETED for z in v))]
        return tuple('' if v is DELETED else v for v in items)
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            r = resolve(v, state, mode)
            if r is DELETED:                     # keep the template's shape: a (title, body) pair stays a pair
                r = ('', '') + tuple('' for _ in v[2:]) if isinstance(v, tuple) else ''
            out[k] = r
        return out
    return obj


# ------------------------------------------------------------------ per-request template module
def _pitcher_module(out, consts):
    d = json.loads(json.dumps(out['data'], ensure_ascii=False))
    for k in ('SEQ2', 'SEQ3', 'OPEN2', 'TWOK'):
        d[k] = {h: [tuple(x) for x in v] for h, v in d[k].items()}
    d['VELO_PC'] = [tuple(x) for x in d['VELO_PC']]
    d['REGIONS'] = {h: {t: {r: tuple(v) for r, v in regs.items()} for t, regs in hv.items()} for h, hv in d['REGIONS'].items()}
    m = types.ModuleType('pitcher')
    m.D = types.SimpleNamespace(**d)
    m.COUNTS = json.loads(json.dumps(out['counts'], ensure_ascii=False))
    m.SHAPES = json.loads(json.dumps(out['shapes'], ensure_ascii=False))
    m.FOLLOW = json.loads(json.dumps(out['follow'], ensure_ascii=False))
    m.SLUG = 'gen'
    m.PREFIX = d['META']['name'].split()[-1]
    m.LEVEL_TXT = d['META'].get('level_txt') or out['meta'].get('level', '')
    m.LEVEL_SHORT = d['META'].get('level_short') or out['meta'].get('level', '')
    m.TXT = types.SimpleNamespace(**consts)

    def apply_text(g):
        for k, v in consts.items():
            if k.isupper():
                g[k] = v
    m.apply_text = apply_text
    return m


def _load_template(pitcher_mod):
    with _LOCK:
        old = sys.modules.get('pitcher')
        sys.modules['pitcher'] = pitcher_mod
        try:
            spec = importlib.util.spec_from_file_location('pd_tmpl_review', HERE / 'tmpl_review.py')
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
        finally:
            if old is not None:
                sys.modules['pitcher'] = old
            else:
                sys.modules.pop('pitcher', None)
    return mod


# ------------------------------------------------------------------ post-processing
PAGE_RE = re.compile(r'<div class="page[^"]*"')
TOKEN_RE = re.compile('⟦([a-z0-9_.#-]+)⟧')

EXTRA_CSS = """
.fnd { border-radius:0; background:rgba(226,112,28,.10); box-shadow:inset 0 -1px 0 rgba(226,112,28,.55); cursor:pointer }
.fnd.approved, .fnd.edited { background:transparent; box-shadow:none }
.fnd.deleted { text-decoration:line-through; opacity:.45 }
.fnd.sel { outline:2px solid #E2701C; outline-offset:1px }
.coach { margin-top:6px; border:1px solid var(--line); border-left:3px solid var(--good,#1F7A52); padding:4px 8px 3px; background:var(--card,transparent) }
.coach .ch { display:flex; justify-content:space-between; font:700 6.6px var(--body); letter-spacing:.9px; text-transform:uppercase; color:var(--good,#1F7A52); margin-bottom:2px }
.coach .ch span:last-child { color:var(--muted); letter-spacing:.4px; text-transform:none; font-weight:600 }
.coach ul { margin:0; padding-left:12px } .coach li { font-size:8.2px; line-height:1.35; margin:1px 0 }
.coach .ln { border-bottom:1px solid var(--line); height:13px }
.dfh { font:700 6.4px var(--body); letter-spacing:.9px; text-transform:uppercase; color:var(--sub); margin:0 0 2px }
@media print { .fnd { background:none !important; box-shadow:none !important; outline:none !important } }
"""
FIT_JS = """<script>(function(){var ps=[].slice.call(document.querySelectorAll('.page'));
function over(p,fb){var ft=p.querySelector('.foot'); var lim=ft?ft.getBoundingClientRect().top-4:p.getBoundingClientRect().bottom;
 var last=fb.lastElementChild, bot=fb.getBoundingClientRect().top; [].forEach.call(fb.children,function(c){bot=Math.max(bot,c.getBoundingClientRect().bottom)});
 return Math.max(0,Math.round(bot-lim), Math.round(p.scrollHeight-p.clientHeight));}
ps.forEach(function(p){var fb=p.querySelector('.fitbox'); if(!fb) return; var z=1;
 while(over(p,fb)>0 && z>0.8){ z=Math.round((z-0.01)*100)/100; fb.style.zoom=z; }
 if(z<1) p.setAttribute('data-fit',z.toFixed(2)); p.setAttribute('data-over',over(p,fb));});
document.body.setAttribute('data-ovf',ps.map(function(p){var fb=p.querySelector('.fitbox');return fb?over(p,fb):Math.max(0,p.scrollHeight-p.clientHeight)}).join(','));})();</script>"""


def _tokens_to_spans(doc, findings, state, mode):
    def rep(m):
        key = m.group(1)
        fid, part = (key[:-2], 'title') if key.endswith('#t') else (key, 'text')
        st = (state.get('findings') or {}).get(fid, {})
        f = findings.get(fid, {})
        txt = st.get(part) if st.get(part) is not None else f.get('title' if part == 'title' else 'text')
        status = st.get('status', 'pending')
        if mode == 'final':
            return esc(txt or '')
        return f'<span class="fnd {status}" data-f="{fid}" data-part="{part}">{esc(txt or "")}</span>'
    return TOKEN_RE.sub(rep, doc)


def _coach_block(notes, coach_name, blank_lines=0):
    items = [n for n in notes if n.get('status', 'approved') != 'deleted' and (n.get('text') or '').strip()]
    if not items and not blank_lines:
        return ''
    lis = ''.join(f'<li>{esc(n["text"])}</li>' for n in items)
    lines = ''.join('<div class="ln"></div>' for _ in range(blank_lines))
    who = esc(coach_name or '')
    return (f'<div class="coach"><div class="ch"><span>Coach’s notes</span><span>{who}</span></div>'
            f'{"<ul>" + lis + "</ul>" if lis else ""}{lines}</div>')


def _decorate_pages(doc, key, state, n_pages):
    """page titles (Page i of N · what it covers) + coach-note blocks before each page's footer."""
    titles = REPORTS.get(key, (None, None, []))[2]
    parts = PAGE_RE.split(doc)
    heads = PAGE_RE.findall(doc)
    out = [parts[0]]
    notes = state.get('coach_notes') or {}
    coach = state.get('coach_name') or ''
    blank = int(state.get('blank_lines', 0) or 0)
    for i, (h, body) in enumerate(zip(heads, parts[1:])):
        title = titles[i] if i < len(titles) else ''
        label = f'Page {i + 1} of {n_pages} · {title}' if n_pages > 1 else title
        body = re.sub(r'(<div class="hdr-top"><span>[^<]*</span><span>)[^<]*(</span>)', lambda m: m.group(1) + esc(label) + m.group(2), body, count=1)
        body = re.sub(r'<span class="pgno">[^<]*</span>', '', body, count=1)
        blk = _coach_block(notes.get(f'{key}:{i + 1}', []), coach, blank)
        j = body.rfind('<div class="foot">')
        k0 = body.find('>') + 1
        if j > k0:                                   # everything above the footer goes in a box that auto-fit can shrink
            body = body[:k0] + '<div class="fitbox">' + body[k0:j] + blk + '</div>' + body[j:]
        elif blk:
            body = body + blk
        out.append(f'{h} data-page="{i + 1}"' + body)
    return ''.join(out)


def _finish(doc, key, findings, state, mode):
    n = len(PAGE_RE.findall(doc))
    doc = _tokens_to_spans(doc, findings, state, mode)
    doc = _decorate_pages(doc, key, state, n)
    doc = re.sub(r'<script>document\.body\.setAttribute\(\'data-ovf\'.*?</script>', '', doc, flags=re.S)
    doc = doc.replace('</style>', EXTRA_CSS + '</style>', 1)
    doc = doc.replace('</body>', FIT_JS + '</body>', 1)
    return doc


# ------------------------------------------------------------------ orientation checks (stop the build on any failure)
def orientation_problems(out, docs):
    probs = []
    d = out['data']
    sd = out['counts']['sd']
    for t in d['TYPES']:
        arm = -sd[t]['hb'][0]
        if d['ARSENAL'][t]['use'] < 5:
            continue
        if t in ('FA', 'SI') and arm <= 0:
            probs.append(f'{t} average break is on the glove side ({arm:+.1f}); check the throwing hand ({d["META"]["throws"]}).')
        if t in ('SL', 'ST', 'FC', 'CU', 'KC') and arm > 2:
            probs.append(f'{t} average break is on the arm side ({arm:+.1f}); check the throwing hand ({d["META"]["throws"]}).')
    for a in out['PA']:
        for q in a['p']:
            if q['res'] == 'Hit By Pitch' and q['hasLoc'] and q['region'].endswith('Away'):
                probs.append(f'Hit-by-pitch {q["uid"]} landed in an Away lane vs {a["hand"]}HH: location sign is wrong.')
    hand = 'LHP' if d['META']['throws'].startswith('L') else 'RHP'
    other = 'RHP' if hand == 'LHP' else 'LHP'
    words = 'LHP: run = left, cut = right' if hand == 'LHP' else 'RHP: run = right, cut = left'
    for k, doc in docs.items():
        for i, pg in enumerate(PAGE_RE.split(doc)[1:], 1):
            charts = len(re.findall(r'<text[^>]*>▲', pg))   # every movement chart labels its top edge with ▲ inside the SVG
            if not charts:
                continue
            if f'>{other}</text>' in pg:
                probs.append(f'{k} page {i}: a movement chart is tagged {other}.')
            if pg.count(f'>{hand}</text>') < charts:
                probs.append(f'{k} page {i}: a movement chart has no {hand} tag.')
            low = pg.lower().replace('\u2019', "'")
            if "pitcher's view" not in low or words.lower() not in low:
                probs.append(f'{k} page {i}: movement chart without the "pitcher\'s view · {words}" note.')
    return probs


# ------------------------------------------------------------------ main
def render_all(out, gen, state=None, mode='preview', keys=None):
    state = dict(state or {}, _gen=gen['findings'])
    consts = resolve(gen['consts'], state, mode)
    mod = _load_template(_pitcher_module(out, consts))
    mod.DOCS.clear()
    mod.build('lab'); mod.build_mid('lab'); mod.build_round4('lab')
    prefix = out['data']['META']['name'].split()[-1]
    docs = {}
    for key, (_, suffix, _) in REPORTS.items():
        if suffix is None or (keys and key not in keys):
            continue
        doc = mod.DOCS.get(f'{prefix}_{suffix}')
        if doc is None:
            continue
        docs[key] = _finish(doc, key, gen['findings'], state, mode)
    if 'compare' in out['meta'] and (not keys or 'ba' in keys):
        from . import before_after
        ba = before_after.render(out, gen, state, mode, mod, consts)
        if ba:
            docs['ba'] = _finish(ba, 'ba', gen['findings'], state, mode)
    return docs


def page_doc(doc, page):
    """one page of a finished report, for single-page printing / PDF"""
    heads, parts = PAGE_RE.findall(doc), PAGE_RE.split(doc)
    if not 1 <= page <= len(heads):
        return doc
    body = parts[page]
    cut = body.find('<script>(function(){var ps')
    if cut >= 0:
        body = body[:cut]
    return parts[0] + heads[page - 1] + body + FIT_JS + '</body></html>'
