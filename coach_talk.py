"""Coach Talk: what a coach said about a player -> a short list of proposed changes (staff only; mounted in main.py).

POST /coach_talk/parse
  body: { text, athlete_first, tiers:[...], current:{group:{tier:[drill]}}, focuses:[...], library:{group:[drill]} }
  -> { items:[...], not_handled:[...] }

This only proposes. Nothing is saved here: the app shows every item and the coach taps yes or skip. Everything the model returns
is checked again in clean(): unknown groups, actions and tiers are dropped, a drill name that exists in the library is written the
library's way, and a number the coach did not say is blanked, so it can never slip into a program.
"""
import os, re, traceback

from fastapi import APIRouter, Body, Depends
from fastapi.responses import JSONResponse

from auth import require_staff

router = APIRouter(prefix='/coach_talk', dependencies=[Depends(require_staff)])

MODEL = "claude-sonnet-4-5-20250929"          # same model id as the nutrition scan and the pitch-design writer
GROUPS = {'plyo': 'Arm activation / plyo', 'medball': 'Med ball', 'catchplay': 'Catch play', 'mound': 'Pre-bullpen mound work', 'pt': 'Physical therapy'}
ACTIONS = ('add', 'replace', 'remove')
MAX_TEXT = 6000
_client = None

TOOL = {
    "name": "proposed_changes",
    "description": "Return the changes the coach asked for, in the order they were said.",
    "input_schema": {"type": "object", "properties": {
        "items": {"type": "array", "items": {"type": "object", "properties": {
            "type": {"type": "string", "enum": ["focus", "drill", "see", "thought"],
                     "description": "focus = something this player is working on; drill = add / replace / remove a drill; see = what the coach observes or thinks about THIS player; thought = an idea about players in general"},
            "slot": {"type": "string", "enum": ["main", "support"], "description": "focus only: main if it is the big one, support if secondary"},
            "coach": {"type": "string", "description": "focus only: the focus in the coach's words, under 12 words"},
            "goal": {"type": "string", "description": "focus only: the same focus written TO the player as something to do, 3 to 7 words, positive, no jargon"},
            "why": {"type": "string", "description": "focus: one plain sentence to the player on why it helps, only from what the coach said. drill: one plain sentence to the player on why this drill, only if the coach said or clearly implied it. Otherwise empty"},
            "cue": {"type": "string", "description": "focus only: one thing for the player to think about, ONLY if the coach gave a feel or cue. Otherwise empty"},
            "action": {"type": "string", "enum": list(ACTIONS), "description": "drill only"},
            "group": {"type": "string", "enum": list(GROUPS), "description": "drill only: which list it belongs to"},
            "name": {"type": "string", "description": "drill only: the drill to add, the new drill in a replacement, or the drill to remove. Use the exact library or current-list name when it is clearly the same drill"},
            "replaces": {"type": "string", "description": "drill with action replace: the exact current-list name coming out"},
            "tiers": {"type": "array", "items": {"type": "string"}, "description": "drill only: tiers the coach named, exactly as in the tier list. Empty if none or unclear"},
            "all_tiers": {"type": "boolean", "description": "drill only: true if the coach said every day / all tiers"},
            "tier_said": {"type": "string", "description": "drill only: the coach's words for the day when they do not match one tier exactly, e.g. 'medium days'. Otherwise empty"},
            "sets": {"type": "string", "description": "digits, only if said"},
            "reps": {"type": "string", "description": "digits, only if said"},
            "weight": {"type": "string", "description": "e.g. '4 oz' or '6 lb', only if said"},
            "distance": {"type": "string", "description": "catch play only, only if said"},
            "text": {"type": "string", "description": "see / thought only: one or two sentences in the coach's words"},
        }, "required": ["type"]}},
        "not_handled": {"type": "array", "items": {"type": "string"},
                        "description": "Requests that are not one of the types above, each under 12 words: throw counts, intensity, bullpens, program length, strength work, scheduling, messages"},
    }, "required": ["items", "not_handled"]},
}

_WORDS = {w: i for i, w in enumerate("zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen twenty".split())}
_WORDS.update({'thirty': 30, 'forty': 40, 'fifty': 50, 'sixty': 60, 'ninety': 90, 'couple': 2, 'pair': 2, 'single': 1, 'once': 1, 'twice': 2, 'dozen': 12})


def spoken_numbers(text):
    """Every number the coach said, as digits or as words."""
    t = (text or '').lower()
    out = {float(n) for n in re.findall(r'\d+(?:\.\d+)?', t)}
    out |= {float(_WORDS[w]) for w in re.findall(r'[a-z]+', t) if w in _WORDS}
    return out


def _norm(s):
    return re.sub(r'[^a-z0-9]+', ' ', str(s or '').lower()).strip()


def _txt(v, n):
    return re.sub(r'\s+', ' ', str(v or '')).strip()[:n]


def _said(v, nums):
    """Keep a dosage only if every number in it was actually said."""
    v = _txt(v, 20)
    found = [float(n) for n in re.findall(r'\d+(?:\.\d+)?', v)]
    return v if found and all(n in nums for n in found) else ''


def _canon(name, names):
    k = _norm(name)
    return next((n for n in names if _norm(n) == k), None)


def clean(raw, text, tiers, current, library):
    nums, items = spoken_numbers(text), []
    for it in (raw.get('items') or [])[:20]:
        kind = it.get('type')
        if kind in ('see', 'thought'):
            t = _txt(it.get('text'), 600)
            if t:
                items.append({'type': kind, 'text': t})
        elif kind == 'focus':
            coach = _txt(it.get('coach'), 120)
            if coach:
                items.append({'type': 'focus', 'slot': 'support' if it.get('slot') == 'support' else 'main', 'coach': coach,
                              'goal': _txt(it.get('goal'), 80), 'why': _txt(it.get('why'), 240), 'cue': _txt(it.get('cue'), 120)})
        elif kind == 'drill':
            g, act, name = it.get('group'), it.get('action'), _txt(it.get('name'), 80)
            if g not in GROUPS or act not in ACTIONS or not name:
                continue
            on_list = [d for arr in (current.get(g) or {}).values() for d in (arr or [])]
            lib = list(library.get(g) or [])
            known = _canon(name, lib) or _canon(name, on_list)
            old = _txt(it.get('replaces'), 80)
            items.append({
                'type': 'drill', 'action': act, 'group': g, 'name': known or name, 'is_new': act != 'remove' and _canon(name, lib) is None,
                'replaces': (_canon(old, on_list) or old) if act == 'replace' else '',
                'tiers': [t for t in tiers if t in (it.get('tiers') or [])], 'all_tiers': bool(it.get('all_tiers')), 'tier_said': _txt(it.get('tier_said'), 40),
                'sets': _said(it.get('sets'), nums), 'reps': _said(it.get('reps'), nums), 'weight': _said(it.get('weight'), nums),
                'distance': _said(it.get('distance'), nums), 'why': _txt(it.get('why'), 240)})
    return {'items': items, 'not_handled': [x for x in (_txt(n, 120) for n in (raw.get('not_handled') or [])[:8]) if x]}


def build_prompt(text, first, tiers, current, focuses, library):
    cur = '\n'.join(f"- {GROUPS[g]} [{g}]: " + ('; '.join(f"{t}: {', '.join(d)}" for t, d in (current.get(g) or {}).items() if d) or '(none)') for g in GROUPS)
    lib = '\n'.join(f"- [{g}]: " + (', '.join((library.get(g) or [])[:400]) or '(empty)') for g in GROUPS)
    return f"""A pitching coach dictated the note below about a player. List the changes it asks for, so the coach can approve each one.

Rules
- Only what the coach said. Never add a drill, a number, a cue or advice of your own. Leave a field empty when it was not said.
- Speech-to-text mishears words. Read "plows", "plies" or "pliers" as "plyos", and fix drill names that clearly mean one on the lists.
- "Swap", "instead of" and "replace X with Y" are ONE item with action replace, not a remove plus an add.
- A drill said without a list: use the list it is already on, or the group it is named with ("a new plyo" = plyo, "in catch play" = catchplay).
- If a drill is not on any list, keep the coach's name for it in a few plain words, capitalised like a title.
- Name a tier only if the coach said it or an exact shorthand of it. "Medium day", "lighter day" and similar go in tier_said, not tiers.
- One focus is main at most. "He tends to…" and "I think he…" are see. An idea about a type of player ("all these long, lax guys…") is thought.
- Write goal, why and cue to the player: plain, short, respectful, no exclamation marks. Suggestions use "consider"; no "always" or "never".
- Requests about throw counts, intensity, bullpens, program length, strength work or scheduling go in not_handled.

Player: {first or 'the player'}
Tiers: {', '.join(tiers)}
Current focuses: {'; '.join(focuses) or '(none)'}
Current drills by tier:
{cur}
Drill library:
{lib}

Coach said:
\"\"\"{text}\"\"\""""


def ask_model(prompt):
    global _client
    if _client is None:
        from anthropic import Anthropic
        _client = Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"])
    resp = _client.messages.create(model=MODEL, max_tokens=2500, tools=[TOOL], tool_choice={"type": "tool", "name": TOOL["name"]},
                                   messages=[{"role": "user", "content": prompt}], extra_body={"temperature": 0})
    for b in resp.content:
        if getattr(b, "type", None) == "tool_use" and b.name == TOOL["name"]:
            return b.input
    raise RuntimeError("no answer from the helper")


def _lists(v):
    """{key: [names]} with everything forced to short strings."""
    return {str(k)[:40]: [_txt(x, 80) for x in (arr or []) if x][:400] for k, arr in (v or {}).items()} if isinstance(v, dict) else {}


@router.post('/parse')
def parse(body: dict = Body(...)):
    text = str(body.get('text') or '').strip()[:MAX_TEXT]
    if len(text) < 4:
        return JSONResponse({'error': 'Say or type something first.'}, status_code=400)
    try:
        tiers = [_txt(t, 40) for t in (body.get('tiers') or [])][:20]
        cur = body.get('current') if isinstance(body.get('current'), dict) else {}
        current = {g: _lists(cur.get(g)) for g in GROUPS}
        library = _lists(body.get('library'))
        focuses = [_txt(f, 120) for f in (body.get('focuses') or [])][:6]
        raw = ask_model(build_prompt(text, _txt(body.get('athlete_first'), 40), tiers, current, focuses, library))
        return clean(raw, text, tiers, current, library)
    except KeyError:
        return JSONResponse({'error': 'The writing helper is not set up on the server yet.'}, status_code=503)
    except Exception:
        traceback.print_exc()
        return JSONResponse({'error': 'Could not read that just now. Your words are still here; try again in a moment.'}, status_code=502)
