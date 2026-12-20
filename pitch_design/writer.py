"""Wording help for the pitch-design report editor (Claude, via the service's own ANTHROPIC_API_KEY).

reword(finding)            -> {'title', 'text'}  same facts and numbers, reads like a coach wrote it
notes_to_bullets(spoken)   -> ['...', ...]       a coach's dictated / typed thoughts as short bullets, in their words

Guardrail: a rewrite may only contain numbers that were already in the text it rewrites (for notes: numbers the coach
said). Anything else is retried once, then refused, so a number can never be invented on the way to print.
"""
import json, os

from .textgen import nums_in

MODEL = "claude-sonnet-4-5-20250929"          # same model id as the live nutrition scan (verified working there)
_client = None

STYLE = """House style for PitchingWRX pitch reports (athletes and coaches read these):
- Plain, direct sentences a pitching coach would say. Short. Numbers carry the point.
- Facts are stated directly. Strengths are stated directly ("The sinker is his top run-saver.").
- Only suggestions or changes use "consider" (e.g. "Consider more of the curveball vs RHH."). Never absolutes like "never", "always", "double it", "must".
- Do not sound like software: no "notably", "it's worth noting", "interestingly", "key takeaway", "in summary", "this suggests", "overall", no exclamation marks, no em-dash flourishes, no hype words (elite, dominant, filthy, nasty).
- Keep baseball shorthand as written: 4S, SI, SL, CT, CB, CH, wOBA, RV/100, IVB, HB, RHH, LHH, whiff, chase, CSW.
- Never add, drop, round or change a number. Use exactly the numbers given, and no others."""


def _get_client():
    global _client
    if _client is None:
        from anthropic import Anthropic
        _client = Anthropic(api_key=os.environ["ANTHROPIC_API_KEY"])
    return _client


def _call(tool, prompt, max_tokens=600):
    resp = _get_client().messages.create(
        model=MODEL, max_tokens=max_tokens, tools=[tool], tool_choice={"type": "tool", "name": tool["name"]},
        messages=[{"role": "user", "content": prompt}],
        extra_body={"temperature": 0.4},
    )
    for block in resp.content:
        if getattr(block, "type", None) == "tool_use" and block.name == tool["name"]:
            return block.input
    raise RuntimeError("no answer from the writer")


def extra_numbers(new_text, allowed):
    allowed = set(round(v, 3) for v in allowed)
    return sorted(v for v in nums_in(new_text) if v not in allowed)


REWORD_TOOL = {
    "name": "rewrite_finding",
    "description": "Return the rewritten finding.",
    "input_schema": {"type": "object", "properties": {
        "title": {"type": "string", "description": "Short bold lead-in sentence, or empty if the original had none."},
        "text": {"type": "string", "description": "The sentence(s) after the lead-in."}}, "required": ["title", "text"]},
}


def reword(title, text, kind='fact', note=''):
    """Rewrite one finding so it sounds human. Raises ValueError if the model keeps changing numbers."""
    allowed = nums_in((title or '') + ' ' + (text or ''))
    ask = ("Rewrite this pitch-report finding so it reads like a coach wrote it, following the house style.\n"
           f"{STYLE}\n\nKind: {'a data-based suggestion (may use consider)' if kind == 'suggestion' else 'a plan note inside a bullpen script (keep it very short)' if kind == 'plan' else 'a statement of fact from the data (no advice words)'}\n"
           f"{('Coach request: ' + note.strip()[:300] + chr(10)) if note else ''}"
           f"Lead-in: {title or '(none)'}\nText: {text}\n\nKeep it about the same length or shorter. Same facts, same numbers.")
    for attempt in range(2):
        out = _call(REWORD_TOOL, ask if attempt == 0 else ask + "\n\nYour last version changed or added a number. Use ONLY these numbers, exactly as written: "
                    + ', '.join(sorted({str(v) for v in allowed})))
        nt, nx = (out.get('title') or '').strip(), (out.get('text') or '').strip()
        if not title:
            nt = ''
        if nx and not extra_numbers(nt + ' ' + nx, allowed):
            return dict(title=nt or None, text=nx)
    raise ValueError("The rewrite kept changing numbers, so the original wording was kept.")


BULLETS_TOOL = {
    "name": "coach_bullets",
    "description": "Return the coach's notes as bullets.",
    "input_schema": {"type": "object", "properties": {
        "bullets": {"type": "array", "items": {"type": "string"}, "description": "2-6 short bullets"}}, "required": ["bullets"]},
}


def notes_to_bullets(spoken, page_title='', athlete_first=''):
    """A coach's typed or dictated thoughts -> short bullets in the coach's own voice (first person is fine)."""
    spoken = (spoken or '').strip()[:6000]
    if not spoken:
        return []
    allowed = nums_in(spoken)
    ask = ("A pitching coach dictated or typed these thoughts for a player's pitch report"
           f"{' (page: ' + page_title + ')' if page_title else ''}. Turn them into 2-6 short bullet points for the 'Coach's notes' box.\n"
           "Rules: keep the coach's meaning and voice; it is the coach talking to the player or about him, so use the coach's words where you can. "
           "Drop filler (um, like, you know) and repeated thoughts. Do not add advice, numbers, drills or facts the coach did not say. "
           "One idea per bullet, no bullet over 25 words, no bullet symbols.\n"
           f"{STYLE.split(chr(10), 1)[1]}\n\n"
           f"{('Player first name: ' + athlete_first + chr(10)) if athlete_first else ''}Coach said:\n\"\"\"{spoken}\"\"\"")
    for attempt in range(2):
        out = _call(BULLETS_TOOL, ask if attempt == 0 else ask + "\n\nDo not include any number the coach did not say.", max_tokens=800)
        bl = [b.strip().lstrip('-•* ').strip() for b in out.get('bullets', []) if b and b.strip()]
        if bl and not any(extra_numbers(b, allowed) for b in bl):
            return bl[:6]
    raise ValueError("Could not turn those notes into bullets without changing what was said. Type them in instead.")
