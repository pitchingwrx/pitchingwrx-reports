"""Stuff+ for the pitch-design reports: score every pitch with the internal model, then average by OUR pitch labels
(after the report's relabelling rules), so a slider TruMedia tagged FC is scored and reported as a slider."""
import re

MIN_N = 20


def _family_code(t, original):
    from stuff_plus.score import TRUMEDIA_PITCH_FAMILY as FAM
    if t in FAM:
        return t
    base = re.sub(r'\d+$', '', t)
    return base if base in FAM else original


def stuff_by_type(records, out, throws):
    """records: the DB rows the report was built from (need uniq_pitch_id + the model's columns).
    Returns {type: {'n': int, 'stuff': float}} or {} when the model is not available."""
    import pandas as pd
    from stuff_plus.score import ModelBundle, map_trumedia_columns, _score_mapped, shrink_to_prior
    ours = {q['uid']: q['t'] for a in out['PA'] for q in a['p']}
    df = pd.DataFrame(records)
    if df.empty or 'uniq_pitch_id' not in df.columns:
        return {}
    df = df[df['uniq_pitch_id'].astype(str).isin(ours)].copy()
    df['our_t'] = df['uniq_pitch_id'].astype(str).map(ours)
    df['pitch_type'] = [_family_code(t, o) for t, o in zip(df['our_t'], df['pitch_type'])]
    try:
        bundle = ModelBundle.get()
    except FileNotFoundError:
        return {}
    per_pitch, _ = _score_mapped(map_trumedia_columns(df, throws), bundle)
    if per_pitch is None or len(per_pitch) == 0:
        return {}
    per_pitch = per_pitch.join(df[['our_t']], how='left')
    res = {}
    for t, grp in per_pitch.groupby('our_t'):
        if len(grp) < MIN_N:
            continue
        res[t] = dict(n=int(len(grp)), stuff=round(float(shrink_to_prior(grp['stuff_plus_raw'].mean(), len(grp), 100.0)), 0))
    return res
