"""Golden test: the service engine must reproduce the local pitch_design outputs exactly.

    python -m pitch_design.tests.golden C:/Users/alexm/pitchingwrx_app/pitch_design jobe michael
Reads <dir>/pitchers/<slug>/raw.csv + meta.json (never committed: real player data stays local).
"""
import json, pathlib, sys
from pitch_design import engine


def norm(x):
    return json.loads(json.dumps(x, ensure_ascii=False))


def run(base, slug):
    d = pathlib.Path(base) / 'pitchers' / slug
    meta = json.loads((d / 'meta.json').read_text(encoding='utf-8'))
    rows = engine.rows_from_csv((d / 'raw.csv').read_text(encoding='utf-8'))
    out = engine.compute(meta, rows)
    bad = 0
    for k in ('data', 'counts', 'shapes', 'follow'):
        want = json.loads((d / f'{k}.json').read_text(encoding='utf-8'))
        got = norm(out[k])
        same = got == want
        bad += not same
        print(f'{slug:8s} {k:7s} {"OK" if same else "DIFF"}')
        if not same:
            for kk in sorted(set(want) | set(got), key=str):
                if want.get(kk) != got.get(kk):
                    print('    first differing key:', kk); break
    return bad


if __name__ == '__main__':
    base, slugs = sys.argv[1], sys.argv[2:]
    sys.exit(sum(run(base, s) for s in slugs))
