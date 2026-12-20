"""HTTP endpoints for the in-app Pitch Design Report generator (staff only; mounted in main.py).

POST /pitch_design/setup             pitcher + dates -> levels in the data, pitch tags, suggested labelling rules
POST /pitch_design/build             pitcher + dates + config (+ review state) -> findings + preview HTML per report
POST /pitch_design/reword            one finding -> same facts, reads like a coach wrote it
POST /pitch_design/notes_to_bullets  a coach's typed / dictated thoughts -> bullets
POST /pitch_design/pdf               same body as build + report key (+ page) -> PDF bytes (final text only)
"""
import traceback

import pandas as pd
from fastapi import APIRouter, Body, Depends
from fastapi.responses import JSONResponse, Response

from auth import require_staff
from . import engine, textgen, render, config, writer

router = APIRouter(prefix='/pitch_design', dependencies=[Depends(require_staff)])


def _err(msg, code=400):
    return JSONResponse({'error': msg}, status_code=code)


def _records(body):
    pid, pname, thru, frm = body.get('pitcher_id'), body.get('pitcher_name'), body.get('through_date'), body.get('from_date')
    if not pid and not pname:
        raise ValueError('pitcher_id or pitcher_name required')
    from pwrx_db import get_conn
    conn = get_conn()
    try:
        clauses, params = [], []
        if pid:
            clauses.append('pitcher_id = %s'); params.append(int(pid))
        else:
            clauses.append('pitcher_name = %s'); params.append(pname)
        if thru:
            clauses.append('game_date <= %s'); params.append(thru)
        if frm:
            clauses.append('game_date >= %s'); params.append(frm)
        df = pd.read_sql(f"SELECT * FROM pitches WHERE {' AND '.join(clauses)} ORDER BY id ASC", conn, params=params)
    finally:
        conn.close()
    df['game_date'] = df['game_date'].astype(str)
    return df.where(pd.notnull(df), None).to_dict('records')


def _meta(body, records):
    m = dict(body.get('config') or {})
    for k in ('name', 'throws'):
        if not m.get(k):
            raise ValueError(f'config.{k} required')
    m.setdefault('season', (body.get('through_date') or '')[:4] or str(max(r['game_date'] for r in records))[:4])
    m.setdefault('team', '')
    m.setdefault('level', records and max({r.get('level') for r in records}, key=lambda lv: sum(r.get('level') == lv for r in records)) or '')
    m.setdefault('role', 'SP')
    m.setdefault('reclass', [])
    m.setdefault('mistag_check', [])
    for k, v in (('min_seq2', 8), ('min_seq3', 5), ('min_twok', 6), ('min_region', 8)):
        m.setdefault(k, v)
    if m.get('compare') and not (m['compare'].get('date') and m['compare'].get('from') and m['compare'].get('to')):
        m.pop('compare')
    return m


def _build(body):
    records = _records(body)
    if not records:
        raise LookupError('No pitches found for that pitcher and date range.')
    meta = _meta(body, records)
    rows = engine.rows_from_db(records, level=meta.get('level') or None)
    if len(rows) < 100:
        raise LookupError(f'Only {len(rows)} pitches at {meta.get("level")}: too few for these reports.')
    out = engine.compute(meta, rows)
    stuff_note = None
    try:
        from .stuff import stuff_by_type
        sp = stuff_by_type([r for r in records if not meta.get('level') or r.get('level') == meta['level']], out, meta['throws'][0])
        if sp:
            out['data']['STUFF'] = sp
    except Exception as e:                      # the reports never depend on the model being up
        traceback.print_exc()
        stuff_note = f'Stuff+ unavailable ({type(e).__name__})'
    gen = textgen.generate(out)
    return out, gen, meta, stuff_note


@router.post('/setup')
def setup(body: dict = Body(...)):
    try:
        records = _records(body)
        if not records:
            return _err('No pitches found for that pitcher and date range.', 404)
        levels = {}
        for r in records:
            levels[r.get('level')] = levels.get(r.get('level'), 0) + 1
        level = body.get('level') or max(levels, key=levels.get)
        rows = engine.rows_from_db(records, level=level)
        throws = (body.get('throws') or 'R')[0]
        sug = config.suggest(rows, throws)
        dates = sorted({r['date'] for r in rows})
        return {'levels': levels, 'level': level, 'pitches': len(rows), 'games': len({r['game'] for r in rows}),
                'first': dates[0] if dates else None, 'last': dates[-1] if dates else None, **sug}
    except ValueError as e:
        return _err(str(e))
    except Exception as e:
        traceback.print_exc()
        return _err(str(e), 500)


@router.post('/build')
def build(body: dict = Body(...)):
    try:
        out, gen, meta, stuff_note = _build(body)
        state = body.get('state') or {}
        docs = render.render_all(out, gen, state, body.get('mode') or 'preview', keys=body.get('keys'))
        checks = render.orientation_problems(out, docs)
        D = out['data']
        pages = {k: render.REPORTS[k][2] for k in docs}
        return {'findings': gen['findings'], 'docs': docs, 'pages': pages, 'checks': checks, 'stuff_note': stuff_note,
                'summary': {'name': D['META']['name'], 'throws': meta['throws'], 'level': meta.get('level'), 'types': D['TYPES'],
                            'labels': D['LABEL'], 'names': D['NAME'], 'pitches': sum(len(a['p']) for a in out['PA']),
                            'games': len({a['date'] for a in out['PA']}), 'stuff': D.get('STUFF') or {}},
                'report_names': {k: render.REPORT_NAMES[k] for k in docs}}
    except (ValueError, LookupError) as e:
        return _err(str(e), 404 if isinstance(e, LookupError) else 400)
    except Exception as e:
        traceback.print_exc()
        return _err(str(e), 500)


@router.post('/reword')
def reword(body: dict = Body(...)):
    try:
        return writer.reword(body.get('title'), body.get('text') or '', body.get('kind') or 'fact', body.get('note') or '')
    except ValueError as e:
        return _err(str(e), 422)
    except KeyError as e:
        return _err('The writing helper is not set up on the server yet.', 503)
    except Exception as e:
        traceback.print_exc()
        return _err(str(e), 500)


@router.post('/notes_to_bullets')
def notes_to_bullets(body: dict = Body(...)):
    try:
        return {'bullets': writer.notes_to_bullets(body.get('text') or '', body.get('page_title') or '', body.get('athlete_first') or '')}
    except ValueError as e:
        return _err(str(e), 422)
    except KeyError as e:
        return _err('The writing helper is not set up on the server yet.', 503)
    except Exception as e:
        traceback.print_exc()
        return _err(str(e), 500)


def html_to_pdf(html):
    """Chromium print (same engine the reports were designed in). Raises RuntimeError if no browser is installed."""
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        raise RuntimeError('pdf_unavailable')
    with sync_playwright() as p:
        try:
            b = p.chromium.launch(args=['--no-sandbox'])
        except Exception:
            raise RuntimeError('pdf_unavailable')
        try:
            pg = b.new_page(viewport={'width': 816, 'height': 1056})
            pg.set_content(html, wait_until='load')
            pg.wait_for_timeout(150)
            return pg.pdf(prefer_css_page_size=True, print_background=True)
        finally:
            b.close()


@router.post('/pdf')
def pdf(body: dict = Body(...)):
    try:
        key = body.get('key')
        if key not in render.REPORTS:
            return _err('key must be one of ' + ', '.join(render.REPORTS))
        out, gen, meta, _ = _build(body)
        docs = render.render_all(out, gen, body.get('state') or {}, 'final', keys=[key])
        if key not in docs:
            return _err('That report is not available for this pitcher.', 404)
        probs = render.orientation_problems(out, docs)
        if probs:
            return _err('Chart check failed: ' + ' '.join(probs), 409)
        doc = docs[key]
        if body.get('page'):
            doc = render.page_doc(doc, int(body['page']))
        return Response(content=html_to_pdf(doc), media_type='application/pdf')
    except RuntimeError as e:
        if str(e) == 'pdf_unavailable':
            return _err('pdf_unavailable', 501)
        traceback.print_exc()
        return _err(str(e), 500)
    except (ValueError, LookupError) as e:
        return _err(str(e), 400)
    except Exception as e:
        traceback.print_exc()
        return _err(str(e), 500)
