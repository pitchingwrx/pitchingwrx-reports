from fastapi import FastAPI, UploadFile, File, Form, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, JSONResponse, Response
import tempfile, os, io, traceback
import pandas as pd
from auth import require_user, require_staff, require_pitcher_access, limit_scans

# Every route below needs a logged-in PitchingWRX user (see auth.py); /health stays open for the host's health check. The interactive API
# docs are turned off so the endpoint list is not published to the whole internet.
app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)


# The app's existing error handling reads {"error": ...}; make login/permission refusals use that same shape (and keep "detail").
from starlette.exceptions import HTTPException as _StarletteHTTPException

@app.exception_handler(_StarletteHTTPException)
async def _http_error(request, exc):
    return JSONResponse({"error": exc.detail, "detail": exc.detail}, status_code=exc.status_code, headers=getattr(exc, "headers", None))

# Lets pitchingwrx.html's Report Generator quick actions (and the Nutrition scan button) call
# /ingest, /games, /generate, and /nutrition/scan directly from the browser -- without this,
# those fetch() calls are blocked by CORS before they ever reach this service. Real bug found
# 2026-09-29: only the raw Railway URL was listed, so once app.pitchingwrx.com went live as a
# custom domain for pitchingwrx_app, every one of these calls silently broke for anyone loading
# the app from that domain -- the browser blocks it before the request is even sent, so curl
# testing this service directly (curl doesn't enforce CORS at all) shows nothing wrong.
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://pitchingwrxapp-production.up.railway.app",
        "https://app.pitchingwrx.com",
    ],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)

# Pitch Design Report generator (in-app editor): setup / build / reword / notes_to_bullets / pdf, staff only.
from pitch_design.api import router as pitch_design_router
app.include_router(pitch_design_router)
# Coach Talk: a dictated note about a player -> proposed changes for the coach to approve, staff only.
from coach_talk import router as coach_talk_router
app.include_router(coach_talk_router)

@app.get("/health")
def health():
    return {"status": "ok"}

@app.post("/ingest", dependencies=[Depends(require_staff)])
async def ingest(file: UploadFile = File(...)):
    tmp_path = None
    try:
        contents = await file.read()
        # Preserve the real uploaded extension -- hardcoding .xlsx here meant a genuine CSV
        # upload always failed downstream (pd.read_excel can't parse CSV bytes at all: "Excel
        # file format cannot be determined"), forcing anyone uploading a CSV export to first
        # resave it as .xlsx in Excel -- which is exactly the action that silently corrupts
        # the count column (see pwrx_db.py's _fix_count()).
        suffix = os.path.splitext(file.filename or '')[1] or '.xlsx'
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            tmp.write(contents)
            tmp_path = tmp.name

        from pwrx_db import ingest_xlsx
        result = ingest_xlsx(tmp_path, verbose=False)

        return {
            "status": "success",
            "inserted": int(result["inserted"]),
            "skipped":  int(result["skipped"]),
            "flagged":  int(result["flagged"]),
            "warnings": result["warnings"],
            "summary":  result["summary"]
        }

    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)
    finally:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)


@app.get("/roster", dependencies=[Depends(require_staff)])
def roster():
    try:
        from pwrx_db import get_conn
        conn = get_conn()
        df = pd.read_sql(
            """
            SELECT
                pitcher_name,
                COUNT(DISTINCT game_date) AS games,
                COUNT(*) AS pitches,
                MIN(game_date) AS first_game,
                MAX(game_date) AS last_game
            FROM pitches
            GROUP BY pitcher_name
            ORDER BY pitcher_name
            """,
            conn
        )
        conn.close()
        result = []
        for _, row in df.iterrows():
            result.append({
                "player": row['pitcher_name'],
                "games": int(row['games']),
                "pitches": int(row['pitches']),
                "first_game": str(row['first_game']),
                "last_game": str(row['last_game'])
            })
        return {"roster": result}
    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/player_games", dependencies=[Depends(require_staff)])
def player_games(player: str):
    try:
        from pwrx_db import get_conn
        conn = get_conn()
        df = pd.read_sql(
            """
            SELECT
                game_date,
                opponent,
                level,
                team,
                COUNT(*) AS pitches
            FROM pitches
            WHERE pitcher_name = %s
            GROUP BY game_date, opponent, level, team
            ORDER BY game_date DESC
            """,
            conn, params=[player]
        )
        conn.close()
        games = []
        for _, row in df.iterrows():
            date_str = str(row['game_date'])
            label = pd.to_datetime(date_str).strftime('%b %d, %Y')
            if row.get('opponent'):
                label += f" vs {row['opponent']}"
            if row.get('level'):
                label += f" ({row['level']})"
            label += f" - {int(row['pitches'])} pitches"
            games.append({"date": date_str, "label": label})
        return {"games": games}
    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/pitches/games", dependencies=[Depends(require_pitcher_access)])
def pitches_games(pitcher_id: int = None, pitcher_name: str = None):
    """Distinct game list for one pitcher, by MLB Stats API id (rostered pro athletes) or
    by name (Trackman-uploaded amateur/remote athletes, who have no mlbPlayerId).
    Replaces pitchingwrx.html's direct sbReports.from('pitches') reads (fetchPitcherGames/
    fetchPitcherGamesByName) -- that Supabase project's anon key was hardcoded in the public
    HTML, so this connects via the trusted DATABASE_URL instead, same as /roster above."""
    if not pitcher_id and not pitcher_name:
        return JSONResponse({"error": "pitcher_id or pitcher_name required"}, status_code=400)
    try:
        from pwrx_db import get_conn
        conn = get_conn()
        if pitcher_id:
            df = pd.read_sql(
                "SELECT DISTINCT ON (game_date) game_date, opponent, team, level FROM pitches "
                "WHERE pitcher_id = %s ORDER BY game_date DESC, id ASC",
                conn, params=[pitcher_id]
            )
        else:
            df = pd.read_sql(
                "SELECT DISTINCT ON (game_date) game_date, opponent, team, level FROM pitches "
                "WHERE pitcher_name = %s ORDER BY game_date DESC, id ASC",
                conn, params=[pitcher_name]
            )
        conn.close()
        df['game_date'] = df['game_date'].astype(str)
        return {"games": df.to_dict(orient='records')}
    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/pitches/season", dependencies=[Depends(require_pitcher_access)])
def pitches_season(pitcher_id: int = None, pitcher_name: str = None, through_date: str = None, from_date: str = None):
    """Full per-pitch rows for a date range -- feeds the client's existing
    aggregateArsenal()/buildArsenalRows() report-building math unchanged. Replaces
    fetchPitcherSeasonPitches/fetchPitcherSeasonPitchesByName's direct Supabase reads.
    Nullable INTEGER columns come back from psycopg2/pandas as float64+NaN the moment any
    row in the result has a NULL there (e.g. is_whiff is only set on swings) -- cast back to
    pandas' nullable Int64 so they serialize as real ints/null instead of "5.0". Serialized via
    pandas' own to_json (not Starlette's JSONResponse/stdlib json), which correctly turns NaN
    into JSON null instead of the invalid bare `NaN` token stdlib json would otherwise emit --
    that would have broken every report touching a pitch with any missing numeric field."""
    if not pitcher_id and not pitcher_name:
        return JSONResponse({"error": "pitcher_id or pitcher_name required"}, status_code=400)
    if not through_date:
        return JSONResponse({"error": "through_date required"}, status_code=400)
    try:
        from pwrx_db import get_conn
        conn = get_conn()
        clauses, params = [], []
        if pitcher_id:
            clauses.append("pitcher_id = %s"); params.append(pitcher_id)
        else:
            clauses.append("pitcher_name = %s"); params.append(pitcher_name)
        clauses.append("game_date <= %s"); params.append(through_date)
        if from_date:
            clauses.append("game_date >= %s"); params.append(from_date)
        df = pd.read_sql(
            f"SELECT * FROM pitches WHERE {' AND '.join(clauses)} ORDER BY id ASC",
            conn, params=params
        )
        conn.close()
        df['game_date'] = df['game_date'].astype(str)
        int_cols = ['id','pitcher_id','pitch_num','outs','is_swing','is_whiff','is_called_strike','is_strike']
        for col in int_cols:
            if col in df.columns:
                df[col] = df[col].astype('Int64')
        body = df.to_json(orient='records')
        return Response(content=f'{{"pitches":{body}}}', media_type='application/json')
    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/games", dependencies=[Depends(require_staff)])
async def list_games(file: UploadFile = File(...)):
    try:
        contents = await file.read()
        # Preserve the real uploaded extension -- hardcoding .xlsx here meant a genuine CSV
        # upload always failed downstream (pd.read_excel can't parse CSV bytes at all: "Excel
        # file format cannot be determined"), forcing anyone uploading a CSV export to first
        # resave it as .xlsx in Excel -- which is exactly the action that silently corrupts
        # the count column (see pwrx_db.py's _fix_count()).
        suffix = os.path.splitext(file.filename or '')[1] or '.xlsx'
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            tmp.write(contents)
            tmp_path = tmp.name
        df = pd.read_csv(tmp_path) if suffix == '.csv' else pd.read_excel(tmp_path)
        os.unlink(tmp_path)

        if 'gameDate' not in df.columns:
            return JSONResponse({"error": "No gameDate column found"}, status_code=400)

        df['gameDate'] = pd.to_datetime(df['gameDate'])
        name_col = next((c for c in ['fullName','pitcher','pitcherName','Pitcher'] if c in df.columns), None)

        result = []
        group_cols = [name_col, 'gameDate'] if name_col else ['gameDate']
        for key, group in df.groupby(group_cols):
            player, game_date = key if name_col else ('Unknown', key)
            date_str = pd.Timestamp(game_date).strftime('%Y-%m-%d')
            label = pd.Timestamp(game_date).strftime('%b %d, %Y')
            if 'opponent' in df.columns:
                label += f" vs {group['opponent'].iloc[0]}"
            if 'level' in df.columns:
                label += f" ({group['level'].iloc[0]})"
            label += f" - {len(group)} pitches"
            result.append({"player": str(player), "date": date_str, "label": label})

        result.sort(key=lambda x: (x['player'], x['date']))
        return {"games": result}

    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/generate", dependencies=[Depends(require_staff)])
async def generate(
    file: UploadFile = File(...),
    game_date: str = Form(None),
    player_name: str = Form(None)
):
    tmp_xlsx = None
    tmp_pdf = None
    try:
        contents = await file.read()
        # Preserve the real uploaded extension -- hardcoding .xlsx here meant a genuine CSV
        # upload always failed downstream (pd.read_excel can't parse CSV bytes at all: "Excel
        # file format cannot be determined"), forcing anyone uploading a CSV export to first
        # resave it as .xlsx in Excel -- which is exactly the action that silently corrupts
        # the count column (see pwrx_db.py's _fix_count()).
        suffix = os.path.splitext(file.filename or '')[1] or '.xlsx'
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            tmp.write(contents)
            tmp_xlsx = tmp.name

        from generate_report import build_report

        out = tempfile.NamedTemporaryFile(delete=False, suffix='.pdf')
        out.close()
        tmp_pdf = out.name

        logo_path = os.path.join(os.path.dirname(__file__), 'pwrx_logo.png')

        build_report(
            data_path=tmp_xlsx,
            logo_path=logo_path,
            output_path=tmp_pdf,
            db_path=None,
            game_date=game_date,
            player_name=player_name
        )

        with open(tmp_pdf, 'rb') as f:
            pdf_bytes = f.read()

        return StreamingResponse(
            io.BytesIO(pdf_bytes),
            media_type='application/pdf',
            headers={'Content-Disposition': 'attachment; filename="report.pdf"'}
        )
    except Exception as e:
        traceback.print_exc()
        raise
    finally:
        if tmp_xlsx and os.path.exists(tmp_xlsx):
            os.unlink(tmp_xlsx)
        if tmp_pdf and os.path.exists(tmp_pdf):
            os.unlink(tmp_pdf)


@app.get("/stuff_plus/score", dependencies=[Depends(require_staff)])
def stuff_plus_score_internal(pitcher_name: str, pitcher_throws: str):
    """Scores a pitcher already in the `pitches` table (populated via the
    existing /ingest flow) against the internally-trained MLB Stuff+ model.
    Only ever returns the resulting score, never anything about the model
    itself -- see the plan's licensing section for why that boundary matters."""
    try:
        from stuff_plus.score import score_internal_pitcher
        summary = score_internal_pitcher(pitcher_name, pitcher_throws)
        if not summary:
            return JSONResponse({"error": f"No pitches found for {pitcher_name}"}, status_code=404)
        return {"pitcher_name": pitcher_name, "pitch_types": summary}
    except FileNotFoundError:
        return JSONResponse({"error": "Model not trained/deployed yet -- see stuff_plus/train.py"}, status_code=503)
    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)


@app.post("/stuff_plus/score_upload", dependencies=[Depends(require_staff)])
async def stuff_plus_score_upload(file: UploadFile = File(...), pitcher_throws: str = Form(...)):
    """Scores a directly-uploaded pitch file (TruMedia canonical column shape)
    against the model -- the path a future "bring your own pitcher data"
    licensed feature would call. The model itself never leaves this service;
    only the score does."""
    tmp_path = None
    try:
        contents = await file.read()
        suffix = os.path.splitext(file.filename or '')[1] or '.xlsx'
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            tmp.write(contents)
            tmp_path = tmp.name
        df_raw = pd.read_csv(tmp_path) if suffix == '.csv' else pd.read_excel(tmp_path)

        from stuff_plus.score import score_uploaded_pitches
        summary = score_uploaded_pitches(df_raw, pitcher_throws)
        if not summary:
            return JSONResponse({"error": "No scoreable pitches found in the uploaded file"}, status_code=400)
        return {"pitch_types": summary}
    except FileNotFoundError:
        return JSONResponse({"error": "Model not trained/deployed yet -- see stuff_plus/train.py"}, status_code=503)
    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)
    finally:
        if tmp_path and os.path.exists(tmp_path):
            os.unlink(tmp_path)


@app.post("/generate_from_db", dependencies=[Depends(require_staff)])
async def generate_from_db(
    player_name: str = Form(...),
    game_date: str = Form(...)
):
    tmp_pdf = None
    try:
        from generate_report import build_report_from_db

        out = tempfile.NamedTemporaryFile(delete=False, suffix='.pdf')
        out.close()
        tmp_pdf = out.name

        logo_path = os.path.join(os.path.dirname(__file__), 'pwrx_logo.png')

        build_report_from_db(
            player_name=player_name,
            game_date=game_date,
            logo_path=logo_path,
            output_path=tmp_pdf
        )

        with open(tmp_pdf, 'rb') as f:
            pdf_bytes = f.read()

        safe_name = player_name.replace(' ', '_')
        return StreamingResponse(
            io.BytesIO(pdf_bytes),
            media_type='application/pdf',
            headers={'Content-Disposition': f'attachment; filename="{safe_name}_{game_date}.pdf"'}
        )
    except Exception as e:
        traceback.print_exc()
        raise
    finally:
        if tmp_pdf and os.path.exists(tmp_pdf):
            os.unlink(tmp_pdf)


@app.post("/nutrition/scan")
async def nutrition_scan(file: UploadFile = File(...), context: str = Form(None), mode: str = Form(None), principal=Depends(require_user)):
    """One endpoint for the app's 3-option 'Scan' chooser (Label / Home-Cooked Meal /
    Restaurant) -- handles a printed Nutrition Facts label (exact read), a home-cooked plate
    (visual estimate), or a restaurant meal (visual estimate, or a real menu-item match if the
    venue is recognizable); the model still decides which case actually fits, mode just steers
    its expectation. See nutrition_scan.py's _MODE_HINTS/_CONTEXT_ADDENDUM. mode is which
    chooser option was picked ('label'|'home'|'restaurant'); context is the restaurant name
    typed for the 'restaurant' option. Same IP/data boundary as /stuff_plus/score_upload -- the
    request only ever carries a photo the athlete took themselves, and the response is only
    ever the extracted/estimated numbers, never the model or the raw image."""
    limit_scans(principal)
    try:
        contents = await file.read()
        from nutrition_scan import scan_nutrition_photo
        result = scan_nutrition_photo(contents, context=context, mode=mode)
        if not result:
            return JSONResponse(
                {"error": "Could not identify a nutrition label or food in that photo. If scanning a label, try getting closer so it fills more of the frame -- otherwise enter it manually."},
                status_code=422
            )
        return result
    except KeyError:
        # ANTHROPIC_API_KEY missing from this service's environment -- a config problem,
        # not a bad photo, so it gets its own status code rather than looking like a 500.
        return JSONResponse({"error": "Photo scanning isn't configured on this service yet."}, status_code=503)
    except Exception as e:
        traceback.print_exc()
        return JSONResponse({"error": str(e)}, status_code=500)
