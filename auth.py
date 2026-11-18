"""Request authentication for the reports API.

Every endpoint except /health requires a logged-in PitchingWRX user: the browser sends the user's Supabase access token
(Authorization: Bearer ...), which is checked against the MAIN app's Supabase project. Staff = any profile role other than
'athlete'. Athletes may only use the nutrition scan and read their own pitcher's data. Server-to-server callers (the Streamlit
tool) may send X-Service-Key matching the REPORTS_SERVICE_KEY environment variable instead.

The Supabase URL and anon key below are the same public values already in the app's page source (the anon key is not a secret;
it is the project's browser key). They can be overridden with MAIN_SUPABASE_URL / MAIN_SUPABASE_ANON_KEY.
Nothing fails open: if Supabase cannot be reached, the request is refused with 503.
"""
import os, json, time, hashlib, hmac, urllib.request, urllib.error, urllib.parse
from typing import Optional
from fastapi import Header, HTTPException

SUPABASE_URL = os.environ.get("MAIN_SUPABASE_URL", "https://mlyuswmcbhffgiciroum.supabase.co").rstrip("/")
SUPABASE_ANON = os.environ.get("MAIN_SUPABASE_ANON_KEY", "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6Im1seXVzd21jYmhmZmdpY2lyb3VtIiwicm9sZSI6ImFub24iLCJpYXQiOjE3Nzk1NTE4ODUsImV4cCI6MjA5NTEyNzg4NX0._nHjChI2qGSZM4KA4KNprNNQokJcp7CtBdEkpDzl1i8")
SERVICE_KEY = os.environ.get("REPORTS_SERVICE_KEY", "")
_TTL = 60                      # seconds a verified token is remembered (keeps a page of calls from re-checking each time)
_cache = {}                    # sha256(token) -> (expires_at, principal)


def _supabase_get(path, token):
    req = urllib.request.Request(SUPABASE_URL + path, headers={"apikey": SUPABASE_ANON, "Authorization": "Bearer " + token})
    with urllib.request.urlopen(req, timeout=6) as r:
        return json.loads(r.read().decode("utf-8"))


def _lookup(token):
    key = hashlib.sha256(token.encode("utf-8")).hexdigest()
    hit = _cache.get(key)
    now = time.time()
    if hit and hit[0] > now:
        return hit[1]
    try:
        user = _supabase_get("/auth/v1/user", token)
        uid = user.get("id")
        if not uid:
            raise HTTPException(status_code=401, detail="Sign in again.")
        prof = _supabase_get("/rest/v1/profiles?id=eq.%s&select=role,is_admin" % urllib.parse.quote(str(uid)), token)
    except urllib.error.HTTPError as e:
        if e.code in (400, 401, 403):
            raise HTTPException(status_code=401, detail="Sign in again.")
        raise HTTPException(status_code=503, detail="Could not verify your login right now. Try again in a moment.")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=503, detail="Could not verify your login right now. Try again in a moment.")
    if not prof:
        raise HTTPException(status_code=403, detail="This account has no PitchingWRX profile.")
    role = (prof[0].get("role") or "").lower()
    principal = {"id": str(uid), "role": role, "staff": role != "athlete", "token": token, "service": False}
    if len(_cache) > 2000:
        _cache.clear()
    _cache[key] = (now + _TTL, principal)
    return principal


def _principal(authorization, x_service_key):
    if SERVICE_KEY and x_service_key and hmac.compare_digest(x_service_key, SERVICE_KEY):
        return {"id": "service", "role": "service", "staff": True, "token": None, "service": True}
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Sign in required.")
    return _lookup(authorization[7:].strip())


def require_user(authorization: Optional[str] = Header(None), x_service_key: Optional[str] = Header(None)):
    """Any logged-in PitchingWRX user (athletes included)."""
    return _principal(authorization, x_service_key)


def require_staff(authorization: Optional[str] = Header(None), x_service_key: Optional[str] = Header(None)):
    """Coaches and admins only."""
    p = _principal(authorization, x_service_key)
    if not p["staff"]:
        raise HTTPException(status_code=403, detail="Coaches only.")
    return p


def _norm(s):
    return " ".join(str(s or "").lower().split())


def require_pitcher_access(pitcher_id: Optional[int] = None, pitcher_name: Optional[str] = None,
                           authorization: Optional[str] = Header(None), x_service_key: Optional[str] = Header(None)):
    """Staff may read any pitcher; an athlete only their own (matched on their athlete record's MLB id or name)."""
    p = _principal(authorization, x_service_key)
    if p["staff"]:
        return p
    uid = urllib.parse.quote(p["id"])
    try:
        rows = _supabase_get("/rest/v1/athletes?or=(id.eq.%s,athlete_user_id.eq.%s)&select=name,mlb_player_id" % (uid, uid), p["token"])
    except Exception:
        raise HTTPException(status_code=503, detail="Could not verify your login right now. Try again in a moment.")
    for r in rows or []:
        if pitcher_id and r.get("mlb_player_id") and int(r["mlb_player_id"]) == int(pitcher_id):
            return p
        if pitcher_name and _norm(r.get("name")) == _norm(pitcher_name):
            return p
    raise HTTPException(status_code=403, detail="You can only view your own pitching data.")


_scan_hits = {}   # user id -> [timestamps]; the nutrition scan costs real money per call


def limit_scans(p, per_hour=40):
    if p.get("service"):
        return
    now = time.time()
    hits = [t for t in _scan_hits.get(p["id"], []) if now - t < 3600]
    if len(hits) >= per_hour:
        raise HTTPException(status_code=429, detail="Too many photo scans this hour. Try again later.")
    hits.append(now)
    _scan_hits[p["id"]] = hits
