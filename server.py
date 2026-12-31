from flask import Flask, request, jsonify, session, send_from_directory, send_file, make_response
from flask_cors import CORS
import hashlib
import os
import json
import time
from datetime import datetime, timedelta
from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import RealDictCursor
import urllib.request
import urllib.error
import urllib.parse
import threading

# Read once at startup. Two places used this name without it ever being defined,
# so both failed with "name 'ANTHROPIC_API_KEY' is not defined" the moment they
# were called — the notes questions and the QA rule-refinement helper.
ANTHROPIC_API_KEY = os.getenv('ANTHROPIC_API_KEY', '')

# Claude pricing, same figures the call scoring uses (dollars per million tokens)
CLAUDE_INPUT_COST_PER_M = 3.00
CLAUDE_OUTPUT_COST_PER_M = 15.00

# Claude reads a 200,000-token window — roughly 790,000 characters. The default
# below leaves plenty of headroom and keeps a question at a few cents; raise
# notes_char_budget in settings to read more per question, at more cost.
NOTES_CHAR_BUDGET_DEFAULT = 400_000     # ~100k tokens, ~$0.30 a question
MAX_NOTES_HARD = 8000                   # a sane ceiling on the database read

load_dotenv()

import re

def _rule_keywords(text):
    stopwords = {'the','a','an','to','of','in','on','at','before','after','must','should',
                 'agent','any','call','is','are','for','with','and','or','not','this','that'}
    words = re.findall(r'\b[a-z]{3,}\b', text.lower())
    return set(w for w in words if w not in stopwords)

def _rules_match(rule_text_a, rule_text_b, threshold=0.5):
    """True if two rule descriptions share enough keywords to be considered the same rule.
    Needed because Claude paraphrases/shortens rule text when scoring, so it rarely matches
    the original rule description verbatim."""
    kw_a = _rule_keywords(rule_text_a)
    kw_b = _rule_keywords(rule_text_b)
    if not kw_a or not kw_b:
        return False
    overlap = len(kw_a & kw_b)
    smaller = min(len(kw_a), len(kw_b))
    return (overlap / smaller) >= threshold if smaller else False

app = Flask(__name__, static_folder='.')
app.secret_key = os.getenv('SECRET_KEY', 'voiceguard-secret-2024-proclick-xK9mP2nQ')
app.config['SESSION_COOKIE_SECURE'] = False
app.config['SESSION_COOKIE_HTTPONLY'] = True
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'
app.config['SESSION_COOKIE_NAME'] = 'vg_session'
app.config['PERMANENT_SESSION_LIFETIME'] = 86400 * 30  # 30 days
app.config['SESSION_REFRESH_EACH_REQUEST'] = True

@app.before_request
def make_session_permanent():
    session.permanent = True
    try:
        from flask import g as _g
        _g._t0 = time.time()
    except Exception:
        pass
    if request.method == 'OPTIONS':
        return '', 204


# ─── Smaller downloads ───────────────────────────────────────────────────────
# Pages and data went out uncompressed: the portal page alone is ~880 KB and a
# long call list or customer record a few hundred more. Text squeezes to a
# fifth of its size or less, which matters most to the agents connecting from
# far away. Registered first so it runs last, after everything else has set
# the reply. Files (recordings, images) are left alone.
import gzip as _gzip
_GZ_TYPES = ('application/json', 'application/javascript', 'image/svg+xml')
_GZ_CACHE = {}


@app.after_request
def _compress(resp):
    try:
        if resp.direct_passthrough or resp.is_streamed or resp.status_code != 200:
            return resp
        if resp.headers.get('Content-Encoding'):
            return resp
        if 'gzip' not in (request.headers.get('Accept-Encoding') or '').lower():
            return resp
        # "?plain=1" sends the page uncompressed — to tell whether something on
        # one person's computer or network (an antivirus web shield, a filter,
        # a proxy) is mangling the compressed page into a "download" instead
        if request.args.get('plain'):
            return resp
        mt = resp.mimetype or ''
        if not (mt.startswith('text/') or mt in _GZ_TYPES):
            return resp
        data = resp.get_data()
        if len(data) < 1400:
            return resp
        tag = resp.headers.get('ETag')
        gz = _GZ_CACHE.get(tag) if tag else None
        if gz is None:
            gz = _gzip.compress(data, 6)
            if tag:
                if len(_GZ_CACHE) > 20:
                    _GZ_CACHE.clear()
                _GZ_CACHE[tag] = gz
        resp.set_data(gz)
        resp.headers['Content-Encoding'] = 'gzip'
        resp.headers['Content-Length'] = str(len(gz))
        vary = resp.headers.get('Vary')
        resp.headers['Vary'] = (vary + ', Accept-Encoding') if vary else 'Accept-Encoding'
    except Exception:
        pass
    return resp


# ─── How long requests take, so "it's slow" can be pinned to something ───────
import collections as _collections
import re as _re_speed
_SPEED = {'slow': _collections.deque(maxlen=200), 'paths': {}}


@app.after_request
def _time_request(resp):
    try:
        from flask import g as _g
        t0 = getattr(_g, '_t0', None)
        if t0 is not None:
            ms = int((time.time() - t0) * 1000)
            path = _re_speed.sub(r'/\d+', '/<n>', request.path)
            st = _SPEED['paths'].setdefault(path, {'count': 0, 'total_ms': 0, 'max_ms': 0})
            st['count'] += 1; st['total_ms'] += ms; st['max_ms'] = max(st['max_ms'], ms)
            if ms >= 2000:
                _SPEED['slow'].append({'at': datetime.utcnow().isoformat() + 'Z', 'path': path,
                                       'method': request.method, 'ms': ms, 'status': resp.status_code})
    except Exception:
        pass
    return resp


# ─── One answer shared by everyone looking at the same thing ────────────────
# The Live page refreshes every 15 seconds for every person who has it open,
# and it is the first page everyone lands on. Each refresh used to run the
# whole floor read against the CMS on its own — thirty people meant thirty
# copies of the same queries every 15 seconds, which slowed every page.
# Now the answer is worked out once and handed to everyone who asks within a
# few seconds; if it is being worked out right now, they wait for that one
# rather than starting another. Clocking in, breaks and DND clear it at once.
_SHARED = {}
_SHARED_LOCKS = {}
_SHARED_GUARD = threading.Lock()


# When a slightly older answer is at hand (up to behind_for seconds past its time) it is
# given at once and ONE refresh runs behind it, so nobody stands in line for it.
_SHARED_VERSION = [0]


def _shared_work(key, fn):
    v = _SHARED_VERSION[0]
    val = fn()
    if v == _SHARED_VERSION[0]:           # not if someone clocked in or out meanwhile
        _SHARED[key] = (time.time(), val)
    return val


def _shared(key, ttl, fn, behind_for=15):
    import copy as _copy
    hit = _SHARED.get(key)
    if hit and time.time() - hit[0] < ttl:
        return _copy.deepcopy(hit[1])
    with _SHARED_GUARD:
        lock = _SHARED_LOCKS.setdefault(key, threading.Lock())
    if hit and time.time() - hit[0] < ttl + behind_for:
        if lock.acquire(blocking=False):
            def behind():
                try:
                    _shared_work(key, fn)
                except Exception as e:
                    print('[shared] %s: %s' % (key, str(e)[:140]), flush=True)
                finally:
                    lock.release()
            try:
                threading.Thread(target=behind, daemon=True, name='shared-refresh').start()
            except Exception:
                lock.release()
        return _copy.deepcopy(hit[1])
    with lock:
        hit = _SHARED.get(key)            # someone may have just done it
        if hit and time.time() - hit[0] < ttl:
            return _copy.deepcopy(hit[1])
        return _copy.deepcopy(_shared_work(key, fn))


def _shared_bust():
    _SHARED_VERSION[0] += 1
    _SHARED.clear()


def _together(*fns):
    """Runs these at the same time and gives their answers in order. The first
    error is raised, after all of them have finished."""
    from concurrent.futures import ThreadPoolExecutor
    from flask import copy_current_request_context
    with ThreadPoolExecutor(max_workers=len(fns)) as ex:
        jobs = [ex.submit(copy_current_request_context(f)) for f in fns]
    return [j.result() for j in jobs]


# ─── Call recordings: team leaders, QA, managers and admins only ─────────────
# A recording can carry a customer's passwords and card details said out loud,
# and the files are served from an open address — so agents are not given the
# links at all. They are taken out of every reply an agent receives, not just
# hidden on the page; the link-maker refuses agents too.
_REC_KEYS = ('recording', 'recording_url', 'recording_file_url', 'RecordingFileUrl')
_TL_CACHE = {}


def _can_hear_recordings(p=None):
    p = p if p is not None else _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not p:
        return True                       # the QA dashboard's own sign-in: staff only
    if p.get('m') or p.get('a') or p.get('q'):
        return True
    e = p.get('e')
    if not e:
        return False
    hit = _TL_CACHE.get(e)
    if hit and time.time() - hit[0] < 300:
        return hit[1]
    ok = _team_leader_agents(e) is not None
    _TL_CACHE[e] = (time.time(), ok)
    return ok


def _strip_recordings(v):
    if isinstance(v, dict):
        return {k: (None if k in _REC_KEYS else _strip_recordings(x)) for k, x in v.items()}
    if isinstance(v, list):
        return [_strip_recordings(x) for x in v]
    return v


@app.after_request
def _no_recordings_for_agents(resp):
    try:
        if not request.path.startswith('/api/') or resp.mimetype != 'application/json':
            return resp
        if resp.direct_passthrough or resp.status_code != 200:
            return resp
        if not request.headers.get('X-Portal-Ticket') or _can_hear_recordings():
            return resp
        data = resp.get_json(silent=True)
        if data is None:
            return resp
        raw = resp.get_data(as_text=True)
        if not any(k in raw for k in _REC_KEYS):
            return resp
        resp.set_data(json.dumps(_strip_recordings(data)))
    except Exception:
        pass
    return resp


CORS(app, resources={r"/api/*": {"origins": "*", "allow_headers": ["Content-Type", "Authorization", "X-Auth-Token"], "methods": ["GET", "POST", "PUT", "DELETE", "OPTIONS"]}})

ADMIN_USERNAME = os.getenv('ADMIN_USERNAME', 'david')
ADMIN_PASSWORD = hashlib.sha256(os.getenv('ADMIN_PASSWORD', 'admin123').encode()).hexdigest()
VOICEGUARD_API_KEY = os.getenv('VOICEGUARD_API_KEY', 'vg-change-this-secret-key')
DATABASE_URL = os.getenv('DATABASE_URL', '')

# Recording relay — Central US Azure cannot reach main.getremail.com directly (regional
# network block confirmed via diagnostics), so a small relay app in Canada Central
# (where the recording server IS reachable) fetches recordings on our behalf.
# If RELAY_URL is unset, falls back to direct download (useful for local testing or if
# the network block ever resolves on its own).
RELAY_URL = os.getenv('RELAY_URL', '')  # e.g. https://voiceguard-recording-relay.azurewebsites.net
RELAY_SECRET = os.getenv('RELAY_SECRET', '')

# Global pause switch — when True, incoming calls are saved but AI analysis is skipped.
# Toggle via /api/processing-status (admin only). Checked fresh on every request, not
# cached, so changes take effect immediately without needing a restart.
def is_processing_paused():
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT value FROM app_settings WHERE key='processing_paused'")
    row = c.fetchone()
    conn.close()
    return row and row[0] == 'true'

# ─── Reusing database connections ────────────────────────────────────────────
# Every get_db() used to open a brand-new encrypted connection to Postgres and
# throw it away a moment later — a handful of network round trips each time,
# and a busy page does it several times. Now a closed connection goes back on
# a shelf and the next request takes it. Before it goes back it is wiped:
# anything unfinished is rolled back, any lock released, any setting reset, so
# the next user gets it exactly as fresh as a new one. A connection that has
# sat unused for a while is checked before being handed out, and a broken one
# is thrown away and replaced. DB_REUSE=0 in the app settings turns it all off.
_PG_IDLE = []
_PG_GUARD = threading.RLock()   # re-entrant: a forgotten connection can be shelved by the garbage collector mid-shelve
# idle connections kept per worker process. Several workers each keep their
# own shelf, and the database has a connection limit — keep this modest.
_PG_KEEP = int(os.getenv('DB_KEEP_IDLE', '6') or 6)

# ─── Hard limits on every database connection ────────────────────────────────
# Nov 17 2026 the site hung for two hours: a statement waiting for a lock held
# by somebody else waits FOREVER by default, and every other query on that
# table then queues behind it. These limits make the database itself give up:
#   lock_timeout     — waiting for another session's lock
#   statement_timeout — one statement running too long
#   idle_in_transaction_session_timeout — a session that opened a transaction
#                      and then went quiet (it keeps its locks while it waits)
# They ride along in the connection itself, so they survive the clean-up a
# shelved connection gets (DISCARD ALL resets to these, not to "no limit").
# Each can be changed in the Azure app settings without a code change.
PG_LOCK_TIMEOUT_MS = int(os.getenv('PG_LOCK_TIMEOUT_MS', '10000') or 10000)
PG_STATEMENT_TIMEOUT_MS = int(os.getenv('PG_STATEMENT_TIMEOUT_MS', '120000') or 120000)
PG_IDLE_TX_TIMEOUT_MS = int(os.getenv('PG_IDLE_TX_TIMEOUT_MS', '900000') or 900000)
_PG_OPTIONS = ('-c lock_timeout=%d -c statement_timeout=%d -c idle_in_transaction_session_timeout=%d'
               % (PG_LOCK_TIMEOUT_MS, PG_STATEMENT_TIMEOUT_MS, PG_IDLE_TX_TIMEOUT_MS))
_PG_OPTIONS_OK = {'ok': True}


def _pg_connect(**extra):
    """A new connection with the limits above (and a connect time limit)."""
    kw = dict(sslmode='require', connect_timeout=10, keepalives=1, keepalives_idle=30,
              keepalives_interval=10, keepalives_count=3)
    kw.update(extra)
    if _PG_OPTIONS_OK['ok']:
        try:
            return psycopg2.connect(DATABASE_URL, options=_PG_OPTIONS, **kw)
        except psycopg2.OperationalError as e:
            # a server that refuses settings at connect time: run without them
            # rather than not at all (and say so once)
            if 'options' not in str(e).lower() and 'parameter' not in str(e).lower():
                raise
            _PG_OPTIONS_OK['ok'] = False
            print('[db] the database refused the time limits at connect: ' + str(e)[:160])
    return psycopg2.connect(DATABASE_URL, **kw)


def _pg_fresh():
    # connect_timeout: without it a database that stops answering makes every
    # request wait forever, the workers fill up, and Azure answers 503
    return _pg_connect()


# ─── Schema statements that are already done cost nothing ────────────────────
# "ALTER TABLE x ADD COLUMN IF NOT EXISTS y" and "CREATE INDEX IF NOT EXISTS"
# still take a lock on the table before Postgres notices there is nothing to
# do — the strongest lock there is, for ALTER TABLE. Run at every worker start
# (and inside some pages), one of those waiting behind a long-running query made
# every other query on the table wait behind IT. Now each such statement is
# first checked against the database's own catalogue, which takes no table lock,
# and skipped when it is already true. Once true it is remembered, so the next
# time costs nothing at all. Anything else runs exactly as written.
_DDL_DONE = set()
_DDL_GUARD = threading.Lock()
_RX_CREATE_TABLE = re.compile(r'^\s*CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+([A-Za-z0-9_."]+)', re.I)
_RX_CREATE_INDEX = re.compile(r'^\s*CREATE\s+(UNIQUE\s+)?INDEX\s+(CONCURRENTLY\s+)?IF\s+NOT\s+EXISTS\s+([A-Za-z0-9_."]+)\s+ON\s+(ONLY\s+)?([A-Za-z0-9_."]+)', re.I)
_RX_ALTER = re.compile(r'^\s*ALTER\s+TABLE\s+(IF\s+EXISTS\s+)?(ONLY\s+)?([A-Za-z0-9_."]+)\s+(.*)$', re.I | re.S)
_RX_ADD_COL = re.compile(r'^ADD\s+(COLUMN\s+)?IF\s+NOT\s+EXISTS\s+"?([A-Za-z0-9_]+)"?\s', re.I)
_RX_DROP_CON = re.compile(r'^DROP\s+CONSTRAINT\s+IF\s+EXISTS\s+"?([A-Za-z0-9_]+)"?\s*;?\s*$', re.I)


def _split_top(text):
    """Split on commas that are not inside brackets or quotes."""
    parts, depth, cur, q = [], 0, [], None
    for ch in text:
        if q:
            cur.append(ch)
            if ch == q:
                q = None
            continue
        if ch in ("'", '"'):
            q = ch
        elif ch == '(':
            depth += 1
        elif ch == ')':
            depth -= 1
        elif ch == ',' and depth == 0:
            parts.append(''.join(cur).strip()); cur = []
            continue
        cur.append(ch)
    if ''.join(cur).strip():
        parts.append(''.join(cur).strip())
    return parts


def _ddl_kind(sql):
    """What a statement would change, if it is one of the kinds checked here."""
    m = _RX_CREATE_TABLE.match(sql)
    if m:
        return ('table', m.group(1).replace('"', ''))
    m = _RX_CREATE_INDEX.match(sql)
    if m:
        return ('index', m.group(3).replace('"', ''), m.group(5).replace('"', ''))
    m = _RX_ALTER.match(sql)
    if m:
        table = m.group(3).replace('"', '')
        rest = m.group(4).strip().rstrip(';').strip()
        clauses = _split_top(rest)
        cols = []
        for cl in clauses:
            mc = _RX_ADD_COL.match(cl + ' ')
            if not mc:
                break
            cols.append(mc.group(2))
        else:
            if cols:
                return ('columns', table, cols)
        if len(clauses) == 1:
            md = _RX_DROP_CON.match(clauses[0])
            if md:
                return ('drop_constraint', table, md.group(1))
    return None


def _ddl_already_true(cur, kind):
    """Asks the catalogue — no lock on the table itself."""
    if kind[0] == 'table':
        cur.execute('SELECT to_regclass(%s) IS NOT NULL', (kind[1],))
        return bool(cur.fetchone()[0])
    if kind[0] == 'index':
        cur.execute('SELECT to_regclass(%s) IS NOT NULL', (kind[1],))
        return bool(cur.fetchone()[0])
    if kind[0] == 'columns':
        cur.execute('SELECT to_regclass(%s)::oid', (kind[1],))
        r = cur.fetchone()
        if not r or r[0] is None:
            return False
        cur.execute('SELECT attname FROM pg_attribute WHERE attrelid = %s AND attnum > 0 '
                    'AND NOT attisdropped', (r[0],))
        have = {x[0].lower() for x in cur.fetchall()}
        return all(c.lower() in have for c in kind[2])
    if kind[0] == 'drop_constraint':
        cur.execute('SELECT to_regclass(%s)::oid', (kind[1],))
        r = cur.fetchone()
        if not r or r[0] is None:
            return True                      # no table, so nothing to drop
        cur.execute('SELECT 1 FROM pg_constraint WHERE conrelid = %s AND conname = %s',
                    (r[0], kind[2]))
        return cur.fetchone() is None
    return False


def _build_index_concurrently(sql):
    """A new index built without blocking writes, on its own connection.
    Returns True when built. On any trouble the half-built index is removed and
    False comes back, so the caller can fall back to the plain statement."""
    m = _RX_CREATE_INDEX.match(sql)
    if not m:
        return False
    name = m.group(3)
    conc = re.sub(r'^\s*CREATE\s+(UNIQUE\s+)?INDEX\s+(CONCURRENTLY\s+)?',
                  lambda x: 'CREATE ' + (x.group(1) or '') + 'INDEX CONCURRENTLY ', sql, count=1, flags=re.I)
    conn = None
    try:
        conn = _pg_connect()
        conn.autocommit = True
        cu = conn.cursor()
        cu.execute("SET lock_timeout = '5s'")
        cu.execute("SET statement_timeout = '300s'")
        cu.execute(conc)
        return True
    except Exception as e:
        # a table made a moment ago in the same set-up is not visible from here
        # yet — normal on a first start, so not worth a log line
        if 'does not exist' not in str(e):
            print('[db] index %s could not be built alongside traffic (%s) — building it the plain way'
                  % (name, str(e)[:120].strip()))
        try:
            if conn is not None and not conn.closed:
                cu = conn.cursor()
                cu.execute("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(%s)", (name,))
                r = cu.fetchone()
                if r is not None and not r[0]:
                    cu.execute('DROP INDEX CONCURRENTLY IF EXISTS ' + name)
        except Exception:
            pass
        return False
    finally:
        try:
            if conn is not None:
                conn.close()
        except Exception:
            pass


class _SafeCursor(object):
    """A psycopg2 cursor that skips schema statements already in effect."""
    __slots__ = ('_cur',)

    def __init__(self, cur):
        object.__setattr__(self, '_cur', cur)

    def __getattr__(self, name):
        return getattr(self._cur, name)

    def __setattr__(self, name, value):
        setattr(self._cur, name, value)

    def __iter__(self):
        return iter(self._cur)

    def __enter__(self):
        self._cur.__enter__()
        return self

    def __exit__(self, *a):
        return self._cur.__exit__(*a)

    def execute(self, sql, params=None):
        kind = None
        key = None
        if params is None and isinstance(sql, str) and len(sql) < 20000:
            head = sql.lstrip()[:6].upper()
            if head in ('CREATE', 'ALTER '):
                key = ' '.join(sql.split())
                if key in _DDL_DONE:
                    return None
                kind = _ddl_kind(sql)
                if kind is not None:
                    # checked with a plain cursor of the same connection: the
                    # caller's may hand rows back as dictionaries
                    chk = self._cur.connection.cursor()
                    try:
                        done = _ddl_already_true(chk, kind)
                    finally:
                        chk.close()
                    if done:
                        with _DDL_GUARD:
                            _DDL_DONE.add(key)
                        return None
        if kind is not None and kind[0] == 'index' and _build_index_concurrently(sql):
            with _DDL_GUARD:
                _DDL_DONE.add(key)
            return None
        r = self._cur.execute(sql) if params is None else self._cur.execute(sql, params)
        if kind is not None:
            with _DDL_GUARD:
                _DDL_DONE.add(key)
        return r


class _PooledPg(object):
    """Looks and behaves like a psycopg2 connection; close() shelves it."""
    __slots__ = ('_c', '_done')

    def __init__(self, c):
        self._c = c
        self._done = False

    def __getattr__(self, name):
        return getattr(self._c, name)

    def __setattr__(self, name, value):
        if name in ('_c', '_done'):
            object.__setattr__(self, name, value)
        else:
            setattr(self._c, name, value)

    def __enter__(self):
        return self._c.__enter__()

    def __exit__(self, *a):
        return self._c.__exit__(*a)

    def cursor(self, *a, **k):
        return _SafeCursor(self._c.cursor(*a, **k))

    def close(self):
        if self._done:
            return
        self._done = True
        c = self._c
        try:
            if c.closed:
                return
            c.rollback()
            c.autocommit = True
            cur = c.cursor()
            cur.execute('DISCARD ALL')   # locks, settings, temp tables — all back to new
            cur.close()
            c.autocommit = False
        except Exception:
            try:
                c.close()
            except Exception:
                pass
            return
        with _PG_GUARD:
            if len(_PG_IDLE) < _PG_KEEP:
                _PG_IDLE.append((c, time.time()))
                return
        try:
            c.close()
        except Exception:
            pass

    def __del__(self):
        # a connection somebody forgot to close still comes back, cleaned
        try:
            self.close()
        except Exception:
            pass


def get_db():
    if os.getenv('DB_REUSE', '1') == '0':
        return _pg_connect()
    while True:
        with _PG_GUARD:
            item = _PG_IDLE.pop() if _PG_IDLE else None
        if item is None:
            return _PooledPg(_pg_fresh())
        c, since = item
        if c.closed:
            continue
        if time.time() - since > 20:
            try:
                c.autocommit = True
                cur = c.cursor(); cur.execute('SELECT 1'); cur.close()
                c.autocommit = False
            except Exception:
                try:
                    c.close()
                except Exception:
                    pass
                continue
        return _PooledPg(c)

def download_recording(url, dest_path, timeout=60, retries=2):
    """
    Downloads a call recording with an explicit timeout and retry logic.
    Raises a descriptive exception on failure instead of hanging silently.
    Returns nothing on success — file is written to dest_path.

    If RELAY_URL is configured, routes the download through a relay app hosted
    in a different Azure region (Canada Central) that can actually reach the
    recording server, since our main region (Central US) cannot — confirmed via
    direct network diagnostics (DNS works, but TCP connection times out on both
    port 80 and 443, specifically to that one host).
    """
    import socket

    if RELAY_URL:
        fetch_url = f"{RELAY_URL.rstrip('/')}/fetch?url={urllib.parse.quote(url, safe='')}"
        headers = {'X-Relay-Secret': RELAY_SECRET}
    else:
        fetch_url = url
        headers = {'User-Agent': 'VoiceGuard/1.0'}

    last_error = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(fetch_url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = resp.read()
            if len(data) < 1000:
                # Relay may have returned a JSON error body instead of audio — surface it
                try:
                    err_json = json.loads(data)
                    raise ValueError(f"Relay/server error: {err_json.get('error', data[:200])}")
                except (json.JSONDecodeError, UnicodeDecodeError):
                    raise ValueError(f'Downloaded file suspiciously small ({len(data)} bytes) — likely an error page, not real audio')
            with open(dest_path, 'wb') as f:
                f.write(data)
            return  # success
        except socket.timeout as e:
            last_error = f'Timed out after {timeout}s connecting to {"relay" if RELAY_URL else "recording server"} (attempt {attempt+1}/{retries+1})'
        except urllib.error.HTTPError as e:
            last_error = f'{"Relay" if RELAY_URL else "Recording server"} returned HTTP {e.code} (attempt {attempt+1}/{retries+1})'
        except urllib.error.URLError as e:
            last_error = f'Could not reach {"relay" if RELAY_URL else "recording server"}: {e.reason} (attempt {attempt+1}/{retries+1})'
        except Exception as e:
            last_error = f'{type(e).__name__}: {str(e)} (attempt {attempt+1}/{retries+1})'

        if attempt < retries:
            time.sleep(3)  # brief pause before retry

    raise Exception(f'Recording download failed after {retries+1} attempts. Last error: {last_error}. URL: {url}')

def init_db():
    conn = get_db()
    c = conn.cursor()
    # set-up must never hold the site up: if a table is busy, give up quickly
    # (the next start tries again) instead of queueing everybody behind it
    c.execute("SET lock_timeout = '3s'")
    c.execute("SET statement_timeout = '60s'")

    c.execute('''
        CREATE TABLE IF NOT EXISTS rules (
            id SERIAL PRIMARY KEY,
            description TEXT NOT NULL,
            category TEXT NOT NULL,
            severity TEXT NOT NULL,
            active INTEGER DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS agents (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            extension TEXT NOT NULL,
            email TEXT,
            photo TEXT,
            status TEXT DEFAULT 'active',
            assigned_qa_user_id INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # API usage tracking
    c.execute('''
        CREATE TABLE IF NOT EXISTS api_usage (
            id SERIAL PRIMARY KEY,
            service TEXT NOT NULL,
            call_id TEXT,
            input_tokens INTEGER DEFAULT 0,
            output_tokens INTEGER DEFAULT 0,
            audio_seconds INTEGER DEFAULT 0,
            cost_usd NUMERIC(10,6) DEFAULT 0,
            used_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # Manual cost entries (Azure, etc.)
    c.execute('''
        CREATE TABLE IF NOT EXISTS manual_costs (
            id SERIAL PRIMARY KEY,
            service TEXT NOT NULL,
            description TEXT,
            cost_usd NUMERIC(10,2) NOT NULL,
            billing_month TEXT NOT NULL,
            entered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS auth_tokens (
            token TEXT PRIMARY KEY,
            user_id INTEGER,
            role TEXT NOT NULL DEFAULT 'admin',
            username TEXT,
            full_name TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            expires_at TIMESTAMP
        )
    ''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            username TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            full_name TEXT,
            role TEXT NOT NULL DEFAULT 'qa_user',
            status TEXT DEFAULT 'active',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_login TIMESTAMP
        )
    ''')

    # Resolution log — when a QA user handles a flagged call
    c.execute('''
        CREATE TABLE IF NOT EXISTS resolutions (
            id SERIAL PRIMARY KEY,
            call_id TEXT NOT NULL,
            qa_user_id INTEGER NOT NULL,
            actions_taken TEXT NOT NULL,
            ai_resolution_score INTEGER,
            ai_resolution_feedback TEXT,
            resolved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS calls (
            id SERIAL PRIMARY KEY,
            call_id TEXT UNIQUE,
            agent_name TEXT,
            agent_extension TEXT,
            caller_id TEXT,
            customer_account_id TEXT,
            account_name TEXT,
            duration TEXT,
            call_duration_seconds INTEGER DEFAULT 0,
            billed_minutes INTEGER DEFAULT 0,
            overall_score INTEGER,
            confidence INTEGER DEFAULT 100,
            emotion TEXT,
            emotion_delta TEXT,
            status TEXT DEFAULT 'Processing',
            flags INTEGER DEFAULT 0,
            scorecard TEXT,
            transcript TEXT,
            recording_url TEXT,
            summary TEXT,
            call_end_first TEXT DEFAULT 'customer',
            agent_qos_tx TEXT DEFAULT 'Good',
            agent_qos_rx TEXT DEFAULT 'Good',
            customer_qos_tx TEXT DEFAULT 'Good',
            customer_qos_rx TEXT DEFAULT 'Good',
            call_notes TEXT,
            notes_score INTEGER,
            notes_feedback TEXT,
            call_dropped BOOLEAN DEFAULT FALSE,
            callback_made BOOLEAN DEFAULT FALSE,
            -- where this call came from: the phone system's push, or picked up
            -- from the CMS database ourselves
            source TEXT DEFAULT 'push',
            callback_call_id TEXT,
            requires_human_review BOOLEAN DEFAULT FALSE,
            human_review_reason TEXT,
            age_concern TEXT,
            coaching_notes TEXT,
            positive_highlights TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS rule_results (
            id SERIAL PRIMARY KEY,
            call_id TEXT,
            rule_description TEXT,
            category TEXT,
            severity TEXT,
            passed BOOLEAN,
            confidence INTEGER DEFAULT 100,
            evidence TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS skinblock_jobs (
            id SERIAL PRIMARY KEY,
            agent_ext TEXT NOT NULL,
            file_name TEXT,
            original_image TEXT,
            covered_image TEXT,
            images_purged BOOLEAN DEFAULT FALSE,
            person_found BOOLEAN,
            faces_found INTEGER DEFAULT 0,
            manual_bars INTEGER DEFAULT 0,
            coverage_pct NUMERIC,
            settings_used TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    c.execute("CREATE INDEX IF NOT EXISTS skinblock_ext_idx ON skinblock_jobs (agent_ext, created_at)")

    c.execute('''
        CREATE TABLE IF NOT EXISTS shift_adjustments (
            id SERIAL PRIMARY KEY,
            employee_name TEXT NOT NULL,
            shift_date DATE NOT NULL,
            block_no INTEGER DEFAULT 1,
            adjusted_in TIMESTAMP,
            adjusted_out TIMESTAMP,
            adjusted_break_minutes NUMERIC,
            original_in TIMESTAMP,
            original_out TIMESTAMP,
            original_break_minutes NUMERIC,
            reason TEXT,
            adjusted_by INTEGER,
            adjusted_by_name TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(employee_name, shift_date, block_no)
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS agent_rates (
            id SERIAL PRIMARY KEY,
            employee_name TEXT NOT NULL,
            hourly_rate NUMERIC(10,2) NOT NULL DEFAULT 0,
            effective_from TIMESTAMP NOT NULL DEFAULT '2000-01-01',
            note TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS ot_multiplier_periods (
            id SERIAL PRIMARY KEY,
            starts_at TIMESTAMP NOT NULL,
            ends_at TIMESTAMP,
            multiplier NUMERIC(4,2) NOT NULL DEFAULT 2.0,
            note TEXT,
            created_by INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS recurring_schedules (
            id SERIAL PRIMARY KEY,
            employee_name TEXT NOT NULL,
            day_of_week INTEGER NOT NULL,
            scheduled_in_time TEXT NOT NULL,
            scheduled_out_time TEXT NOT NULL,
            overnight BOOLEAN DEFAULT FALSE,
            break_minutes INTEGER DEFAULT 0,
            active BOOLEAN DEFAULT TRUE,
            block_no INTEGER DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(employee_name, day_of_week, block_no)
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS skinblock_detector_log (
            id SERIAL PRIMARY KEY,
            agent_ext TEXT,
            mode TEXT,
            reason TEXT,
            backend TEXT,
            isolated BOOLEAN,
            threads INTEGER,
            user_agent TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # CMS-sourced clock events live in their OWN table. The point is that the
    # existing upload-driven report keeps working untouched while the CMS
    # version is proven — same columns, so the same code reads either one.
    c.execute('''
        CREATE TABLE IF NOT EXISTS clocker_events_cms (
            id SERIAL PRIMARY KEY,
            employee_name TEXT NOT NULL,
            event_time TIMESTAMP NOT NULL,
            status TEXT NOT NULL,
            break_minutes NUMERIC,
            break_reason TEXT,
            uploaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(employee_name, event_time, status)
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS phone_status_snapshots (
            id SERIAL PRIMARY KEY,
            snapshot_at TIMESTAMP NOT NULL,
            agent_ext TEXT,
            employee_id INTEGER,
            phone_status INTEGER,
            cms_status INTEGER,
            fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(snapshot_at, agent_ext)
        )
    ''')
    c.execute('''CREATE INDEX IF NOT EXISTS idx_phone_snap_emp_time
                 ON phone_status_snapshots (employee_id, snapshot_at)''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS week_schedules (
            id SERIAL PRIMARY KEY,
            employee_name TEXT NOT NULL,
            week_start DATE NOT NULL,
            day_of_week INTEGER NOT NULL,
            scheduled_in_time TEXT NOT NULL,
            scheduled_out_time TEXT NOT NULL,
            overnight BOOLEAN DEFAULT FALSE,
            break_minutes INTEGER DEFAULT 0,
            active BOOLEAN DEFAULT TRUE,
            block_no INTEGER DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(employee_name, week_start, day_of_week, block_no)
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS agent_schedules (
            id SERIAL PRIMARY KEY,
            employee_name TEXT NOT NULL,
            shift_date DATE NOT NULL,
            scheduled_in TIMESTAMP NOT NULL,
            scheduled_out TIMESTAMP NOT NULL,
            break_minutes INTEGER DEFAULT 0,
            notes TEXT,
            block_no INTEGER DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(employee_name, shift_date, block_no)
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS pi_site_names (
            name TEXT PRIMARY KEY,
            site TEXT NOT NULL,
            set_by TEXT,
            set_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS clocker_events (
            id SERIAL PRIMARY KEY,
            employee_name TEXT NOT NULL,
            event_time TIMESTAMP NOT NULL,
            status TEXT NOT NULL,
            break_minutes NUMERIC,
            break_reason TEXT,
            uploaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(employee_name, event_time, status)
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS app_settings (
            key TEXT PRIMARY KEY,
            value TEXT,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS flag_reviews (
            id SERIAL PRIMARY KEY,
            call_id TEXT,
            flag_index INTEGER,
            flag_title TEXT,
            flag_rule TEXT,
            resolution_note TEXT,
            marked_ai_mistake BOOLEAN DEFAULT FALSE,
            reviewed_by INTEGER,
            reviewer_name TEXT,
            manager_status TEXT DEFAULT 'none',
            manager_id INTEGER,
            manager_note TEXT,
            resolution_type TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            reviewed_at TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS learned_exceptions (
            id SERIAL PRIMARY KEY,
            rule_id INTEGER,
            rule_description TEXT,
            exception_text TEXT,
            source_call_id TEXT,
            approved_by INTEGER,
            active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS pipeline_comparisons (
            id SERIAL PRIMARY KEY,
            call_id TEXT,
            claude_gemini_scorecard TEXT,
            gemini_only_scorecard TEXT,
            claude_gemini_cost NUMERIC DEFAULT 0,
            gemini_only_cost NUMERIC DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    c.execute('''
        CREATE TABLE IF NOT EXISTS audit_log (
            id SERIAL PRIMARY KEY,
            action TEXT,
            user_name TEXT,
            details TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # Migration — add new columns if they don't exist
    # Commit all CREATE TABLE work before running migrations, so a failing
    # migration can't roll back the schema we just created.
    try:
        conn.commit()
    except Exception: pass

    # the calls table predates the pull, so add the column if it is missing
    try:
        c.execute("ALTER TABLE calls ADD COLUMN IF NOT EXISTS source TEXT DEFAULT 'push'")
        conn.commit()
    except Exception as e:
        print('[init] source column: ' + str(e)[:120])

    # A portal ticket is signed and lasts ten hours, so until now NOTHING could
    # stop one working — not signing out, not locking the account. This records
    # the moment from which a person's tickets are refused.
    try:
        c.execute('''CREATE TABLE IF NOT EXISTS portal_revocations (
            user_id TEXT PRIMARY KEY,
            revoked_epoch BIGINT NOT NULL DEFAULT 0,
            reason TEXT
        )''')
        conn.commit()
    except Exception as e:
        print('[init] portal_revocations: ' + str(e)[:140])

    try:
        c.execute('''CREATE TABLE IF NOT EXISTS security_alerts (
            id SERIAL PRIMARY KEY,
            kind TEXT NOT NULL,
            severity TEXT DEFAULT 'warning',
            headline TEXT NOT NULL,
            detail TEXT,
            who_name TEXT,
            employee_id INTEGER,
            account_id INTEGER,
            emailed BOOLEAN DEFAULT FALSE,
            email_error TEXT,
            seen BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW()
        )''')
        c.execute('CREATE INDEX IF NOT EXISTS idx_alerts_when ON security_alerts(created_at DESC)')
        conn.commit()
    except Exception as e:
        print('[init] security_alerts: ' + str(e)[:140])

    # A code sent by email, valid for a few minutes. Only its hash is kept, so
    # a look at this table does not let anyone sign in.
    try:
        c.execute('''CREATE TABLE IF NOT EXISTS portal_2fa (
            id SERIAL PRIMARY KEY,
            user_id TEXT NOT NULL,
            code_hash TEXT NOT NULL,
            sent_to TEXT,
            attempts INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT NOW(),
            expires_at TIMESTAMP NOT NULL,
            used BOOLEAN DEFAULT FALSE
        )''')
        # A device the person has already proved themselves on, so an agent is
        # not emailed a code at the start of every shift. Without this, sixty
        # agents get sixty emails a day and start resenting it — which is how
        # people end up sharing logins.
        c.execute('''CREATE TABLE IF NOT EXISTS portal_trusted_devices (
            id SERIAL PRIMARY KEY,
            user_id TEXT NOT NULL,
            token_hash TEXT NOT NULL,
            label TEXT,
            created_at TIMESTAMP DEFAULT NOW(),
            last_used TIMESTAMP DEFAULT NOW(),
            expires_at TIMESTAMP NOT NULL
        )''')
        # "Forgot password": a code emailed to the address on the CMS record.
        # Keyed by what was typed, so the screen never reveals whether an
        # account exists. Only the code's hash is kept.
        c.execute('''CREATE TABLE IF NOT EXISTS portal_pw_reset (
            id SERIAL PRIMARY KEY,
            ident_key TEXT NOT NULL,
            user_id TEXT,
            code_hash TEXT,
            sent_to TEXT,
            ip TEXT,
            attempts INTEGER DEFAULT 0,
            created_at TIMESTAMP DEFAULT NOW(),
            expires_at TIMESTAMP NOT NULL,
            used BOOLEAN DEFAULT FALSE
        )''')
        c.execute('CREATE INDEX IF NOT EXISTS idx_pwreset_key ON portal_pw_reset(ident_key)')
        c.execute('CREATE INDEX IF NOT EXISTS idx_2fa_user ON portal_2fa(user_id)')
        c.execute('CREATE INDEX IF NOT EXISTS idx_trusted_user ON portal_trusted_devices(user_id)')
        conn.commit()
    except Exception as e:
        print('[init] two-step tables: ' + str(e)[:140])

    # Indexes for the lists people actually open. Without these the review page
    # scans every call ever scored, which is what made it slow. Created on
    # their own connection so a failure cannot abort the rest of startup.
    for statement in (
        "CREATE INDEX IF NOT EXISTS idx_calls_created ON calls(created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_calls_review ON calls(created_at DESC) "
        "WHERE requires_human_review = TRUE OR status IN ('Critical', 'Review')",
        "CREATE INDEX IF NOT EXISTS idx_calls_status ON calls(status)",
        "CREATE INDEX IF NOT EXISTS idx_calls_agent ON calls(agent_name)",
        # rule_results holds 28 rows per call, so it is the biggest table here
        # and the analytics page groups across all of it
        "CREATE INDEX IF NOT EXISTS idx_rules_created ON rule_results(created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_rules_call ON rule_results(call_id)",
    ):
        try:
            ix = get_db(); xc = ix.cursor()
            xc.execute(statement)
            ix.commit(); ix.close()
        except Exception as e:
            print('[init] index: ' + str(e)[:120])
            try:
                ix.rollback(); ix.close()
            except Exception:
                pass

    # An earlier version of portal_revocations used a timestamp column. Adding
    # the new one runs on ITS OWN connection: in Postgres a failed statement
    # aborts the whole transaction, so one failing migration in the middle of
    # init takes every statement after it down with it — which is exactly what
    # stopped the app booting and returned 503.
    try:
        mig = get_db(); mc = mig.cursor()
        mc.execute("ALTER TABLE portal_revocations "
                   "ADD COLUMN IF NOT EXISTS revoked_epoch BIGINT NOT NULL DEFAULT 0")
        mig.commit(); mig.close()
    except Exception as e:
        print('[init] revocation column: ' + str(e)[:140])
        try:
            mig.rollback(); mig.close()
        except Exception:
            pass

    # TEAM LEADERS. Not in the CMS at all — it knows about QA reviewers but has
    # no notion of who leads a team, so this lives with us.
    #
    # Deliberately different from QA assignment. A QA reviewer covers agents
    # OUTSIDE their own team, and an agent can have several, because the point
    # is an outside eye. A team leader is the agent's actual manager: ONE per
    # agent, and the same person usually leads a team AND reviews other teams.
    try:
        c.execute("""CREATE TABLE IF NOT EXISTS team_leaders (
            employee_id INTEGER PRIMARY KEY,
            added_at TIMESTAMP DEFAULT NOW(),
            added_by TEXT
        )""")
        c.execute("""CREATE TABLE IF NOT EXISTS team_members (
            agent_employee_id INTEGER PRIMARY KEY,
            leader_employee_id INTEGER NOT NULL,
            assigned_at TIMESTAMP DEFAULT NOW(),
            assigned_by TEXT
        )""")
        c.execute('CREATE INDEX IF NOT EXISTS idx_team_leader ON team_members(leader_employee_id)')
        conn.commit()
    except Exception as e:
        print('[init] team tables: ' + str(e)[:140])

    # The monthly review sample. Two real calls per agent per month, picked at
    # random, recorded here so the same call is not drawn twice and so a
    # reviewer can be held to a list rather than choosing their own.
    try:
        c.execute("""CREATE TABLE IF NOT EXISTS review_sample (
            id SERIAL PRIMARY KEY,
            period TEXT NOT NULL,                -- '2026-09'
            agent_name TEXT NOT NULL,
            call_id TEXT NOT NULL,
            reviewer_employee_id INTEGER,
            picked_at TIMESTAMP DEFAULT NOW(),
            scored BOOLEAN DEFAULT FALSE,
            reviewed_at TIMESTAMP,
            reviewed_by TEXT,
            UNIQUE (period, call_id)
        )""")
        c.execute("""CREATE INDEX IF NOT EXISTS idx_sample_period
                     ON review_sample(period, agent_name)""")
        # manual reviews by team leaders: who sent the call to the AI, and the
        # reviewer's own words once they have gone through the result
        c.execute('ALTER TABLE review_sample ADD COLUMN IF NOT EXISTS sent_by TEXT')
        c.execute('ALTER TABLE review_sample ADD COLUMN IF NOT EXISTS note TEXT')
        c.execute('ALTER TABLE review_sample ADD COLUMN IF NOT EXISTS agent_employee_id INTEGER')
        conn.commit()
    except Exception as e:
        print('[init] review_sample: ' + str(e)[:140])

    # What the phone system itself says about each call (start / answered /
    # ended), written by whichever worker received the event so ALL workers
    # read the same answer. Before, each worker only knew the calls whose
    # events happened to reach it, so "the phone system no longer has this
    # caller" was wrong for about two calls in three (Nov 19).
    try:
        c.execute('''CREATE TABLE IF NOT EXISTS phone_live_calls (
            uniq TEXT PRIMARY KEY,
            phone TEXT,
            picked_up BOOLEAN DEFAULT FALSE,
            ended_at TIMESTAMP,
            first_at TIMESTAMP DEFAULT NOW(),
            last_at TIMESTAMP DEFAULT NOW()
        )''')
        c.execute('CREATE INDEX IF NOT EXISTS idx_phone_live_last ON phone_live_calls(last_at)')
        conn.commit()
    except Exception as e:
        print('[init] phone_live_calls: ' + str(e)[:140])

    # When scoring of a call actually began. The page used to show "analysing"
    # for any call without a transcript, so a call that failed in August looked
    # identical to one being scored this minute.
    try:
        mig = get_db(); mc = mig.cursor()
        mc.execute("ALTER TABLE calls ADD COLUMN IF NOT EXISTS processing_started_at TIMESTAMP")
        mig.commit(); mig.close()
    except Exception as e:
        print('[init] processing_started_at: ' + str(e)[:120])

    # Who reviews whom. Both sides are people who already exist in the CMS —
    # QA reviewers carry the QA flag and agents are the rest — so nothing is
    # created here, only the pairing, which is ours rather than the CMS's.
    try:
        c.execute('''CREATE TABLE IF NOT EXISTS qa_assignments (
            agent_employee_id INTEGER NOT NULL,
            reviewer_employee_id INTEGER NOT NULL,
            assigned_at TIMESTAMP DEFAULT NOW(),
            assigned_by TEXT,
            PRIMARY KEY (agent_employee_id, reviewer_employee_id)
        )''')
        # An agent used to have exactly one reviewer. That was wrong: some
        # agents are team leaders themselves and are reviewed by people outside
        # their own team, so the same agent needs to belong to several
        # reviewers. Existing rows are kept — the key simply widens.
        try:
            c.execute("""SELECT constraint_name FROM information_schema.table_constraints
                         WHERE table_name = 'qa_assignments'
                           AND constraint_type = 'PRIMARY KEY'""")
            row = c.fetchone()
            if row:
                c.execute("""SELECT COUNT(*) FROM information_schema.key_column_usage
                             WHERE constraint_name = %s""", (row[0],))
                if int((c.fetchone() or [0])[0] or 0) == 1:
                    c.execute('ALTER TABLE qa_assignments DROP CONSTRAINT ' + row[0])
                    c.execute("""ALTER TABLE qa_assignments
                                 ADD PRIMARY KEY (agent_employee_id, reviewer_employee_id)""")
                    print('[init] qa_assignments now allows several reviewers per agent')
        except Exception as e:
            conn.rollback()
            print('[init] qa_assignments key: ' + str(e)[:140])
        conn.commit()
    except Exception as e:
        print('[init] qa_assignments: ' + str(e)[:120])

    # every change this system makes to the CMS is recorded here, in our own
    # database rather than theirs
    try:
        c.execute('''CREATE TABLE IF NOT EXISTS cms_audit (
            id SERIAL PRIMARY KEY,
            at TIMESTAMP DEFAULT NOW(),
            who TEXT,
            employee_id INTEGER,
            action TEXT,
            table_name TEXT,
            row_id INTEGER,
            before_json TEXT,
            after_json TEXT,
            committed BOOLEAN DEFAULT FALSE,
            error TEXT
        )''')
        conn.commit()
    except Exception as e:
        print('[init] cms_audit: ' + str(e)[:120])

    migrations = [
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS caller_id TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS agent_qos_tx TEXT DEFAULT 'Good'",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS agent_qos_rx TEXT DEFAULT 'Good'",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS customer_qos_tx TEXT DEFAULT 'Good'",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS customer_qos_rx TEXT DEFAULT 'Good'",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS notes_score INTEGER",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS notes_feedback TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS emotion_delta TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS requires_human_review BOOLEAN DEFAULT FALSE",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS human_review_reason TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS age_concern TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS coaching_notes TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS positive_highlights TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS callback_made BOOLEAN DEFAULT FALSE",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS callback_call_id TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS confidence INTEGER DEFAULT 100",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS summary TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS flagged_moments TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS error_message TEXT",
        "ALTER TABLE calls ADD COLUMN IF NOT EXISTS notes_final BOOLEAN DEFAULT FALSE",
        """CREATE TABLE IF NOT EXISTS schedule_removed (
            employee_name TEXT PRIMARY KEY,
            from_date DATE NOT NULL,
            removed_by TEXT,
            removed_at TIMESTAMP DEFAULT NOW())""",
        "CREATE UNIQUE INDEX IF NOT EXISTS agents_name_unique ON agents (name)",
        "ALTER TABLE agents ADD COLUMN IF NOT EXISTS assigned_qa_user_id INTEGER",
        # ── Rate history: rates are effective-dated so past shifts keep their old rate
        "ALTER TABLE agent_rates ADD COLUMN IF NOT EXISTS effective_from TIMESTAMP DEFAULT '2000-01-01'",
        "ALTER TABLE agent_rates ADD COLUMN IF NOT EXISTS note TEXT",
        "ALTER TABLE agent_rates DROP CONSTRAINT IF EXISTS agent_rates_employee_name_key",
        "CREATE INDEX IF NOT EXISTS agent_rates_lookup ON agent_rates (employee_name, effective_from)",
        # ── Split-shift support: an agent can have more than one scheduled block per day
        # (e.g. 7am-12pm and 7pm-12am). block_no distinguishes them.
        "ALTER TABLE agent_schedules ADD COLUMN IF NOT EXISTS block_no INTEGER DEFAULT 1",
        "ALTER TABLE recurring_schedules ADD COLUMN IF NOT EXISTS block_no INTEGER DEFAULT 1",
        "ALTER TABLE agent_schedules DROP CONSTRAINT IF EXISTS agent_schedules_employee_name_shift_date_key",
        "ALTER TABLE recurring_schedules DROP CONSTRAINT IF EXISTS recurring_schedules_employee_name_day_of_week_key",
        "CREATE UNIQUE INDEX IF NOT EXISTS agent_sched_unique ON agent_schedules (employee_name, shift_date, block_no)",
        "CREATE UNIQUE INDEX IF NOT EXISTS recurring_sched_unique ON recurring_schedules (employee_name, day_of_week, block_no)",
        """CREATE TABLE IF NOT EXISTS auth_tokens (
            token TEXT PRIMARY KEY,
            user_id INTEGER,
            role TEXT NOT NULL DEFAULT 'admin',
            username TEXT,
            full_name TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            expires_at TIMESTAMP
        )""",
    ]
    for sql in migrations:
        try:
            c.execute(sql)
            conn.commit()
        except Exception as e:
            # A failed statement aborts the whole Postgres transaction — roll back so
            # the following migrations (and the table creates above) still commit.
            try: conn.rollback()
            except Exception: pass
            print(f"[init_db] migration skipped: {str(e)[:120]}")

    # Seed admin user into users table (from env vars)
    try:
        admin_user = os.getenv('ADMIN_USERNAME', 'david')
        admin_pass_hash = hashlib.sha256(os.getenv('ADMIN_PASSWORD', 'admin123').encode()).hexdigest()
        c.execute('SELECT id FROM users WHERE username = %s', (admin_user,))
        if not c.fetchone():
            c.execute('''INSERT INTO users (username, password_hash, full_name, role)
                         VALUES (%s, %s, %s, 'admin')''',
                      (admin_user, admin_pass_hash, 'Administrator'))
    except Exception as e:
        print(f'Admin seed skipped: {e}')
    c.execute('SELECT COUNT(*) FROM rules')
    if c.fetchone()[0] == 0:
        default_rules = [
            # ── SIMPLE / SINGLE-CONDITION RULES ──
            ('Agent must never use inappropriate, offensive, or sexual language of any kind', 'Forbidden Words', 'Critical'),
            ('Agent must verify the customer identity at the start of every call before accessing any account', 'Compliance', 'Critical'),
            ('Agent must not discuss working outside of Proclick or solicit personal contact with customers', 'Conduct', 'Critical'),
            ('Agent should not overuse the word "sir" — using it too frequently sounds robotic', 'Behavior', 'Warning'),
            ('Agent must ask "Is there anything else I can help you with today?" before ending the call', 'Required Phrases', 'Info'),
            ('Agent must write detailed and accurate call notes after every call', 'Documentation', 'Warning'),
            ('Agent must not ask the customer to repeat information already provided in the same call — if the customer repeats themselves or the agent uses incorrect details that were already stated, this is an active listening failure', 'Active Listening', 'Warning'),
            ('Agent must follow the customer\'s exact instructions — if the customer says a link, item, or order already exists on their account or was saved from a previous call, the agent must retrieve it instead of starting the search from scratch', 'Instruction Following', 'Warning'),
            ('Agent must directly answer the customer\'s question — if a customer asks a specific question, the agent must answer it before moving on; partially answering, changing the subject, or ignoring the question entirely is a violation', 'Customer Service', 'Warning'),
            ('Agent must provide a verbal update to the customer if working in silence for more than 30 seconds — silence exceeding 30 seconds without any update or acknowledgment is a violation; flag should include how long the silence lasted', 'Dead Air', 'Warning'),
            ('Agent must ensure their environment is free from disruptive background noise during the call — background conversations, TV, fan noise, crying, animals, or poor microphone quality that interferes with the call is a violation', 'Audio Quality', 'Warning'),
            ('Agent must not reference the wrong country, region, currency, or website for the customer\'s context — if the customer is discussing UK services and the agent references US options, or the customer asks about Canadian pricing and the agent quotes USD, this is a mismatch violation', 'Region Mismatch', 'Warning'),

            # ── FRUSTRATION (split into 2) ──
            ('If a customer sounds frustrated or upset, agent must acknowledge their feelings before continuing', 'Customer Frustration', 'Warning'),
            ('When a customer is genuinely frustrated, agent must identify and address the root cause of the frustration, not just acknowledge it and move on', 'Customer Frustration', 'Warning'),

            # ── PROFESSIONALISM (split into 5) ──
            ('Agent must not interrupt the customer while they are speaking', 'Professionalism', 'Warning'),
            ('Agent must not raise their voice at the customer', 'Professionalism', 'Warning'),
            ('Agent must not use sarcasm with the customer', 'Professionalism', 'Warning'),
            ('Agent must not give dismissive responses to the customer', 'Professionalism', 'Warning'),
            ('Agent must not use clearly inappropriate or unprofessional language toward the customer', 'Professionalism', 'Warning'),

            # ── CALL DROP & CALLBACK (split into 2) ──
            ('If the agent ends or drops the call mid-conversation while the customer\'s issue is unresolved, the agent must call back within 5 minutes', 'Call Drop', 'Critical'),
            ('If the call drops from the customer\'s side mid-conversation while their issue is unresolved, the agent must attempt a callback within 5 minutes', 'Call Drop', 'Warning'),

            # ── RESTRICTED CONTENT / AGE (split into 3) ──
            ('Caller states they are under 18, or clearly appears to be a minor based on voice and context', 'Restricted Content', 'Critical'),
            ('A caller who appears to be or states they are under 18 requests a smartphone or account access requiring adult authorization', 'Restricted Content', 'Critical'),
            ('Customer requests sexual, explicit, or adult-content-related products or services at any point in the call', 'Restricted Content', 'Critical'),

            # ── BILLING COMPLIANCE (split into 4) ──
            ('Agent overcharged the customer relative to actual call activity', 'Billing Compliance', 'Warning'),
            ('Agent undercharged the customer relative to actual call activity', 'Billing Compliance', 'Warning'),
            ('Agent continued providing assistance after the customer\'s minutes were exhausted without addressing it', 'Billing Compliance', 'Warning'),
            ('Agent failed to offer a refill or top-up when the customer\'s minutes ran out', 'Billing Compliance', 'Warning'),
        ]
        c.executemany('INSERT INTO rules (description, category, severity) VALUES (%s,%s,%s)', default_rules)

    conn.commit()
    conn.close()
    print('✅ Database initialized')

# ─── TOKEN-BASED AUTH (replaces Flask sessions) ───────────────────────────────
import secrets

# In-memory token store — survives within a process, backed by DB for persistence
_token_cache = {}

def create_token(user_data):
    token = secrets.token_urlsafe(32)
    _token_cache[token] = user_data

    # A portal sign-in has an id like "cms-80" — it belongs to the CMS, not to
    # our users table, whose user_id column is a whole number. Trying to store
    # it failed on every single portal sign-in and wrote a stack trace to the
    # log each time. The memory cache handles these perfectly well, so the
    # database write is simply skipped for them.
    raw_id = user_data.get('id')
    try:
        numeric_id = int(raw_id)
    except (TypeError, ValueError):
        print('[Auth] Token for %s held in memory only (its id is not ours: %r)'
              % (user_data.get('username'), raw_id))
        return token

    try:
        conn = get_db()
        c = conn.cursor()
        c.execute('''INSERT INTO auth_tokens (token, user_id, role, username, full_name, expires_at)
                     VALUES (%s, %s, %s, %s, %s, NOW() + INTERVAL '30 days')''',
                  (token, numeric_id, user_data.get('role', 'admin'),
                   user_data.get('username'), user_data.get('full_name')))
        conn.commit()
        conn.close()
        print(f"[Auth] Token created for {user_data.get('username')} and saved to DB")
    except Exception as e:
        print(f'[Auth] Token DB save failed (will use memory cache): {e}')
    return token

def get_token_user(token):
    if not token:
        return None
    # Check cache first
    if token in _token_cache:
        return _token_cache[token]
    # Fall back to DB
    try:
        conn = get_db()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('SELECT * FROM auth_tokens WHERE token=%s AND expires_at > NOW()', (token,))
        row = c.fetchone()
        conn.close()
        if row:
            user_data = {'id': row['user_id'], 'role': row['role'],
                        'username': row['username'], 'full_name': row['full_name']}
            _token_cache[token] = user_data
            return user_data
    except Exception as e:
        print(f'Token lookup warning: {e}')
    return None

def get_request_token():
    # Check Authorization header first, then X-Auth-Token
    auth = request.headers.get('Authorization', '')
    if auth.startswith('Bearer '):
        return auth[7:]
    return request.headers.get('X-Auth-Token', '')

def require_admin(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        user = get_token_user(get_request_token())
        # Also check legacy Flask session
        if not user and (session.get('role') == 'admin' or session.get('admin')):
            user = {'role': 'admin', 'id': None, 'username': session.get('username'), 'full_name': session.get('full_name')}
        if not user or user.get('role') != 'admin':
            return jsonify({'error': 'Unauthorized'}), 401
        return f(*args, **kwargs)
    return decorated

def require_manager(f):
    """Allows users with role 'manager' OR 'admin' (admin outranks manager)."""
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        user = get_token_user(get_request_token())
        if not user and (session.get('role') in ('admin','manager') or session.get('admin')):
            user = {'role': session.get('role','admin'), 'id': session.get('user_id'),
                    'username': session.get('username'), 'full_name': session.get('full_name')}
        if not user or user.get('role') not in ('manager', 'admin'):
            return jsonify({'error': 'Manager or admin access required'}), 401
        return f(*args, **kwargs)
    return decorated


def require_manager_or_portal(f):
    """Pay & schedule pages: a manager/admin signed in to the old dashboard, OR a CMS (portal) manager/admin.
    Before Dec 20 2026 these took only the old sign-in, so on cms.myhellodesk.com the rates, schedules
    and overtime periods never loaded (Payroll "stuck loading", Employees with no rates)."""
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
        if p and (p.get('m') or p.get('a')):
            return f(*args, **kwargs)
        return require_manager(f)(*args, **kwargs)
    return decorated


def _portal_ticket(user, minutes=600):
    import time
    now = int(time.time())
    # 'i' is when this ticket was issued — without it a revocation cannot tell
    # an old ticket from one minted a second later by a fresh sign-in.
    # 's' is when the person actually signed in, kept through renewals.
    return _sign_portal({'u': user.get('user_id'), 'e': user.get('employee_id'),
                         'n': user.get('name'), 'm': bool(user.get('is_manager')),
                         'q': bool(user.get('is_qa')),
                         'a': bool(user.get('is_admin')),
                         'i': now, 's': now, 'x': now + minutes * 60})


def _sign_portal(data):
    import hmac, hashlib, base64, json as _json
    body = _json.dumps(data, separators=(',', ':'))
    secret = (os.getenv('SECRET_KEY') or app.secret_key or 'voiceguard').encode()
    sig = hmac.new(secret, body.encode(), hashlib.sha256).hexdigest()[:32]
    return base64.urlsafe_b64encode((body + '.' + sig).encode()).decode()


# A sign-in used to end exactly ten hours after it began, active or not — so a
# ten-hour shift with a little overtime was logged out at the end of the shift
# (Rowena, Nov 2026, mid back-to-back calls). Now, while the CMS is open and
# talking to the server, a ticket with under three hours left is quietly
# renewed. It still ends for good 16 hours after the person signed in, when
# they sign out, or when they are locked; a closed tab stops renewing at once.
PORTAL_RENEW_LEFT = 3 * 3600
PORTAL_MAX_SESSION = 16 * 3600


def _portal_why(ticket):
    """Why a CMS sign-in stopped working, in words for the person — so "your
    sign-in has expired" says what actually happened (Rowena, Nov 2026)."""
    import hmac, hashlib, base64, time, json as _json
    try:
        raw = base64.urlsafe_b64decode(str(ticket).encode()).decode()
        body, sig = raw.rsplit('.', 1)
        secret = (os.getenv('SECRET_KEY') or app.secret_key or 'voiceguard').encode()
        if not hmac.compare_digest(sig, hmac.new(secret, body.encode(), hashlib.sha256).hexdigest()[:32]):
            return 'invalid'
        data = _json.loads(body)
        now = time.time()
        started = int(data.get('s') or data.get('i') or 0)
        try:
            conn = get_db(); c = conn.cursor()
            c.execute('SELECT revoked_epoch, reason FROM portal_revocations WHERE user_id = %s',
                      (str(data.get('u', '')),))
            row = c.fetchone(); conn.close()
        except Exception:
            row = None
        if row and int(data.get('i', 0) or 0) < int(row[0] or 0):
            reason = str(row[1] or '')
            if reason.startswith('locked'):
                return 'locked'
            if reason.startswith('disabled'):
                return 'disabled'
            return 'signed_out_elsewhere'
        if int(data.get('x', 0)) < now:
            return 'max_session' if started and now - started >= PORTAL_MAX_SESSION - 60 else 'expired'
        return 'unknown'
    except Exception:
        return 'invalid'


@app.after_request
def _portal_renew(resp):
    try:
        t = request.headers.get('X-Portal-Ticket')
        if not t:
            return resp
        import time
        p = _portal_user(t)               # checks signature, expiry and sign-outs
        if not p:
            if resp.status_code == 401:
                resp.headers['X-Portal-Why'] = _portal_why(t)
            return resp
        now = int(time.time())
        started = int(p.get('s') or p.get('i') or now)
        if int(p.get('x', 0)) - now < PORTAL_RENEW_LEFT and now - started < PORTAL_MAX_SESSION:
            fresh = dict(p)
            fresh['x'] = min(now + 600 * 60, started + PORTAL_MAX_SESSION)
            if fresh['x'] > int(p.get('x', 0)):
                resp.headers['X-Portal-Ticket-Renew'] = _sign_portal(fresh)
    except Exception as e:
        print('[portal] renew: ' + str(e)[:120])
    return resp


def _portal_ticket_from_request():
    """A held-open connection cannot send custom headers, so the pass may
    arrive in the URL instead. Same signature check either way."""
    return (request.headers.get('X-Portal-Ticket')
            or request.args.get('t') or '')


_REVOKED = {'at': 0, 'map': {}}


def _revocations(max_age=20):
    """Who has signed out or been locked, and when. Cached briefly — this is
    read on every single request."""
    import time as _t
    if _REVOKED['map'] is not None and (_t.time() - _REVOKED['at']) < max_age:
        return _REVOKED['map']
    try:
        conn = get_db(); c = conn.cursor()
        # EPOCH SECONDS, not a timestamp. Comparing a database timestamp to
        # time.time() depends on whether the driver hands back a timezone, and
        # if it lands even an hour ahead then EVERY ticket looks older than the
        # revocation and everyone is signed out — which is exactly what
        # happened.
        c.execute('SELECT user_id, revoked_epoch FROM portal_revocations')
        _REVOKED['map'] = {str(r[0]): int(r[1] or 0) for r in c.fetchall()}
        _REVOKED['at'] = _t.time()
        conn.close()
    except Exception as e:
        print('[portal] could not read revocations: ' + str(e)[:120])
        # try again in 20 seconds, not on the very next request — otherwise a
        # struggling database is asked again by every single request
        _REVOKED['at'] = _t.time()
        if _REVOKED['map'] is None:
            _REVOKED['map'] = {}
    return _REVOKED['map'] or {}


def revoke_portal_sessions(user_id, reason=''):
    """Stops every ticket that person currently holds."""
    try:
        conn = get_db(); c = conn.cursor()
        import time as _t
        c.execute("""INSERT INTO portal_revocations (user_id, revoked_epoch, reason)
                     VALUES (%s, %s, %s)
                     ON CONFLICT (user_id) DO UPDATE
                     SET revoked_epoch = EXCLUDED.revoked_epoch,
                         reason = EXCLUDED.reason""",
                  (str(user_id), int(_t.time()), (reason or '')[:200]))
        conn.commit(); conn.close()
        _REVOKED['at'] = 0          # so the next request sees it immediately
        return True
    except Exception as e:
        print('[portal] could not revoke: ' + str(e)[:140])
        return False


def _portal_user(ticket, allow_pending=False):
    """Returns the signed-in person, or None. The signature is checked before
    anything in the ticket is believed. The "waiting for the emailed code"
    ticket is signed the same way, so it is refused here unless the caller is
    the code check itself — otherwise a password alone, without the code,
    would have been a working sign-in."""
    import hmac, hashlib, base64, time, json as _json
    try:
        raw = base64.urlsafe_b64decode(str(ticket).encode()).decode()
        body, sig = raw.rsplit('.', 1)
        secret = (os.getenv('SECRET_KEY') or app.secret_key or 'voiceguard').encode()
        want = hmac.new(secret, body.encode(), hashlib.sha256).hexdigest()[:32]
        if not hmac.compare_digest(sig, want):
            return None
        data = _json.loads(body)
        if int(data.get('x', 0)) < time.time():
            return None
        if data.get('n') == 'PENDING-CODE' and not allow_pending:
            return None

        # A valid signature is not enough on its own. If the person signed out,
        # or was locked, every ticket issued before that moment stops working —
        # otherwise signing out only cleared the browser and the ticket kept
        # working for up to ten hours, and locking somebody did not actually
        # remove them from the system they were already in.
        revoked_epoch = _revocations().get(str(data.get('u', '')))
        if revoked_epoch:
            issued = int(data.get('i', 0) or 0)
            # a ticket minted at the same second as the revocation is the new
            # sign-in, not the old session, so only strictly older is refused
            if issued < revoked_epoch:
                return None
        return data
    except Exception:
        return None


def portal_or_manager(f):
    """Either a VoiceGuard manager login or a valid CMS portal sign-in."""
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        if _portal_user(request.headers.get('X-Portal-Ticket')
                        or request.args.get('t') or ''):
            return f(*args, **kwargs)
        user = get_token_user(get_request_token())
        if user and user.get('role') in ('admin', 'manager'):
            return f(*args, **kwargs)
        if session.get('logged_in'):
            return f(*args, **kwargs)
        return jsonify({'error': 'Sign in first'}), 401
    return decorated


def portal_admin_only(f):
    """The money pages. In the CMS, Admin sits above Manager, and a manager has
    no business seeing every payment and refund — so this checks for Admin
    specifically, on the server, not just in the menu."""
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
        if p:
            if p.get('a'):
                return f(*args, **kwargs)
            return jsonify({'error': 'Only an administrator can open the payments pages.'}), 403
        user = get_token_user(get_request_token())
        if (user and user.get('role') == 'admin') or session.get('role') == 'admin' \
           or session.get('admin'):
            return f(*args, **kwargs)
        return jsonify({'error': 'Administrators only'}), 403
    return decorated


def portal_manager_only(f):
    """Settings: managers and admins, from either door."""
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
        if p and (p.get('m') or p.get('a')):
            return f(*args, **kwargs)
        if p:
            return jsonify({'error': 'Managers only'}), 403
        user = get_token_user(get_request_token())
        if (user and user.get('role') in ('admin', 'manager')) or session.get('logged_in'):
            return f(*args, **kwargs)
        return jsonify({'error': 'Managers only'}), 403
    return decorated

def _portal_reviewer():
    """Someone signed in to the CMS portal who reviews calls: a QA reviewer,
    a manager, an admin or a team leader. Nov 18 2026: they could open the
    review tools but every save said "Unauthorized", because the review
    endpoints only knew the separate VoiceGuard sign-in, which most of them
    never had. They now count as signed in for those endpoints."""
    try:
        p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    except Exception:
        p = None
    if not p:
        return None
    if not (p.get('q') or p.get('a') or p.get('m') or _team_leader_agents(p.get('e')) is not None):
        return None
    return {'role': 'admin' if p.get('a') else 'manager' if p.get('m') else 'qa',
            'id': None, 'username': p.get('n'), 'full_name': p.get('n'),
            'portal': True, 'employee_id': p.get('e'),
            'is_qa': bool(p.get('q')), 'is_manager': bool(p.get('m') or p.get('a'))}


def require_login(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        user = get_token_user(get_request_token())
        if not user and (session.get('user_id') or session.get('admin')):
            user = {'role': session.get('role','admin'), 'id': session.get('user_id'),
                    'username': session.get('username'), 'full_name': session.get('full_name')}
        if not user:
            user = _portal_reviewer()
        if not user:
            return jsonify({'error': 'Unauthorized'}), 401
        return f(*args, **kwargs)
    return decorated

def current_user():
    user = get_token_user(get_request_token())
    if not user and (session.get('user_id') or session.get('admin')):
        user = {'role': session.get('role','admin'), 'id': session.get('user_id'),
                'username': session.get('username'), 'full_name': session.get('full_name')}
    if not user:
        user = _portal_reviewer()
    return user

def require_api_key(f):
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        data = request.json or {}
        key = data.get('api_key') or request.headers.get('X-API-Key', '')
        if key != VOICEGUARD_API_KEY:
            return jsonify({'error': 'Invalid or missing API key'}), 401
        return f(*args, **kwargs)
    return decorated

# ─── AUTH ─────────────────────────────────────────────────────────────────────
@app.route('/api/login', methods=['POST'])
def login():
    data = request.json
    username = (data.get('username', '') or '').strip()
    password_hash = hashlib.sha256(data.get('password', '').encode()).hexdigest()

    user_data = None

    try:
        conn = get_db()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('SELECT * FROM users WHERE username = %s AND status = %s', (username, 'active'))
        user = c.fetchone()
        if user and user['password_hash'] == password_hash:
            user_data = {'id': user['id'], 'role': user['role'],
                        'username': user['username'], 'full_name': user['full_name'] or user['username']}
            c.execute('UPDATE users SET last_login = NOW() WHERE id = %s', (user['id'],))
            conn.commit()
        conn.close()
    except Exception as e:
        print(f'Login error: {e}')

    if not user_data:
        if username == ADMIN_USERNAME and password_hash == ADMIN_PASSWORD:
            user_data = {'id': None, 'role': 'admin', 'username': username, 'full_name': 'Administrator'}

    if not user_data:
        return jsonify({'success': False, 'error': 'Invalid credentials'}), 401

    token = create_token(user_data)
    return jsonify({
        'success': True,
        'token': token,
        'role': user_data['role'],
        'full_name': user_data['full_name']
    })

@app.route('/api/logout', methods=['POST'])
def logout():
    token = get_request_token()
    if token:
        _token_cache.pop(token, None)
        try:
            conn = get_db()
            c = conn.cursor()
            c.execute('DELETE FROM auth_tokens WHERE token=%s', (token,))
            conn.commit()
            conn.close()
        except: pass
    session.clear()
    return jsonify({'success': True})

@app.route('/api/auth-check', methods=['GET'])
def auth_check():
    user = current_user()
    if user:
        return jsonify({'authenticated': True, 'role': user.get('role','admin'),
                       'username': user.get('username'), 'full_name': user.get('full_name')})
    return jsonify({'authenticated': False})

# ─── RULES ────────────────────────────────────────────────────────────────────
@app.route('/api/rules/<int:rule_id>/violations', methods=['GET'])
def get_rule_violations(rule_id):
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)

    # Get rule info
    c.execute('SELECT * FROM rules WHERE id=%s', (rule_id,))
    rule = c.fetchone()
    if not rule:
        conn.close()
        return jsonify({'error': 'Rule not found'}), 404

    rule = dict(rule)
    rule_desc = rule['description']

    # Find calls where this rule was violated from rule_results table — fetch then fuzzy match in Python
    # since Claude paraphrases rule text and exact substring matching misses most real matches
    c.execute('''
        SELECT rr.call_id, rr.rule_description, rr.evidence, rr.confidence,
               ca.agent_name, ca.account_name, ca.created_at,
               ca.overall_score, ca.status, ca.emotion
        FROM rule_results rr
        JOIN calls ca ON ca.call_id = rr.call_id
        WHERE rr.passed = false
        ORDER BY ca.created_at DESC
        LIMIT 2000
    ''')
    all_failed_results = c.fetchall()
    violations = []
    for row in all_failed_results:
        if row['rule_description'] and _rules_match(rule_desc, row['rule_description']):
            violations.append(dict(row))

    # Also search scorecard JSON for calls without rule_results entries
    if len(violations) < 5:
        c.execute('''
            SELECT call_id, agent_name, account_name, created_at,
                   overall_score, status, emotion, scorecard
            FROM calls
            WHERE overall_score > 0
            AND scorecard IS NOT NULL
            ORDER BY created_at DESC
            LIMIT 300
        ''')
        for row in c.fetchall():
            if any(v['call_id'] == row['call_id'] for v in violations):
                continue
            try:
                sc = json.loads(row['scorecard']) if isinstance(row['scorecard'], str) else row['scorecard']
                for rule_eval in sc.get('rules_evaluation', []):
                    if not rule_eval.get('passed') and _rules_match(rule_desc, rule_eval.get('rule','')):
                        violations.append({
                            'call_id': row['call_id'],
                            'agent_name': row['agent_name'],
                            'account_name': row['account_name'],
                            'created_at': row['created_at'],
                            'overall_score': row['overall_score'],
                            'status': row['status'],
                            'emotion': row['emotion'],
                            'evidence': rule_eval.get('evidence','')
                        })
                        break
            except: pass

    # Aggregate by agent
    agent_counts = {}
    for v in violations:
        name = v['agent_name'] or 'Unknown'
        if name not in agent_counts:
            agent_counts[name] = {'count': 0, 'calls': []}
        agent_counts[name]['count'] += 1
        if len(agent_counts[name]['calls']) < 5:
            agent_counts[name]['calls'].append(v)

    agents_summary = sorted(
        [{'agent': k, 'count': v['count'], 'calls': v['calls']} for k, v in agent_counts.items()],
        key=lambda x: x['count'], reverse=True
    )

    conn.close()
    return jsonify({
        'rule': rule,
        'total_violations': len(violations),
        'agents_summary': agents_summary,
        'recent_violations': violations[:20]
    })

@app.route('/api/rules', methods=['GET'])
def get_rules():
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM rules ORDER BY severity DESC, id ASC')
    rules = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify(rules)

@app.route('/api/rules', methods=['POST'])
@require_manager
def add_rule():
    data = request.json
    description = data.get('description', '').strip()
    if not description:
        return jsonify({'error': 'Description required'}), 400
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('INSERT INTO rules (description, category, severity) VALUES (%s,%s,%s) RETURNING *',
              (description, data.get('category','Behavior'), data.get('severity','Warning')))
    rule = dict(c.fetchone())
    conn.commit()
    conn.close()
    return jsonify(rule), 201

@app.route('/api/rules/<int:rule_id>', methods=['PUT'])
@require_manager
def update_rule(rule_id):
    data = request.json
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM rules WHERE id=%s', (rule_id,))
    rule = c.fetchone()
    if not rule:
        conn.close()
        return jsonify({'error': 'Not found'}), 404

    old_severity = rule['severity']
    new_severity = data.get('severity', rule['severity'])
    new_description = data.get('description', rule['description'])

    c.execute('UPDATE rules SET description=%s, category=%s, severity=%s, active=%s WHERE id=%s RETURNING *',
              (new_description, data.get('category', rule['category']),
               new_severity, data.get('active', rule['active']), rule_id))
    updated = dict(c.fetchone())
    conn.commit()

    relabeled_count = 0
    if new_severity != old_severity:
        relabeled_count = relabel_rule_severity_in_past_calls(c, conn, rule['description'], new_severity)

    conn.close()
    updated['relabeled_calls'] = relabeled_count
    return jsonify(updated)

def relabel_rule_severity_in_past_calls(c, conn, rule_description, new_severity):
    """
    Updates severity of this rule across all past calls' rule_results and scorecard JSON,
    then recalculates flag counts and status for any affected call.
    Does NOT re-run AI scoring — overall_score is left untouched.
    Uses fuzzy keyword matching since Claude paraphrases rule text when scoring.
    """
    rule_keywords = _rule_keywords(rule_description)
    if not rule_keywords:
        return 0

    # 1. Update rule_results table — fetch all distinct rule_description values once, match in Python
    c.execute('SELECT DISTINCT rule_description, call_id FROM rule_results WHERE passed IS NOT NULL')
    all_results = c.fetchall()
    matching_call_ids_from_results = set()
    matching_descriptions = set()
    for row in all_results:
        if row['rule_description'] and _rules_match(rule_description, row['rule_description']):
            matching_descriptions.add(row['rule_description'])
            matching_call_ids_from_results.add(row['call_id'])

    if matching_descriptions:
        for desc in matching_descriptions:
            c.execute('UPDATE rule_results SET severity=%s WHERE rule_description=%s', (new_severity, desc))

    # 2. Find calls whose scorecard JSON mentions a similar rule (covers calls without rule_results rows)
    c.execute('''
        SELECT call_id, scorecard FROM calls
        WHERE scorecard IS NOT NULL AND scorecard != '{}'
        AND overall_score > 0
    ''')
    scorecard_rows = c.fetchall()

    affected_calls = set(matching_call_ids_from_results)

    for row in scorecard_rows:
        call_id = row['call_id']
        try:
            sc = json.loads(row['scorecard']) if isinstance(row['scorecard'], str) else row['scorecard']
            changed = False
            matched_rule_texts = set()

            for rule_eval in sc.get('rules_evaluation', []):
                rtext = rule_eval.get('rule', '')
                if rtext and _rules_match(rule_description, rtext):
                    rule_eval['severity'] = new_severity
                    matched_rule_texts.add(rtext.lower())
                    changed = True

            if matched_rule_texts:
                for flag in sc.get('flags', []):
                    flag_text = (flag.get('title','') + ' ' + flag.get('description','')).lower()
                    if any(_rules_match(rtext, flag_text, threshold=0.3) for rtext in matched_rule_texts):
                        flag['severity'] = new_severity
                        changed = True

            if changed:
                new_critical_count = sum(1 for f in sc.get('flags', []) if f.get('severity') == 'Critical')
                new_warning_count = sum(1 for f in sc.get('flags', []) if f.get('severity') == 'Warning')
                total_flags = len(sc.get('flags', []))

                if new_critical_count > 0:
                    new_status = 'Critical'
                elif new_warning_count > 0 or total_flags > 0:
                    new_status = 'Review'
                else:
                    new_status = 'Passed'

                c.execute('UPDATE calls SET scorecard=%s, flags=%s, status=%s WHERE call_id=%s',
                          (json.dumps(sc), total_flags, new_status, call_id))
                affected_calls.add(call_id)
        except Exception as e:
            print(f'[Relabel] Skipped call {call_id}: {e}')

    conn.commit()
    return len(affected_calls)

@app.route('/api/rules/<int:rule_id>', methods=['DELETE'])
@require_manager
def delete_rule(rule_id):
    conn = get_db()
    c = conn.cursor()
    c.execute('DELETE FROM rules WHERE id=%s', (rule_id,))
    conn.commit()
    conn.close()
    return jsonify({'success': True})

@app.route('/api/rules/<int:rule_id>/toggle', methods=['POST'])
@require_manager
def toggle_rule(rule_id):
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM rules WHERE id=%s', (rule_id,))
    rule = c.fetchone()
    if not rule:
        conn.close()
        return jsonify({'error': 'Not found'}), 404
    new_active = 0 if rule['active'] else 1
    c.execute('UPDATE rules SET active=%s WHERE id=%s RETURNING *', (new_active, rule_id))
    updated = dict(c.fetchone())
    conn.commit()
    conn.close()
    return jsonify(updated)

# ─── COSTS ────────────────────────────────────────────────────────────────────
@app.route('/api/costs', methods=['GET'])
@require_admin
def get_costs():
    month = request.args.get('month', datetime.now().strftime('%Y-%m'))
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)

    # API usage by service for this month
    c.execute('''
        SELECT
            service,
            COUNT(*) as api_calls,
            SUM(input_tokens) as total_input_tokens,
            SUM(output_tokens) as total_output_tokens,
            SUM(audio_seconds) as total_audio_seconds,
            SUM(cost_usd) as total_cost,
            DATE(used_at) as day
        FROM api_usage
        WHERE TO_CHAR(used_at, 'YYYY-MM') = %s
        GROUP BY service, DATE(used_at)
        ORDER BY day ASC
    ''', (month,))
    usage_by_day = [dict(r) for r in c.fetchall()]

    # Totals by service
    c.execute('''
        SELECT
            service,
            COUNT(*) as api_calls,
            SUM(input_tokens) as total_input_tokens,
            SUM(output_tokens) as total_output_tokens,
            SUM(audio_seconds) as total_audio_seconds,
            ROUND(SUM(cost_usd)::numeric, 4) as total_cost
        FROM api_usage
        WHERE TO_CHAR(used_at, 'YYYY-MM') = %s
        GROUP BY service
    ''', (month,))
    usage_totals = {r['service']: dict(r) for r in c.fetchall()}

    # Manual costs for this month
    c.execute('''
        SELECT * FROM manual_costs
        WHERE billing_month = %s
        ORDER BY service ASC
    ''', (month,))
    manual = [dict(r) for r in c.fetchall()]

    # All-time totals
    c.execute('SELECT ROUND(SUM(cost_usd)::numeric, 4) as total FROM api_usage')
    alltime_api = c.fetchone()['total'] or 0

    c.execute('SELECT ROUND(SUM(cost_usd)::numeric, 2) as total FROM manual_costs')
    alltime_manual = c.fetchone()['total'] or 0

    # Monthly totals for chart (last 6 months)
    c.execute('''
        SELECT
            TO_CHAR(used_at, 'YYYY-MM') as month,
            ROUND(SUM(cost_usd)::numeric, 4) as api_cost
        FROM api_usage
        GROUP BY TO_CHAR(used_at, 'YYYY-MM')
        ORDER BY month DESC LIMIT 6
    ''')
    monthly = [dict(r) for r in c.fetchall()]

    conn.close()

    claude_total = float(usage_totals.get('claude', {}).get('total_cost', 0) or 0)
    gemini_total = float(usage_totals.get('gemini', {}).get('total_cost', 0) or 0)
    manual_total = sum(float(m['cost_usd']) for m in manual)
    month_total = claude_total + gemini_total + manual_total

    return jsonify({
        'month': month,
        'usage_totals': usage_totals,
        'usage_by_day': usage_by_day,
        'manual_costs': manual,
        'monthly_history': monthly,
        'summary': {
            'claude': round(claude_total, 4),
            'gemini': round(gemini_total, 4),
            'manual': round(manual_total, 2),
            'month_total': round(month_total, 2),
            'alltime_api': float(alltime_api),
            'alltime_total': round(float(alltime_api) + float(alltime_manual), 2)
        }
    })

@app.route('/api/costs/manual', methods=['POST'])
@require_admin
def add_manual_cost():
    data = request.json
    service = data.get('service', '').strip()
    description = data.get('description', '').strip()
    cost_usd = float(data.get('cost_usd', 0))
    billing_month = data.get('billing_month', datetime.now().strftime('%Y-%m'))
    if not service or cost_usd <= 0:
        return jsonify({'error': 'Service and cost required'}), 400
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''INSERT INTO manual_costs (service, description, cost_usd, billing_month)
                 VALUES (%s, %s, %s, %s) RETURNING *''',
              (service, description, cost_usd, billing_month))
    row = dict(c.fetchone())
    conn.commit()
    conn.close()
    return jsonify(row), 201

@app.route('/api/costs/manual/<int:cost_id>', methods=['DELETE'])
@require_admin
def delete_manual_cost(cost_id):
    conn = get_db()
    c = conn.cursor()
    c.execute('DELETE FROM manual_costs WHERE id=%s', (cost_id,))
    conn.commit()
    conn.close()
    return jsonify({'success': True})
@app.route('/api/qa-users', methods=['GET'])
@portal_manager_only
def get_qa_users():
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''
        SELECT u.*,
            COUNT(DISTINCT a.id) as assigned_agents,
            COUNT(DISTINCT c.id) as total_calls_covered,
            AVG(c.overall_score) as avg_score_covered,
            COUNT(DISTINCT r.id) as resolutions_done,
            AVG(r.ai_resolution_score) as avg_resolution_score
        FROM users u
        LEFT JOIN agents a ON a.assigned_qa_user_id = u.id
        LEFT JOIN calls c ON c.agent_name = a.name AND c.status IN ('Review','Critical','Passed')
        LEFT JOIN resolutions r ON r.qa_user_id = u.id
        WHERE u.role IN ('qa_user', 'manager')
        GROUP BY u.id
        ORDER BY u.full_name ASC
    ''')
    users = [dict(u) for u in c.fetchall()]
    conn.close()
    # Remove password hash from response
    for u in users:
        u.pop('password_hash', None)
    return jsonify(users)

@app.route('/api/qa-users', methods=['POST'])
@require_manager
def create_qa_user():
    acting_user = current_user()
    acting_role = acting_user.get('role') if acting_user else 'admin'
    data = request.json
    username = (data.get('username') or '').strip()
    password = data.get('password') or ''
    full_name = (data.get('full_name') or '').strip()
    role = data.get('role', 'qa_user')
    if role not in ('qa_user', 'manager'):
        role = 'qa_user'
    # Only admins can create managers. A manager can only create qa_users.
    if role == 'manager' and acting_role != 'admin':
        return jsonify({'error': 'Only an admin can create manager accounts.'}), 403
    if not username or not password:
        return jsonify({'error': 'Username and password required'}), 400
    password_hash = hashlib.sha256(password.encode()).hexdigest()
    try:
        conn = get_db()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('''INSERT INTO users (username, password_hash, full_name, role)
                     VALUES (%s, %s, %s, %s) RETURNING id, username, full_name, role, status, created_at''',
                  (username, password_hash, full_name, role))
        user = dict(c.fetchone())
        conn.commit()
        conn.close()
        return jsonify(user), 201
    except Exception as e:
        return jsonify({'error': str(e)}), 400

@app.route('/api/qa-users/<int:user_id>/drilldown', methods=['GET'])
@portal_manager_only
def qa_user_drilldown(user_id):
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)

    # User info
    c.execute('SELECT * FROM users WHERE id=%s', (user_id,))
    user = dict(c.fetchone() or {})
    user.pop('password_hash', None)

    # Assigned agents with their stats
    c.execute('''
        SELECT a.*,
            COUNT(c.id) as total_calls,
            COUNT(CASE WHEN c.overall_score > 0 THEN 1 END) as scored_calls,
            COUNT(CASE WHEN c.status IN ('Review','Critical') AND c.overall_score > 0 THEN 1 END) as flagged_calls,
            ROUND(AVG(CASE WHEN c.overall_score > 0 THEN c.overall_score END)) as avg_score
        FROM agents a
        LEFT JOIN calls c ON c.agent_name = a.name
        WHERE a.assigned_qa_user_id = %s
        GROUP BY a.id ORDER BY a.name ASC
    ''', (user_id,))
    agents = [dict(a) for a in c.fetchall()]

    # Recent resolutions with call info
    c.execute('''
        SELECT r.*, ca.agent_name, ca.account_name, ca.overall_score, ca.status as call_status
        FROM resolutions r
        LEFT JOIN calls ca ON ca.call_id = r.call_id
        WHERE r.qa_user_id = %s
        ORDER BY r.resolved_at DESC LIMIT 20
    ''', (user_id,))
    resolutions = [dict(r) for r in c.fetchall()]

    # Unresolved flagged calls (Review/Critical with no resolution)
    c.execute('''
        SELECT c.call_id, c.agent_name, c.account_name, c.overall_score,
               c.status, c.flags, c.created_at, c.summary, c.human_review_reason
        FROM calls c
        JOIN agents a ON a.name = c.agent_name
        LEFT JOIN resolutions r ON r.call_id = c.call_id AND r.qa_user_id = %s
        WHERE a.assigned_qa_user_id = %s
        AND c.status IN ('Review','Critical')
        AND c.overall_score > 0
        AND r.id IS NULL
        ORDER BY c.status DESC, c.overall_score ASC
        LIMIT 30
    ''', (user_id, user_id))
    unresolved = [dict(u) for u in c.fetchall()]

    # Performance summary
    total_flagged = sum(a.get('flagged_calls',0) or 0 for a in agents)
    total_resolved = len(resolutions)
    avg_res_score = round(sum(r.get('ai_resolution_score',0) or 0 for r in resolutions) / max(len(resolutions),1))
    coverage = round((total_resolved / max(total_flagged,1)) * 100)

    conn.close()
    return jsonify({
        'user': user,
        'agents': agents,
        'resolutions': resolutions,
        'unresolved': unresolved,
        'summary': {
            'assigned_agents': len(agents),
            'total_calls_covered': sum(a.get('total_calls',0) or 0 for a in agents),
            'total_flagged': total_flagged,
            'total_resolved': total_resolved,
            'coverage_pct': coverage,
            'avg_resolution_score': avg_res_score,
            'unresolved_count': len(unresolved)
        }
    })

@app.route('/api/qa-users/<int:user_id>', methods=['PUT'])
@require_manager
def update_qa_user(user_id):
    data = request.json
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM users WHERE id=%s AND role=%s', (user_id, 'qa_user'))
    user = c.fetchone()
    if not user:
        conn.close()
        return jsonify({'error': 'Not found'}), 404
    updates = {}
    if data.get('full_name'): updates['full_name'] = data['full_name']
    if data.get('status'): updates['status'] = data['status']
    if data.get('password'):
        updates['password_hash'] = hashlib.sha256(data['password'].encode()).hexdigest()
    if updates:
        set_clause = ', '.join(f'{k}=%s' for k in updates)
        c.execute(f'UPDATE users SET {set_clause} WHERE id=%s', (*updates.values(), user_id))
        conn.commit()
    conn.close()
    return jsonify({'success': True})

@app.route('/api/qa-users/<int:user_id>', methods=['DELETE'])
@require_manager
def delete_qa_user(user_id):
    conn = get_db()
    c = conn.cursor()
    # Unassign all agents from this user first
    c.execute('UPDATE agents SET assigned_qa_user_id=NULL WHERE assigned_qa_user_id=%s', (user_id,))
    c.execute('DELETE FROM users WHERE id=%s AND role=%s', (user_id, 'qa_user'))
    conn.commit()
    conn.close()
    return jsonify({'success': True})

@app.route('/api/qa-users/<int:user_id>/assign', methods=['POST'])
@portal_manager_only
def assign_agents_to_qa_user(user_id):
    """Assign call agents to a QA user. Replaces existing assignments."""
    data = request.json
    agent_ids = data.get('agent_ids', [])
    conn = get_db()
    c = conn.cursor()
    # Remove this QA user from all agents first
    c.execute('UPDATE agents SET assigned_qa_user_id=NULL WHERE assigned_qa_user_id=%s', (user_id,))
    # Assign selected agents
    if agent_ids:
        c.execute(f'UPDATE agents SET assigned_qa_user_id=%s WHERE id = ANY(%s)', (user_id, agent_ids))
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'assigned': len(agent_ids)})

@app.route('/api/qa-users/<int:user_id>/assignments', methods=['GET'])
@portal_manager_only
def get_qa_user_assignments(user_id):
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''
        SELECT a.*, COUNT(c.id) as total_calls, AVG(c.overall_score) as avg_score,
            COUNT(CASE WHEN c.status IN (\'Review\',\'Critical\') AND c.overall_score > 0 THEN 1 END) as needs_review
        FROM agents a
        LEFT JOIN calls c ON c.agent_name = a.name
        WHERE a.assigned_qa_user_id = %s
        GROUP BY a.id ORDER BY a.name ASC
    ''', (user_id,))
    agents = [dict(a) for a in c.fetchall()]
    conn.close()
    return jsonify(agents)

@app.route('/api/qa-users/performance', methods=['GET'])
@portal_manager_only
def qa_user_performance():
    """How each QA reviewer is doing.

    This used to count through agents.assigned_qa_user_id — the single-reviewer
    column from before an agent could have several reviewers. Nothing writes to
    it any more, so the page showed nobody assigned to anybody. It now reads
    qa_assignments, which is where assignments actually live, and matches
    reviewers to calls by EMPLOYEE ID rather than by name.
    """
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    try:
        c.execute("""
            WITH mine AS (
                SELECT qa.reviewer_employee_id AS reviewer,
                       qa.agent_employee_id    AS agent_id,
                       ag.name                 AS agent_name
                FROM qa_assignments qa
                LEFT JOIN agents ag ON ag.employee_id = qa.agent_employee_id
            )
            SELECT m.reviewer                                   AS employee_id,
                   COUNT(DISTINCT m.agent_id)                   AS assigned_agents,
                   COUNT(DISTINCT CASE WHEN c.overall_score > 0
                                       THEN c.id END)           AS total_scored_calls,
                   COUNT(DISTINCT CASE WHEN c.status IN ('Review','Critical')
                                        AND c.overall_score > 0
                                       THEN c.id END)           AS flagged_calls,
                   COUNT(DISTINCT r.call_id)                    AS resolved_calls,
                   ROUND(AVG(r.ai_resolution_score))            AS avg_resolution_score,
                   ROUND(AVG(c.overall_score))                  AS avg_agent_score
            FROM mine m
            LEFT JOIN calls c
                   ON c.agent_name = m.agent_name
                  AND c.created_at > NOW() - INTERVAL '90 days'
            LEFT JOIN resolutions r
                   ON r.call_id = c.call_id
            GROUP BY m.reviewer
        """)
        rows = [dict(r) for r in c.fetchall()]

        # names come from the CMS, not from our users table
        names = {}
        try:
            import cms_db
            for a in cms_db.agent_list(include_left=True)['agents']:
                names[int(a['id'])] = a['name']
        except Exception as e:
            print('[qa] could not read names: ' + str(e)[:120])

        out = []
        for r in rows:
            eid = r.get('employee_id')
            if eid is None:
                continue
            flagged = int(r.get('flagged_calls') or 0)
            resolved = int(r.get('resolved_calls') or 0)
            out.append({
                'employee_id': int(eid),
                'name': names.get(int(eid), 'Employee %s' % eid),
                'assigned_agents': int(r.get('assigned_agents') or 0),
                'total_scored_calls': int(r.get('total_scored_calls') or 0),
                'flagged_calls': flagged,
                'resolved_calls': resolved,
                'still_waiting': max(0, flagged - resolved),
                'avg_resolution_score': (int(r['avg_resolution_score'])
                                         if r.get('avg_resolution_score') is not None else None),
                'avg_agent_score': (int(r['avg_agent_score'])
                                    if r.get('avg_agent_score') is not None else None),
            })
        conn.close()
        out.sort(key=lambda x: -x['still_waiting'])
        return jsonify({'reviewers': out, 'window': 'last 90 days',
                        'note': ('Counted from the QA assignments table. An agent can have '
                                 'several reviewers, so a call can appear for more than one.')})
    except Exception as e:
        try:
            conn.close()
        except Exception:
            pass
        return jsonify({'error': str(e)[:220], 'reviewers': []}), 400


# ─── RESOLUTIONS ──────────────────────────────────────────────────────────────
@app.route('/api/resolutions', methods=['POST'])
@require_login
def submit_resolution():
    """QA user submits resolution for a flagged call."""
    data = request.json
    call_id = data.get('call_id')
    actions_taken = (data.get('actions_taken') or '').strip()
    user = current_user()
    if not user:
        return jsonify({'error': 'Not logged in'}), 401
    if not call_id or not actions_taken:
        return jsonify({'error': 'call_id and actions_taken required'}), 400

    # Get call details for AI scoring
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM calls WHERE call_id=%s', (call_id,))
    call = c.fetchone()
    if not call:
        conn.close()
        return jsonify({'error': 'Call not found'}), 404

    # AI scores the resolution
    ai_score = 0
    ai_feedback = ''
    try:
        import anthropic as anthropic_lib
        client = anthropic_lib.Anthropic(api_key=os.getenv('ANTHROPIC_API_KEY'), timeout=120.0, max_retries=2)
        sc = call.get('scorecard') or '{}'
        if isinstance(sc, str): sc = json.loads(sc)
        flags = sc.get('flags', [])
        flags_text = '\n'.join([f"- {f.get('title','')}: {f.get('description','')}" for f in flags]) or 'No flags'
        prompt = f"""You are evaluating a QA reviewer's response to a flagged call center call.

Call summary: {call.get('summary','N/A')}
Call score: {call.get('overall_score',0)}%
Flags identified:
{flags_text}

QA reviewer's actions taken:
{actions_taken}

Score the QA reviewer's response from 0-100 based on:
- Did they correctly understand what went wrong? (30 points)
- Were their actions appropriate and specific? (40 points)
- Was their response thorough and professional? (30 points)

Respond with ONLY valid JSON:
{{"score": 0-100, "feedback": "2-3 sentence assessment of what they did well and what could be better"}}"""
        msg = client.messages.create(
            model='claude-sonnet-4-6',
            max_tokens=300,
            messages=[{'role': 'user', 'content': prompt}]
        )
        text = msg.content[0].text.strip()
        start = text.find('{')
        end = text.rfind('}') + 1
        if start >= 0 and end > start:
            result = json.loads(text[start:end])
            ai_score = result.get('score', 0)
            ai_feedback = result.get('feedback', '')
    except Exception as e:
        print(f'Resolution AI scoring failed: {e}')

    # Save resolution
    c.execute('''INSERT INTO resolutions (call_id, qa_user_id, actions_taken, ai_resolution_score, ai_resolution_feedback)
                 VALUES (%s, %s, %s, %s, %s) RETURNING *''',
              (call_id, user['id'], actions_taken, ai_score, ai_feedback))
    resolution = dict(c.fetchone())
    conn.commit()
    conn.close()

    return jsonify({'success': True, 'ai_score': ai_score, 'ai_feedback': ai_feedback, 'resolution': resolution})

@app.route('/api/resolutions/<call_id>', methods=['GET'])
@require_login
def get_resolution(call_id):
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''SELECT r.*, u.full_name as qa_user_name
                 FROM resolutions r JOIN users u ON r.qa_user_id = u.id
                 WHERE r.call_id = %s ORDER BY r.resolved_at DESC LIMIT 1''', (call_id,))
    res = c.fetchone()
    conn.close()
    return jsonify(dict(res) if res else {})

# ─── AGENTS ───────────────────────────────────────────────────────────────────
@app.route('/api/agent-profile/<path:agent_name>', methods=['GET'])
def agent_profile(agent_name):
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)

    # Agent info
    c.execute('SELECT * FROM agents WHERE name=%s', (agent_name,))
    agent = dict(c.fetchone() or {'name': agent_name, 'extension': '—'})

    # All scored calls
    c.execute('''
        SELECT call_id, overall_score, status, emotion, flags, duration,
               billed_minutes, call_end_first, call_notes, notes_score,
               scorecard, summary, coaching_notes, created_at, account_name,
               requires_human_review, agent_qos_tx, agent_qos_rx
        FROM calls
        WHERE agent_name=%s AND overall_score > 0
        ORDER BY created_at DESC
        LIMIT 100
    ''', (agent_name,))
    calls = [dict(c) for c in c.fetchall()]

    # Category averages
    cat_totals = {}
    cat_counts = {}
    flag_counts = {}
    emotion_counts = {}
    notes_scores = []

    for call in calls:
        # Notes
        if call.get('notes_score') is not None:
            notes_scores.append(call['notes_score'])

        # Emotion
        emo = call.get('emotion') or ''
        if emo:
            emotion_counts[emo] = emotion_counts.get(emo, 0) + 1

        # Scorecard
        sc = call.get('scorecard') or '{}'
        if isinstance(sc, str):
            try: sc = json.loads(sc)
            except: sc = {}

        cat_scores = sc.get('category_scores', {})
        for cat, val in cat_scores.items():
            score = val.get('score', 0) if isinstance(val, dict) else 0
            cat_totals[cat] = cat_totals.get(cat, 0) + score
            cat_counts[cat] = cat_counts.get(cat, 0) + 1

        # Flags
        for flag in sc.get('flags', []):
            title = flag.get('title', 'Unknown')
            flag_counts[title] = flag_counts.get(title, 0) + 1

    # Build category averages
    cat_averages = {}
    for cat in cat_totals:
        cat_averages[cat] = round(cat_totals[cat] / cat_counts[cat])

    # Top flags
    top_flags = sorted(flag_counts.items(), key=lambda x: x[1], reverse=True)[:8]

    # Overall stats
    scored = [c for c in calls if c['overall_score'] > 0]
    avg_score = round(sum(c['overall_score'] for c in scored) / max(len(scored), 1))
    passed = sum(1 for c in scored if c['status'] == 'Passed')
    review = sum(1 for c in scored if c['status'] == 'Review')
    critical = sum(1 for c in scored if c['status'] == 'Critical')
    avg_notes = round(sum(notes_scores) / max(len(notes_scores), 1)) if notes_scores else 0
    total_flags = sum(c.get('flags', 0) or 0 for c in scored)
    dropped = sum(1 for c in calls if c.get('call_end_first') == 'drop')
    agent_ended = sum(1 for c in calls if c.get('call_end_first') == 'agent')

    # Recent trend (last 10 calls avg vs previous 10)
    recent = scored[:10]
    older = scored[10:20]
    recent_avg = round(sum(c['overall_score'] for c in recent) / max(len(recent), 1)) if recent else 0
    older_avg = round(sum(c['overall_score'] for c in older) / max(len(older), 1)) if older else 0
    trend = 'improving' if recent_avg > older_avg + 3 else 'declining' if recent_avg < older_avg - 3 else 'stable'

    # Total calls including unscored
    c.execute('SELECT COUNT(*) as total FROM calls WHERE agent_name=%s', (agent_name,))
    total_calls = c.fetchone()['total']

    conn.close()

    return jsonify({
        'agent': agent,
        'stats': {
            'total_calls': total_calls,
            'scored_calls': len(scored),
            'avg_score': avg_score,
            'passed': passed,
            'review': review,
            'critical': critical,
            'avg_notes': avg_notes,
            'total_flags': total_flags,
            'dropped_calls': dropped,
            'agent_ended_calls': agent_ended,
            'recent_avg': recent_avg,
            'older_avg': older_avg,
            'trend': trend
        },
        'category_averages': cat_averages,
        'top_flags': top_flags,
        'emotion_distribution': emotion_counts,
        'recent_calls': calls[:20]
    })

@app.route('/api/agents', methods=['GET'])
def get_agents():
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    user = current_user()
    if user and user['role'] == 'qa_user':
        c.execute('''
            SELECT a.*, COUNT(c.id) as total_calls, AVG(c.overall_score) as avg_score
            FROM agents a
            LEFT JOIN calls c ON c.agent_name = a.name
            WHERE a.assigned_qa_user_id = %s
            GROUP BY a.id ORDER BY a.name ASC
        ''', (user['id'],))
    else:
        c.execute('''
            SELECT a.*, COUNT(c.id) as total_calls, AVG(c.overall_score) as avg_score,
                u.full_name as qa_user_name, u.username as qa_user_username
            FROM agents a
            LEFT JOIN calls c ON c.agent_name = a.name
            LEFT JOIN users u ON u.id = a.assigned_qa_user_id
            GROUP BY a.id, u.id ORDER BY a.name ASC
        ''')
    agents = [dict(a) for a in c.fetchall()]
    conn.close()
    return jsonify(agents)

@require_admin
def add_agent():
    # the old dashboard's "add agent" (local agents table). It used to own
    # POST /api/agents, which answered before the CMS route below and turned
    # every portal "New agent" into "Unauthorized"; it is now reached from there.
    data = request.json
    if not data.get('name') or not data.get('extension'):
        return jsonify({'error': 'Name and extension required'}), 400
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('INSERT INTO agents (name, extension, email, photo, status) VALUES (%s,%s,%s,%s,%s) RETURNING *',
              (data['name'], data['extension'], data.get('email',''), data.get('photo',''), data.get('status','active')))
    agent = dict(c.fetchone())
    conn.commit()
    conn.close()
    return jsonify(agent), 201

@app.route('/api/agents/<int:agent_id>', methods=['PUT'])
@require_admin
def update_agent(agent_id):
    data = request.json
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM agents WHERE id=%s', (agent_id,))
    agent = c.fetchone()
    if not agent:
        conn.close()
        return jsonify({'error': 'Not found'}), 404
    c.execute('UPDATE agents SET name=%s, extension=%s, email=%s, photo=%s, status=%s WHERE id=%s RETURNING *',
              (data.get('name', agent['name']), data.get('extension', agent['extension']),
               data.get('email', agent['email']), data.get('photo', agent['photo']),
               data.get('status', agent['status']), agent_id))
    updated = dict(c.fetchone())
    conn.commit()
    conn.close()
    return jsonify(updated)

@app.route('/api/agents/<int:agent_id>', methods=['DELETE'])
@require_admin
def delete_agent(agent_id):
    conn = get_db()
    c = conn.cursor()
    c.execute('DELETE FROM agents WHERE id=%s', (agent_id,))
    conn.commit()
    conn.close()
    return jsonify({'success': True})

# ─── CALLS ────────────────────────────────────────────────────────────────────
_COUNT_CACHE = {}


@app.route('/api/calls/summary', methods=['GET'])
def calls_summary():
    """Each agent's totals for a chosen period.

    The question behind the filters is usually "how is everyone doing this
    week", and answering it by counting rows in the browser would only ever
    cover the page on screen.
    """
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    where, params = ['overall_score > 0'], []
    for arg, clause in (('date_from', 'created_at >= %s'), ('date_to', 'created_at <= %s')):
        v = (request.args.get(arg) or '').strip()
        if v:
            where.append(clause)
            params.append(v)
    agent = (request.args.get('agent') or '').strip()
    if agent:
        # names sometimes arrive with a stray space ("Bryan "), so compare trimmed
        where.append('TRIM(agent_name) = %s')
        params.append(agent)
    # Deliberately NOT filtered to calls awaiting review. The question is "what
    # is this agent's score for the month", and answering it from the review
    # queue alone would report a number drawn from their worst calls. How many
    # need reviewing is a separate column below.
    needs_only = request.args.get('needs_review') in ('1', 'true', 'yes')

    clause = ' AND '.join(where)
    try:
        c.execute(f'''
            SELECT TRIM(agent_name) AS agent_name,
                   COUNT(*) AS calls,
                   ROUND(AVG(overall_score)::numeric, 1) AS avg_score,
                   MIN(overall_score) AS worst,
                   MAX(overall_score) AS best,
                   SUM(CASE WHEN status = 'Critical' THEN 1 ELSE 0 END) AS critical,
                   SUM(CASE WHEN requires_human_review OR status = 'Critical'
                            THEN 1 ELSE 0 END) AS needs_review,
                   ROUND(AVG(COALESCE(notes_score, 0))::numeric, 1) AS avg_notes,
                   SUM(COALESCE(call_duration_seconds, 0)) AS seconds
            FROM calls WHERE {clause}
            GROUP BY TRIM(agent_name)
            ORDER BY AVG(overall_score) ASC
        ''', params)
        rows = [dict(r) for r in c.fetchall()]

        c.execute(f'''SELECT COUNT(*) AS calls,
                            ROUND(AVG(overall_score)::numeric, 1) AS avg_score,
                            SUM(CASE WHEN status = 'Critical' THEN 1 ELSE 0 END) AS critical
                     FROM calls WHERE {clause}''', params)
        overall = dict(c.fetchone() or {})
        conn.close()
        for r in rows:
            r['avg_score'] = float(r['avg_score'] or 0)
            r['avg_notes'] = float(r['avg_notes'] or 0)
            r['minutes'] = round((r.pop('seconds') or 0) / 60)
        return jsonify({'agents': rows, 'overall': overall,
                        'agent_count': len(rows)})
    except Exception as e:
        try:
            conn.close()
        except Exception:
            pass
        return jsonify({'error': str(e)[:200], 'agents': []}), 400


@app.route('/api/date-coverage', methods=['GET'])
def date_coverage():
    """What dates the calls actually carry.

    A row with no created_at can never match a date filter — not "greater
    than", not "less than" — so it disappears the moment anyone picks a range,
    while showing up perfectly well with no filter. That is exactly what
    "August comes up with nothing" looks like.
    """
    conn = get_db(); c = conn.cursor()
    out = {}
    try:
        c.execute("""SELECT COUNT(*),
                            SUM(CASE WHEN created_at IS NULL THEN 1 ELSE 0 END),
                            MIN(created_at), MAX(created_at)
                     FROM calls WHERE overall_score > 0""")
        r = c.fetchone()
        out = {'scored_calls': int(r[0] or 0),
               'with_no_date': int(r[1] or 0),
               'earliest': r[2].isoformat() if r[2] else None,
               'latest': r[3].isoformat() if r[3] else None}
        c.execute("""SELECT TO_CHAR(created_at, 'YYYY-MM') AS month, COUNT(*)
                     FROM calls WHERE overall_score > 0 AND created_at IS NOT NULL
                     GROUP BY 1 ORDER BY 1 DESC LIMIT 8""")
        out['by_month'] = [{'month': x[0], 'calls': int(x[1] or 0)} for x in c.fetchall()]
        conn.close()
        if out['with_no_date']:
            out['meaning'] = ('%d scored calls have no date at all. Those can never appear '
                              'when a date range is chosen, however wide — which is why a '
                              'month can look empty while the unfiltered list is full.'
                              % out['with_no_date'])
        elif not any(m['month'].startswith('2026-08') for m in out['by_month']):
            out['meaning'] = ('Every call has a date, but none of them fall in August — so '
                              'the filter is right and those calls were never scored.')
        else:
            out['meaning'] = 'Dates look complete; August has calls.'
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/agent-names', methods=['GET'])
def agent_names():
    """Names for the agent filter. It used to list only agents with a scored
    call, so anyone new was missing until their first call got a score. Now it
    is every active agent in the CMS plus anyone with calls here, and the ones
    with no scored call yet are listed in 'unscored' so the page can say so."""
    def build():
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT TRIM(agent_name), MAX(CASE WHEN overall_score > 0 THEN 1 ELSE 0 END)
                     FROM calls
                     WHERE agent_name IS NOT NULL AND TRIM(agent_name) <> ''
                     GROUP BY TRIM(agent_name)""")
        scored = {}
        for name, has in c.fetchall():
            if name.lower().startswith('ext '):
                continue
            scored[name] = bool(has)
        conn.close()
        try:
            import cms_db
            for a in cms_db.agent_list()['agents']:
                n = (a.get('name') or '').strip()
                if n and n != '(no name)' and n not in scored:
                    scored[n] = False
        except Exception as e:
            print('[agent-names] CMS list unavailable: ' + str(e)[:120])
        names = sorted(scored, key=lambda x: x.lower())
        return {'agents': names, 'unscored': [n for n in names if not scored[n]]}
    return jsonify(_cached('agent-names-2', 300, build))


@app.route('/api/calls', methods=['GET'])
def get_calls():
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    page = int(request.args.get('page', 1))
    limit = int(request.args.get('limit', 25))
    offset = (page - 1) * limit
    user = current_user()

    date_from = request.args.get('date_from', '')  # ISO format: 2026-06-17T00:00:00
    date_to = request.args.get('date_to', '')

    date_clause = ''
    date_params = []
    if date_from:
        date_clause += ' AND calls.created_at >= %s'
        date_params.append(date_from)
    if date_to:
        date_clause += ' AND calls.created_at <= %s'
        date_params.append(date_to)

    # The Human Review page used to ask for 500 calls and throw most of them
    # away in the browser. Doing the same test in SQL returns the twenty or so
    # that actually need looking at, which is the difference between a slow
    # page and an instant one.
    # Filtering by agent and by score, done in SQL. Doing it in the browser
    # would only filter the page you can already see, which is the opposite of
    # what somebody wants when they ask "show me this agent's low scores".
    agent = (request.args.get('agent') or '').strip()
    if agent:
        date_clause += ' AND TRIM(calls.agent_name) = %s'
        date_params.append(agent)
    for arg, comparison in (('min_score', '>='), ('max_score', '<=')):
        raw = request.args.get(arg)
        if raw not in (None, ''):
            try:
                date_clause += ' AND calls.overall_score %s %%s' % comparison
                date_params.append(int(raw))
            except Exception:
                pass

    if request.args.get('needs_review') in ('1', 'true', 'yes'):
        date_clause += (" AND calls.overall_score > 0"
                        " AND calls.status NOT IN ('Processing', 'Failed')"
                        " AND (calls.requires_human_review = TRUE"
                        "      OR calls.status = 'Critical'"
                        "      OR (calls.status = 'Review' AND COALESCE(calls.flags, 0) > 0))")

    # The page waits on this count, and counting every row on every visit is
    # what made Call Review slow — the rows themselves are only 25. The exact
    # figure only drives the page numbers, so a minute-old count is fine.
    count_key = str(user and user.get('id')) + '|' + date_clause + '|' + str(date_params)
    hit = _COUNT_CACHE.get(count_key)
    total = hit[1] if (hit and (time.time() - hit[0]) < 60) else None

    if user and user['role'] == 'qa_user':
        if total is None:
            c.execute(f'SELECT COUNT(*) FROM calls JOIN agents ON agents.name = calls.agent_name WHERE agents.assigned_qa_user_id = %s{date_clause}',
                      [user['id']] + date_params)
            total = c.fetchone()['count']
            _COUNT_CACHE[count_key] = (time.time(), total)
        c.execute(f'''
            SELECT calls.call_id, calls.agent_name, calls.account_name, calls.customer_account_id,
                   calls.caller_id, calls.created_at, calls.duration, calls.billed_minutes,
                   calls.call_duration_seconds, calls.overall_score, calls.status, calls.emotion,
                   calls.flags, calls.call_end_first, calls.call_notes, calls.notes_score,
                   calls.requires_human_review, calls.agent_qos_tx, calls.agent_qos_rx,
                   calls.customer_qos_tx, calls.customer_qos_rx, calls.recording_url,
                   calls.error_message
            FROM calls
            JOIN agents ON agents.name = calls.agent_name
            WHERE agents.assigned_qa_user_id = %s{date_clause}
            ORDER BY calls.created_at DESC LIMIT %s OFFSET %s
        ''', [user['id']] + date_params + [limit, offset])
    else:
        where_clause = date_clause.replace(' AND ', 'WHERE ', 1) if date_clause else ''
        where_clause = where_clause.replace('calls.', '')
        if total is None:
            c.execute(f'SELECT COUNT(*) FROM calls {where_clause}', date_params)
            total = c.fetchone()['count']
            _COUNT_CACHE[count_key] = (time.time(), total)
        c.execute(f'''
            SELECT call_id, agent_name, account_name, customer_account_id, caller_id,
                   created_at, duration, billed_minutes, call_duration_seconds, overall_score,
                   status, emotion, flags, call_end_first, call_notes, notes_score,
                   requires_human_review, agent_qos_tx, agent_qos_rx, customer_qos_tx,
                   customer_qos_rx, recording_url, error_message
            FROM calls
            {where_clause}
            ORDER BY created_at DESC LIMIT %s OFFSET %s
        ''', date_params + [limit, offset])
    calls = [dict(c) for c in c.fetchall()]
    conn.close()
    return jsonify({
        'calls': calls,
        'total': total,
        'page': page,
        'limit': limit,
        'pages': max(1, -(-total // limit))  # ceiling division
    })

@app.route('/api/calls/<call_id>/recording', methods=['GET'])
def proxy_recording(call_id):
    """Proxy the recording file so browser can download it."""
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT recording_url, agent_name, account_name FROM calls WHERE call_id=%s', (call_id,))
    call = c.fetchone()
    conn.close()
    if not call or not call['recording_url']:
        return jsonify({'error': 'Recording not found'}), 404
    url = call['recording_url'].strip().rstrip(':').rstrip('/')
    try:
        req = urllib.request.Request(url, headers={'User-Agent': 'VoiceGuard/1.0'})
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = resp.read()
        agent = (call['agent_name'] or 'agent').replace(' ','_')
        filename = f"call_{call_id[-8:]}_{agent}.wav"
        from flask import Response
        return Response(
            data,
            mimetype='audio/wav',
            headers={
                'Content-Disposition': f'attachment; filename="{filename}"',
                'Content-Length': len(data)
            }
        )
    except Exception as e:
        return jsonify({'error': f'Could not download recording: {str(e)}'}), 500

@app.route('/api/calls/<call_id>', methods=['GET'])
def get_call(call_id):
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM calls WHERE call_id=%s', (call_id,))
    call = c.fetchone()
    if not call:
        conn.close()
        return jsonify({'error': 'Not found'}), 404
    c.execute('SELECT * FROM rule_results WHERE call_id=%s ORDER BY severity DESC', (call_id,))
    rule_results = [dict(r) for r in c.fetchall()]
    conn.close()
    result = dict(call)
    result['rule_results'] = rule_results
    return jsonify(result)

# ─── STATS ────────────────────────────────────────────────────────────────────
@app.route('/api/stats', methods=['GET'])
def get_stats():
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute("SELECT COUNT(*) as v FROM calls WHERE status != 'Processing'")
    total_calls = c.fetchone()['v']
    c.execute("SELECT AVG(overall_score) as v FROM calls WHERE overall_score > 0")
    avg_score = c.fetchone()['v'] or 0
    c.execute("SELECT COUNT(*) as v FROM calls WHERE status='Critical' AND overall_score > 0")
    critical_flags = c.fetchone()['v']
    c.execute("SELECT COUNT(DISTINCT agent_name) as v FROM calls WHERE overall_score < 70 AND overall_score > 0")
    needs_coaching = c.fetchone()['v']
    c.execute("SELECT COUNT(*) as v FROM rules WHERE active=1")
    active_rules = c.fetchone()['v']
    c.execute("SELECT COUNT(*) as v FROM agents WHERE status='active'")
    active_agents = c.fetchone()['v']
    c.execute("SELECT COUNT(*) as v FROM calls WHERE (requires_human_review=true OR status='Critical') AND overall_score > 0")
    needs_review = c.fetchone()['v']
    c.execute("SELECT COUNT(*) as v FROM calls WHERE call_end_first='drop' AND callback_made=false AND status != 'Processing'")
    unresolved_drops = c.fetchone()['v']

    # Category averages from scorecard JSON
    cat_avgs = {}
    try:
        c.execute("""
            SELECT
                ROUND(AVG((scorecard::json->'category_scores'->'accuracy_and_information'->>'score')::numeric)) as accuracy,
                ROUND(AVG((scorecard::json->'category_scores'->'customer_service_quality'->>'score')::numeric)) as customer_service,
                ROUND(AVG((scorecard::json->'category_scores'->'active_listening'->>'score')::numeric)) as active_listening,
                ROUND(AVG((scorecard::json->'category_scores'->'compliance_and_handling'->>'score')::numeric)) as compliance,
                ROUND(AVG((scorecard::json->'category_scores'->'emotion_management'->>'score')::numeric)) as emotion_management,
                ROUND(AVG((scorecard::json->'category_scores'->'documentation_quality'->>'score')::numeric)) as documentation,
                ROUND(AVG((scorecard::json->'category_scores'->'script_and_language'->>'score')::numeric)) as script,
                ROUND(AVG((scorecard::json->'category_scores'->'call_closure'->>'score')::numeric)) as call_closure
            FROM calls WHERE overall_score > 0 AND scorecard IS NOT NULL AND scorecard != '{}'
        """)
        row = c.fetchone()
        if row:
            cat_avgs = {
                'accuracy_and_information': int(row['accuracy'] or 0),
                'customer_service_quality': int(row['customer_service'] or 0),
                'active_listening': int(row['active_listening'] or 0),
                'compliance_and_handling': int(row['compliance'] or 0),
                'emotion_management': int(row['emotion_management'] or 0),
                'documentation_quality': int(row['documentation'] or 0),
                'script_and_language': int(row['script'] or 0),
                'call_closure': int(row['call_closure'] or 0),
            }
    except Exception as e:
        print(f'Category avg error: {e}')

    conn.close()
    return jsonify({
        'total_calls': total_calls,
        'avg_score': round(float(avg_score), 1),
        'critical_flags': critical_flags,
        'needs_coaching': needs_coaching,
        'active_rules': active_rules,
        'active_agents': active_agents,
        'needs_human_review': needs_review,
        'unresolved_drops': unresolved_drops,
        'category_averages': cat_avgs
    })

# ─── ANALYTICS ────────────────────────────────────────────────────────────────
@app.route('/api/analytics/trends', methods=['GET'])
def get_trends():
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''
        SELECT DATE(created_at) as date,
               COUNT(*) as total_calls,
               AVG(overall_score) as avg_score,
               SUM(CASE WHEN status='Critical' THEN 1 ELSE 0 END) as critical_count
        FROM calls WHERE created_at >= NOW() - INTERVAL '30 days'
        AND overall_score > 0
        GROUP BY DATE(created_at) ORDER BY date ASC
    ''')
    trends = [dict(t) for t in c.fetchall()]
    conn.close()
    return jsonify(trends)

_ANALYTICS_CACHE = {}


def _cached(key, seconds, build):
    """Runs an expensive query at most once every few minutes.

    These figures cover weeks of calls and barely move between one page load
    and the next, so recomputing them on every visit is work nobody asked for.
    """
    import time as _t
    hit = _ANALYTICS_CACHE.get(key)
    if hit and (_t.time() - hit[0]) < seconds:
        return hit[1]
    value = build()
    _ANALYTICS_CACHE[key] = (_t.time(), value)
    return value


@app.route('/api/analytics/rule-stats', methods=['GET'])
def get_rule_stats():
    # Bounded to 90 days and cached. This used to group over EVERY rule result
    # ever written — 28 rules for every call ever scored — on each page load.
    days = 90
    try:
        days = min(365, max(7, int(request.args.get('days') or 90)))
    except Exception:
        pass

    def build():
        conn = get_db()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('''
            SELECT rule_description, category, severity,
                   COUNT(*) as total_checks,
                   SUM(CASE WHEN passed THEN 1 ELSE 0 END) as passed_count,
                   SUM(CASE WHEN NOT passed THEN 1 ELSE 0 END) as failed_count,
                   ROUND(100.0 * SUM(CASE WHEN passed THEN 1 ELSE 0 END) / COUNT(*), 1) as pass_rate
            FROM rule_results
            -- rows written before this column existed have NULL here, and a
            -- plain "newer than 90 days" test silently drops every one of
            -- them, which emptied the whole page
            WHERE created_at IS NULL
               OR created_at > NOW() - (%s || ' days')::interval
            GROUP BY rule_description, category, severity
            ORDER BY failed_count DESC LIMIT 20
        ''', (str(days),))
        stats = [dict(s) for s in c.fetchall()]
        conn.close()
        return stats

    stats = _cached('rule-stats-%d' % days, 300, build)
    if not stats:
        # empty is a real answer, but an empty page is not — say which
        try:
            conn = get_db(); c = conn.cursor()
            c.execute('SELECT COUNT(*) FROM rule_results')
            total = (c.fetchone() or [0])[0]
            conn.close()
            return jsonify({'rules': [], 'empty_because':
                            ('there are no rule results at all yet'
                             if not total else
                             'no rule results in the last %d days (%s exist in total)'
                             % (days, total))})
        except Exception:
            pass
    return jsonify(stats)

@app.route('/api/analytics/agent-stats', methods=['GET'])
def get_agent_stats():
    # bounded to 90 days and cached for five minutes — these cover
    # weeks of calls and barely move between page loads
    def build():
        conn = get_db()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('''
            SELECT agent_name, agent_extension,
                   COUNT(*) as total_calls,
                   AVG(overall_score) as avg_score,
                   AVG(notes_score) as avg_notes_score,
                   SUM(CASE WHEN status='Critical' THEN 1 ELSE 0 END) as critical_count,
                   SUM(CASE WHEN requires_human_review THEN 1 ELSE 0 END) as review_count,
                   SUM(CASE WHEN call_end_first='agent' THEN 1 ELSE 0 END) as agent_ended_count,
                   SUM(CASE WHEN line_issues='agent' THEN 1 ELSE 0 END) as line_issues_count
            FROM calls WHERE (created_at IS NULL OR created_at > NOW() - INTERVAL '90 days')
              AND overall_score > 0
            GROUP BY agent_name, agent_extension
            ORDER BY avg_score DESC
        ''')
        stats = [dict(s) for s in c.fetchall()]
        conn.close()
        return (stats)

    return jsonify(_cached('agent-stats', 300, build))

@app.route('/api/analytics/billing', methods=['GET'])
def get_billing():
    # bounded to 90 days and cached for five minutes — these cover
    # weeks of calls and barely move between page loads
    def build():
        conn = get_db()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('''
            SELECT agent_name, agent_extension,
                   COUNT(*) as total_calls,
                   SUM(call_duration_seconds) as total_seconds,
                   SUM(billed_minutes) as total_billed_minutes,
                   ROUND(SUM(call_duration_seconds) / 60.0, 1) as actual_minutes,
                   SUM(billed_minutes) - ROUND(SUM(call_duration_seconds) / 60.0, 1) as billing_difference
            FROM calls WHERE call_duration_seconds > 0
                  AND (created_at IS NULL OR created_at > NOW() - INTERVAL '90 days')
            GROUP BY agent_name, agent_extension
            ORDER BY total_billed_minutes DESC
        ''')
        agents = [dict(r) for r in c.fetchall()]
        c.execute('''
            SELECT SUM(call_duration_seconds) as total_seconds,
                   SUM(billed_minutes) as total_billed_minutes,
                   COUNT(*) as total_calls
            FROM calls WHERE call_duration_seconds > 0
        ''')
        totals = dict(c.fetchone())
        conn.close()
        return ({'agents': agents, 'totals': totals})

    return jsonify(_cached('billing', 300, build))

@app.route('/api/analytics/notes-quality', methods=['GET'])
def get_notes_quality():
    # bounded and cached like the other analytics
    def build():
        conn = get_db()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('''
            SELECT agent_name,
                   COUNT(*) as total_calls,
                   SUM(CASE WHEN call_notes IS NULL OR call_notes = '' THEN 1 ELSE 0 END) as missing_notes,
                   AVG(notes_score) as avg_notes_score,
                   SUM(CASE WHEN notes_score < 60 THEN 1 ELSE 0 END) as poor_notes_count
            FROM calls WHERE overall_score > 0
                  AND (created_at IS NULL OR created_at > NOW() - INTERVAL '90 days')
            GROUP BY agent_name
            ORDER BY avg_notes_score ASC
        ''')
        stats = [dict(s) for s in c.fetchall()]
        conn.close()
        return (stats)

    return jsonify(_cached('notes-quality', 300, build))

@app.route('/api/analytics/drops', methods=['GET'])
def get_drops():
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''
        SELECT * FROM calls
        WHERE call_end_first = 'drop'
        ORDER BY created_at DESC LIMIT 50
    ''')
    drops = [dict(d) for d in c.fetchall()]
    conn.close()
    return jsonify(drops)

# ─── ANALYZE ENDPOINT ─────────────────────────────────────────────────────────
@app.route('/api/analyze', methods=['POST'])
@require_api_key
def analyze_call():
    try:
        data = request.json
        agent_name = data.get('agent_name', 'Unknown')
        agent_extension = data.get('agent_extension', '')
        call_id = data.get('call_id', f"CALL-{int(time.time())}")
        recording_url = data.get('recording_url', '')
        call_duration_seconds = data.get('call_duration_seconds', 0)
        billed_minutes = data.get('billed_minutes', 0)
        caller_id = data.get('caller_id', '')
        customer_account_id = data.get('customer_account_id', '')
        account_name = data.get('account_name', '')
        call_end_first = data.get('call_end_first', 'customer')
        agent_qos_tx = data.get('agent_qos_tx', 'Good')
        agent_qos_rx = data.get('agent_qos_rx', 'Good')
        customer_qos_tx = data.get('customer_qos_tx', 'Good')
        customer_qos_rx = data.get('customer_qos_rx', 'Good')
        call_notes = data.get('call_notes', '')

        # Clean recording URL — strip trailing colons, spaces, or other invalid chars
        recording_url = recording_url.strip().rstrip(':').rstrip('/')
        if not agent_name or agent_name == 'Unknown':
            return jsonify({'error': 'agent_name is required'}), 400

        # Format duration
        if call_duration_seconds:
            mins = call_duration_seconds // 60
            secs = call_duration_seconds % 60
            duration_display = f"{mins}:{secs:02d}"
        else:
            duration_display = '--'

        call_dropped = (call_end_first == 'drop')

        # Auto-create agent if not exists
        if agent_name and agent_name != 'Unknown':
            try:
                conn_a = get_db()
                c_a = conn_a.cursor()
                c_a.execute('''
                    INSERT INTO agents (name, extension, status)
                    VALUES (%s, %s, 'active')
                    ON CONFLICT (name) DO UPDATE SET extension = EXCLUDED.extension
                ''', (agent_name.strip(), agent_extension.strip() or '—'))
                conn_a.commit()
                conn_a.close()
            except Exception:
                pass

        # Insert pending record immediately
        conn = get_db()
        c = conn.cursor()
        c.execute('''
            INSERT INTO calls (call_id, agent_name, agent_extension, caller_id, customer_account_id,
                             account_name, recording_url, call_duration_seconds, billed_minutes,
                             duration, call_end_first, agent_qos_tx, agent_qos_rx, 
                             customer_qos_tx, customer_qos_rx, call_notes, call_dropped,
                             status, overall_score, flags)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (call_id) DO UPDATE SET
                recording_url = EXCLUDED.recording_url,
                call_duration_seconds = EXCLUDED.call_duration_seconds,
                billed_minutes = EXCLUDED.billed_minutes,
                duration = EXCLUDED.duration,
                call_notes = EXCLUDED.call_notes,
                call_end_first = EXCLUDED.call_end_first,
                agent_qos_tx = EXCLUDED.agent_qos_tx,
                agent_qos_rx = EXCLUDED.agent_qos_rx,
                customer_qos_tx = EXCLUDED.customer_qos_tx,
                customer_qos_rx = EXCLUDED.customer_qos_rx,
                call_dropped = EXCLUDED.call_dropped,
                status = CASE WHEN calls.status IN ('Failed','Processing') THEN 'Processing' ELSE calls.status END
        ''', (call_id, agent_name, agent_extension, caller_id, customer_account_id, account_name,
              recording_url, call_duration_seconds, billed_minutes, duration_display,
              call_end_first, agent_qos_tx, agent_qos_rx, customer_qos_tx, customer_qos_rx,
              call_notes, call_dropped, 'Processing', 0, 0))
        conn.commit()
        conn.close()

        # Check for callback (same customer_account_id, drop within 10 min)
        if customer_account_id and call_dropped:
            try:
                conn = get_db()
                c = conn.cursor(cursor_factory=RealDictCursor)
                c.execute('''
                    SELECT call_id FROM calls
                    WHERE customer_account_id = %s
                    AND call_end_first = 'drop'
                    AND call_id != %s
                    AND created_at >= NOW() - INTERVAL '10 minutes'
                    ORDER BY created_at DESC LIMIT 1
                ''', (customer_account_id, call_id))
                prev_drop = c.fetchone()
                if prev_drop:
                    c.execute("UPDATE calls SET callback_made=true, callback_call_id=%s WHERE call_id=%s",
                              (call_id, prev_drop['call_id']))
                conn.commit()
                conn.close()
            except Exception as e:
                print(f"Callback check warning: {e}")

        # Always process in background thread — respond to Igor instantly
        import threading

        def process_new_call():
            from ai_engine import analyze_call as run_analysis

            # Manual scoring (Nov 17 2026): the call is kept, with its notes,
            # and scored only when a team leader sends it to the AI.
            if not _auto_scoring_on():
                _set_status(call_id, 'Not scored', only_if='Processing')
                return

            if is_processing_paused():
                print(f"[AutoProcess] ⏸️  Processing is paused — call {call_id} saved but not analyzed.")
                try:
                    conn_pause = get_db()
                    c_pause = conn_pause.cursor()
                    c_pause.execute("UPDATE calls SET status='Paused' WHERE call_id=%s", (call_id,))
                    conn_pause.commit()
                    conn_pause.close()
                except: pass
                return

            # The agent is still writing the note. Rather than a thread per call
            # asking the CMS every minute, the call is parked and one shared
            # check (every 90 seconds, all calls at once) scores it when the
            # agent has finished.
            if _notes_wait_on():
                _set_status(call_id, 'Waiting for notes', only_if='Processing')
                return
            nonlocal_notes = call_notes

            url_path = recording_url.split('?')[0]
            ext = os.path.splitext(url_path)[1].lower()
            if ext not in ['.mp3', '.wav', '.m4a', '.ogg', '.webm', '.flac']:
                ext = '.wav'

            UPLOAD_DIR = os.path.join(os.getenv('HOME', '.'), 'uploads')
            os.makedirs(UPLOAD_DIR, exist_ok=True)
            audio_path = os.path.join(UPLOAD_DIR, f"call_{call_id}_{int(time.time())}{ext}")

            try:
                download_recording(recording_url, audio_path, timeout=60, retries=2)
                result = run_analysis(audio_path, agent_name, call_id,
                                    call_end_first=call_end_first,
                                    call_notes=nonlocal_notes,
                                    account_name=account_name,
                                    agent_qos_tx=agent_qos_tx, agent_qos_rx=agent_qos_rx,
                                    customer_qos_tx=customer_qos_tx, customer_qos_rx=customer_qos_rx)

                conn2 = get_db()
                c2 = conn2.cursor()
                c2.execute('''
                    UPDATE calls SET duration=%s, overall_score=%s, confidence=%s,
                        emotion=%s, status=%s, flags=%s, scorecard=%s, transcript=%s,
                        summary=%s, emotion_delta=%s, requires_human_review=%s,
                        human_review_reason=%s, age_concern=%s, coaching_notes=%s,
                        positive_highlights=%s, call_dropped=%s, notes_score=%s,
                        notes_feedback=%s, flagged_moments=%s
                    WHERE call_id=%s
                ''', (
                    result.get('duration','--'), result['overall_score'],
                    result.get('confidence',100), result['emotion'], result['status'],
                    result['flags'], json.dumps(result.get('scorecard',{})),
                    result.get('transcript',''), result.get('summary',''),
                    json.dumps(result.get('emotion_delta',{})),
                    result.get('requires_human_review',False),
                    result.get('human_review_reason',''),
                    json.dumps(result.get('age_concern',{})),
                    result.get('coaching_notes',''),
                    result.get('positive_highlights',''),
                    result.get('call_dropped', False),
                    result.get('notes_score', 0),
                    result.get('notes_feedback',''),
                    json.dumps(result.get('flagged_moments', [])),
                    call_id
                ))
                for rr in result.get('scorecard',{}).get('rules_evaluation',[]):
                    c2.execute('''INSERT INTO rule_results
                        (call_id, rule_description, category, severity, passed, confidence, evidence)
                        VALUES (%s,%s,%s,%s,%s,%s,%s)''',
                        (call_id, rr.get('rule',''), rr.get('category',''),
                         rr.get('severity',''), rr.get('passed',False),
                         rr.get('confidence',100), rr.get('evidence','')))
                conn2.commit()
                conn2.close()
                print(f"[AutoProcess] ✅ {call_id} scored: {result['overall_score']}%")

            except Exception as e:
                error_str = str(e)[:500]
                print(f"[AutoProcess] ❌ {call_id} failed: {error_str}")
                try:
                    conn3 = get_db()
                    c3 = conn3.cursor()
                    c3.execute("UPDATE calls SET status='Failed', error_message=%s WHERE call_id=%s", (error_str, call_id))
                    conn3.commit()
                    conn3.close()
                except: pass
            finally:
                try: os.remove(audio_path)
                except: pass

        thread = threading.Thread(target=process_new_call, daemon=True)
        thread.start()

        # Return immediately to Igor — don't make him wait
        return jsonify({
            'success': True, 'call_id': call_id, 'status': 'Processing',
            'message': 'Call received. Analysis running in background — results in 1-2 minutes.'
        })

    except Exception as e:
        return jsonify({'error': str(e)}), 500

# ─── RETRY STUCK CALLS ────────────────────────────────────────────────────────
# ─── RETRY STATUS LOG ─────────────────────────────────────────────────────────
retry_log = []
retry_running = False

@app.route('/api/why-failing', methods=['GET'])
@portal_or_manager
def why_failing():
    """What is actually going wrong with the calls that failed.

    "Everything failed" is not a diagnosis. This reports the model in use, what
    the scoring path is, and — the part that matters — asks Gemini which models
    this key may actually use, since a model name that does not exist fails
    every single call and looks identical to a broken key.
    """
    out = {'model': os.getenv('GEMINI_MODEL', 'gemini-3-flash'),
           'pipeline': os.getenv('SCORING_PIPELINE', 'gemini-only'),
           'gemini_key_set': bool(os.getenv('GEMINI_API_KEY', '').strip()),
           'anthropic_key_set': bool(os.getenv('ANTHROPIC_API_KEY', '').strip())}

    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT status, COUNT(*) FROM calls
                     WHERE created_at > NOW() - INTERVAL '24 hours'
                     GROUP BY status ORDER BY COUNT(*) DESC""")
        out['last_24h'] = {r[0]: int(r[1]) for r in c.fetchall()}
        # error_message has been recorded all along and nothing was reading it
        c.execute("""SELECT call_id, agent_name, created_at, recording_url, error_message
                     FROM calls WHERE status = 'Failed'
                     ORDER BY created_at DESC LIMIT 8""")
        out['recent_failures'] = [
            {'call_id': r[0], 'agent': r[1],
             'when': r[2].isoformat() if r[2] else None,
             'recording': (r[3] or '')[:90],
             'why': (r[4] or '')[:220] or '(nothing recorded)'} for r in c.fetchall()]
        c.execute("""SELECT error_message, COUNT(*) FROM calls
                     WHERE status = 'Failed'
                       AND created_at > NOW() - INTERVAL '48 hours'
                     GROUP BY error_message ORDER BY COUNT(*) DESC LIMIT 6""")
        out['failure_reasons'] = [{'why': (r[0] or '(nothing recorded)')[:200],
                                   'calls': int(r[1] or 0)} for r in c.fetchall()]
        conn.close()
    except Exception as e:
        out['db_error'] = str(e)[:200]

    # ask the engine itself, so the check and the live path can never disagree
    try:
        from ai_engine import check_model_available
        out['model_check'] = check_model_available()
    except Exception as e:
        out['model_check'] = {'ok': None, 'why': str(e)[:140]}

    key = os.getenv('GEMINI_API_KEY', '').strip()
    if key:
        try:
            req = urllib.request.Request(
                'https://generativelanguage.googleapis.com/v1beta/models?key=' + key)
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode())
            names = [m.get('name', '').replace('models/', '')
                     for m in data.get('models', [])
                     if 'generateContent' in (m.get('supportedGenerationMethods') or [])]
            out['models_available'] = sorted(n for n in names if 'gemini' in n)
            out['model_is_available'] = out['model'] in out['models_available']
            if not out['model_is_available']:
                close = [n for n in out['models_available']
                         if n.startswith(out['model'].rsplit('-', 1)[0])]
                out['did_you_mean'] = close[:6]
        except Exception as e:
            out['models_error'] = str(e)[:200]
    return jsonify(out)


@app.route('/api/retry-status', methods=['GET'])
def retry_status():
    return jsonify({
        'running': retry_running,
        'log': retry_log[-50:]  # Last 50 entries
    })

@app.route('/api/compare-pipelines/<path:call_id>', methods=['POST'])
@require_admin
def compare_pipelines(call_id):
    """
    Runs BOTH the current Claude+Gemini pipeline AND the Gemini-only pipeline
    on the same call's recording, for side-by-side cost/quality comparison.
    Does NOT modify the call's real production scorecard — results are stored
    separately in pipeline_comparisons for review.
    """
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT recording_url, agent_name, call_end_first, call_notes, account_name, '
               'agent_qos_tx, agent_qos_rx, customer_qos_tx, customer_qos_rx FROM calls WHERE call_id=%s', (call_id,))
    call = c.fetchone()
    conn.close()
    if not call:
        return jsonify({'error': 'Call not found'}), 404

    UPLOAD_DIR = os.path.join(os.getenv('HOME', '.'), 'uploads')
    os.makedirs(UPLOAD_DIR, exist_ok=True)
    recording_url = (call.get('recording_url') or '').strip().rstrip(':').rstrip('/')
    ext = os.path.splitext(recording_url)[1] or '.wav'
    audio_path = os.path.join(UPLOAD_DIR, f"compare_{call_id}_{int(time.time())}{ext}")

    try:
        download_recording(recording_url, audio_path, timeout=60, retries=2)
    except Exception as e:
        return jsonify({'error': f'Download failed: {str(e)}'}), 500

    from ai_engine import analyze_audio_with_gemini, score_call_with_claude, analyze_and_score_with_gemini_only, load_active_rules, load_active_exceptions

    rules = load_active_rules()
    exceptions = load_active_exceptions()
    common_args = dict(
        call_end_first=call.get('call_end_first', 'customer'),
        call_notes=call.get('call_notes', ''),
        account_name=call.get('account_name', ''),
        agent_qos_tx=call.get('agent_qos_tx', 'Good'),
        agent_qos_rx=call.get('agent_qos_rx', 'Good'),
        customer_qos_tx=call.get('customer_qos_tx', 'Good'),
        customer_qos_rx=call.get('customer_qos_rx', 'Good'),
    )

    results = {'call_id': call_id, 'agent_name': call.get('agent_name')}

    # Cost constants (match your real measured per-call averages)
    CLAUDE_INPUT_PER_M = 3.00
    CLAUDE_OUTPUT_PER_M = 15.00
    GEMINI_INPUT_PER_M = 0.30
    GEMINI_OUTPUT_PER_M = 3.50
    GEMINI_AUDIO_PER_MIN = 0.001

    audio_mb = 0
    try: audio_mb = os.path.getsize(audio_path) / 1024 / 1024
    except: pass
    # Rough audio-minutes proxy from file size (WAV ~1MB/min is a conservative default)
    est_audio_min = max(1, round(audio_mb))

    # Pipeline A: current production approach (Gemini listens, Claude scores)
    try:
        gemini_result = analyze_audio_with_gemini(audio_path)
        claude_result = score_call_with_claude(gemini_result, rules, exceptions=exceptions, **common_args)
        # Estimate cost: Gemini audio-in + Claude scoring tokens
        cg_transcript = gemini_result.get('transcript', '') or ''
        claude_in_tokens = (len(cg_transcript) + 4000) / 4   # transcript + prompt overhead
        claude_out_tokens = len(json.dumps(claude_result)) / 4
        cg_cost = (est_audio_min * GEMINI_AUDIO_PER_MIN) \
                  + (claude_in_tokens/1_000_000 * CLAUDE_INPUT_PER_M) \
                  + (claude_out_tokens/1_000_000 * CLAUDE_OUTPUT_PER_M)
        results['claude_gemini'] = {
            'overall_score': claude_result.get('overall_score'),
            'status': claude_result.get('status'),
            'flags': claude_result.get('flags', []),
            'rules_evaluation': claude_result.get('rules_evaluation', []),
            'coaching_notes': claude_result.get('coaching_notes', ''),
            'notes_score': claude_result.get('notes_score'),
            'cost_usd': round(cg_cost, 4),
        }
    except Exception as e:
        results['claude_gemini'] = {'error': str(e)}
        cg_cost = 0

    # Pipeline B: Gemini-only (single call does both listening and scoring)
    try:
        gemini_only_result = analyze_and_score_with_gemini_only(audio_path, rules, exceptions=exceptions, **common_args)
        sc = gemini_only_result.get('scorecard', {})
        go_out_tokens = len(json.dumps(sc)) / 4
        go_cost = (est_audio_min * GEMINI_AUDIO_PER_MIN) \
                  + (go_out_tokens/1_000_000 * GEMINI_OUTPUT_PER_M)
        results['gemini_only'] = {
            'overall_score': sc.get('overall_score'),
            'status': sc.get('status'),
            'flags': sc.get('flags', []),
            'rules_evaluation': sc.get('rules_evaluation', []),
            'coaching_notes': sc.get('coaching_notes', ''),
            'notes_score': sc.get('notes_score'),
            'cost_usd': round(go_cost, 4),
        }
    except Exception as e:
        import traceback
        tb = traceback.format_exc()
        print(f"[Compare] Gemini-only pipeline failed:\n{tb}")
        results['gemini_only'] = {'error': str(e)[:300] or 'Unknown error (empty exception)'}
        go_cost = 0

    try: os.remove(audio_path)
    except: pass

    # Save comparison for later review (now with costs)
    try:
        conn2 = get_db()
        c2 = conn2.cursor()
        c2.execute('''INSERT INTO pipeline_comparisons (call_id, claude_gemini_scorecard, gemini_only_scorecard, claude_gemini_cost, gemini_only_cost)
                      VALUES (%s, %s, %s, %s, %s)''',
                   (call_id, json.dumps(results.get('claude_gemini', {})), json.dumps(results.get('gemini_only', {})),
                    cg_cost, go_cost))
        conn2.commit()
        conn2.close()
    except Exception as e:
        print(f"[Compare] Could not save comparison: {e}")

    return jsonify(results)

@app.route('/api/compare-pipelines', methods=['GET'])
def get_pipeline_comparisons():
    """Returns all saved side-by-side comparisons for review."""
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM pipeline_comparisons ORDER BY created_at DESC LIMIT 50')
    comparisons = [dict(row) for row in c.fetchall()]
    conn.close()
    return jsonify({'comparisons': comparisons})

def reviewer_or_above(f):
    """A QA reviewer, manager or admin — however they signed in.

    Scoring a call costs money, so an ordinary agent should not be able to set
    it off, but everyone whose job involves reviewing calls must. The first
    version accepted only the old VoiceGuard sign-in, so anybody working from
    the portal — which is everybody now — was told "Unauthorized".
    """
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        # signed in through the portal: the ticket carries their level
        p = _portal_user(request.headers.get('X-Portal-Ticket')
                         or request.args.get('t') or '')
        if p and (p.get('q') or p.get('m') or p.get('a')):
            return f(*args, **kwargs)
        # signed in to the original QA dashboard: any reviewer role there
        user = get_token_user(get_request_token())
        if user and user.get('role') in ('admin', 'manager', 'qa_user', 'reviewer'):
            return f(*args, **kwargs)
        if session.get('logged_in') or session.get('admin'):
            return f(*args, **kwargs)
        if p:
            return jsonify({'error': 'Scoring a call is for QA reviewers, managers and admins.'}), 403
        return jsonify({'error': 'Sign in first'}), 401
    return decorated


@app.route('/api/calls/<call_id>/score-now', methods=['POST'])
@reviewer_or_above
def score_call_now(call_id):
    """Score one call on request — for a reviewer who has opened it.

    Scoring every call as it arrives is what costs the most, so a call that was
    never scored (or failed) is scored only when somebody actually wants to
    look at it. Any signed-in reviewer may press this; the admin-only retry
    left QA staff looking at a spinner with no way to move it.
    """
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT status, processing_started_at, transcript IS NOT NULL
                     FROM calls WHERE call_id = %s""", (call_id,))
        row = c.fetchone(); conn.close()
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    if not row:
        return jsonify({'error': 'Call not found'}), 404
    status, started, has_transcript = row
    # A person pressed this, so it is tried even while automatic scoring is
    # waiting out an out-of-credit spell. Before, it refused for up to an hour
    # after the credit was topped up ("next try in about 7 min"). If the credit
    # is still missing, the call fails with that reason and the page says so.
    # do not start a second run of something already running
    if status == 'Processing' and started and \
       (datetime.now() - started).total_seconds() < 20 * 60:
        return jsonify({'ok': True, 'already_running': True,
                        'meaning': 'This call is already being scored.'})
    # hand over to the same machinery the admin retry uses — the undecorated
    # function, since the permission check here is deliberately wider
    return retry_single_call.__wrapped__(call_id)


@app.route('/api/retry-call/<call_id>', methods=['POST'])
@require_admin
def retry_single_call(call_id):
    """Retry analysis for a single specific call."""
    if is_processing_paused():
        return jsonify({'error': 'Processing is currently paused. Resume processing first before retrying calls.'}), 409

    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''
        SELECT call_id, agent_name, agent_extension, recording_url,
               call_duration_seconds, billed_minutes, caller_id,
               customer_account_id, account_name, call_end_first,
               agent_qos_tx, agent_qos_rx, customer_qos_tx, customer_qos_rx,
               call_notes, call_dropped
        FROM calls WHERE call_id = %s
    ''', (call_id,))
    call = c.fetchone()
    if not call:
        conn.close()
        return jsonify({'error': 'Call not found'}), 404

    # Reset status to Processing immediately so UI reflects it, and note when —
    # that is what lets the page tell a running call from a stuck one
    c.execute("""UPDATE calls SET status='Processing', error_message=NULL, overall_score=0,
                                   processing_started_at=NOW()
                 WHERE call_id=%s""", (call_id,))
    conn.commit()
    conn.close()

    import threading
    global _SCORE_SLOTS
    if _SCORE_SLOTS is None:
        _SCORE_SLOTS = threading.BoundedSemaphore(3)

    def process_single():
        # at most three recordings scored at once, shared with the automatic
        # scoring — someone pressing Retry on 20 calls must not start 20 downloads
        with _SCORE_SLOTS:
            _process_single()

    def _process_single():
        from ai_engine import analyze_call as run_analysis
        UPLOAD_DIR = os.path.join(os.getenv('HOME', '.'), 'uploads')
        os.makedirs(UPLOAD_DIR, exist_ok=True)
        recording_url = (call.get('recording_url') or '').strip().rstrip(':').rstrip('/')
        ext = os.path.splitext(recording_url)[1] or '.wav'
        audio_path = os.path.join(UPLOAD_DIR, f"retry_{call_id}_{int(time.time())}{ext}")

        try:
            download_recording(recording_url, audio_path, timeout=60, retries=2)
            result = run_analysis(
                audio_path,
                call.get('agent_name', 'Unknown'),
                call_id,
                call_end_first=call.get('call_end_first', 'customer'),
                call_notes=call.get('call_notes', ''),
                account_name=call.get('account_name', ''),
                agent_qos_tx=call.get('agent_qos_tx', 'Good'),
                agent_qos_rx=call.get('agent_qos_rx', 'Good'),
                customer_qos_tx=call.get('customer_qos_tx', 'Good'),
                customer_qos_rx=call.get('customer_qos_rx', 'Good')
            )
            conn2 = get_db()
            c2 = conn2.cursor()
            c2.execute('''UPDATE calls SET duration=%s, overall_score=%s, confidence=%s,
                emotion=%s, status=%s, flags=%s, scorecard=%s, transcript=%s, summary=%s,
                emotion_delta=%s, requires_human_review=%s, human_review_reason=%s,
                age_concern=%s, coaching_notes=%s, positive_highlights=%s,
                call_dropped=%s, notes_score=%s, notes_feedback=%s, flagged_moments=%s,
                error_message=NULL WHERE call_id=%s''',
                (result.get('duration','--'), result['overall_score'], result.get('confidence',100),
                 result['emotion'], result['status'], result['flags'],
                 json.dumps(result.get('scorecard',{})), result.get('transcript',''),
                 result.get('summary',''), json.dumps(result.get('emotion_delta',{})),
                 result.get('requires_human_review',False), result.get('human_review_reason',''),
                 json.dumps(result.get('age_concern',{})), result.get('coaching_notes',''),
                 result.get('positive_highlights',''), result.get('call_dropped',False),
                 result.get('notes_score',0), result.get('notes_feedback',''),
                 json.dumps(result.get('flagged_moments',[])), call_id))
            # Save rule results
            c2.execute('DELETE FROM rule_results WHERE call_id=%s', (call_id,))
            sc = result.get('scorecard', {})
            for rule_eval in sc.get('rules_evaluation', []):
                c2.execute('''INSERT INTO rule_results (call_id, rule_description, category, severity, passed, confidence, evidence)
                    VALUES (%s,%s,%s,%s,%s,%s,%s)''',
                    (call_id, rule_eval.get('rule',''), rule_eval.get('category',''),
                     rule_eval.get('severity','Warning'), rule_eval.get('passed',True),
                     rule_eval.get('confidence',80), rule_eval.get('evidence','')))
            conn2.commit()
            conn2.close()
            print(f"[RetryCall] ✅ {call_id} scored: {result['overall_score']}%")
            _credit_ok()
        except Exception as e:
            error_str = _safe_err(e)[:500]
            if _is_out_of_credit(error_str):
                _credit_failed()
            print(f"[RetryCall] ❌ {call_id} failed: {error_str}")
            try:
                conn3 = get_db()
                c3 = conn3.cursor()
                c3.execute("UPDATE calls SET status='Failed', error_message=%s WHERE call_id=%s", (error_str, call_id))
                conn3.commit()
                conn3.close()
            except: pass
        finally:
            try: os.remove(audio_path)
            except: pass

    threading.Thread(target=process_single, daemon=True).start()
    return jsonify({'success': True, 'message': f'Retry started for call {call_id}', 'call_id': call_id})


@app.route('/api/retry-stuck', methods=['POST'])
@require_admin
def retry_stuck_calls():
    global retry_log, retry_running
    import threading

    if is_processing_paused():
        return jsonify({'error': 'Processing is currently paused. Resume processing first via the pause toggle before retrying calls.'}), 409

    if retry_running:
        return jsonify({'message': 'Retry already running', 'log': retry_log[-10:]})

    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''
        SELECT call_id, agent_name, agent_extension, recording_url,
               call_duration_seconds, billed_minutes, caller_id,
               customer_account_id, account_name, call_end_first,
               agent_qos_tx, agent_qos_rx, customer_qos_tx, customer_qos_rx,
               call_notes, call_dropped
        FROM calls
        WHERE status IN ('Processing', 'Failed')
        AND overall_score = 0
        AND created_at < NOW() - INTERVAL '5 minutes'
        ORDER BY created_at DESC
        LIMIT 20
    ''')
    stuck_calls = [dict(c) for c in c.fetchall()]
    conn.close()

    if not stuck_calls:
        retry_log = [{'time': datetime.now().strftime('%I:%M:%S %p'), 'msg': '✅ No stuck calls found — all done!', 'type': 'success'}]
        return jsonify({'message': 'No stuck calls found', 'count': 0})

    retry_log = [{'time': datetime.now().strftime('%I:%M:%S %p'), 'msg': f'🔄 Starting retry for {len(stuck_calls)} calls...', 'type': 'info'}]

    def process_batch():
        global retry_running
        retry_running = True
        from ai_engine import analyze_call as run_analysis

        for i, call in enumerate(stuck_calls):
            try:
                call_id = call['call_id']
                agent = (call['agent_name'] or 'Unknown').strip()
                customer = (call['account_name'] or call['customer_account_id'] or '').strip()
                recording_url = (call['recording_url'] or '').strip().rstrip(':').rstrip('/')

                if not recording_url:
                    retry_log.append({'time': datetime.now().strftime('%I:%M:%S %p'), 'msg': f'⏭️ Skipped #{call_id[-8:]} — no recording URL', 'type': 'warning'})
                    continue

                retry_log.append({'time': datetime.now().strftime('%I:%M:%S %p'), 'msg': f'🔄 [{i+1}/{len(stuck_calls)}] {agent} / {customer} — downloading audio...', 'type': 'info'})

                url_path = recording_url.split('?')[0]
                ext = os.path.splitext(url_path)[1].lower()
                if ext not in ['.mp3', '.wav', '.m4a', '.ogg', '.webm', '.flac']:
                    ext = '.wav'

                UPLOAD_DIR = os.path.join(os.getenv('HOME', '.'), 'uploads')
                os.makedirs(UPLOAD_DIR, exist_ok=True)
                audio_path = os.path.join(UPLOAD_DIR, f"retry_{call_id}_{int(time.time())}{ext}")

                try:
                    download_recording(recording_url, audio_path, timeout=60, retries=1)
                    size_bytes = os.path.getsize(audio_path)
                    size_mb = round(size_bytes / 1024 / 1024, 1)

                    retry_log.append({'time': datetime.now().strftime('%I:%M:%S %p'), 'msg': f'🤖 [{i+1}/{len(stuck_calls)}] {agent} / {customer} — analyzing ({size_mb}MB)...', 'type': 'info'})

                    result = run_analysis(
                        audio_path, agent, call_id,
                        call_end_first=call.get('call_end_first') or 'customer',
                        call_notes=call.get('call_notes') or '',
                        account_name=call.get('account_name') or '',
                        agent_qos_tx=call.get('agent_qos_tx') or 'Good',
                        agent_qos_rx=call.get('agent_qos_rx') or 'Good',
                        customer_qos_tx=call.get('customer_qos_tx') or 'Good',
                        customer_qos_rx=call.get('customer_qos_rx') or 'Good',
                        call_dropped=call.get('call_dropped') or False
                    )

                    conn2 = get_db()
                    c2 = conn2.cursor()
                    c2.execute('''
                        UPDATE calls SET duration=%s, overall_score=%s, confidence=%s,
                            emotion=%s, status=%s, flags=%s, scorecard=%s, transcript=%s,
                            summary=%s, emotion_delta=%s, requires_human_review=%s,
                            human_review_reason=%s, age_concern=%s, coaching_notes=%s,
                            positive_highlights=%s, call_dropped=%s, notes_score=%s,
                            notes_feedback=%s, flagged_moments=%s
                        WHERE call_id=%s
                    ''', (
                        result.get('duration','--'), result['overall_score'],
                        result.get('confidence',100), result['emotion'],
                        result['status'], result['flags'],
                        json.dumps(result.get('scorecard',{})),
                        result.get('transcript',''), result.get('summary',''),
                        json.dumps(result.get('emotion_delta',{})),
                        result.get('requires_human_review',False),
                        result.get('human_review_reason',''),
                        json.dumps(result.get('age_concern',{})),
                        result.get('coaching_notes',''),
                        result.get('positive_highlights',''),
                        result.get('call_dropped',False),
                        result.get('notes_score',0),
                        result.get('notes_feedback',''),
                        json.dumps(result.get('flagged_moments', [])),
                        call_id
                    ))
                    for rr in result.get('scorecard',{}).get('rules_evaluation',[]):
                        c2.execute('''INSERT INTO rule_results
                            (call_id, rule_description, category, severity, passed, confidence, evidence)
                            VALUES (%s,%s,%s,%s,%s,%s,%s)''',
                            (call_id, rr.get('rule',''), rr.get('category',''),
                             rr.get('severity',''), rr.get('passed',False),
                             rr.get('confidence',100), rr.get('evidence','')))
                    conn2.commit()
                    conn2.close()

                    score = result['overall_score']
                    status = result['status']
                    emotion = result.get('emotion','')
                    icon = '✅' if status == 'Passed' else '⚠️' if status == 'Review' else '🚨'
                    retry_log.append({'time': datetime.now().strftime('%I:%M:%S %p'), 'msg': f'{icon} {agent} / {customer} — {score}% | {status} | {emotion}', 'type': status.lower()})

                finally:
                    try: os.remove(audio_path)
                    except: pass

                time.sleep(5)

            except Exception as e:
                call_id = call.get('call_id','?')
                agent = (call.get('agent_name') or '?').strip()
                error_str = str(e)[:500]
                retry_log.append({'time': datetime.now().strftime('%I:%M:%S %p'), 'msg': f'❌ {agent} #{call_id[-8:]} — {error_str[:80]}', 'type': 'error'})
                try:
                    conn3 = get_db()
                    c3 = conn3.cursor()
                    c3.execute("UPDATE calls SET status='Failed', error_message=%s WHERE call_id=%s", (error_str, call_id))
                    conn3.commit()
                    conn3.close()
                except: pass
                time.sleep(5)

        retry_log.append({'time': datetime.now().strftime('%I:%M:%S %p'), 'msg': f'✅ Batch complete — processed {len(stuck_calls)} calls', 'type': 'success'})
        retry_running = False

    thread = threading.Thread(target=process_batch, daemon=True)
    thread.start()

    return jsonify({
        'message': f'Retry started for {len(stuck_calls)} calls',
        'count': len(stuck_calls),
        'call_ids': [c['call_id'] for c in stuck_calls]
    })

@app.route('/api/auth-debug', methods=['GET'])
def auth_debug():
    """Debug endpoint to check token status."""
    token = get_request_token()
    cache_hit = token in _token_cache if token else False
    db_result = None
    try:
        if token:
            conn = get_db()
            c = conn.cursor(cursor_factory=RealDictCursor)
            c.execute('SELECT username, role, expires_at FROM auth_tokens WHERE token=%s', (token,))
            row = c.fetchone()
            db_result = dict(row) if row else 'not found in DB'
            conn.close()
    except Exception as e:
        db_result = f'DB error: {str(e)}'
    return jsonify({
        'token_present': bool(token),
        'token_prefix': token[:8] + '...' if token else None,
        'cache_hit': cache_hit,
        'db_result': db_result,
        'cache_size': len(_token_cache)
    })

@app.route('/api/analyze/status', methods=['GET'])
def analyze_status():
    anthropic_key = os.getenv('ANTHROPIC_API_KEY', '')
    gemini_key = os.getenv('GEMINI_API_KEY', '')
    db_ok = False
    try:
        conn = get_db(); conn.close(); db_ok = True
    except: pass
    return jsonify({
        'ready': bool(anthropic_key and gemini_key and db_ok and 'your_' not in anthropic_key),
        'anthropic_configured': bool(anthropic_key and 'your_' not in anthropic_key),
        'gemini_configured': bool(gemini_key and 'your_' not in gemini_key),
        'database_connected': db_ok
    })

@app.route('/api/test-one-call', methods=['GET'])
def test_one_call():
    """Process one stuck call and return detailed result."""
    import traceback

    try:
        conn = get_db()
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('''
            SELECT call_id, agent_name, recording_url, call_notes, account_name,
                   call_end_first, agent_qos_tx, agent_qos_rx, customer_qos_tx, customer_qos_rx
            FROM calls
            WHERE status IN ('Processing', 'Failed')
            AND overall_score = 0
            AND recording_url IS NOT NULL
            ORDER BY created_at DESC
            LIMIT 1
        ''')
        call = c.fetchone()
        conn.close()

        if not call:
            return jsonify({'error': 'No stuck calls found'})

        call = dict(call)
        call_id = call['call_id']
        recording_url = (call['recording_url'] or '').strip().rstrip(':').rstrip('/')

        results = {'call_id': call_id, 'recording_url': recording_url, 'steps': {}}

        # Step 1: Download audio
        url_path = recording_url.split('?')[0]
        ext = os.path.splitext(url_path)[1].lower()
        if ext not in ['.mp3', '.wav', '.m4a', '.ogg', '.webm', '.flac']:
            ext = '.wav'

        UPLOAD_DIR = os.path.join(os.getenv('HOME', '.'), 'uploads')
        os.makedirs(UPLOAD_DIR, exist_ok=True)
        audio_path = os.path.join(UPLOAD_DIR, f"test_{call_id}{ext}")

        try:
            download_recording(recording_url, audio_path, timeout=60, retries=1)
            size = os.path.getsize(audio_path)
            results['steps']['download'] = f'OK — {size} bytes ({round(size/1024/1024,1)} MB)'
        except Exception as e:
            results['steps']['download'] = f'FAIL: {str(e)}'
            return jsonify(results)

        # Step 2: Run AI
        try:
            from ai_engine import analyze_call as run_analysis
            result = run_analysis(
                audio_path,
                call['agent_name'] or 'Unknown',
                call_id,
                call_end_first=call.get('call_end_first') or 'customer',
                call_notes=call.get('call_notes') or '',
                account_name=call.get('account_name') or '',
                agent_qos_tx=call.get('agent_qos_tx') or 'Good',
                agent_qos_rx=call.get('agent_qos_rx') or 'Good',
                customer_qos_tx=call.get('customer_qos_tx') or 'Good',
                customer_qos_rx=call.get('customer_qos_rx') or 'Good',
            )
            results['steps']['ai_analysis'] = f"OK — Score: {result['overall_score']}% | Status: {result['status']}"
            results['score'] = result['overall_score']
            results['emotion'] = result['emotion']
            results['summary'] = result.get('summary', '')[:200]

            # Save result
            conn2 = get_db()
            c2 = conn2.cursor()
            c2.execute('''UPDATE calls SET duration=%s, overall_score=%s, confidence=%s,
                emotion=%s, status=%s, flags=%s, scorecard=%s, transcript=%s, summary=%s,
                emotion_delta=%s, requires_human_review=%s, human_review_reason=%s,
                age_concern=%s, coaching_notes=%s, positive_highlights=%s,
                call_dropped=%s, notes_score=%s, notes_feedback=%s, flagged_moments=%s WHERE call_id=%s''',
                (result.get('duration','--'), result['overall_score'], result.get('confidence',100),
                 result['emotion'], result['status'], result['flags'],
                 json.dumps(result.get('scorecard',{})), result.get('transcript',''),
                 result.get('summary',''), json.dumps(result.get('emotion_delta',{})),
                 result.get('requires_human_review',False), result.get('human_review_reason',''),
                 json.dumps(result.get('age_concern',{})), result.get('coaching_notes',''),
                 result.get('positive_highlights',''), result.get('call_dropped',False),
                 result.get('notes_score',0), result.get('notes_feedback',''),
                 json.dumps(result.get('flagged_moments', [])), call_id))
            conn2.commit()
            conn2.close()
            results['steps']['saved'] = 'OK — saved to database'

        except Exception as e:
            results['steps']['ai_analysis'] = f'FAIL: {str(e)}'
            results['traceback'] = traceback.format_exc()
        finally:
            try: os.remove(audio_path)
            except: pass

        return jsonify(results)

    except Exception as e:
        return jsonify({'error': str(e), 'traceback': traceback.format_exc()})

@app.route('/api/learned-exceptions', methods=['GET'])
@require_manager
def list_learned_exceptions():
    """List all learned exceptions with their rule and active status."""
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''
        SELECT le.*, r.active AS rule_active
        FROM learned_exceptions le
        LEFT JOIN rules r ON le.rule_id = r.id
        ORDER BY le.created_at DESC
    ''')
    exceptions = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'exceptions': exceptions})

@app.route('/api/learned-exceptions/<int:exc_id>/toggle', methods=['POST'])
@require_manager
def toggle_learned_exception(exc_id):
    """Turn a learned exception on or off without deleting it."""
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT active FROM learned_exceptions WHERE id=%s', (exc_id,))
    row = c.fetchone()
    if not row:
        conn.close()
        return jsonify({'error': 'Not found'}), 404
    new_active = not row['active']
    c.execute('UPDATE learned_exceptions SET active=%s WHERE id=%s RETURNING *', (new_active, exc_id))
    updated = dict(c.fetchone())
    conn.commit()
    conn.close()
    return jsonify(updated)

# ─── TIME REPORT / ATTENDANCE ─────────────────────────────────────────────────
def _build_shifts_from_events(events):
    """
    Reconstruct shifts from raw clocker events for ONE employee.
    events: list of dicts with keys event_time (datetime), status, break_minutes

    A repeated 'OnBreak' with no 'In' in between is the same break pressed twice
    and is ignored the same way.

    Rule (confirmed with CMS side): take only the EARLIEST 'In' of a shift and ignore
    every later 'In' — regardless of how far apart they are — UNLESS an 'Out' or an
    'OnBreak' happened in between. Duplicate 'In' rows can be seconds OR hours apart,
    so elapsed time is not a valid signal; only an intervening Out/OnBreak makes a
    later 'In' meaningful (a genuine re-login or a return from break).

    Also handles shifts crossing midnight and reports whose window starts mid-shift.
    """
    events = sorted(events, key=lambda e: e['event_time'])

    shifts, cur = [], None
    on_break = False  # True between an OnBreak and the 'In' that ends it

    for e in events:
        st, t = e['status'], e['event_time']

        if st == 'In':
            if cur is None:
                # First login of a new shift
                cur = {'login': t, 'logout': None, 'breaks': [], 'partial': False}
                on_break = False
            elif on_break:
                # Returning from a break — close it out and measure the ACTUAL duration
                # from the timestamps, not the minutes the agent declared.
                if cur['breaks']:
                    b = cur['breaks'][-1]
                    b['end'] = t
                    b['minutes'] = (t - b['start']).total_seconds() / 60
                    b['closed'] = True
                on_break = False
            else:
                # Repeat 'In' with no Out/OnBreak in between → duplicate, ignore entirely
                continue

        elif st == 'OnBreak':
            if cur is not None and on_break and cur['breaks']:
                # A second "break" while already on one is the same break pressed
                # twice (seconds apart, Rowena Nov 2026). Treating it as a new
                # break left the first one open — counted at its declared
                # minutes on top of the real break (25 + 23 = 48m). The break
                # keeps its first start; a changed declared length is kept.
                b = cur['breaks'][-1]
                dm = float(e.get('break_minutes') or 0)
                if dm:
                    b['declared_minutes'] = dm
                    if not b['closed']:
                        b['minutes'] = dm
                continue
            if cur is None:
                # Break with no preceding login = report window began mid-shift
                cur = {'login': t, 'logout': None, 'breaks': [], 'partial': True}
            cur['breaks'].append({
                'start': t,
                'end': None,
                'declared_minutes': float(e.get('break_minutes') or 0),
                'minutes': float(e.get('break_minutes') or 0),  # fallback until closed
                'closed': False,
            })
            on_break = True

        elif st == 'Out':
            if cur is not None:
                # If they clocked out while still on break, end the break at logout
                if on_break and cur['breaks']:
                    b = cur['breaks'][-1]
                    b['end'] = t
                    b['minutes'] = (t - b['start']).total_seconds() / 60
                    b['closed'] = True
                cur['logout'] = t
                shifts.append(cur)
                cur = None
                on_break = False

    if cur:
        shifts.append(cur)  # still clocked in
    return shifts

# ─── The nights the clocks change ───────────────────────────────────────────
# The CMS writes New York wall-clock time with no zone. On the night the clocks
# go back, 1:00–2:00 AM happens twice, so a shift of 9:59 PM to "1:00 AM"
# that really lasted four hours reads as three — the agent loses an hour of
# pay. In spring the reverse: an hour vanishes and a shift reads an hour long.
#
# Fix: for a shift that was already running when the clocks changed, every
# clock time after the change is moved onto the clock the shift started on
# (+1 hour in autumn, -1 hour in spring). The hours then come out as actually
# worked, the clock-out lines up with the schedule as written ("10 PM to
# 2 AM"), and the shift is labelled so nobody wonders why. Shifts that start
# after the change are untouched.
#
# Which of the two 1:xx AMs a clock time belongs to is worked out from the
# order the CMS saved the rows in (its row number only ever goes up): once the
# times go backwards, or pass 2:00 AM, the clocks have changed. A time that
# still cannot be placed is counted as the second 1:xx and the shift says so.
_NY_ZONE = None


def _ny_zone():
    global _NY_ZONE
    if _NY_ZONE is None:
        from zoneinfo import ZoneInfo
        _NY_ZONE = ZoneInfo('America/New_York')
    return _NY_ZONE


def _dst_changes(d0, d1):
    """[(date, 'back'|'forward', change moment in UTC)] between two dates."""
    from datetime import timezone as _tz
    z = _ny_zone()
    out, d = [], d0
    while d <= d1:
        a = datetime(d.year, d.month, d.day, 0, 30, tzinfo=z).utcoffset()
        b = datetime(d.year, d.month, d.day, 4, 0, tzinfo=z).utcoffset()
        if a != b:
            back = b < a
            # the moment itself: 2:00 AM on the old clock
            moment = (datetime(d.year, d.month, d.day, 2, 0) - a).replace(tzinfo=_tz.utc)
            out.append((d, 'back' if back else 'forward', moment))
        d += timedelta(days=1)
    return out


def _dst_fix(events):
    """Adjusts event_time in place for shifts running through a clock change.
    Returns {employee_name: [{'login': naive, 'unsure': bool, 'way': ..}]}."""
    from datetime import timezone as _tz
    if not events:
        return {}
    times = [e['event_time'] for e in events if e.get('event_time')]
    changes = _dst_changes(min(times).date(), max(times).date())
    if not changes:
        return {}
    z = _ny_zone()
    marks = {}
    for day, way, moment in changes:
        # 1. which of the two 1:xx AMs each event on that night belongs to
        fold, unsure = {}, set()
        if way == 'back':
            night = sorted((e for e in events
                            if e['event_time'].date() == day and e['event_time'].hour < 3),
                           key=lambda e: (e.get('ord') or 0))
            post, top, by_drop = False, None, False
            pending = []
            for e in night:
                t = e['event_time']
                if not post:
                    if t.hour >= 2:
                        post = True
                    elif top is not None and t < top - timedelta(minutes=2):
                        post, by_drop = True, True
                if post:
                    fold[id(e)] = 1
                else:
                    fold[id(e)] = 0
                    top = t if top is None else max(top, t)
                    if t.hour == 1:
                        pending.append(e)
            # a 1:xx seen before the times went backwards is certainly the first
            # one; otherwise it could be either — count it as the second
            if not by_drop:
                for e in pending:
                    fold[id(e)] = 1
                    unsure.add(id(e))

        def real(e):
            t = e['event_time']
            f = fold.get(id(e), 0)
            return t.replace(tzinfo=z, fold=f).astimezone(_tz.utc)

        shift = timedelta(hours=1) if way == 'back' else timedelta(hours=-1)
        near = [e for e in events if abs((e['event_time'] - datetime(day.year, day.month, day.day, 2)).total_seconds()) < 36 * 3600]
        per = {}
        for e in near:
            per.setdefault(e['employee_name'], []).append(e)
        for name, evs in per.items():
            evs.sort(key=lambda e: (real(e), e.get('ord') or 0))
            in_shift, started_before, login = False, False, None
            moved, was_unsure = [], False
            plan = []
            for e in evs:
                st = e['status']
                if not in_shift and st in ('In', 'OnBreak'):
                    in_shift, login = True, e['event_time']
                    started_before = real(e) < moment
                    moved, was_unsure = [], False
                if in_shift and started_before and real(e) >= moment:
                    moved.append(e)
                if id(e) in unsure:
                    was_unsure = True
                if in_shift and st == 'Out':
                    if moved:
                        plan.append((login, list(moved), was_unsure))
                    in_shift, moved = False, []
            if in_shift and started_before and moved:
                plan.append((login, list(moved), was_unsure))
            for login, mv, uns in plan:
                new = {id(e): e['event_time'] + shift for e in mv}
                # never let the move put a time after something that came later
                later = [e for e in evs if real(e) > real(mv[-1]) and id(e) not in new]
                if later and max(new.values()) > min(e['event_time'] for e in later):
                    continue
                for e in mv:
                    e['event_time'] = new[id(e)]
                marks.setdefault(name, []).append({'login': login, 'way': way,
                                                   'unsure': uns, 'day': day})
    return marks


def _dst_fix_calls(calls_by_name, marks):
    """Moves call times the same way for the shifts that were moved, so 'took
    calls' checks line up. A copy — the cached original is left alone."""
    out = dict(calls_by_name)
    for name, ms in marks.items():
        spans = calls_by_name.get(name)
        if not spans:
            continue
        new = []
        for s0, s1 in spans:
            for m in ms:
                d2 = datetime(m['day'].year, m['day'].month, m['day'].day, 2)
                if m['way'] == 'back' and s0 and s0 >= d2 and s0 < d2 + timedelta(hours=10) and s0 > m['login']:
                    s0, s1 = s0 + timedelta(hours=1), (s1 + timedelta(hours=1) if s1 else s1)
                    break
                if m['way'] == 'forward' and s0 and s0 >= d2 + timedelta(hours=1) and s0 < d2 + timedelta(hours=10) and s0 > m['login']:
                    s0, s1 = s0 - timedelta(hours=1), (s1 - timedelta(hours=1) if s1 else s1)
                    break
            new.append((s0, s1))
        out[name] = new
    return out


def _dst_notes(rows, marks):
    for r in rows:
        ms = marks.get(r.get('employee_name'))
        if not ms or not r.get('actual_in'):
            continue
        for m in ms:
            if r['actual_in'][:19] == m['login'].isoformat()[:19]:
                note = ('Clocks went %s an hour during this shift — times after the change are shown '
                        'on the clock the shift started on, so the hours are the hours actually worked'
                        % ('back' if m['way'] == 'back' else 'forward'))
                if m['unsure']:
                    note += '. One clock time fell in the hour that happened twice and could not be placed for certain — check it'
                r.setdefault('issues', []).append(note)
                break


DEFAULT_OT_MULTIPLIER = 1.5

def _subtract_intervals(base, subs):
    """base: (start,end). subs: list of (start,end). Returns list of remaining intervals."""
    result = [base]
    for s_start, s_end in subs:
        nxt = []
        for b_start, b_end in result:
            if s_end <= b_start or s_start >= b_end:
                nxt.append((b_start, b_end)); continue
            if s_start > b_start: nxt.append((b_start, s_start))
            if s_end < b_end: nxt.append((s_end, b_end))
        result = nxt
    return result

def _split_at(interval, boundaries):
    """Split (start,end) at any boundary datetimes that fall strictly inside it."""
    start, end = interval
    pts = sorted({start, end} | {b for b in boundaries if b and start < b < end})
    return [(pts[i], pts[i+1]) for i in range(len(pts)-1)]

def _rate_at(t, rate_history):
    """Hourly rate in force at time t. rate_history must be sorted by effective_from."""
    rate = 0.0
    for entry in rate_history:
        if entry['effective_from'] <= t:
            rate = float(entry['hourly_rate'])
        else:
            break
    return rate

def _mult_at(t, ot_periods):
    """Overtime multiplier in force at time t (latest matching period wins)."""
    mult = DEFAULT_OT_MULTIPLIER
    for p in ot_periods:
        if p['starts_at'] <= t and (p['ends_at'] is None or t < p['ends_at']):
            mult = float(p['multiplier'])
    return mult

# Breaks are paid up to an allowance, and only the time past it comes off pay:
# 5 minutes for every hour clocked, so a 10-hour shift carries 50 paid minutes.
PAID_BREAK_MINUTES_PER_HOUR = 5.0


def _overlaps_any(a_start, a_end, intervals):
    """True when (a_start, a_end) shares any time with one of the intervals."""
    for s_, e_ in intervals or []:
        if s_ is None:
            continue
        e2 = e_ or s_
        if s_ < a_end and e2 > a_start:
            return True
        if s_ == e2 and a_start <= s_ <= a_end:
            return True
    return False


def _compute_pay(segments, sched_window, rate_history, ot_periods, opts=None):
    """
    Splits actual worked time into regular vs overtime and prices it, honouring
    both effective-dated pay-rate changes and manager-declared overtime periods.
    sched_window: (sched_in, sched_out) or None for unscheduled work.

    opts (all optional):
      unscheduled_is_ot  False for an agent who has no schedule anywhere — with
                         nothing to be "outside of", their hours are ordinary
                         hours, not overtime. Default True.
      calls              list of (start, end) the agent was on a call, or None
                         when there is no call data for them. Overtime is only
                         paid for a stretch in which they actually took a call.
      break_per_hour     paid break minutes per hour clocked.
    """
    opts = opts or {}
    unscheduled_is_ot = opts.get('unscheduled_is_ot', True)
    calls = opts.get('calls')
    per_hour = float(opts.get('break_per_hour', PAID_BREAK_MINUTES_PER_HOUR))

    # ---- breaks: paid up to the allowance, unpaid past it ------------------
    clocked_secs = 0.0
    for seg in segments:
        if seg['logout']:
            clocked_secs += max(0.0, (seg['logout'] - seg['login']).total_seconds())
    allowance_secs = clocked_secs * per_hour / 60.0
    remaining = allowance_secs
    break_secs = unpaid_secs = 0.0

    worked = []
    for seg in segments:
        if not seg['logout']:
            continue
        unpaid = []
        for b in sorted(seg['breaks'], key=lambda x: x.get('start') or seg['login']):
            b_start = b.get('start')
            b_end = b.get('end')
            if b_start and not b_end:
                mins = float(b.get('minutes') or 0)      # unclosed break — fall back to declared
                b_end = b_start + timedelta(minutes=mins) if mins > 0 else None
            if not b_start or not b_end or b_end <= b_start:
                continue
            # a break cannot be longer than the session it sits in
            b_start = max(b_start, seg['login']); b_end = min(b_end, seg['logout'])
            length = (b_end - b_start).total_seconds()
            if length <= 0:
                continue
            break_secs += length
            paid_part = min(remaining, length)
            remaining -= paid_part
            if length - paid_part > 0.5:
                # the paid minutes come first; whatever runs past them is unpaid
                unpaid.append((b_start + timedelta(seconds=paid_part), b_end))
                unpaid_secs += length - paid_part
        worked.extend(_subtract_intervals((seg['login'], seg['logout']), unpaid))

    # Every point where the rate or the overtime multiplier could change
    boundaries = [e['effective_from'] for e in rate_history]
    for p in ot_periods:
        boundaries.append(p['starts_at'])
        if p['ends_at']: boundaries.append(p['ends_at'])
    if sched_window:
        boundaries.extend([sched_window[0], sched_window[1]])

    reg_secs = reg_pay = 0.0
    rates_used = set()
    # overtime is collected per stretch — before the shift, after it, or a whole
    # unscheduled shift — so each stretch can be checked for calls as one unit
    stretches = {}

    for w in worked:
        for piece in _split_at(w, boundaries):
            secs = (piece[1] - piece[0]).total_seconds()
            if secs <= 0: continue
            hours = secs / 3600
            rate = _rate_at(piece[0], rate_history)
            rates_used.add(rate)
            if sched_window:
                in_schedule = sched_window[0] <= piece[0] < sched_window[1]
                where = 'before' if piece[0] < sched_window[0] else 'after'
            else:
                in_schedule = not unscheduled_is_ot
                where = 'unscheduled'
            if in_schedule:
                reg_secs += secs
                reg_pay += hours * rate
            else:
                mult = _mult_at(piece[0], ot_periods)
                st = stretches.setdefault(where, {'secs': 0.0, 'pay': 0.0, 'base': 0.0, 'by_mult': {},
                                                  'start': piece[0], 'end': piece[1]})
                st['secs'] += secs
                st['pay'] += hours * rate * mult
                st['base'] += hours * rate
                st['by_mult'][mult] = st['by_mult'].get(mult, 0) + hours
                st['start'] = min(st['start'], piece[0]); st['end'] = max(st['end'], piece[1])

    ot_secs = ot_pay = dropped_secs = 0.0
    by_mult, dropped, unverified = {}, [], False
    kept = []
    for where, st in sorted(stretches.items(), key=lambda kv: kv[1]['start']):
        if calls is None:
            unverified = True                 # no call data — paid, but flagged
        elif not _overlaps_any(st['start'], st['end'], calls):
            dropped_secs += st['secs']
            dropped.append({'where': where, 'hours': round(st['secs'] / 3600, 2),
                            'from': st['start'].isoformat(), 'to': st['end'].isoformat()})
            continue
        kept.append(st)

    # Scheduled time they were not clocked in for — a late start, a mid-shift
    # logout, leaving early. Extra time worked outside the block makes that up
    # first, at the normal rate; only what is left after that is overtime.
    missed_secs = makeup_secs = 0.0
    if sched_window:
        s_in, s_out = sched_window
        inside = 0.0
        for seg in segments:
            if seg['logout']:
                inside += max(0.0, (min(seg['logout'], s_out) - max(seg['login'], s_in)).total_seconds())
        missed_secs = max(0.0, (s_out - s_in).total_seconds() - inside)
    owed = missed_secs
    for st in kept:
        take = min(owed, st['secs']) if owed > 0 else 0.0
        if take > 0:
            frac = take / st['secs']
            reg_secs += take
            reg_pay += st['base'] * frac
            st['pay'] -= st['pay'] * frac
            st['base'] -= st['base'] * frac
            st['by_mult'] = {m: h * (1 - frac) for m, h in st['by_mult'].items()}
            st['secs'] -= take
            owed -= take
            makeup_secs += take
        ot_secs += st['secs']; ot_pay += st['pay']
        for m, h in st['by_mult'].items():
            if h > 1e-9:
                by_mult[m] = by_mult.get(m, 0) + h

    return {
        'regular_hours': round(reg_secs/3600, 2),
        'overtime_hours': round(ot_secs/3600, 2),
        'regular_pay': round(reg_pay, 2),
        'overtime_pay': round(ot_pay, 2),
        'total_pay': round(reg_pay + ot_pay, 2),
        'ot_breakdown': {str(k): round(v, 2) for k, v in sorted(by_mult.items())},
        'hourly_rate': max(rates_used) if rates_used else 0,
        'clocked_hours': round(clocked_secs/3600, 2),
        'break_allowance_minutes': round(allowance_secs/60, 1),
        'break_paid_minutes': round((break_secs - unpaid_secs)/60, 1),
        'break_unpaid_minutes': round(unpaid_secs/60, 1),
        'paid_hours': round((reg_secs + ot_secs)/3600, 2),
        'ot_dropped_hours': round(dropped_secs/3600, 2),
        'ot_dropped': dropped,
        'missed_minutes': round(missed_secs/60),
        'makeup_minutes': round(makeup_secs/60),
        'ot_unverified': bool(unverified and ot_secs > 0),
    }

# ─── SKIN BLOCK (photo people-cover tool) ─────────────────────────────────────
SKINBLOCK_DEFAULTS = {
    # --- how the covering looks ---
    'cover_mode': 'blend',      # 'blend' = fill each area with its own averaged
                                # tone so it sits in the picture; 'solid' = flat colour
    'cover_color': '#000000',   # used when cover_mode is 'solid'
    'cover_hair': False,        # hair stays visible; set True to cover the whole head
    'smooth_shapes': 0.6,       # 0 = trace exactly, higher = rounder; above ~1
                                # the rounding starts swallowing thin straps
    'skin_bias': 0.35,          # >0 covers a little more readily (catches missed skin)
    'max_windows': 60,          # ceiling on model runs per photo
    'extend_by_colour': True,   # reclaim bare torso the model labels as clothing
    'skin_colour_tolerance': 12, # how closely a pixel must match the person's own skin
    'skin_reach_px': 90,        # how far covering may extend from confirmed skin
    'coarse_enough': 0.28,      # subject taller than this share of the photo -> one pass
    'skin_grow_limit': 2.4,     # discard growth that balloons past this multiple
    'second_pass': True,        # second, shifted grid so nobody is missed by
                                # falling across a window edge (doubles the time)
    'skin_pad': 0,              # grow past the model's skin edge (0 = exact)
    'time_budget': 110,         # seconds of model time per photo; Azure aborts at ~230
    'edge_padding': 5,          # % of image dimension to expand the mask
    'face_grow_x': 0.45,        # extra width around detected faces
    'face_grow_y': 0.55,        # extra height around detected faces
    'shrink_large': True,
    'max_dimension': 2000,
    'require_extension': True,
    'retention_days': 30,
    # selfie_multiclass classes: 1=hair 2=body-skin 3=face-skin 4=clothes 5=accessories.
    # Default covers skin only, so a dress or shoes stay visible.
    'cover_classes': [2, 3],
    'tiles': 1,                 # NxN grid; raise for screenshots/collages
    'cover_faces': False,       # face rectangles also cover hair and collar
    # Per-pixel skin-colour pass. Unlike the segmenter this works at any size,
    # so it catches faces and hands in small grid thumbnails.
    'skin_color_detect': True,
    'skin_sensitivity': 0,      # 0-25, widens the skin colour window
    'noise_removal': 1,         # erode radius to drop stray warm pixels
}

def _skinblock_settings():
    s = dict(SKINBLOCK_DEFAULTS)
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key='skinblock_settings'")
        row = c.fetchone()
        conn.close()
        if row and row[0]:
            s.update(json.loads(row[0]))
    except Exception as e:
        print(f"[skinblock] settings unavailable: {str(e)[:120]}")
    return s

@app.route('/api/skinblock/settings', methods=['GET'])
def get_skinblock_settings():
    """Public — the tool needs these to run. No auth so any agent can load the page."""
    return jsonify(_skinblock_settings())

@app.route('/api/skinblock/settings', methods=['POST'])
@require_manager
def save_skinblock_settings():
    d = request.json or {}
    s = _skinblock_settings()
    for k in SKINBLOCK_DEFAULTS:
        if k in d:
            s[k] = d[k]
    conn = get_db(); c = conn.cursor()
    c.execute('''INSERT INTO app_settings (key, value, updated_at)
                 VALUES ('skinblock_settings', %s, CURRENT_TIMESTAMP)
                 ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=CURRENT_TIMESTAMP''',
              (json.dumps(s),))
    conn.commit(); conn.close()
    return jsonify(s)

@app.route('/api/skinblock/submit', methods=['POST'])
def skinblock_submit():
    """
    Public — records one processed photo. Called by the tool after it covers an image.
    Stores both images for the retention window, then only the log record survives.
    """
    d = request.json or {}
    ext = (d.get('agent_ext') or '').strip()
    if not re.fullmatch(r'\d{3}', ext):
        return jsonify({'error': 'A 3-digit extension is required'}), 400

    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''INSERT INTO skinblock_jobs
        (agent_ext, file_name, original_image, covered_image, person_found,
         faces_found, manual_bars, coverage_pct, settings_used)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id, created_at''',
        (ext, d.get('file_name',''), d.get('original_image'), d.get('covered_image'),
         bool(d.get('person_found')), int(d.get('faces_found') or 0),
         int(d.get('manual_bars') or 0), d.get('coverage_pct'),
         json.dumps(d.get('settings_used') or {})))
    row = dict(c.fetchone()); conn.commit(); conn.close()
    return jsonify({'success': True, 'id': row['id']})

@app.route('/api/outbound-ip', methods=['GET'])
@require_manager
def outbound_ip():
    """The addresses this server appears as when it connects OUT to somewhere
    else — what Igor needs to allowlist on the phone system's database.

    Azure gives an App Service several outbound addresses, not one, and the set
    changes if the plan's tier changes. So this returns the live address AND the
    full list Azure says is possible: allowlist all of them, or the connection
    will work until the day it silently doesn't.
    """
    result = {
        'current': None,
        'all_possible': [],
        'currently_assigned': [],
        'note': 'Allowlist every address under all_possible, not just current.',
    }
    # what the outside world actually sees right now
    for url in ('https://api.ipify.org', 'https://ifconfig.me/ip', 'https://icanhazip.com'):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'VoiceGuard/1.0'})
            with urllib.request.urlopen(req, timeout=8) as r:
                ip = r.read().decode().strip()
            if ip:
                result['current'] = ip
                result['checked_with'] = url
                break
        except Exception as e:
            result.setdefault('errors', []).append(f'{url}: {str(e)[:80]}')
    # what Azure itself reports
    assigned = os.getenv('WEBSITE_OUTBOUND_IP_ADDRESSES', '')
    possible = os.getenv('WEBSITE_POSSIBLE_OUTBOUND_IP_ADDRESSES', '')
    result['currently_assigned'] = [x for x in assigned.split(',') if x]
    result['all_possible'] = [x for x in possible.split(',') if x]
    result['site'] = os.getenv('WEBSITE_SITE_NAME', '')
    result['region'] = os.getenv('REGION_NAME', '')
    return jsonify(result)


@app.route('/api/test-db-connection', methods=['GET', 'POST'])
@require_manager
def test_db_connection():
    """Try reaching the phone system's database and report plainly what happened.
    Run this after Igor allowlists the addresses — it separates 'firewall still
    blocking' from 'wrong password' from 'wrong host', which otherwise all look
    the same from the outside.
    """
    # GET so it can simply be opened in the browser while logged in:
    #   /api/test-db-connection?host=example.com&port=443
    d = (request.json or {}) if request.method == 'POST' else {}
    host = (d.get('host') or request.args.get('host') or '').strip()
    try:
        port = int(d.get('port') or request.args.get('port') or 3306)
    except Exception:
        port = 3306
    if not host:
        return jsonify({'error': 'host required'}), 400
    import socket
    out = {'host': host, 'port': port}
    t0 = time.time()
    try:
        with socket.create_connection((host, port), timeout=10) as sock:
            out['reachable'] = True
            out['ms'] = int((time.time() - t0) * 1000)
            try:
                sock.settimeout(3)
                banner = sock.recv(128)
                out['greeting'] = banner[:60].decode('latin-1', 'replace')
            except Exception:
                out['greeting'] = '(none — normal for some databases)'
        out['meaning'] = 'The port is open to this server. Any failure now is credentials or database name, not the firewall.'
    except socket.timeout:
        out['reachable'] = False
        out['meaning'] = 'Timed out — the firewall is still blocking this server, or the host is wrong.'
    except Exception as e:
        out['reachable'] = False
        out['error'] = str(e)[:160]
        out['meaning'] = 'Could not connect. Check the host name, the port, and that our outbound IPs are allowlisted.'
    return jsonify(out)


@app.route('/api/skinblock/report-detector', methods=['POST'])
def skinblock_report_detector():
    """The page tells us which detector it ended up using and, if it fell back
    to the server, exactly why. Saves asking an agent to read a status line —
    the reason lands in the admin page by itself."""
    d = request.json or {}
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO skinblock_detector_log
                        (agent_ext, mode, reason, backend, isolated, threads, user_agent)
                     VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                  (str(d.get('agent_ext') or '')[:8], str(d.get('mode') or '')[:24],
                   str(d.get('reason') or '')[:400], str(d.get('backend') or '')[:24],
                   bool(d.get('isolated')), int(d.get('threads') or 0),
                   str(request.headers.get('User-Agent') or '')[:300]))
        conn.commit(); conn.close()
    except Exception as e:
        print('[skinblock] detector report failed: ' + str(e)[:140])
    return jsonify({'ok': True})


@app.route('/api/skinblock/detector-log', methods=['GET'])
@require_manager
def skinblock_detector_log():
    """Most recent detector result per agent — who is running locally (fast) and
    who is falling back to the server (slow), with the reason."""
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    try:
        c.execute("""SELECT DISTINCT ON (agent_ext)
                        agent_ext, mode, reason, backend, isolated, threads,
                        user_agent, created_at
                     FROM skinblock_detector_log
                     ORDER BY agent_ext, created_at DESC""")
        rows = [dict(r) for r in c.fetchall()]
    except Exception as e:
        conn.close()
        return jsonify({'items': [], 'error': str(e)[:200]})
    conn.close()
    for r in rows:
        r['created_at'] = r['created_at'].isoformat() if r.get('created_at') else None
    return jsonify({'items': rows})


@app.route('/api/skinblock/model-status', methods=['GET'])
def skinblock_model_status():
    """Which detector is live: the trained parser, or the colour fallback."""
    try:
        from skinblock_engine import model_status
        return jsonify(model_status())
    except Exception as e:
        return jsonify({'model': False, 'error': str(e)[:200]})


@app.route('/api/skinblock/process', methods=['POST'])
def skinblock_process():
    """
    Public (extension-gated like submit) — the whole detection pipeline.
    Receives one photo, paints skin/faces server-side, returns the painted PNG.
    All the AI runs here so agents' machines need nothing installed and the
    content filter has nothing to block.
    """
    d = request.json or {}
    s = _skinblock_settings()
    ext = (d.get('agent_ext') or '').strip()
    if s.get('require_extension', True) and not re.fullmatch(r'\d{3}', ext):
        return jsonify({'error': 'A 3-digit extension is required'}), 400
    img_b64 = d.get('image') or ''
    if ',' in img_b64:
        img_b64 = img_b64.split(',', 1)[1]
    try:
        import base64 as _b64
        import numpy as _np
        import cv2 as _cv2
        raw = _b64.b64decode(img_b64)
        arr = _np.frombuffer(raw, _np.uint8)
        img = _cv2.imdecode(arr, _cv2.IMREAD_COLOR)
        if img is None:
            return jsonify({'error': 'could not read image'}), 400
        maxd = int(s.get('max_dimension') or 2000)
        hh, ww = img.shape[:2]
        if max(hh, ww) > maxd:
            sc = maxd / float(max(hh, ww))
            img = _cv2.resize(img, (int(ww*sc), int(hh*sc)))
        hexc = (s.get('cover_color') or '#000000').lstrip('#')
        cover = (int(hexc[4:6], 16), int(hexc[2:4], 16), int(hexc[0:2], 16))  # BGR
        import skinblock_engine as _sbe
        # Keep the server engine in step with the browser engine. All of these
        # are Skin Block settings, changeable without a deploy:
        def _num(key, default, lo, hi):
            try:
                return max(lo, min(hi, float(s.get(key, default))))
            except Exception:
                return default
        _sbe.SKIN_BIAS = _num('skin_bias', 0.35, -2.0, 2.0)
        _sbe.SMOOTH_PX = int(_num('smooth_shapes', 0.6, 0.0, 3.0) * 3.3)   # 0.6 -> 2px
        _sbe.COLOUR_TOLERANCE = _num('skin_colour_tolerance', 12, 4, 40)
        _sbe.MAX_GROW_PX = int(_num('skin_reach_px', 90, 8, 300))
        _sbe.COARSE_ENOUGH = _num('coarse_enough', 0.28, 0.05, 1.0)
        _sbe.MAX_GROW_RATIO = _num('skin_grow_limit', 2.4, 1.2, 6.0)
        _sbe.WINDOW_PX = int(_num('window_px', 260, 120, 800))
        _sbe.MAX_WINDOWS = int(_num('max_windows', 60, 1, 200))
        _sbe.TIME_BUDGET = _num('time_budget', 110, 20, 180)
        _sbe.EXTEND_BY_COLOUR = s.get('extend_by_colour', True) is not False
        _sbe.SECOND_PASS = s.get('second_pass', True) is not False
        _sbe.COVER_HAIR = s.get('cover_hair', False) is True
        _sbe.COVER_MODE = 'solid' if str(s.get('cover_mode', 'blend')).lower() == 'solid' else 'blend'
        out, info = _sbe.process(img, cover=cover)
        ok, buf = _cv2.imencode('.png', out)
        if not ok:
            return jsonify({'error': 'encode failed'}), 500
        data_url = 'data:image/png;base64,' + _b64.b64encode(buf.tobytes()).decode()
        # exactly which pixels were covered, so the page can repaint them in the
        # colour the agent chose (the picture's own background colour by default)
        mask_url = None
        try:
            changed = (_np.abs(out.astype(_np.int16) - img.astype(_np.int16)).sum(axis=2) > 0).astype(_np.uint8) * 255
            okm, mbuf = _cv2.imencode('.png', changed)
            if okm:
                mask_url = 'data:image/png;base64,' + _b64.b64encode(mbuf.tobytes()).decode()
        except Exception:
            pass
        return jsonify({'image': data_url, 'mask': mask_url, 'info': info})
    except MemoryError:
        print("[skinblock] process failed: out of memory")
        return jsonify({'error': 'server ran out of memory on this image - try a smaller one'}), 500
    except ImportError as e:
        # a missing package is the most likely first-deploy failure, so name it plainly
        print(f"[skinblock] missing dependency: {str(e)[:200]}")
        return jsonify({'error': f'missing package on the server: {str(e)[:120]}'}), 500
    except Exception as e:
        import traceback
        traceback.print_exc()
        print(f"[skinblock] process failed: {type(e).__name__}: {str(e)[:300]}")
        return jsonify({'error': f'{type(e).__name__}: {str(e)[:200]}'}), 500

@app.route('/api/skinblock/my-recent', methods=['GET'])
def skinblock_my_recent():
    """An agent's own recent photos, so a refresh (or a closed tab) doesn't lose
    the batch they were working through. Scoped to their extension and to the
    last few hours — this is a convenience for the person at the desk, not the
    manager's archive, which lives behind /api/skinblock/history.
    """
    ext = (request.args.get('agent_ext') or '').strip()
    if not re.fullmatch(r'\d{3}', ext):
        return jsonify({'error': 'extension required'}), 400
    try:
        hours = max(1, min(48, int(request.args.get('hours', 12))))
    except Exception:
        hours = 12
    limit = 40
    try:
        _purge_expired_skinblock_images()
    except Exception:
        pass
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute("""SELECT id, file_name, person_found, created_at, covered_image, images_purged
                 FROM skinblock_jobs
                 WHERE agent_ext = %s
                   AND created_at >= NOW() - (%s || ' hours')::INTERVAL
                 ORDER BY created_at DESC LIMIT %s""", (ext, str(hours), limit))
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    out = []
    for r in rows:
        if r.get('images_purged') or not r.get('covered_image'):
            continue
        out.append({
            'id': r['id'],
            'file_name': r['file_name'],
            'person_found': bool(r['person_found']),
            'created_at': r['created_at'].isoformat() if r.get('created_at') else '',
            'covered_image': r['covered_image'],
        })
    return jsonify({'items': out, 'hours': hours})


@app.route('/api/skinblock/history', methods=['GET'])
@require_manager
def skinblock_history():
    """Manager view of everything processed, with the images while they're retained."""
    ext = request.args.get('ext', '')
    date_from = request.args.get('date_from', '')
    date_to = request.args.get('date_to', '')
    limit = min(int(request.args.get('limit', 100)), 500)

    _purge_expired_skinblock_images()

    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    q = '''SELECT id, agent_ext, file_name, person_found, faces_found, manual_bars,
                  coverage_pct, images_purged, created_at,
                  original_image, covered_image
           FROM skinblock_jobs'''
    params, where = [], []
    if ext: where.append('agent_ext = %s'); params.append(ext)
    if date_from: where.append('created_at >= %s'); params.append(date_from)
    if date_to: where.append("created_at <= %s::date + INTERVAL '1 day'"); params.append(date_to)
    if where: q += ' WHERE ' + ' AND '.join(where)
    q += ' ORDER BY created_at DESC LIMIT %s'
    params.append(limit)
    c.execute(q, params)
    jobs = [dict(r) for r in c.fetchall()]

    c.execute('''SELECT agent_ext, COUNT(*) AS total,
                        SUM(CASE WHEN person_found THEN 1 ELSE 0 END) AS with_person
                 FROM skinblock_jobs GROUP BY agent_ext ORDER BY total DESC''')
    by_agent = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'jobs': jobs, 'by_agent': by_agent,
                    'retention_days': _skinblock_settings().get('retention_days', 30)})

def _purge_expired_skinblock_images():
    """Drop stored images past the retention window; the log record itself is kept forever."""
    days = int(_skinblock_settings().get('retention_days', 30))
    try:
        conn = get_db(); c = conn.cursor()
        c.execute(f'''UPDATE skinblock_jobs
                      SET original_image=NULL, covered_image=NULL, images_purged=TRUE
                      WHERE images_purged=FALSE
                        AND created_at < NOW() - INTERVAL '{days} days' ''')
        n = c.rowcount
        conn.commit(); conn.close()
        if n: print(f"[skinblock] purged images for {n} job(s) older than {days} days")
    except Exception as e:
        print(f"[skinblock] purge failed: {str(e)[:120]}")

@app.route('/api/shift-adjustments', methods=['GET'])
@require_manager_or_portal
def get_shift_adjustments():
    date_from = request.args.get('date_from', '')
    date_to = request.args.get('date_to', '')
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    q, params, where = 'SELECT * FROM shift_adjustments', [], []
    if date_from: where.append('shift_date >= %s'); params.append(date_from)
    if date_to: where.append('shift_date <= %s'); params.append(date_to)
    if where: q += ' WHERE ' + ' AND '.join(where)
    q += ' ORDER BY created_at DESC'
    c.execute(q, params)
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'adjustments': rows})

@app.route('/api/shift-adjustments', methods=['POST'])
@require_manager_or_portal
def save_shift_adjustment():
    """
    Override the clocked times for one shift. The raw clocker data is never changed —
    this is a separate layer, and the original values are stored alongside so the
    report can always show what was actually logged versus what was adjusted.
    """
    user = current_user()
    d = request.json or {}
    name = (d.get('employee_name') or '').strip()
    shift_date = d.get('shift_date')
    block_no = int(d.get('block_no') or 1)
    reason = (d.get('reason') or '').strip()
    if not name or not shift_date:
        return jsonify({'error': 'employee_name and shift_date required'}), 400
    if not reason:
        return jsonify({'error': 'A reason is required for any time adjustment'}), 400

    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''INSERT INTO shift_adjustments
        (employee_name, shift_date, block_no, adjusted_in, adjusted_out, adjusted_break_minutes,
         original_in, original_out, original_break_minutes, reason, adjusted_by, adjusted_by_name)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (employee_name, shift_date, block_no) DO UPDATE SET
          adjusted_in=EXCLUDED.adjusted_in,
          adjusted_out=EXCLUDED.adjusted_out,
          adjusted_break_minutes=EXCLUDED.adjusted_break_minutes,
          reason=EXCLUDED.reason,
          adjusted_by=EXCLUDED.adjusted_by,
          adjusted_by_name=EXCLUDED.adjusted_by_name,
          created_at=CURRENT_TIMESTAMP
        RETURNING *''',
        (name, shift_date, block_no,
         d.get('adjusted_in') or None, d.get('adjusted_out') or None,
         d.get('adjusted_break_minutes'),
         d.get('original_in') or None, d.get('original_out') or None,
         d.get('original_break_minutes'),
         reason, user.get('id') if user else None,
         (user.get('full_name') or user.get('username')) if user else 'Unknown'))
    row = dict(c.fetchone()); conn.commit(); conn.close()
    return jsonify(row)

@app.route('/api/shift-adjustments/<int:adj_id>', methods=['DELETE'])
@require_manager_or_portal
def delete_shift_adjustment(adj_id):
    """Revert to the original clocked times."""
    conn = get_db(); c = conn.cursor()
    c.execute('DELETE FROM shift_adjustments WHERE id=%s', (adj_id,))
    conn.commit(); conn.close()
    return jsonify({'success': True})

@app.route('/api/agent-rates', methods=['GET'])
@require_manager_or_portal
def get_agent_rates():
    """Full rate history, newest first, so the UI can show past and scheduled changes."""
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM agent_rates ORDER BY employee_name, effective_from DESC')
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'rates': rows})

@app.route('/api/agent-rates', methods=['POST'])
@require_manager_or_portal
def save_agent_rate():
    """
    Add a rate for an agent, effective from a given date/time.
    Past shifts keep whatever rate was in force when they were worked.
    """
    d = request.json or {}
    name = (d.get('employee_name') or '').strip()
    rate = d.get('hourly_rate')
    eff = d.get('effective_from') or '2000-01-01T00:00:00'
    if not name or rate is None:
        return jsonify({'error': 'employee_name and hourly_rate required'}), 400
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    # Replace any rate with the exact same effective time, else append a new one
    c.execute('DELETE FROM agent_rates WHERE employee_name=%s AND effective_from=%s', (name, eff))
    c.execute('''INSERT INTO agent_rates (employee_name, hourly_rate, effective_from, note)
                 VALUES (%s,%s,%s,%s) RETURNING *''',
              (name, float(rate), eff, d.get('note','')))
    row = dict(c.fetchone()); conn.commit(); conn.close()
    return jsonify(row)

@app.route('/api/agent-rates/<int:rate_id>', methods=['DELETE'])
@require_manager_or_portal
def delete_agent_rate(rate_id):
    conn = get_db(); c = conn.cursor()
    c.execute('DELETE FROM agent_rates WHERE id=%s', (rate_id,))
    conn.commit(); conn.close()
    return jsonify({'success': True})

@app.route('/api/ot-periods', methods=['GET'])
@require_manager_or_portal
def get_ot_periods():
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM ot_multiplier_periods ORDER BY starts_at DESC')
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'periods': rows, 'default_multiplier': DEFAULT_OT_MULTIPLIER})

@app.route('/api/ot-periods', methods=['POST'])
@require_manager_or_portal
def create_ot_period():
    """Declare a special overtime rate. ends_at null = 'until further notice'."""
    user = current_user()
    d = request.json or {}
    starts_at = d.get('starts_at')
    if not starts_at:
        return jsonify({'error': 'starts_at required'}), 400
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''INSERT INTO ot_multiplier_periods (starts_at, ends_at, multiplier, note, created_by)
                 VALUES (%s,%s,%s,%s,%s) RETURNING *''',
              (starts_at, d.get('ends_at') or None, float(d.get('multiplier') or 2.0),
               d.get('note',''), user.get('id') if user else None))
    row = dict(c.fetchone()); conn.commit(); conn.close()
    return jsonify(row)

@app.route('/api/ot-periods/<int:pid>/end', methods=['POST'])
@require_manager_or_portal
def end_ot_period(pid):
    """Close an open-ended special rate ('further notice' has arrived)."""
    d = request.json or {}
    ends_at = d.get('ends_at') or datetime.now().isoformat(timespec='seconds')
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('UPDATE ot_multiplier_periods SET ends_at=%s WHERE id=%s RETURNING *', (ends_at, pid))
    row = c.fetchone()
    conn.commit(); conn.close()
    if not row: return jsonify({'error': 'Not found'}), 404
    return jsonify(dict(row))

@app.route('/api/ot-periods/<int:pid>', methods=['DELETE'])
@require_manager_or_portal
def delete_ot_period(pid):
    conn = get_db(); c = conn.cursor()
    c.execute('DELETE FROM ot_multiplier_periods WHERE id=%s', (pid,))
    conn.commit(); conn.close()
    return jsonify({'success': True})

@app.route('/api/recurring-schedules', methods=['GET'])
@require_manager_or_portal
def get_recurring_schedules():
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM recurring_schedules ORDER BY employee_name, day_of_week')
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'recurring': rows})

@app.route('/api/recurring-schedules', methods=['POST'])
@require_manager_or_portal
def save_recurring_schedule():
    """
    Save one weekday of an agent's permanent weekly schedule.
    Body: employee_name, day_of_week (0=Mon..6=Sun), scheduled_in_time 'HH:MM',
          scheduled_out_time 'HH:MM', overnight (bool), break_minutes.
    Pass active=false to mark that weekday as a day off.
    """
    d = request.json or {}
    name = (d.get('employee_name') or '').strip()
    dow = d.get('day_of_week')
    in_t = d.get('scheduled_in_time')
    out_t = d.get('scheduled_out_time')
    if not name or dow is None or not in_t or not out_t:
        return jsonify({'error': 'employee_name, day_of_week, scheduled_in_time, scheduled_out_time required'}), 400
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''INSERT INTO recurring_schedules
                 (employee_name, day_of_week, scheduled_in_time, scheduled_out_time, overnight, break_minutes, active)
                 VALUES (%s,%s,%s,%s,%s,%s,%s)
                 ON CONFLICT (employee_name, day_of_week) DO UPDATE SET
                   scheduled_in_time=EXCLUDED.scheduled_in_time,
                   scheduled_out_time=EXCLUDED.scheduled_out_time,
                   overnight=EXCLUDED.overnight,
                   break_minutes=EXCLUDED.break_minutes,
                   active=EXCLUDED.active
                 RETURNING *''',
              (name, int(dow), in_t, out_t, bool(d.get('overnight', False)),
               int(d.get('break_minutes') or 0), bool(d.get('active', True))))
    row = dict(c.fetchone())
    conn.commit(); conn.close()
    return jsonify(row)

@app.route('/api/recurring-schedules/bulk', methods=['POST'])
@require_manager_or_portal
def save_recurring_bulk():
    """
    Save a full week for one agent in a single call.
    Body: {employee_name, days: [{day_of_week, scheduled_in_time, scheduled_out_time,
           overnight, break_minutes, active}]}
    """
    d = request.json or {}
    name = (d.get('employee_name') or '').strip()
    days = d.get('days', [])
    if not name or not days:
        return jsonify({'error': 'employee_name and days required'}), 400
    conn = get_db(); c = conn.cursor()
    # Replace this agent's whole weekly pattern so removed blocks disappear
    c.execute('DELETE FROM schedule_removed WHERE lower(employee_name) = lower(%s)', (name,))
    c.execute('DELETE FROM recurring_schedules WHERE employee_name=%s', (name,))
    for day in days:
        c.execute('''INSERT INTO recurring_schedules
                     (employee_name, day_of_week, block_no, scheduled_in_time, scheduled_out_time, overnight, break_minutes, active)
                     VALUES (%s,%s,%s,%s,%s,%s,%s,%s)''',
                  (name, int(day.get('day_of_week')), int(day.get('block_no') or 1),
                   day.get('scheduled_in_time','09:00'),
                   day.get('scheduled_out_time','17:00'), bool(day.get('overnight', False)),
                   int(day.get('break_minutes') or 0), bool(day.get('active', True))))
    conn.commit(); conn.close()
    return jsonify({'success': True, 'saved': len(days)})

@app.route('/api/recurring-schedules/<int:rec_id>', methods=['DELETE'])
@require_manager_or_portal
def delete_recurring_schedule(rec_id):
    conn = get_db(); c = conn.cursor()
    c.execute('DELETE FROM recurring_schedules WHERE id=%s', (rec_id,))
    conn.commit(); conn.close()
    return jsonify({'success': True})

def _resolve_schedules(date_from, date_to, employee=''):
    """
    Builds the effective schedule list for a date range.
    A specific agent_schedules row for a date ALWAYS wins (an override for that day);
    otherwise the agent's recurring weekly pattern generates the schedule for that date.
    Returns a list of dicts shaped like agent_schedules rows.
    """
    from datetime import date as _date, datetime as _dt, timedelta as _td

    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)

    # Specific per-date overrides
    sq = 'SELECT * FROM agent_schedules'
    sparams, swhere = [], []
    if date_from: swhere.append('shift_date >= %s'); sparams.append(date_from)
    if date_to: swhere.append('shift_date <= %s'); sparams.append(date_to)
    if employee: swhere.append('employee_name = %s'); sparams.append(employee)
    if swhere: sq += ' WHERE ' + ' AND '.join(swhere)
    c.execute(sq, sparams)
    specific = [dict(r) for r in c.fetchall()]
    override_keys = {(s['employee_name'], str(s['shift_date']), s.get('block_no') or 1) for s in specific}

    # Per-week schedules (a specific week's own times — these beat the default pattern)
    wq = 'SELECT * FROM week_schedules'
    wparams, wwhere = [], []
    if employee: wwhere.append('employee_name = %s'); wparams.append(employee)
    if wwhere: wq += ' WHERE ' + ' AND '.join(wwhere)
    c.execute(wq, wparams)
    weekrows = [dict(r) for r in c.fetchall()]
    # employee+week that have ANY row are fully defined by those rows, so a day
    # left off in a customised week correctly means "off" instead of falling back
    week_defined = {(w['employee_name'], str(w['week_start'])) for w in weekrows}
    by_week = {}
    for w in weekrows:
        if w.get('active') is False:
            continue
        by_week.setdefault((w['employee_name'], str(w['week_start']), w['day_of_week']), []).append(w)

    # Recurring weekly patterns (the default, used for any week not customised)
    rq = 'SELECT * FROM recurring_schedules WHERE active = TRUE'
    rparams = []
    if employee:
        rq += ' AND employee_name = %s'; rparams.append(employee)
    c.execute(rq, rparams)
    recurring = [dict(r) for r in c.fetchall()]
    conn.close()

    # One spelling per person. The schedule page matches names ignoring case
    # and spaces, so "eric" saved for one week and "Eric" in the pattern looked
    # like the same person there — but here they were two, the customised week
    # was ignored, and the default pattern's hours came back on a day off.
    _canon = {}
    for r in recurring:
        _canon.setdefault(str(r['employee_name']).strip().lower(), r['employee_name'])
    for _rows in (weekrows, specific):
        for r in _rows:
            _k = str(r['employee_name']).strip().lower()
            r['employee_name'] = _canon.setdefault(_k, str(r['employee_name']).strip())
    week_defined = {(w['employee_name'], str(w['week_start'])) for w in weekrows}
    by_week = {}
    for w in weekrows:
        if w.get('active') is False:
            continue
        by_week.setdefault((w['employee_name'], str(w['week_start']), w['day_of_week']), []).append(w)
    override_keys = {(s_['employee_name'], str(s_['shift_date']), s_.get('block_no') or 1) for s_ in specific}

    generated = []
    # Run when EITHER source has rows. Requiring recurring rows meant an agent
    # scheduled only through customised weeks — no default pattern — had no
    # schedule at all, and every shift they worked showed as unscheduled.
    if (recurring or weekrows) and date_from and date_to:
        start = _dt.strptime(date_from, '%Y-%m-%d').date()
        end = _dt.strptime(date_to, '%Y-%m-%d').date()
        by_dow = {}
        for r in recurring:
            by_dow.setdefault(r['day_of_week'], []).append(r)

        by_dow_seen = set()
        cur = start
        while cur <= end:
            dow = cur.weekday()  # Monday=0 .. Sunday=6
            wk = str(cur - _td(days=dow))          # Monday of this date's week
            for r in by_dow.get(dow, []):
                emp = r['employee_name']
                # if this agent's week was customised, the week's own rows are the truth
                if (emp, wk) in week_defined:
                    # Emit the week's rows ONCE per agent per day. This loop runs
                    # once for every recurring row on this weekday, so an agent
                    # with a split shift (two recurring blocks) had every day of a
                    # customised week produced twice. by_dow_seen was always meant
                    # to stop that — it was recorded but never checked.
                    if (emp, wk, dow) in by_dow_seen:
                        continue
                    for wrow in by_week.get((emp, wk, dow), []):
                        wblk = wrow.get('block_no') or 1
                        if (emp, str(cur), wblk) in override_keys:
                            continue
                        wi_h, wi_m = [int(x) for x in str(wrow['scheduled_in_time']).split(':')[:2]]
                        wo_h, wo_m = [int(x) for x in str(wrow['scheduled_out_time']).split(':')[:2]]
                        w_in = _dt.combine(cur, _dt.min.time()).replace(hour=wi_h, minute=wi_m)
                        # "overnight" only means something when the end is not
                        # later than the start on the same day (2 PM -> 12 AM).
                        # Ticked on a 10 AM -> 8 PM row it made a 34-hour shift
                        # that swallowed the next morning's work.
                        w_out_date = cur + _td(days=1) if (wrow['overnight'] and (wo_h, wo_m) <= (wi_h, wi_m)) else cur
                        w_out = _dt.combine(w_out_date, _dt.min.time()).replace(hour=wo_h, minute=wo_m)
                        generated.append({
                            'id': None,
                            'employee_name': emp,
                            'shift_date': cur,
                            'block_no': wblk,
                            'scheduled_in': w_in,
                            'scheduled_out': w_out,
                            'break_minutes': wrow['break_minutes'] or 0,
                            'from_recurring': True,
                            'from_week': True,
                            'schedule_source': 'this week',
                        })
                    by_dow_seen.add((emp, wk, dow))
                    continue
                blk = r.get('block_no') or 1
                if (r['employee_name'], str(cur), blk) in override_keys:
                    continue  # a specific entry for that date+block wins
                in_h, in_m = [int(x) for x in str(r['scheduled_in_time']).split(':')[:2]]
                out_h, out_m = [int(x) for x in str(r['scheduled_out_time']).split(':')[:2]]
                sched_in = _dt.combine(cur, _dt.min.time()).replace(hour=in_h, minute=in_m)
                out_date = cur + _td(days=1) if (r['overnight'] and (out_h, out_m) <= (in_h, in_m)) else cur
                sched_out = _dt.combine(out_date, _dt.min.time()).replace(hour=out_h, minute=out_m)
                generated.append({
                    'id': None,
                    'employee_name': r['employee_name'],
                    'shift_date': cur,
                    'block_no': blk,
                    'scheduled_in': sched_in,
                    'scheduled_out': sched_out,
                    'break_minutes': r['break_minutes'] or 0,
                    'from_recurring': True,
                    'schedule_source': 'weekly pattern',
                })
            # agents whose week was customised but who have no default pattern row
            for (emp, wkey, wdow), wlist in by_week.items():
                if wkey != wk or wdow != dow or (emp, wk, dow) in by_dow_seen:
                    continue
                for wrow in wlist:
                    wblk = wrow.get('block_no') or 1
                    if (emp, str(cur), wblk) in override_keys:
                        continue
                    wi_h, wi_m = [int(x) for x in str(wrow['scheduled_in_time']).split(':')[:2]]
                    wo_h, wo_m = [int(x) for x in str(wrow['scheduled_out_time']).split(':')[:2]]
                    w_in = _dt.combine(cur, _dt.min.time()).replace(hour=wi_h, minute=wi_m)
                    w_out_date = cur + _td(days=1) if (wrow['overnight'] and (wo_h, wo_m) <= (wi_h, wi_m)) else cur
                    w_out = _dt.combine(w_out_date, _dt.min.time()).replace(hour=wo_h, minute=wo_m)
                    generated.append({
                        'id': None, 'employee_name': emp, 'shift_date': cur,
                        'block_no': wblk, 'scheduled_in': w_in, 'scheduled_out': w_out,
                        'break_minutes': wrow['break_minutes'] or 0,
                        'from_recurring': True, 'from_week': True,
                        'schedule_source': 'this week',
                    })
            cur += _td(days=1)

    for s in specific:
        s['from_recurring'] = False
        s['schedule_source'] = 'one-off'
    out = specific + generated
    # People taken off the schedule: nothing from the day they were removed on.
    # Earlier days stay exactly as they were, so past pay is unchanged.
    try:
        gone = _removed_from_schedule()
        if gone:
            out = [r for r in out
                   if not (str(r.get('employee_name') or '').strip().lower() in gone
                           and str(r.get('shift_date'))[:10] >= gone[str(r.get('employee_name')).strip().lower()])]
    except Exception as e:
        print('[schedules] removed list not applied: ' + str(e)[:120])
    return out


def _removed_from_schedule():
    """{lower-case name: 'YYYY-MM-DD'} — who was taken off, from which day."""
    conn = get_db(); c = conn.cursor()
    try:
        c.execute('SELECT employee_name, from_date FROM schedule_removed')
        return {str(n).strip().lower(): str(d)[:10] for n, d in c.fetchall()}
    finally:
        conn.close()


_LEFT_SYNC = {'at': 0, 'last': None}


def _sync_left_firm_removals(force=False):
    """Someone disabled in the CMS (LeftFirm) comes off the schedule by
    themselves, from the day it is noticed — earlier days are left as they
    were, so pay already worked out does not change. Re-enable them in the CMS
    and they come back, unless a manager removed them by hand."""
    import time as _t
    if not force and _t.time() - _LEFT_SYNC['at'] < 600:
        return _LEFT_SYNC['last']
    _LEFT_SYNC['at'] = _t.time()
    import cms_db
    try:
        cconn = cms_db._connect(); cu = cconn.cursor()
        cu.execute('SELECT Id, FirstName, LastName, ISNULL(LeftFirm, 0) FROM Employee')
        emps = cu.fetchall(); cconn.close()
    except Exception as e:
        _LEFT_SYNC['last'] = {'error': str(e)[:160]}
        return _LEFT_SYNC['last']
    left_ids = {int(r[0]) for r in emps if r[3]}
    active_ids = {int(r[0]) for r in emps if not r[3]}
    by_full = {}
    for r in emps:
        by_full.setdefault(('%s %s' % (r[1] or '', r[2] or '')).strip().lower(), []).append(int(r[0]))
    today = str(_ny_now().date())
    conn = get_db(); c = conn.cursor()
    out = {'removed': [], 'restored': []}
    try:
        try:
            c.execute('SELECT employee_id, employee_name FROM payroll_people')
            by_name = {}
            for eid, nm in c.fetchall():
                if eid is not None and nm:
                    by_name.setdefault(str(nm).strip().lower(), set()).add(int(eid))
        except Exception:
            conn.rollback(); by_name = {}
        names = set()
        for q in ('SELECT DISTINCT employee_name FROM recurring_schedules WHERE active = TRUE',
                  "SELECT DISTINCT employee_name FROM week_schedules WHERE week_start >= CURRENT_DATE - 7",
                  'SELECT DISTINCT employee_name FROM agent_schedules WHERE shift_date >= CURRENT_DATE'):
            try:
                c.execute(q); names.update(str(r[0]).strip() for r in c.fetchall() if r[0])
            except Exception:
                conn.rollback()
        c.execute('SELECT employee_name, removed_by FROM schedule_removed')
        removed = {str(n).strip().lower(): (by or '') for n, by in c.fetchall()}

        def ids_for(n):
            k = n.strip().lower()
            return by_name.get(k) or set(by_full.get(k, []))

        for n in sorted(names):
            ids = ids_for(n)
            if not ids:
                continue
            k = n.lower()
            # only when every CMS record behind this name is disabled
            if ids <= left_ids and k not in removed:
                c.execute("""INSERT INTO schedule_removed (employee_name, from_date, removed_by)
                             VALUES (%s, %s, 'auto: disabled in the CMS')
                             ON CONFLICT (employee_name) DO NOTHING""", (n, today))
                out['removed'].append(n)
            elif k in removed and removed[k].startswith('auto') and ids & active_ids:
                c.execute('DELETE FROM schedule_removed WHERE lower(employee_name) = %s', (k,))
                out['restored'].append(n)
        conn.commit()
    finally:
        conn.close()
    _LEFT_SYNC['last'] = out
    if out['removed'] or out['restored']:
        print('[schedules] disabled in the CMS: %s' % out)
    return out


@app.route('/api/schedules/remove-person', methods=['POST'])
@require_manager_or_portal
def schedule_remove_person():
    """Take someone who has left off the schedule from a date (today unless
    given). Nothing before that date changes, so payroll already worked out is
    untouched; their weeks from then on are cleared. 'restore' puts them back."""
    d = request.json or {}
    name = (d.get('employee_name') or '').strip()
    if not name:
        return jsonify({'error': 'Which person?'}), 400
    conn = get_db(); c = conn.cursor()
    if d.get('restore'):
        c.execute('DELETE FROM schedule_removed WHERE lower(employee_name) = lower(%s)', (name,))
        conn.commit(); conn.close()
        return jsonify({'ok': True, 'meaning': '%s is back on the schedule.' % name})
    from_date = (d.get('from_date') or '').strip()[:10] or str(_ny_now().date())
    who = (_who() or {}).get('name') or 'manager'
    c.execute("""INSERT INTO schedule_removed (employee_name, from_date, removed_by)
                 VALUES (%s, %s, %s)
                 ON CONFLICT (employee_name) DO UPDATE SET from_date = EXCLUDED.from_date,
                     removed_by = EXCLUDED.removed_by, removed_at = NOW()""", (name, from_date, who))
    # their own rows for later weeks and days go, so nothing lingers
    c.execute("""DELETE FROM week_schedules WHERE lower(employee_name) = lower(%s)
                 AND week_start > %s::date""", (name, from_date))
    c.execute("""DELETE FROM agent_schedules WHERE lower(employee_name) = lower(%s)
                 AND shift_date >= %s::date""", (name, from_date))
    conn.commit(); conn.close()
    return jsonify({'ok': True, 'meaning': '%s is off the schedule from %s.' % (name, from_date)})

def _week_start(d):
    """Monday of the week containing date-string d (YYYY-MM-DD)."""
    from datetime import datetime as _dt, timedelta as _td
    dt = _dt.strptime(d, '%Y-%m-%d').date()
    return dt - _td(days=dt.weekday())


@app.route('/api/week-schedules', methods=['GET'])
@require_manager_or_portal
def get_week_schedules():
    """
    Schedules for one specific week. Returns the week's own rows plus the default
    weekly pattern, and which agents have had this week customised — so the UI can
    show 'this week' accurately without the caller doing the merge.
    """
    ws = request.args.get('week_start', '')
    if not ws:
        return jsonify({'error': 'week_start required'}), 400
    try:
        ws = str(_week_start(ws))
    except Exception:
        return jsonify({'error': 'bad week_start'}), 400
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM week_schedules WHERE week_start=%s ORDER BY employee_name, day_of_week, block_no', (ws,))
    week = [dict(r) for r in c.fetchall()]
    c.execute('SELECT * FROM recurring_schedules WHERE active=TRUE ORDER BY employee_name, day_of_week, block_no')
    default = [dict(r) for r in c.fetchall()]
    conn.close()
    customised = sorted({w['employee_name'] for w in week})
    try:
        _sync_left_firm_removals()
    except Exception as e:
        print('[schedules] left-firm check failed: ' + str(e)[:120])
    try:
        removed = _removed_from_schedule()
        conn = get_db(); c2 = conn.cursor()
        c2.execute('SELECT employee_name, from_date, removed_by FROM schedule_removed ORDER BY employee_name')
        removed_names = [{'name': n, 'from': str(d)[:10], 'auto': str(by or '').startswith('auto')}
                         for n, d, by in c2.fetchall()]
        conn.close()
    except Exception:
        removed, removed_names = {}, []
    return jsonify({'week_start': ws, 'week': week, 'default': default, 'customised': customised,
                    'removed': removed, 'removed_names': removed_names})


@app.route('/api/week-schedules/bulk', methods=['POST'])
@require_manager_or_portal
def save_week_schedule():
    """Replace one agent's schedule for one week. Past weeks are untouched."""
    d = request.json or {}
    name = (d.get('employee_name') or '').strip()
    ws = (d.get('week_start') or '').strip()
    days = d.get('days') or []
    if not name or not ws:
        return jsonify({'error': 'employee_name and week_start required'}), 400
    try:
        ws = str(_week_start(ws))
    except Exception:
        return jsonify({'error': 'bad week_start'}), 400
    conn = get_db()
    c = conn.cursor()
    c.execute('DELETE FROM schedule_removed WHERE lower(employee_name) = lower(%s)', (name,))
    c.execute('DELETE FROM week_schedules WHERE employee_name=%s AND week_start=%s', (name, ws))
    saved = 0
    for day in days:
        if not day.get('active', True):
            continue
        c.execute("""INSERT INTO week_schedules
            (employee_name, week_start, day_of_week, scheduled_in_time, scheduled_out_time,
             overnight, break_minutes, active, block_no)
            VALUES (%s,%s,%s,%s,%s,%s,%s,TRUE,%s)""",
            (name, ws, int(day.get('day_of_week', 0)),
             day.get('scheduled_in_time', '09:00'), day.get('scheduled_out_time', '17:00'),
             bool(day.get('overnight')), int(day.get('break_minutes') or 0),
             int(day.get('block_no') or 1)))
        saved += 1
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'saved': saved, 'week_start': ws})


@app.route('/api/week-schedules/copy', methods=['POST'])
@require_manager_or_portal
def copy_week_schedule():
    """
    Fill a week from the previous week (or any chosen source week). Agents already
    customised in the target week are skipped unless overwrite is true. If the source
    week has no rows of its own for an agent, that agent's default pattern is copied,
    so the first use still produces a full, editable week.
    """
    d = request.json or {}
    target = (d.get('week_start') or '').strip()
    source = (d.get('from_week_start') or '').strip()
    overwrite = bool(d.get('overwrite'))
    if not target:
        return jsonify({'error': 'week_start required'}), 400
    from datetime import timedelta as _td
    try:
        tgt = _week_start(target)
        src = _week_start(source) if source else (tgt - _td(days=7))
    except Exception:
        return jsonify({'error': 'bad week'}), 400
    if str(tgt) == str(src):
        return jsonify({'error': 'source and target are the same week'}), 400

    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM week_schedules WHERE week_start=%s', (str(src),))
    src_rows = [dict(r) for r in c.fetchall()]
    c.execute('SELECT employee_name FROM week_schedules WHERE week_start=%s', (str(tgt),))
    already = {r['employee_name'] for r in c.fetchall()}
    c.execute('SELECT * FROM recurring_schedules WHERE active=TRUE')
    default_rows = [dict(r) for r in c.fetchall()]
    conn.close()

    # Per agent: prefer the source week's own rows, else that agent's whole
    # default pattern. Group both sides FIRST — checking "is this agent already
    # present" row by row would stop after their first day and copy a single
    # weekday per agent.
    src_by_agent, def_by_agent = {}, {}
    for r in src_rows:
        src_by_agent.setdefault(r['employee_name'], []).append(r)
    for r in default_rows:
        def_by_agent.setdefault(r['employee_name'], []).append(r)
    by_agent = {}
    for name in set(src_by_agent) | set(def_by_agent):
        by_agent[name] = src_by_agent.get(name) or def_by_agent.get(name, [])

    conn = get_db()
    c = conn.cursor()
    agents, rows = 0, 0
    try:
        removed = _removed_from_schedule()
    except Exception:
        removed = {}
    for name, items in by_agent.items():
        if name in already and not overwrite:
            continue
        if removed.get(str(name).strip().lower(), '9999') <= str(tgt):
            continue                      # taken off the schedule
        c.execute('DELETE FROM week_schedules WHERE employee_name=%s AND week_start=%s', (name, str(tgt)))
        for r in items:
            if r.get('active') is False:
                continue
            c.execute("""INSERT INTO week_schedules
                (employee_name, week_start, day_of_week, scheduled_in_time, scheduled_out_time,
                 overnight, break_minutes, active, block_no)
                VALUES (%s,%s,%s,%s,%s,%s,%s,TRUE,%s)
                ON CONFLICT (employee_name, week_start, day_of_week, block_no) DO NOTHING""",
                (name, str(tgt), r['day_of_week'], r['scheduled_in_time'], r['scheduled_out_time'],
                 bool(r['overnight']), int(r['break_minutes'] or 0), int(r.get('block_no') or 1)))
            rows += 1
        agents += 1
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'agents': agents, 'rows': rows,
                    'from_week_start': str(src), 'week_start': str(tgt),
                    'skipped': sorted(already) if not overwrite else []})


@app.route('/api/week-schedules', methods=['DELETE'])
@require_manager_or_portal
def delete_week_schedule():
    """Drop a week's custom rows so that week falls back to the default pattern."""
    ws = request.args.get('week_start', '')
    emp = request.args.get('employee', '')
    if not ws:
        return jsonify({'error': 'week_start required'}), 400
    try:
        ws = str(_week_start(ws))
    except Exception:
        return jsonify({'error': 'bad week_start'}), 400
    conn = get_db()
    c = conn.cursor()
    if emp:
        c.execute('DELETE FROM week_schedules WHERE week_start=%s AND employee_name=%s', (ws, emp))
    else:
        c.execute('DELETE FROM week_schedules WHERE week_start=%s', (ws,))
    n = c.rowcount
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'deleted': n})


@app.route('/api/schedules', methods=['GET'])
@require_manager_or_portal
def get_schedules():
    date_from = request.args.get('date_from', '')
    date_to = request.args.get('date_to', '')
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    q = 'SELECT * FROM agent_schedules'
    params, where = [], []
    if date_from: where.append('shift_date >= %s'); params.append(date_from)
    if date_to: where.append('shift_date <= %s'); params.append(date_to)
    if where: q += ' WHERE ' + ' AND '.join(where)
    q += ' ORDER BY shift_date DESC, employee_name ASC'
    c.execute(q, params)
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'schedules': rows})

@app.route('/api/schedules', methods=['POST'])
@require_manager_or_portal
def save_schedule():
    """Create or update a scheduled shift. Body: employee_name, shift_date,
    scheduled_in (ISO), scheduled_out (ISO), break_minutes."""
    d = request.json or {}
    name = (d.get('employee_name') or '').strip()
    shift_date = d.get('shift_date')
    sched_in = d.get('scheduled_in')
    sched_out = d.get('scheduled_out')
    break_min = int(d.get('break_minutes') or 0)
    if not (name and shift_date and sched_in and sched_out):
        return jsonify({'error': 'employee_name, shift_date, scheduled_in and scheduled_out are required'}), 400
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    block_no = int(d.get('block_no') or 1)
    c.execute('''INSERT INTO agent_schedules (employee_name, shift_date, block_no, scheduled_in, scheduled_out, break_minutes, notes)
                 VALUES (%s,%s,%s,%s,%s,%s,%s)
                 ON CONFLICT (employee_name, shift_date, block_no) DO UPDATE SET
                   scheduled_in=EXCLUDED.scheduled_in, scheduled_out=EXCLUDED.scheduled_out,
                   break_minutes=EXCLUDED.break_minutes, notes=EXCLUDED.notes
                 RETURNING *''',
              (name, shift_date, block_no, sched_in, sched_out, break_min, d.get('notes','')))
    row = dict(c.fetchone())
    conn.commit(); conn.close()
    return jsonify(row)

@app.route('/api/schedules/<int:sched_id>', methods=['DELETE'])
@require_manager_or_portal
def delete_schedule(sched_id):
    conn = get_db(); c = conn.cursor()
    c.execute('DELETE FROM agent_schedules WHERE id=%s', (sched_id,))
    conn.commit(); conn.close()
    return jsonify({'success': True})

@app.route('/api/clocker-upload', methods=['POST'])
@require_manager_or_portal
def clocker_upload():
    """
    Accepts parsed clocker rows from the CMS export.
    Body: {events: [{employee_name, event_time (ISO), status, break_minutes, break_reason}]}
    Duplicates are ignored so the same report can be re-uploaded safely.
    """
    d = request.json or {}
    events = d.get('events', [])
    if not events:
        return jsonify({'error': 'No events provided'}), 400
    conn = get_db(); c = conn.cursor()
    inserted = 0
    for e in events:
        try:
            c.execute('''INSERT INTO clocker_events (employee_name, event_time, status, break_minutes, break_reason)
                         VALUES (%s,%s,%s,%s,%s)
                         ON CONFLICT (employee_name, event_time, status) DO NOTHING''',
                      (e.get('employee_name'), e.get('event_time'), e.get('status'),
                       e.get('break_minutes'), e.get('break_reason')))
            inserted += c.rowcount
        except Exception as ex:
            print(f"[Clocker] Skipped row: {ex}")
    conn.commit(); conn.close()
    return jsonify({'success': True, 'received': len(events), 'inserted': inserted})

@app.route('/api/cms-db/test', methods=['GET'])
@require_manager
def cms_db_test():
    """Can VoiceGuard reach the CMS database, and is the login accepted."""
    import cms_db
    return jsonify(cms_db.test())


@app.route('/api/cms-db/databases', methods=['GET'])
@require_manager
def cms_db_databases():
    """Every database on the CMS server."""
    import cms_db
    try:
        return jsonify(cms_db.databases())
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/cms-db/diagnose', methods=['GET'])
@require_manager
def cms_db_diagnose():
    """What the login actually is and what it can see — for when a search comes
    back with nothing and it isn't obvious whether that's permissions or not."""
    import cms_db
    try:
        return jsonify(cms_db.diagnose())
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/cms-db/tables', methods=['GET'])
@require_manager
def cms_db_tables():
    """Tables with row counts, biggest first — and the likely clock-event ones
    flagged. Works on any database on the server, not just the configured one."""
    import cms_db
    db = request.args.get('database') or None
    try:
        out = cms_db.tables_in(db)
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400
    hints = ('clock', 'attend', 'shift', 'agent', 'employee', 'login', 'session',
             'timesheet', 'status', 'break', 'staff', 'user')
    out['likely'] = [t['name'] for t in out['tables']
                     if any(h in t['name'].lower() for h in hints)]
    return jsonify(out)


@app.route('/api/cms-db/search', methods=['GET'])
@require_manager
def cms_db_search():
    """Find any table or column whose name contains a word — 'where is X kept?'"""
    import cms_db
    try:
        return jsonify(cms_db.search(request.args.get('q', ''),
                                     request.args.get('database') or None))
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


NOTE_STOPWORDS = set("""
a an the and or but if then than so because as of to in on at for with from by about into over after
before between out against during without within along across behind beyond up down off above below
is are was were be been being am do does did doing have has had having will would shall should may
might must can could i me my we our you your he him his she her it its they them their this that
these those there here what which who whom when where why how all any both each few more most other
some such no nor not only own same s t just dont should now got get getting im ive hes shes theyre
said says say told tell asked ask call called calls caller customer client
""".split())


def _note_words(text):
    import re
    return [w for w in re.findall(r"[a-z']{2,}", (text or '').lower())]


def _notes_char_budget():
    """How much note text one question may read. Bigger reads mean more notes
    considered and a higher cost per question."""
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'notes_char_budget'")
        r = c.fetchone(); conn.close()
        if r and r[0]:
            return max(20_000, min(750_000, int(float(r[0]))))
    except Exception:
        pass
    return NOTES_CHAR_BUDGET_DEFAULT


def _call_notes_filters(a):
    """Shared filter for the notes browser and the question box, so an answer is
    always about exactly the notes on screen."""
    where, params = ["COALESCE(call_notes,'') <> ''"], []
    if a.get('date_from'):
        where.append('created_at >= %s'); params.append(a['date_from'] + ' 00:00:00')
    if a.get('date_to'):
        where.append('created_at <= %s'); params.append(a['date_to'] + ' 23:59:59')
    if a.get('agent'):
        where.append('TRIM(agent_name) = TRIM(%s)'); params.append(a['agent'])
    if a.get('phone'):
        where.append('caller_id LIKE %s'); params.append('%' + a['phone'] + '%')
    if a.get('account'):
        where.append('(account_name LIKE %s OR customer_account_id LIKE %s)')
        params += ['%' + a['account'] + '%'] * 2
    if a.get('contains'):
        where.append('call_notes LIKE %s'); params.append('%' + a['contains'] + '%')
    # Notes exist whether or not the AI ever scored the call — the record is
    # saved the moment it arrives. This lets you look at just the ones the AI
    # never got to (paused, failed, still queued), which are invisible on the
    # quality pages precisely because they were never scored.
    st = (a.get('processed') or '').lower()
    if st == 'yes':
        where.append("COALESCE(status,'') NOT IN ('Paused','Failed','Pending','Processing')")
    elif st == 'no':
        where.append("COALESCE(status,'') IN ('Paused','Failed','Pending','Processing')")
    return ' AND '.join(where), params


@app.route('/api/call-notes', methods=['GET'])
@require_manager
def call_notes_list():
    """Every call note, filterable by agent, date, phone number and account."""
    a = {k: (request.args.get(k) or '').strip() for k in
         ('date_from', 'date_to', 'agent', 'phone', 'account', 'contains', 'processed')}
    try:
        limit = min(2000, max(1, int(request.args.get('limit') or 300)))
        offset = max(0, int(request.args.get('offset') or 0))
    except Exception:
        limit, offset = 300, 0
    where, params = _call_notes_filters(a)
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT COUNT(*) AS n FROM calls WHERE ' + where, params)
    total = c.fetchone()['n']
    c.execute("""SELECT COUNT(*) AS n FROM calls WHERE %s
                 AND COALESCE(status,'') IN ('Paused','Failed','Pending','Processing')""" % where,
              params)
    not_analyzed = c.fetchone()['n']
    c.execute("""SELECT call_id, agent_name, agent_extension, caller_id, account_name,
                        customer_account_id, duration, created_at, call_notes, notes_score, status
                 FROM calls WHERE %s ORDER BY created_at DESC LIMIT %s OFFSET %s"""
              % (where, limit, offset), params)
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    for r in rows:
        if r.get('created_at'):
            r['created_at'] = r['created_at'].isoformat()
    return jsonify({'notes': rows, 'total': total, 'not_analyzed': not_analyzed,
                    'limit': limit, 'offset': offset})


DEFAULT_NOTE_TOPICS = {
    'refund / money back': ['refund', 'money back', 'chargeback', 'credit back', 'reimburse'],
    'cancel / leaving':    ['cancel', 'cancelled', 'canceling', 'close account', 'stop service', 'switch to'],
    'complaint / upset':   ['complain', 'complaint', 'upset', 'angry', 'furious', 'frustrated', 'unhappy', 'rude'],
    'billing question':    ['bill', 'billed', 'invoice', 'charge', 'overcharge', 'payment', 'price'],
    'delivery / shipping': ['deliver', 'delivery', 'shipping', 'shipment', 'tracking', 'package', 'arrive'],
    'broken / damaged':    ['broken', 'damaged', 'defect', 'not working', 'stopped working', 'faulty'],
    'late / waiting':      ['late', 'delay', 'delayed', 'still waiting', 'never received', 'no response'],
    'callback promised':   ['call back', 'callback', 'will call', 'follow up', 'get back to'],
    'escalation':          ['manager', 'supervisor', 'escalate', 'escalated', 'complaint filed'],
    'new order / sale':    ['ordered', 'new order', 'placed order', 'purchase', 'signed up', 'upgrade'],
}


@app.route('/api/call-notes/insights', methods=['GET'])
@require_manager
def call_notes_insights():
    """Analysis of the filtered notes without any AI — free, and it reads every
    matching note however many there are.

    Counting, grouping and word frequency answer a surprising amount on their
    own: what gets mentioned, which accounts come up most, how the volume moves
    over time, and which notes look like nothing was written. Claude is for the
    questions that need reading comprehension; this is for the rest.
    """
    import re
    from collections import Counter

    a = {k: (request.args.get(k) or '').strip() for k in
         ('date_from', 'date_to', 'agent', 'phone', 'account', 'contains', 'processed')}
    where, params = _call_notes_filters(a)

    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)

    # --- things the database can count on its own, at any scale -------------
    c.execute("""SELECT COUNT(*) AS n, MIN(created_at) AS first_at, MAX(created_at) AS last_at,
                        AVG(LENGTH(call_notes))::numeric(10,1) AS avg_len
                 FROM calls WHERE """ + where, params)
    head = dict(c.fetchone())

    c.execute("""SELECT DATE(created_at) AS day, COUNT(*) AS n
                 FROM calls WHERE %s GROUP BY DATE(created_at)
                 ORDER BY DATE(created_at)""" % where, params)
    by_day = [{'day': str(r['day']), 'n': r['n']} for r in c.fetchall()]

    c.execute("""SELECT COALESCE(NULLIF(agent_name,''),'(unknown)') AS k, COUNT(*) AS n,
                        AVG(LENGTH(call_notes))::numeric(10,1) AS avg_len
                 FROM calls WHERE %s GROUP BY 1 ORDER BY n DESC LIMIT 50""" % where, params)
    by_agent = [dict(r) for r in c.fetchall()]

    c.execute("""SELECT COALESCE(NULLIF(account_name,''), NULLIF(customer_account_id,''),'(none)') AS k,
                        COUNT(*) AS n
                 FROM calls WHERE %s GROUP BY 1 ORDER BY n DESC LIMIT 25""" % where, params)
    by_account = [dict(r) for r in c.fetchall()]

    c.execute("""SELECT COALESCE(NULLIF(caller_id,''),'(none)') AS k, COUNT(*) AS n
                 FROM calls WHERE %s GROUP BY 1 HAVING COUNT(*) > 1
                 ORDER BY n DESC LIMIT 25""" % where, params)
    repeat_callers = [dict(r) for r in c.fetchall()]

    # --- topics: counted in the database, so every note is included ---------
    topics = []
    for label, words in DEFAULT_NOTE_TOPICS.items():
        clause = ' OR '.join(['LOWER(call_notes) LIKE %s'] * len(words))
        c.execute('SELECT COUNT(*) AS n FROM calls WHERE (%s) AND (%s)' % (where, clause),
                  params + ['%' + w + '%' for w in words])
        n = c.fetchone()['n']
        if n:
            topics.append({'topic': label, 'notes': n,
                           'pct': round(n / max(1, head['n']) * 100, 1)})
    topics.sort(key=lambda t: -t['notes'])

    # --- word and phrase counts: streamed in batches, no cap ---------------
    words = Counter(); phrases = Counter(); exact = Counter()
    scanned, batch, offset = 0, 5000, 0
    while True:
        c.execute("""SELECT call_notes FROM calls WHERE %s
                     ORDER BY created_at DESC LIMIT %d OFFSET %d""" % (where, batch, offset), params)
        chunk = c.fetchall()
        if not chunk:
            break
        for r in chunk:
            t = (r['call_notes'] or '').strip()
            if not t:
                continue
            scanned += 1
            key = re.sub(r'\s+', ' ', t.lower())
            if len(key) >= 5:
                exact[key] += 1
            ws = re.findall(r"[a-z']{2,}", t.lower())
            words.update(w for w in ws if w not in NOTE_STOPWORDS)
            for i in range(len(ws) - 1):
                if ws[i] in NOTE_STOPWORDS and ws[i+1] in NOTE_STOPWORDS:
                    continue
                phrases[' '.join(ws[i:i+2])] += 1
        offset += batch
        if len(chunk) < batch:
            break
    conn.close()

    repeated = [{'text': t[:160], 'times': n} for t, n in exact.most_common(20) if n > 1]
    return jsonify({
        'total_notes': head['n'],
        'scanned': scanned,
        'first_at': head['first_at'].isoformat() if head.get('first_at') else None,
        'last_at': head['last_at'].isoformat() if head.get('last_at') else None,
        'avg_length': float(head['avg_len'] or 0),
        'by_day': by_day,
        'by_agent': [{'agent': r['k'], 'notes': r['n'], 'avg_length': float(r['avg_len'] or 0)}
                     for r in by_agent],
        'by_account': [{'account': r['k'], 'notes': r['n']} for r in by_account],
        'repeat_callers': [{'phone': r['k'], 'calls': r['n']} for r in repeat_callers],
        'topics': topics,
        'top_words': words.most_common(40),
        'top_phrases': phrases.most_common(30),
        'repeated_notes': repeated,
        'free': True,
    })


@app.route('/api/call-notes/estimate', methods=['GET'])
@require_manager
def call_notes_estimate():
    """Roughly what the next question will cost, before it's asked. Based on the
    size of the notes that match the current filters — about 4 characters per
    token, which is close enough for a price shown to two decimal places."""
    a = {k: (request.args.get(k) or '').strip() for k in
         ('date_from', 'date_to', 'agent', 'phone', 'account', 'contains', 'processed')}
    where, params = _call_notes_filters(a)
    conn = get_db(); c = conn.cursor()
    c.execute('SELECT COUNT(*) FROM calls WHERE ' + where, params)
    total = int(c.fetchone()[0] or 0)
    budget = _notes_char_budget()
    c.execute("""SELECT COALESCE(SUM(LENGTH(call_notes)), 0), COUNT(*) FROM (
                     SELECT call_notes FROM calls WHERE %s
                     ORDER BY created_at DESC LIMIT %d) t""" % (where, MAX_NOTES_HARD), params)
    row = c.fetchone()
    all_chars, fetched_n = int(row[0] or 0), int(row[1] or 0)
    chars = min(all_chars, budget)
    # how many notes that budget actually covers
    notes_read = fetched_n if all_chars <= budget else max(1, int(fetched_n * budget / max(1, all_chars)))
    c.execute("""SELECT COALESCE(SUM(cost_usd), 0) FROM api_usage
                 WHERE service = 'claude-notes-question' AND used_at >= CURRENT_DATE""")
    spent_today = float(c.fetchone()[0] or 0)
    conn.close()

    in_tok = chars / 4 + 400          # the notes, plus the question and instructions
    out_tok = 500                     # a typical answer
    cost = in_tok / 1_000_000 * CLAUDE_INPUT_COST_PER_M + out_tok / 1_000_000 * CLAUDE_OUTPUT_COST_PER_M
    return jsonify({'estimate_usd': round(cost, 4), 'notes_matching': total,
                    'notes_read': min(total, notes_read),
                    'char_budget': budget,
                    'spent_today_usd': round(spent_today, 4)})


@app.route('/api/call-notes/ask', methods=['POST'])
@require_manager
def call_notes_ask():
    """Ask a question about the notes currently filtered.

    Only the notes matching the filters are sent, so the answer is grounded in
    what's on screen rather than the whole database. If there are more notes
    than fit in one question, the most recent are used and that is stated.
    """
    d = request.json or {}
    question = (d.get('question') or '').strip()
    if not question:
        return jsonify({'error': 'Type a question first'}), 400
    a = {k: (d.get(k) or '').strip() for k in
         ('date_from', 'date_to', 'agent', 'phone', 'account', 'contains', 'processed')}
    where, params = _call_notes_filters(a)

    # How many notes fit is a question of SIZE, not a round number of rows.
    # Claude reads a 200,000-token window; at roughly 4 characters per token
    # that's a lot of notes — thousands of short ones. So take notes until the
    # character budget is used up rather than stopping at an arbitrary count.
    # The ceiling is a setting, because a bigger read costs more per question.
    budget_chars = _notes_char_budget()
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT COUNT(*) AS n FROM calls WHERE ' + where, params)
    total = c.fetchone()['n']
    c.execute("""SELECT agent_name, caller_id, account_name, created_at, call_notes
                 FROM calls WHERE %s ORDER BY created_at DESC LIMIT %s"""
              % (where, MAX_NOTES_HARD), params)
    fetched = [dict(r) for r in c.fetchall()]
    rows, used_chars = [], 0
    for r in fetched:
        n = len(r.get('call_notes') or '') + 60      # the date/agent/account prefix
        if rows and used_chars + n > budget_chars:
            break
        rows.append(r); used_chars += n
    conn.close()
    if not rows:
        return jsonify({'answer': 'No notes match these filters, so there is nothing to read.',
                        'notes_used': 0, 'total_matching': 0})

    lines = []
    for i, r in enumerate(rows, 1):
        when = r['created_at'].strftime('%Y-%m-%d %H:%M') if r.get('created_at') else ''
        lines.append('%d. [%s | %s | %s] %s' % (
            i, when, r.get('agent_name') or '?', r.get('account_name') or '', 
            (r.get('call_notes') or '').replace('\n', ' ')[:600]))
    corpus = '\n'.join(lines)

    if not ANTHROPIC_API_KEY:
        return jsonify({'error': 'No Anthropic API key is set on the server '
                                 '(ANTHROPIC_API_KEY). The free analysis above still works.'}), 400
    try:
        import anthropic
        client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY, timeout=120.0, max_retries=2)
        prompt = f"""These are notes call-center agents wrote after phone calls. Each line is:
number. [date time | agent | account] the note text.

NOTES ({len(rows)} of {total} matching):
{corpus}

QUESTION: {question}

Answer from these notes only. Be specific and quote or cite note numbers where it helps.
If the notes don't contain the answer, say so plainly rather than guessing. Keep it brief
and practical — the reader runs this call center."""
        resp = client.messages.create(model='claude-sonnet-4-6', max_tokens=1200,
                                      messages=[{'role': 'user', 'content': prompt}])
        answer = ''.join(b.text for b in resp.content if getattr(b, 'type', '') == 'text')
        in_tok = getattr(resp.usage, 'input_tokens', 0) or 0
        out_tok = getattr(resp.usage, 'output_tokens', 0) or 0
    except Exception as e:
        return jsonify({'error': 'Could not reach Claude: ' + str(e)[:200]}), 502

    # Same rates the call scoring uses, so this shows up in the cost page
    # alongside everything else rather than being an invisible extra.
    cost = (in_tok / 1_000_000 * CLAUDE_INPUT_COST_PER_M
            + out_tok / 1_000_000 * CLAUDE_OUTPUT_COST_PER_M)
    spent_today = 0.0
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO api_usage (service, call_id, input_tokens, output_tokens, cost_usd)
                     VALUES ('claude-notes-question', NULL, %s, %s, %s)""",
                  (in_tok, out_tok, round(cost, 6)))
        conn.commit()
        c.execute("""SELECT COALESCE(SUM(cost_usd), 0) FROM api_usage
                     WHERE service = 'claude-notes-question'
                       AND used_at >= CURRENT_DATE""")
        spent_today = float(c.fetchone()[0] or 0)
        conn.close()
    except Exception as e:
        print('[notes-ask] could not record cost: ' + str(e)[:140])

    return jsonify({'answer': answer, 'notes_used': len(rows), 'total_matching': total,
                    'truncated': total > len(rows),
                    'cost_usd': round(cost, 4),
                    'input_tokens': in_tok, 'output_tokens': out_tok,
                    'spent_today_usd': round(spent_today, 4)})


@app.route('/api/analytics/notes-content', methods=['GET'])
@require_manager
def notes_content_analytics():
    """What agents actually write after a call.

    The existing notes page scores quality; this shows the content itself —
    the phrases that come up again and again, notes copied word for word
    between calls, how long they are, and who writes what. Reads VoiceGuard's
    own call records, so it needs nothing from the CMS.
    """
    import re
    from collections import Counter

    date_from = request.args.get('date_from') or ''
    date_to = request.args.get('date_to') or ''
    agent = request.args.get('agent') or ''
    limit = min(50000, max(100, int(request.args.get('limit') or 20000)))

    where, params = ['1=1'], []
    if date_from:
        where.append('created_at >= %s'); params.append(date_from + ' 00:00:00')
    if date_to:
        where.append('created_at <= %s'); params.append(date_to + ' 23:59:59')
    if agent:
        where.append('TRIM(agent_name) = TRIM(%s)'); params.append(agent)

    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute("""SELECT agent_name, call_notes, notes_score, created_at
                 FROM calls WHERE %s ORDER BY created_at DESC LIMIT %s"""
              % (' AND '.join(where), limit), params)
    rows = [dict(r) for r in c.fetchall()]
    conn.close()

    total = len(rows)
    with_notes = [r for r in rows if (r.get('call_notes') or '').strip()]
    missing = total - len(with_notes)

    lengths = [len((r['call_notes'] or '').strip()) for r in with_notes]
    words_per = [len(_note_words(r['call_notes'])) for r in with_notes]
    lengths_sorted = sorted(lengths)
    median = lengths_sorted[len(lengths_sorted)//2] if lengths_sorted else 0

    # how substantial are they? buckets people can act on
    buckets = {'empty': missing, 'under 10 chars': 0, '10-40': 0, '40-120': 0, 'over 120': 0}
    for L in lengths:
        if L < 10: buckets['under 10 chars'] += 1
        elif L < 40: buckets['10-40'] += 1
        elif L < 120: buckets['40-120'] += 1
        else: buckets['over 120'] += 1

    # phrases that keep coming up (two and three words, stopwords dropped)
    bi, tri, uni = Counter(), Counter(), Counter()
    for r in with_notes:
        ws = [w for w in _note_words(r['call_notes'])]
        keep = [w for w in ws if w not in NOTE_STOPWORDS]
        uni.update(keep)
        for i in range(len(ws) - 1):
            if ws[i] in NOTE_STOPWORDS and ws[i+1] in NOTE_STOPWORDS:
                continue
            bi[' '.join(ws[i:i+2])] += 1
        for i in range(len(ws) - 2):
            if all(w in NOTE_STOPWORDS for w in ws[i:i+3]):
                continue
            tri[' '.join(ws[i:i+3])] += 1

    # notes written word for word the same on different calls — a template,
    # a copy-paste habit, or an agent not really writing anything
    exact = Counter()
    for r in with_notes:
        t = re.sub(r'\s+', ' ', (r['call_notes'] or '').strip().lower())
        if len(t) >= 5:
            exact[t] += 1
    repeated = [{'text': t[:200], 'times': n} for t, n in exact.most_common(25) if n > 1]
    repeated_share = round(sum(n for _, n in exact.items() if n > 1) / max(1, len(with_notes)) * 100, 1)

    # per agent
    per = {}
    for r in rows:
        a = r.get('agent_name') or '(unknown)'
        d = per.setdefault(a, {'agent': a, 'calls': 0, 'with_notes': 0, 'chars': 0,
                               'words': 0, 'scores': [], 'texts': []})
        d['calls'] += 1
        t = (r.get('call_notes') or '').strip()
        if t:
            d['with_notes'] += 1
            d['chars'] += len(t)
            d['words'] += len(_note_words(t))
            d['texts'].append(re.sub(r'\s+', ' ', t.lower()))
        if r.get('notes_score') is not None:
            try: d['scores'].append(float(r['notes_score']))
            except Exception: pass
    per_agent = []
    for d in per.values():
        n = max(1, d['with_notes'])
        dup = len(d['texts']) - len(set(d['texts']))
        per_agent.append({
            'agent': d['agent'], 'calls': d['calls'],
            'missing_notes': d['calls'] - d['with_notes'],
            'missing_pct': round((d['calls'] - d['with_notes']) / max(1, d['calls']) * 100, 1),
            'avg_chars': round(d['chars'] / n),
            'avg_words': round(d['words'] / n, 1),
            'repeated_notes': dup,
            'repeated_pct': round(dup / n * 100, 1),
            'avg_score': round(sum(d['scores']) / len(d['scores']), 1) if d['scores'] else None,
        })
    per_agent.sort(key=lambda x: -x['calls'])

    # a few real examples, so the numbers stay grounded
    shortest = sorted([r for r in with_notes if len((r['call_notes'] or '').strip()) < 25],
                      key=lambda r: len(r['call_notes']))[:12]
    return jsonify({
        'total_calls': total,
        'with_notes': len(with_notes),
        'missing_notes': missing,
        'missing_pct': round(missing / max(1, total) * 100, 1),
        'avg_chars': round(sum(lengths) / max(1, len(lengths))),
        'median_chars': median,
        'avg_words': round(sum(words_per) / max(1, len(words_per)), 1),
        'buckets': buckets,
        'top_words': uni.most_common(40),
        'top_phrases': bi.most_common(30),
        'top_trigrams': tri.most_common(20),
        'repeated': repeated,
        'repeated_share_pct': repeated_share,
        'per_agent': per_agent,
        'examples_short': [{'agent': r.get('agent_name'), 'text': (r['call_notes'] or '')[:120]}
                           for r in shortest],
        'date_from': date_from, 'date_to': date_to, 'agent': agent,
    })


@app.route('/api/cms-db/analyze', methods=['GET'])
@require_manager
def cms_db_analyze():
    """Group and total any CMS table — orders by month, by agent, by status.
    Read-only, and every table/column name is validated before it reaches SQL."""
    import cms_db
    a = request.args
    try:
        return jsonify(cms_db.aggregate(
            table=a.get('table', ''),
            date_col=a.get('date_col') or None,
            date_from=(a.get('date_from') or None),
            date_to=(a.get('date_to') or None),
            group_col=a.get('group_col') or None,
            period=a.get('period') or None,
            value_col=a.get('value_col') or None,
            metric=a.get('metric', 'count'),
            database=a.get('database') or None,
            limit=int(a.get('limit') or 500)))
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


PAYMENTS_CODE_DEFAULT = '2317'


def _payments_code():
    """The code that guards the payments page. Kept in settings so it can be
    changed without a deploy; never sent to the browser."""
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'payments_code'")
        r = c.fetchone(); conn.close()
        if r and r[0]:
            return str(r[0]).strip()
    except Exception:
        pass
    return PAYMENTS_CODE_DEFAULT


def _payments_ticket(valid_minutes=45):
    """A short-lived pass issued after the code is entered correctly. It is
    signed with the app's secret, so the browser can hold it but cannot forge
    one, and it expires on its own."""
    import hmac, hashlib, base64, time
    exp = int(time.time()) + valid_minutes * 60
    secret = (os.getenv('SECRET_KEY') or app.secret_key or 'voiceguard').encode()
    sig = hmac.new(secret, str(exp).encode(), hashlib.sha256).hexdigest()[:32]
    return base64.urlsafe_b64encode(('%d.%s' % (exp, sig)).encode()).decode()


def _payments_ticket_ok(ticket):
    import hmac, hashlib, base64, time
    try:
        raw = base64.urlsafe_b64decode(str(ticket).encode()).decode()
        exp_s, sig = raw.split('.', 1)
        if int(exp_s) < time.time():
            return False
        secret = (os.getenv('SECRET_KEY') or app.secret_key or 'voiceguard').encode()
        want = hmac.new(secret, exp_s.encode(), hashlib.sha256).hexdigest()[:32]
        return hmac.compare_digest(sig, want)
    except Exception:
        return False


def require_payments_code(f):
    """Manager login AND the page code. The code is a second lock on top of the
    normal login, so someone already signed in still cannot open this page."""
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        if not _payments_ticket_ok(request.headers.get('X-Payments-Ticket', '')):
            return jsonify({'error': 'locked', 'need_code': True}), 403
        return f(*args, **kwargs)
    return decorated


# Where call recordings are served from. Confirmed against a real file rather
# than guessed; the app_settings value still overrides it if it ever moves.
RECORDING_BASE_DEFAULT = 'https://getremail.com'


def _setting(key, default=''):
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('SELECT value FROM app_settings WHERE key = %s', (key,))
        r = c.fetchone(); conn.close()
        return (r[0] if r and r[0] else '') or default
    except Exception:
        return default


# ---------------------------------------------------------------- portal ----
# A second way in, for the people who already have CMS accounts. It serves the
# same pages but only the ones built on the CMS, and it signs people in with
# their existing user name and password rather than a second set of logins.
PORTAL_PAGES = ['live', 'missed', 'customers', 'agent-calls',
                'agent-list', 'packages', 'company-info',
                'skin-block', 'my-scores', 'return-pickup']   # everyone
PORTAL_MANAGER_PAGES = ['cms-settings', 'qa-assign', 'staffing', 'time-report', 'payroll', 'teams', 'clocker', 'blocked']           # managers and admins
PORTAL_ADMIN_PAGES = ['payments', 'sms-numbers', 'problems', 'phone-check']                            # admins only — real money
# QA reviewers additionally get the monitoring side. They are doing QA work, so
# they need the same call review tools the QA dashboard has.
PORTAL_QA_PAGES = ['calls', 'human-review', 'call-notes', 'notes', 'analytics']


@app.route('/portal')
@app.route('/portal/')
def portal_page():
    """The CMS side of the system, on its own address."""
    return _serve_page('qa-dashboard.html',
                       lambda h: h.replace('<body>', '<body data-portal="1">', 1))


@app.route('/api/portal/diagnose', methods=['POST'])
@require_manager
def portal_diagnose():
    """Why a CMS sign-in is being refused.

    Reports what the account looks like without revealing anything secret: is
    the user name found at all, what the stored hash format is, whether it is
    linked to an Employee, and what roles it has. Only reachable from the QA
    dashboard by a manager.
    """
    import cms_db, base64
    d = request.json or {}
    u = (d.get('username') or '').strip()
    pw = d.get('password') or ''
    if not u:
        return jsonify({'error': 'username required'}), 400
    out = {'looked_for': u}
    try:
        conn = cms_db._connect(); cu = conn.cursor()
        cu.execute("""SELECT TOP 5 Id, UserName, Email, PasswordHash, LockoutEnabled,
                             LockoutEndDateUtc, EmailConfirmed
                      FROM AspNetUsers
                      WHERE UserName = %s OR Email = %s
                         OR UserName LIKE %s OR Email LIKE %s""",
                   (u, u, '%' + u + '%', '%' + u + '%'))
        matches = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            h = r[3] or ''
            fmt, note = 'unknown', ''
            try:
                blob = base64.b64decode(h)
                if blob and blob[0] == 0x00:
                    fmt = 'ASP.NET Identity v2'
                    note = 'supported' if len(blob) == 49 else 'unexpected length %d' % len(blob)
                elif blob and blob[0] == 0x01:
                    fmt = 'ASP.NET Identity v3'; note = 'supported'
                elif not h:
                    fmt = 'no password set'; note = 'this account cannot sign in'
                else:
                    fmt = 'something else (first byte %d)' % blob[0]
                    note = 'not a format we can check'
            except Exception:
                fmt = 'not base64'
                note = 'length %d — may be a different hashing scheme' % len(h)
            matches.append({'user_name': r[1], 'email': r[2],
                            'hash_format': fmt, 'hash_note': note,
                            'hash_length': len(h),
                            'lockout_enabled': bool(r[4]),
                            'locked_until': cms_db._plain(r[5]),
                            'exact_match': (r[1] == u or r[2] == u)})
        out['accounts_found'] = matches
        cu.execute('SELECT COUNT(*) FROM AspNetUsers')
        out['total_accounts'] = int((cu.fetchone() or [0])[0] or 0)
        conn.close()
    except Exception as e:
        out['error'] = str(e)[:200]
        return jsonify(out), 400

    if pw:
        try:
            user = cms_db.portal_login(u, pw)
            out['sign_in'] = 'works — ' + user['name'] + (' (manager)' if user['is_manager'] else '')
        except Exception as e:
            out['sign_in'] = 'refused: ' + str(e)[:160]

    if not matches:
        out['meaning'] = ('No account in AspNetUsers matches that, even loosely. '
                          'There are %d accounts in total — the sign-in name may differ '
                          'from what people use day to day.' % out.get('total_accounts', 0))
    elif not any(m['exact_match'] for m in matches):
        out['meaning'] = ('Nothing matches exactly, but similar names exist — try one of '
                          'the user names listed above.')
    else:
        out['meaning'] = 'The account exists. See the hash format and the sign-in result above.'
    return jsonify(out)


# ─── SIGNING IN WITH A CODE ──────────────────────────────────────────────────
# The portal opens customer records, stored logins and card payments, and until
# now a password was the only thing between someone and all of it. A code sent
# to the person's own email address means a leaked or shared password is no
# longer enough on its own.
#
# Postmark carries it because that is what the CMS already uses for its own
# two-factor codes — same provider, same sender, so it lands in the same place
# agents already look.
POSTMARK_URL = 'https://api.postmarkapp.com/email'


def _send_code_email(to_address, code, name='', purpose='signin'):
    """Emails a sign-in code (or, with purpose='reset', a password-reset code).
    Returns None on success, or why it failed."""
    token = os.getenv('POSTMARK_TOKEN', '').strip()
    if not token:
        return 'Two-step sign-in is not set up yet (POSTMARK_TOKEN).'
    sender = os.getenv('POSTMARK_FROM', 'david@myhellodesk.com').strip()
    # A plain-text version travels alongside the styled one, because some mail
    # clients show only that — and a code nobody can read is a locked door.
    # Gmail shows its "Copy code" button when it recognises a verification
    # code: the standard wording ("Your verification code is 123456") right
    # at the start, the code on its own, and the code in the subject — the
    # way Google, Microsoft and banks word theirs.
    text = ('Your ProClick verification code is %s\n\n' % code) + (('Hello %s,\n\n' % name) if name else '') + (
        'Your verification code is:\n\n'
        '%s\n\n'
        'It works for the next 10 minutes and can only be used once.\n\n'
        'If you did not just try to sign in, somebody has your password — '
        'tell David straight away.\n\n'
        'ProClick\n' % code)

    greeting = ('Hello %s,' % name) if name else 'Hello,'
    html = """<!doctype html>
<html><body style="margin:0;padding:0;background:#f4f5f9;
      font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Arial,sans-serif;">
  <div style="display:none;max-height:0;overflow:hidden;opacity:0;">Your ProClick verification code is __CODE__</div>
  <table role="presentation" width="100%" cellpadding="0" cellspacing="0"
         style="background:#f4f5f9;padding:32px 16px;">
    <tr><td align="center">
      <table role="presentation" width="100%" cellpadding="0" cellspacing="0"
             style="max-width:440px;background:#ffffff;border-radius:14px;
                    border:1px solid #e4e6f0;overflow:hidden;">

        <tr><td style="background:#4F6EF7;padding:20px 28px;">
          <div style="color:#ffffff;font-size:17px;font-weight:700;">ProClick</div>
          <div style="color:rgba(255,255,255,.82);font-size:12.5px;margin-top:2px;">
            Two-step sign-in</div>
        </td></tr>

        <tr><td style="padding:28px;">
          <p style="margin:0 0 6px;font-size:15px;color:#1b1f33;line-height:1.55;">__GREETING__</p>
          <!-- the code in a plain visible sentence — what Gmail reads to offer
               "Copy code" (a hidden preview line alone may be ignored) -->
          <p style="margin:0 0 18px;font-size:15px;color:#1b1f33;line-height:1.55;">
            Your ProClick verification code is <strong>__CODE__</strong></p>

          <div style="background:#f4f5f9;border:1px solid #e4e6f0;border-radius:10px;
                      padding:18px;text-align:center;margin-bottom:18px;">
            <div style="font-size:34px;font-weight:700;letter-spacing:6px;color:#1b1f33;
                        font-family:'SF Mono',Menlo,Consolas,monospace;">__CODE__</div>
          </div>

          <p style="margin:0 0 6px;font-size:13.5px;color:#5b6180;line-height:1.6;">
            It works for the next <strong>10 minutes</strong> and can only be used once.</p>
          <p style="margin:0;font-size:13.5px;color:#5b6180;line-height:1.6;">
            Nobody at ProClick will ever ask you for this code.</p>

          <div style="margin-top:22px;padding-top:18px;border-top:1px solid #e4e6f0;">
            <p style="margin:0;font-size:12.5px;color:#8a90ab;line-height:1.6;">
              If you did not just try to sign in, somebody else has your password.
              Tell David straight away.</p>
          </div>
        </td></tr>

        <tr><td style="background:#fafbfd;padding:14px 28px;border-top:1px solid #e4e6f0;">
          <div style="font-size:11.5px;color:#8a90ab;">
            Sent automatically by ProClick — please do not reply.</div>
        </td></tr>
      </table>
    </td></tr>
  </table>
</body></html>""".replace('__GREETING__', greeting).replace('__CODE__', code)

    body = {
        'From': sender,
        'To': to_address,
        # the code in the subject is what lets Gmail offer "Copy code" (and
        # the phone notification show it) — on its own it is useless without
        # the password, and it expires in 10 minutes
        'Subject': '%s is your ProClick verification code' % code,
        'TextBody': text,
        'HtmlBody': html,
        'MessageStream': os.getenv('POSTMARK_STREAM', 'outbound'),
    }
    if purpose == 'reset':
        warn_old = ('If you did not just try to sign in, somebody has your password — '
                    'tell David straight away.')
        warn_new = ('If you did not ask to reset your password, ignore this email — '
                    'your password stays the same.')
        body['Subject'] = '%s is your ProClick password reset code' % code
        body['TextBody'] = text.replace('verification code', 'password reset code').replace(warn_old, warn_new)
        body['HtmlBody'] = (html.replace('Two-step sign-in', 'Reset your password')
                            .replace('verification code', 'password reset code')
                            .replace('If you did not just try to sign in, somebody else has your password.\n              Tell David straight away.',
                                     'If you did not ask to reset your password, ignore this email — your password stays the same.'))
        body['HtmlBody'] = body['HtmlBody'].replace('next <strong>10 minutes</strong>', 'next <strong>15 minutes</strong>')
        body['TextBody'] = body['TextBody'].replace('next 10 minutes', 'next 15 minutes')
    return _postmark_send(body)


def _postmark_send(body):
    """Sends one Postmark email. Returns None on success, or why it failed."""
    token = os.getenv('POSTMARK_TOKEN', '').strip()
    if not token:
        return 'Email is not set up yet (POSTMARK_TOKEN).'
    try:
        req = urllib.request.Request(
            POSTMARK_URL, data=json.dumps(body).encode(),
            headers={'Accept': 'application/json', 'Content-Type': 'application/json',
                     'X-Postmark-Server-Token': token})
        with urllib.request.urlopen(req, timeout=20) as resp:
            answer = json.loads(resp.read().decode() or '{}')
        if int(answer.get('ErrorCode', 0)) != 0:
            return answer.get('Message') or 'the email service refused it'
        return None
    except Exception as e:
        return str(e)[:160]


def _hash_secret(value):
    return hashlib.sha256(('portal2fa:' + str(value)).encode()).hexdigest()


def _start_code_challenge(user):
    """Makes a code, stores its hash and emails it. Returns (ok, message)."""
    import secrets
    email = (user.get('email') or '').strip()
    if not email or '@' not in email:
        return False, ('There is no email address on your CMS record, so a code '
                       'cannot be sent. Ask David to add one.')
    code = '%06d' % secrets.randbelow(1000000)
    try:
        conn = get_db(); c = conn.cursor()
        # anything still outstanding for this person is void once a new one is sent
        c.execute("UPDATE portal_2fa SET used = TRUE WHERE user_id = %s AND used = FALSE",
                  (str(user['user_id']),))
        c.execute("""INSERT INTO portal_2fa (user_id, code_hash, sent_to, expires_at)
                     VALUES (%s, %s, %s, NOW() + INTERVAL '10 minutes')""",
                  (str(user['user_id']), _hash_secret(code), email))
        conn.commit(); conn.close()
    except Exception as e:
        return False, 'Could not start the check: ' + str(e)[:140]

    problem = _send_code_email(email, code, user.get('name', ''))
    if problem:
        return False, 'The code could not be sent: ' + problem
    return True, email


def _mask_email(address):
    """Shows enough to recognise the address without publishing it."""
    try:
        name, domain = str(address).split('@', 1)
        shown = name[0] + '···' + (name[-1] if len(name) > 2 else '')
        return '%s@%s' % (shown, domain)
    except Exception:
        return 'your email address'


def _device_is_trusted(user_id, device_token):
    if not device_token:
        return False
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT id FROM portal_trusted_devices
                     WHERE user_id = %s AND token_hash = %s AND expires_at > NOW()""",
                  (str(user_id), _hash_secret(device_token)))
        row = c.fetchone()
        if row:
            c.execute('UPDATE portal_trusted_devices SET last_used = NOW() WHERE id = %s',
                      (row[0],))
            conn.commit()
        conn.close()
        return bool(row)
    except Exception:
        return False


@app.route('/api/portal/login', methods=['POST'])
def portal_login_route():
    """Sign in with a CMS user name and password."""
    import cms_db
    d = request.json or {}
    import time as _t
    _t.sleep(0.35)                       # slows down anyone trying passwords in bulk
    try:
        user = cms_db.portal_login(d.get('username'), d.get('password'))
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:160]}), 403

    # portal_login already refuses a locked account, but check again here: a
    # locked person signing in would otherwise clear their own revocation.
    if user.get('locked_out'):
        return jsonify({'ok': False,
                        'error': 'This account is locked. A manager has to reopen it.'}), 403

    # The password is right. Unless this device has been proved before, a code
    # goes to the person's own email and nothing is issued until it comes back.
    # A code EVERY time. There used to be a "remember this device for 30 days"
    # option; David wants it gone, so a password alone never opens the portal
    # no matter how familiar the machine is.
    if os.getenv('PORTAL_2FA', 'on').lower() not in ('off', '0', 'false'):
        if True:
            ok, detail = _start_code_challenge(user)
            if not ok:
                return jsonify({'ok': False, 'error': detail}), 403
            return jsonify({
                'ok': False, 'needs_code': True,
                'sent_to': _mask_email(detail),
                'name': user.get('name'),
                # carries only who is waiting, signed and short-lived — it is
                # not a sign-in and grants nothing on its own
                'challenge': _portal_ticket({'user_id': user['user_id'],
                                             'employee_id': user.get('employee_id'),
                                             'name': 'PENDING-CODE',
                                             'is_manager': False, 'is_admin': False,
                                             'is_qa': False}, minutes=15),
            })

    return _issue_portal_session(user, remember_device=False)


def _issue_portal_session(user, remember_device=False):
    """Everything that happens once someone has proved who they are."""
    # A fresh, proven sign-in clears any revocation. Without this, signing out
    # and signing straight back in would refuse the new ticket too, because a
    # ticket issued in the same second as the revocation cannot be told apart
    # from one issued just before it.
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('DELETE FROM portal_revocations WHERE user_id = %s',
                  (str(user['user_id']),))
        conn.commit(); conn.close()
        _REVOKED['at'] = 0
    except Exception as e:
        print('[portal] could not clear the revocation: ' + str(e)[:120])
    pages = list(PORTAL_PAGES)
    if user.get('is_qa') or user.get('is_admin'):
        pages += PORTAL_QA_PAGES
    if user['is_manager'] or user.get('is_admin'):
        pages += PORTAL_MANAGER_PAGES
    elif _team_leader_agents(user.get('employee_id')) is not None:
        pages += ['time-report']          # their team's Timesheet, no money
    if (user.get('is_qa') or user.get('is_admin') or user['is_manager']
            or _team_leader_agents(user.get('employee_id')) is not None):
        pages += ['reviews']              # send calls to the AI, review the result
    if user.get('is_admin'):
        pages += PORTAL_ADMIN_PAGES

    # A QA reviewer also needs a normal VoiceGuard session, because the review
    # pages talk to the QA endpoints and those check a VoiceGuard token. Minting
    # one here means the existing pages work untouched rather than every one of
    # them learning about CMS sign-ins.
    vg_token = None
    if user.get('is_qa') or user.get('is_admin'):
        try:
            vg_token = create_token({
                'id': 'cms-%s' % (user.get('employee_id') or user.get('user_id')),
                # A CMS admin was being minted as a mere manager, so anything
                # needing admin — retrying a call, for one — refused them with
                # "Unauthorized" on their own system.
                'role': ('admin' if user.get('is_admin')
                         else 'manager' if user['is_manager'] else 'reviewer'),
                'username': user.get('username') or user['name'],
                'full_name': user['name'],
            })
        except Exception as e:
            print('[portal] could not create a QA session: ' + str(e)[:140])

    out = {'ok': True, 'ticket': _portal_ticket(user),
           'name': user['name'], 'is_manager': user['is_manager'],
           'is_admin': bool(user.get('is_admin')),
           'is_qa': bool(user.get('is_qa')), 'vg_token': vg_token,
           'is_team_leader': _team_leader_agents(user.get('employee_id')) is not None,
           'extension': user.get('extension'), 'pages': pages}

    # Agents — QA and team leaders included — start their shift by signing
    # in, as in the old CMS. Managers and admins often sign in just to check
    # something, so they use the Start shift button instead.
    if not (user.get('is_manager') or user.get('is_admin')):
        out['shift'] = _auto_clock(user.get('employee_id'), 'in', user.get('name'))

    if False:          # remembering a device is deliberately not offered
        # 30 days, so an agent proves themselves about once a month on their
        # own machine rather than at the start of every shift
        import secrets
        device_token = secrets.token_urlsafe(32)
        try:
            conn = get_db(); c = conn.cursor()
            c.execute("""INSERT INTO portal_trusted_devices
                         (user_id, token_hash, label, expires_at)
                         VALUES (%s, %s, %s, NOW() + INTERVAL '30 days')""",
                      (str(user['user_id']), _hash_secret(device_token),
                       (request.headers.get('User-Agent') or '')[:120]))
            conn.commit(); conn.close()
            out['device_token'] = device_token
        except Exception as e:
            print('[portal] could not remember this device: ' + str(e)[:140])
    return jsonify(out)


def _auto_clock(employee_id, action, name):
    """Starts or ends the shift as part of signing in or out. Never stops the
    sign-in or sign-out itself: if the clock cannot be changed, it says why
    and the person can use the shift box."""
    if not employee_id:
        return {'done': False, 'note': 'no CMS employee record'}
    import cms_write
    try:
        st = cms_write.clock_status(employee_id)
        if action == 'in' and st['status'] != 'out':
            return {'done': False, 'note': 'already ' + ('on a break' if st['status'] == 'break' else 'clocked in'),
                    'status': st['status'], 'since': st.get('since')}
        if action == 'out' and st['status'] == 'out':
            return {'done': False, 'note': 'already clocked out', 'status': 'out'}
        r = cms_write.clock(employee_id, action, {'name': '%s (signed %s)' % (name or 'agent', action),
                                                  'employee_id': employee_id})
        try:
            _LIVE_SYNC_AT.clear(); _shared_bust()
        except Exception:
            pass
        return {'done': bool(r.get('ok')), 'status': r.get('status'), 'since': r.get('since'),
                'error': r.get('error'), 'phone_warning': r.get('phone_warning')}
    except Exception as e:
        return {'done': False, 'error': str(e)[:200]}


@app.route('/api/portal/logout', methods=['POST'])
def portal_logout():
    """Ends this person's portal sessions everywhere, not just in this browser.
    For agents it also ends the shift, as signing in started it."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    out = {'ok': True}
    if p and p.get('e') and not (p.get('m') or p.get('a')):
        out['shift'] = _auto_clock(p.get('e'), 'out', p.get('n'))
    if p and p.get('u'):
        revoke_portal_sessions(p['u'], 'signed out')
    return jsonify(out)


@app.route('/api/portal/verify-code', methods=['POST'])
def portal_verify_code():
    """Checks the emailed code and, if it is right, signs the person in."""
    import cms_db
    import time as _t
    d = request.json or {}
    _t.sleep(0.3)                       # slows down anyone guessing codes

    pending = _portal_user(d.get('challenge') or '', allow_pending=True)
    if not pending or pending.get('n') != 'PENDING-CODE':
        # the challenge ticket did not verify — expired, wrong signature, or
        # refused by the revocation list
        print('[2fa] challenge rejected: %r' % (pending,))
        return jsonify({'ok': False, 'reason': 'challenge',
                        'error': 'That sign-in attempt has expired. Start again. [challenge]'}), 403
    code = ''.join(ch for ch in str(d.get('code') or '') if ch.isdigit())
    if len(code) != 6:
        return jsonify({'ok': False, 'reason': 'format',
                        'error': 'Enter the six-digit code. [format]'}), 400

    user_id = str(pending['u'])
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT id, code_hash, attempts FROM portal_2fa
                     WHERE user_id = %s AND used = FALSE AND expires_at > NOW()
                     ORDER BY id DESC LIMIT 1""", (user_id,))
        row = c.fetchone()
        if not row:
            conn.close()
            print('[2fa] no live code row for user %s' % user_id)
            return jsonify({'ok': False, 'reason': 'no-code',
                            'error': 'That code has expired. Sign in again for a new one. '
                                     '[no-code]'}), 403
        row_id, code_hash, attempts = int(row[0]), row[1], int(row[2] or 0)

        # five guesses, then the code is dead — otherwise six digits is only a
        # million tries for a patient script
        if attempts >= 5:
            c.execute('UPDATE portal_2fa SET used = TRUE WHERE id = %s', (row_id,))
            conn.commit(); conn.close()
            return jsonify({'ok': False, 'reason': 'too-many',
                            'error': 'Too many wrong tries. Sign in again for a new code. '
                                     '[too-many]'}), 403

        if _hash_secret(code) != code_hash:
            c.execute('UPDATE portal_2fa SET attempts = attempts + 1 WHERE id = %s', (row_id,))
            conn.commit(); conn.close()
            left = 4 - attempts
            return jsonify({'ok': False, 'reason': 'wrong-code',
                            'error': 'That code is not right. %d %s left. [wrong-code]'
                                     % (left, 'try' if left == 1 else 'tries')}), 403

        c.execute('UPDATE portal_2fa SET used = TRUE WHERE id = %s', (row_id,))
        conn.commit(); conn.close()
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not check the code: ' + str(e)[:140]}), 400

    # the code was right — build the real session from the CMS record
    try:
        user = cms_db.portal_user_by_id(user_id)
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:160]}), 403
    if not user:
        return jsonify({'ok': False, 'error': 'That account could not be found.'}), 403
    return _issue_portal_session(user, remember_device=bool(d.get('remember_device')))


# ─── FORGOT PASSWORD ─────────────────────────────────────────────────────────
# Anyone can reset their own password, like on any website: a six-digit code
# goes to the email address on their CMS record, and the code plus a new
# password changes it — in the old CMS too, since both read the same login.
# The guard rails: nobody who has left (or is locked for good) gets a code; the
# screen says the same thing whether or not an account exists; codes last 15
# minutes, die after 5 wrong tries, and a name or a computer can only ask a few
# times an hour; every reset signs the person out everywhere, tells them by
# email, and raises an alert so a manager sees it.
_RESET_SENT_MSG = ('If that account exists, a 6-digit code is on its way to the email '
                   'address on file. It works for 15 minutes.')


def _reset_key(identifier):
    return _hash_secret('reset-ident:' + (identifier or '').strip().lower())


def _client_ip():
    return (request.headers.get('X-Forwarded-For') or request.remote_addr or '').split(',')[0].strip()[:60]


def _password_changed_email(to_address, name, by_whom):
    """Tells the person their password changed, so a reset they did not do
    is noticed by the one person sure to care."""
    if not to_address or '@' not in to_address:
        return 'no email address'
    who = ('by %s' % by_whom) if by_whom else 'using "Forgot password"'
    lines = ['Hello %s,' % (name or 'there'),
             'The password for your ProClick sign-in was just changed %s.' % who,
             'It works for the old CMS and the new one.',
             'If this was not you, tell David straight away.']
    html = ('<div style="font-family:-apple-system,Segoe UI,Roboto,Arial,sans-serif;font-size:14px;'
            'color:#1b1f33;line-height:1.65;max-width:440px;">'
            '<div style="background:#4F6EF7;color:#fff;padding:14px 20px;border-radius:10px 10px 0 0;'
            'font-weight:700;">ProClick — password changed</div>'
            '<div style="border:1px solid #e4e6f0;border-top:0;border-radius:0 0 10px 10px;padding:20px;">' +
            ''.join('<p style="margin:0 0 8px;">%s</p>' % l for l in lines) + '</div></div>')
    return _postmark_send({
        'From': os.getenv('POSTMARK_FROM', 'david@myhellodesk.com').strip(),
        'To': to_address, 'Subject': 'Your ProClick password was changed',
        'TextBody': '\n\n'.join(lines) + '\n\nProClick\n', 'HtmlBody': html,
        'MessageStream': os.getenv('POSTMARK_STREAM', 'outbound')})


@app.route('/api/portal/forgot', methods=['POST'])
def portal_forgot():
    """Step 1: email a reset code. Always answers the same way."""
    import cms_db, secrets, time as _t
    d = request.json or {}
    ident = (d.get('username') or '').strip()[:200]
    _t.sleep(0.5)
    if not ident:
        return jsonify({'ok': False, 'error': 'Enter your user name or email.'}), 400
    key, ip = _reset_key(ident), _client_ip()
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT
                       (SELECT COUNT(*) FROM portal_pw_reset WHERE ident_key = %s
                          AND created_at > NOW() - INTERVAL '1 hour'),
                       (SELECT COUNT(*) FROM portal_pw_reset WHERE ip = %s
                          AND created_at > NOW() - INTERVAL '1 hour')""", (key, ip))
        per_name, per_ip = [int(x or 0) for x in c.fetchone()]
        conn.close()
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not start the reset: ' + str(e)[:120]}), 400
    if per_name >= 3 or per_ip >= 10:
        return jsonify({'ok': False, 'error': 'Too many reset requests. Wait an hour and try again, '
                                              'or ask a manager to set a new password for you.'}), 429

    try:
        login = cms_db.login_for_reset(ident)
    except Exception as e:
        print('[reset] lookup failed: ' + str(e)[:140])
        login = None
    code = '%06d' % secrets.randbelow(1000000)
    sendable = bool(login and login['active'] and '@' in (login.get('email') or ''))
    try:
        conn = get_db(); c = conn.cursor()
        # a new request voids any older code for the same name
        c.execute('UPDATE portal_pw_reset SET used = TRUE WHERE ident_key = %s AND used = FALSE', (key,))
        # a row is written even when nothing is sent, so the hourly limit
        # counts guesses at names that do not exist too
        c.execute("""INSERT INTO portal_pw_reset (ident_key, user_id, code_hash, sent_to, ip, expires_at, used)
                     VALUES (%s, %s, %s, %s, %s, NOW() + INTERVAL '15 minutes', %s)""",
                  (key, login['user_id'] if sendable else None,
                   _hash_secret(code) if sendable else None,
                   login['email'] if sendable else None, ip, not sendable))
        conn.commit(); conn.close()
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not start the reset: ' + str(e)[:120]}), 400
    if sendable:
        problem = _send_code_email(login['email'], code, login.get('name', ''), purpose='reset')
        if problem:
            print('[reset] code email not sent: ' + problem)
    elif login and not login['active']:
        print('[reset] refused for a disabled login: %s' % login.get('username'))
    return jsonify({'ok': True, 'message': _RESET_SENT_MSG})


@app.route('/api/portal/reset-password', methods=['POST'])
def portal_reset_password():
    """Step 2: the emailed code and a new password."""
    import cms_db, cms_write, time as _t
    d = request.json or {}
    ident = (d.get('username') or '').strip()[:200]
    code = ''.join(ch for ch in str(d.get('code') or '') if ch.isdigit())
    new_pw = d.get('password') or ''
    _t.sleep(0.4)
    if len(code) != 6:
        return jsonify({'ok': False, 'error': 'Enter the 6-digit code from the email.'}), 400
    if len(new_pw) < 8:
        return jsonify({'ok': False, 'error': 'The new password must be at least 8 characters.'}), 400
    key = _reset_key(ident)
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT id, user_id, code_hash, attempts FROM portal_pw_reset
                     WHERE ident_key = %s AND used = FALSE AND expires_at > NOW()
                     ORDER BY id DESC LIMIT 1""", (key,))
        row = c.fetchone()
        if not row or not row[2]:
            conn.close()
            return jsonify({'ok': False, 'error': 'That code is not right or has expired. '
                                                  'Ask for a new one.'}), 403
        row_id, user_id, code_hash, attempts = int(row[0]), str(row[1]), row[2], int(row[3] or 0)
        if attempts >= 5:
            c.execute('UPDATE portal_pw_reset SET used = TRUE WHERE id = %s', (row_id,))
            conn.commit(); conn.close()
            return jsonify({'ok': False, 'error': 'Too many wrong tries. Ask for a new code.'}), 403
        if _hash_secret(code) != code_hash:
            c.execute('UPDATE portal_pw_reset SET attempts = attempts + 1 WHERE id = %s', (row_id,))
            conn.commit(); conn.close()
            left = 4 - attempts
            return jsonify({'ok': False, 'error': 'That code is not right. %d %s left.'
                                                  % (left, 'try' if left == 1 else 'tries')}), 403
        conn.close()
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not check the code: ' + str(e)[:120]}), 400

    # someone disabled after the code was sent still cannot use it
    try:
        login = cms_db.login_for_reset(ident)
    except Exception:
        login = None
    if not login or str(login['user_id']) != user_id or not login['active']:
        return jsonify({'ok': False, 'error': 'This account cannot be reset. Ask a manager.'}), 403

    who = {'name': '%s (forgot password)' % login.get('name'), 'employee_id': login.get('employee_id')}
    try:
        out = cms_write.set_password(new_pw, who, user_id=user_id, how='forgot password')
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The password could not be changed.',
                        'raw_error': str(e)[:200]}), 400
    if not out.get('ok'):
        return jsonify({'ok': False, 'error': out.get('error') or 'The password could not be changed.'}), 400
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('UPDATE portal_pw_reset SET used = TRUE WHERE ident_key = %s', (key,))
        conn.commit(); conn.close()
    except Exception:
        pass
    revoke_portal_sessions(user_id, 'password reset')
    _password_changed_email(out.get('email'), out.get('name'), None)
    _raise_security_alert('password_reset_self', '%s reset their own password' % out.get('name'),
                          {'from_ip': _client_ip()}, who, severity='info')
    return jsonify({'ok': True, 'message': 'Your password is changed. Sign in with the new one.'})


@app.route('/api/portal/me', methods=['GET'])
def portal_me():
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not p:
        return jsonify({'signed_in': False}), 401
    pages = list(PORTAL_PAGES)
    if p.get('q') or p.get('a'):
        pages += PORTAL_QA_PAGES
    if p.get('m') or p.get('a'):
        pages += PORTAL_MANAGER_PAGES
    elif _team_leader_agents(p.get('e')) is not None:
        pages += ['time-report']
    if p.get('q') or p.get('a') or p.get('m') or _team_leader_agents(p.get('e')) is not None:
        pages += ['reviews']
    if p.get('a'):
        pages += PORTAL_ADMIN_PAGES
    ext = None
    try:
        ext = _extension_for(p['e']) if p.get('e') else None
    except Exception:
        pass
    return jsonify({'signed_in': True, 'name': p.get('n'), 'is_manager': bool(p.get('m')),
                    'is_admin': bool(p.get('a')), 'is_qa': bool(p.get('q')), 'pages': pages,
                    'extension': ext, 'is_team_leader': _is_team_leader_now(p)})


@app.route('/api/recordings/test', methods=['GET'])
@portal_or_manager
def recordings_test():
    """Takes recent recordings and tries to actually fetch them.

    The phone system may already store a full address, or a path that needs a
    base putting in front. This looks at what is really in the last few calls
    and tries each one, so "recordings do not work" becomes a specific answer.
    """
    import cms_db
    out = {'samples': [], 'base_setting': ''}
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'recording_base_url'")
        r = c.fetchone(); conn.close()
        out['base_setting'] = (r[0] if r and r[0] else '') or os.getenv('RECORDING_BASE_URL', '')
    except Exception:
        pass

    try:
        conn = cms_db._connect(); cu = conn.cursor()
        cu.execute("""SELECT TOP 5 Id, Started, RecordingFileUrl
                      FROM PhoneCallsLog
                      WHERE RecordingFileUrl IS NOT NULL AND RecordingFileUrl <> ''
                      ORDER BY Started DESC""")
        rows = []
        while True:
            rr = cu.fetchone()
            if not rr:
                break
            rows.append((int(rr[0]), cms_db._plain(rr[1]), rr[2]))
        conn.close()
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'samples': []}), 400

    for call_id, started, stored in rows:
        item = {'call_id': call_id, 'when': started, 'stored': stored,
                'absolute': str(stored).lower().startswith(('http://', 'https://'))}
        url = stored if item['absolute'] else (
            (out['base_setting'].rstrip('/') + '/' + str(stored).lstrip('/'))
            if out['base_setting'] else None)
        item['url'] = url
        if not url:
            item['result'] = 'no base address set, and the stored value is a path'
        else:
            try:
                req = urllib.request.Request(url, method='HEAD',
                                             headers={'User-Agent': 'VoiceGuard/1.0'})
                with urllib.request.urlopen(req, timeout=10) as resp:
                    ctype = resp.headers.get('Content-Type', '')
                    size = resp.headers.get('Content-Length', '')
                    item['status'] = resp.status
                    item['type'] = ctype
                    item['works'] = resp.status < 400 and 'html' not in ctype.lower()
                    item['result'] = ('plays — %s%s' % (ctype, (', %s bytes' % size) if size else '')
                                      if item['works'] else
                                      'answered with a web page, not audio — probably a login')
            except Exception as e:
                item['status'] = None
                item['works'] = False
                item['result'] = str(e)[:120]
        out['samples'].append(item)

    working = [s for s in out['samples'] if s.get('works')]
    out['working'] = len(working)
    out['meaning'] = (('Recordings play — %d of %d tried.' % (len(working), len(out['samples'])))
                      if working else
                      ('The stored values are full addresses but none could be fetched.'
                       if any(s['absolute'] for s in out['samples']) else
                       'The stored values are paths and no base address is set.'))
    return jsonify(out)


@app.route('/api/recording-base/find', methods=['GET', 'POST'])
@require_manager
def recording_base_find():
    """Finds the recording address and proves it by fetching a real recording.

    Each candidate is tried against an actual path from the call log. The first
    that answers is saved, so recording links start working without anyone
    having to be asked.
    """
    import cms_db
    try:
        info = cms_db.find_recording_base()
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400

    tried, winner = [], None
    sample = (info.get('sample_paths') or [None])[0]
    if sample:
        for base in info['candidates']:
            url = base.rstrip('/') + '/' + sample.lstrip('/')
            entry = {'base': base, 'url': url}
            try:
                req = urllib.request.Request(url, method='HEAD',
                                             headers={'User-Agent': 'VoiceGuard/1.0'})
                with urllib.request.urlopen(req, timeout=8) as r:
                    entry['status'] = r.status
                    entry['type'] = r.headers.get('Content-Type', '')
                    entry['works'] = r.status < 400 and 'html' not in entry['type'].lower()
            except Exception as e:
                entry['status'] = None
                entry['works'] = False
                entry['error'] = str(e)[:110]
            tried.append(entry)
            if entry.get('works'):
                winner = base
                break

    saved = False
    if winner and request.method == 'POST':
        try:
            conn = get_db(); c = conn.cursor()
            c.execute("""INSERT INTO app_settings (key, value) VALUES ('recording_base_url', %s)
                         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""", (winner,))
            conn.commit(); conn.close()
            saved = True
        except Exception as e:
            info['notes'].append('could not save: ' + str(e)[:120])

    return jsonify({**info, 'tried': tried, 'winner': winner, 'saved': saved,
                    'meaning': (('Recordings are served from %s%s' % (winner, ' — saved.' if saved else '.'))
                                if winner else
                                'None of the addresses tried returned a recording. '
                                'Ask Igor what address recordings are served from, or whether '
                                'they need a login.')})


@app.route('/api/connections', methods=['GET'])
@require_manager
def connections_check():
    """Tests every link between VoiceGuard, the phone system and the CMS.

    Each check answers the same question in plain terms: is this wire connected,
    and if not, what exactly is missing. Nothing here changes anything.
    """
    import socket, time as _t
    checks = []

    def add(name, purpose, ok, detail, fix=''):
        checks.append({'name': name, 'purpose': purpose, 'ok': bool(ok),
                       'detail': detail, 'fix': fix})

    # 1 — calls arriving from the phone system
    try:
        conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute("""SELECT COUNT(*) AS n, MAX(created_at) AS last
                     FROM calls WHERE created_at >= NOW() - INTERVAL '24 hours'""")
        r = dict(c.fetchone())
        c.execute("SELECT COUNT(*) AS n FROM calls")
        total = dict(c.fetchone())['n']
        conn.close()
        last = r['last']
        mins = int((datetime.now() - last).total_seconds() / 60) if last else None
        add('Calls arriving', 'The phone system posts each finished call to /api/analyze',
            bool(last and mins is not None and mins < 240),
            (('%d calls in the last 24 hours · most recent %d minutes ago' % (r['n'], mins))
             if last else 'No calls have ever arrived') + ' · %d in total' % total,
            'Ask Igor to confirm the phone system is still posting to /api/analyze on this server.')
    except Exception as e:
        add('Calls arriving', 'The phone system posts each finished call', False, str(e)[:160], '')

    # 2 — agent availability API
    try:
        import phone_status as PS
        if not PS.configured():
            add('Agent availability', 'Reads who was reachable, from the phone system API',
                False, 'No API key is set (PHONE_API_KEY).',
                'Add PHONE_API_KEY in the App Service settings with the token from Igor.')
        else:
            t0 = _t.time()
            today = datetime.now().strftime('%Y-%m-%d')
            rows_ = PS.fetch(today + ' 00:00:00', today + ' 23:59:59', timeout=20)
            ms = int((_t.time() - t0) * 1000)
            conn = get_db(); c = conn.cursor()
            c.execute('SELECT COUNT(*), MAX(snapshot_at) FROM phone_status_snapshots')
            stored, newest = c.fetchone(); conn.close()
            add('Agent availability', 'Reads who was reachable, from the phone system API',
                True, '%d rows returned in %dms · %s stored here%s'
                % (len(rows_), ms, format(int(stored or 0), ','),
                   (' · newest ' + newest.strftime('%d %b %H:%M')) if newest else ' · nothing stored yet'),
                '' if stored else 'Run a collection from the Time Report page to start storing it.')
    except Exception as e:
        add('Agent availability', 'Reads who was reachable, from the phone system API',
            False, str(e)[:200], 'Check PHONE_API_KEY and that the API is reachable.')

    # 3 — the CMS database
    try:
        import cms_db
        t = cms_db.test()
        add('CMS database', 'Customers, calls, payments and settings',
            bool(t.get('ok')),
            (('%s · %s' % (t.get('detected_type') or t.get('type'), t.get('version', '')[:40]))
             if t.get('ok') else t.get('meaning', '')),
            '' if t.get('ok') else 'Check CMS_DB_HOST / NAME / USER / PASSWORD.')
    except Exception as e:
        add('CMS database', 'Customers, calls, payments and settings', False, str(e)[:180],
            'Set the CMS_DB_* settings on the App Service.')

    # 4 — recordings
    base = _setting('recording_base_url',
                    os.getenv('RECORDING_BASE_URL', RECORDING_BASE_DEFAULT))
    if not base:
        add('Call recordings', 'Turns a stored path into a link that opens', False,
            'No address is set, so recording links cannot be built.',
            "Add a setting called recording_base_url with the address recordings are served from "
            "(ask Igor), e.g. https://recordings.example.com")
    else:
        try:
            req = urllib.request.Request(base, method='HEAD',
                                         headers={'User-Agent': 'VoiceGuard/1.0'})
            with urllib.request.urlopen(req, timeout=8) as r:
                add('Call recordings', 'Turns a stored path into a link that opens',
                    True, '%s answers (HTTP %d)' % (base, r.status), '')
        except Exception as e:
            add('Call recordings', 'Turns a stored path into a link that opens',
                False, '%s did not answer: %s' % (base, str(e)[:120]),
                'Check the address, or whether it needs a login.')

    # 5 — the recording relay
    if not RELAY_URL:
        add('Recording relay', 'Downloads audio when this server cannot reach it directly',
            True, 'Not in use — audio is fetched directly.', '')
    else:
        try:
            req = urllib.request.Request(RELAY_URL.rstrip('/') + '/health',
                                         headers={'User-Agent': 'VoiceGuard/1.0'})
            with urllib.request.urlopen(req, timeout=10) as r:
                add('Recording relay', 'Downloads audio when this server cannot reach it directly',
                    r.status < 400, '%s answered HTTP %d' % (RELAY_URL, r.status), '')
        except Exception as e:
            add('Recording relay', 'Downloads audio when this server cannot reach it directly',
                False, str(e)[:160], 'The relay app may be stopped — check it in Azure.')

    # 6 — the scoring engines
    add('Claude', 'Scores calls and answers questions about notes',
        bool(ANTHROPIC_API_KEY and 'your_' not in ANTHROPIC_API_KEY),
        'Key is set' if ANTHROPIC_API_KEY else 'No key set',
        '' if ANTHROPIC_API_KEY else 'Add ANTHROPIC_API_KEY in the App Service settings.')
    gem = os.getenv('GEMINI_API_KEY', '')
    add('Gemini', 'Transcribes the audio',
        bool(gem and 'your_' not in gem), 'Key is set' if gem else 'No key set',
        '' if gem else 'Add GEMINI_API_KEY in the App Service settings.')

    # 7 — this server's own address, for anyone allowlisting us
    out_ip = None
    try:
        with urllib.request.urlopen('https://api.ipify.org', timeout=6) as r:
            out_ip = r.read().decode().strip()
    except Exception:
        pass

    ok_count = sum(1 for c_ in checks if c_['ok'])
    return jsonify({'checks': checks, 'ok': ok_count, 'total': len(checks),
                    'outbound_ip': out_ip,
                    'analyze_url': request.url_root.rstrip('/') + '/api/analyze',
                    'as_of': datetime.utcnow().isoformat() + 'Z'})


@app.route('/api/cms-db/write-readiness', methods=['GET'])
@require_manager
def cms_write_readiness():
    """Can this login change data, and can it make a practice copy?"""
    import cms_db
    try:
        return jsonify(cms_db.write_readiness())
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/cms-settings', methods=['GET'])
@portal_manager_only
def cms_settings_route():
    """Every configuration table in the CMS, read only. Secret keys are masked
    before they leave the server."""
    import cms_db
    try:
        return jsonify(cms_db.settings_all())
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/personal-info/<int:info_id>', methods=['POST'])
@portal_or_manager
def personal_info_reveal(info_id):
    """Shows one saved login or detail (the old CMS's Personal Info) — after
    recording who looked, in our log and in the CMS's own PersonalInfoMetadata.
    The same on-shift rule as the other stored logins applies."""
    import cms_db, cms_write, json
    who = _who()
    d = request.json or {}
    reason = (d.get('reason') or '').strip()[:200]
    action = 'copy_personal_info' if d.get('copied') else 'view_personal_info'
    try:
        info = cms_db.personal_info(info_id)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    try:
        shut = _show_locked(info['account_id'], 'pi:%d' % info_id)
    except Exception as e:
        shut = 'The lock could not be checked: ' + str(e)[:160]
    if shut:
        return jsonify({'error': shut, 'locked': True}), 403
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit
                     (who, employee_id, action, table_name, row_id, before_json,
                      after_json, committed)
                     VALUES (%s, %s, %s, 'AccountPersonalInfo', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), action, info_id,
                   json.dumps({'account_id': info['account_id'], 'title': info['title'],
                               'reason': reason,
                               'ip': request.headers.get('X-Forwarded-For', request.remote_addr)})))
        conn.commit(); conn.close()
    except Exception as e:
        return jsonify({'error': 'Could not record who is looking, so it was not shown. '
                                 + str(e)[:120]}), 500
    if not d.get('copied'):
        try:
            cms_write.record_personal_info_view(info_id, who.get('employee_id'), reason)
        except Exception as e:
            print('[personal-info] CMS view record failed: ' + str(e)[:160])
    try:
        verdict = check_credential_view(info['account_id'], info['title'], who)
        if isinstance(verdict, dict) and verdict.get('blocked'):
            return jsonify({'error': verdict['message'], 'locked': verdict.get('locked'),
                            'blocked': True}), 403
    except Exception as e:
        print('[personal-info] security check failed: ' + str(e)[:160])
    return jsonify({'id': info['id'], 'title': info['title'], 'value': info['value'],
                    'changed': info['changed'], 'logged_as': who.get('name'), 'login': _login_parts(info['value'])})


# ── Secure sign-in: a saved login filled into the customer's website by the
# "ProClick Secure Fill" extension, without the agent ever seeing it ──────────
# The CMS reads the saved login (Personal Info), works out the email and the
# password, and hands them straight to the vault (VAULT_URL, key VAULT_CMS_KEY)
# server-to-server. The vault returns a one-time ticket (90 seconds, single
# use) which goes back ONLY to the browser that pressed the button; the
# extension there trades it for the login and fills it in the incognito tab
# that has that website open — nowhere else. Every press is recorded like a
# "Show", but marked as a secure sign-in (value not shown).

# Personal Info titles -> the websites a login may be filled on. Titles are
# typed by agents, so they are cleaned first ("New Amazon", "gmail 2").
_PI_SITES = {
    'amazon': ['amazon.com'], 'amazon uk': ['amazon.co.uk'], 'amazon ca': ['amazon.ca'],
    'amazon canada': ['amazon.ca'], 'gmail': ['google.com'], 'google': ['google.com'],
    'youtube': ['google.com'], 'outlook': ['outlook.com', 'live.com', 'microsoft.com', 'microsoftonline.com'],
    'hotmail': ['outlook.com', 'live.com', 'microsoft.com', 'microsoftonline.com'], 'microsoft': ['live.com', 'microsoft.com', 'microsoftonline.com'],
    'yahoo': ['yahoo.com'], 'icloud': ['apple.com', 'icloud.com'], 'apple': ['apple.com'],
    'walmart': ['walmart.com'], 'aliexpress': ['aliexpress.com', 'aliexpress.us'],
    'ali express': ['aliexpress.com', 'aliexpress.us'], 'temu': ['temu.com'], 'target': ['target.com'],
    'shein': ['shein.com'], 'ebay': ['ebay.com'], 'h&m': ['hm.com'], 'hm': ['hm.com'],
    'us mobile': ['usmobile.com'], 'usmobile': ['usmobile.com'], 'uniqlo': ['uniqlo.com'],
    'zappos': ['zappos.com'], 'costco': ['costco.com'], 'home depot': ['homedepot.com'],
    'homedepot': ['homedepot.com'], 'wayfair': ['wayfair.com'], 'zara': ['zara.com'],
    'paypal': ['paypal.com'], 'chase': ['chase.com'], 'bestbuy': ['bestbuy.com'],
    'best buy': ['bestbuy.com'], 'lowes': ['lowes.com'], "lowe's": ['lowes.com'],
    'kohls': ['kohls.com'], "kohl's": ['kohls.com'], 'macys': ['macys.com'], "macy's": ['macys.com'],
    'nike': ['nike.com'], 'adidas': ['adidas.com'], 'old navy': ['oldnavy.com'], 'gap': ['gap.com'],
    'b&h': ['bhphotovideo.com'], 'b&h photo': ['bhphotovideo.com'], 'bh photo': ['bhphotovideo.com'], 'bhphoto': ['bhphotovideo.com'],
    'nordstrom': ['nordstrom.com'], 'sephora': ['sephora.com'], 'ulta': ['ulta.com'], 'cvs': ['cvs.com'], 'walgreens': ['walgreens.com'],
    'optimum': ['optimum.net'], 'spectrum': ['spectrum.net'], 'pseg': ['pseg.com'], 'orange & rockland': ['oru.com'], 'o&r': ['oru.com'],
    'lyft': ['lyft.com'], 'grubhub': ['grubhub.com'], 'office depot': ['officedepot.com'], 'newegg': ['newegg.com'], 'adorama': ['adorama.com'],
    'kroger': ['kroger.com'], 'shoprite': ['shoprite.com'], 'stop & shop': ['stopandshop.com'], 'dollar general': ['dollargeneral.com'],
    'old navy': ['oldnavy.gap.com', 'oldnavy.com'], 'overstock': ['overstock.com', 'bedbathandbeyond.com'], 'michaels': ['michaels.com'], 'joann': ['joann.com'],
    'hobby lobby': ['hobbylobby.com'], 'petco': ['petco.com'], 'petsmart': ['petsmart.com'], 'bed bath & beyond': ['bedbathandbeyond.com'],
    'shopify': ['shopify.com'], 'zelle': ['zellepay.com'], 'bank of america': ['bankofamerica.com'], 'boa': ['bankofamerica.com'],
    'discover': ['discover.com'], 'citi': ['citi.com'], 'citibank': ['citi.com'], 'wells fargo': ['wellsfargo.com'],
    'ups': ['ups.com'], 'fedex': ['fedex.com'], 'dhl': ['dhl.com'], 'hulu': ['hulu.com'], 'disney+': ['disneyplus.com'], 'disney plus': ['disneyplus.com'],
    'audible': ['audible.com', 'amazon.com'], 'kindle': ['amazon.com'], 'whatsapp': ['whatsapp.com'], 'zoom': ['zoom.us'], 'dropbox': ['dropbox.com'],
    'expedia': ['expedia.com'], 'airbnb': ['airbnb.com'], 'delta': ['delta.com'], 'united': ['united.com'], 'united airlines': ['united.com'],
    'jetblue': ['jetblue.com'], 'american airlines': ['aa.com'], 'marriott': ['marriott.com'], 'hilton': ['hilton.com'], 'turbotax': ['intuit.com'],
    'irs': ['irs.gov', 'id.me'], 'social security': ['ssa.gov', 'login.gov', 'id.me'], 'ssa': ['ssa.gov', 'login.gov', 'id.me'], 'medicare': ['medicare.gov'],
    'nj transit': ['njtransit.com'], 'mta': ['mta.info'], 'national grid': ['nationalgridus.com'], 'geico': ['geico.com'],
    'progressive': ['progressive.com'], 'state farm': ['statefarm.com'], 'allstate': ['allstate.com'],
    'etsy': ['etsy.com'], 'instacart': ['instacart.com'], 'chewy': ['chewy.com'],
    'bjs': ['bjs.com'], "bj's": ['bjs.com'], 'sams club': ['samsclub.com'], "sam's club": ['samsclub.com'],
    'staples': ['staples.com'], 'verizon': ['verizon.com'], 't-mobile': ['t-mobile.com'],
    'tmobile': ['t-mobile.com'], 'att': ['att.com'], 'at&t': ['att.com'], 'mint mobile': ['mintmobile.com'],
    'netflix': ['netflix.com'], 'spotify': ['spotify.com'], 'uber': ['uber.com'], 'doordash': ['doordash.com'],
    'venmo': ['venmo.com'], 'cash app': ['cash.app'], 'facebook': ['facebook.com'], 'instagram': ['instagram.com'],
    'ali': ['aliexpress.com', 'aliexpress.us'], 'alibaba': ['alibaba.com'], 'next': ['next.co.uk', 'next.us'],
    'next uk': ['next.co.uk'], 'ikea': ['ikea.com'], 'asda': ['asda.com'], 'mango': ['mango.com'],
    'mercari': ['mercari.com'], 'poshmark': ['poshmark.com'], 'ralph lauren': ['ralphlauren.com'],
    'snapfish': ['snapfish.com'], 'usps': ['usps.com'], 'wise': ['wise.com'], 'capital one': ['capitalone.com'],
    'capitalone': ['capitalone.com'], 'american express': ['americanexpress.com'], 'amex': ['americanexpress.com'],
    'experian': ['experian.com'], 'con edison': ['coned.com'], 'coned': ['coned.com'], 'con ed': ['coned.com'],
    'ez pass': ['e-zpassny.com'], 'ezpass': ['e-zpassny.com'], 'e-zpass': ['e-zpassny.com'],
    'birkenstock': ['birkenstock.com'], 'jacadi': ['jacadi.us', 'jacadi.com'], 'lebara': ['lebara.co.uk', 'lebara.com'],
    'london zoo': ['zsl.org'], 'reserved': ['reserved.com'], 'universal credit': ['service.gov.uk'],
    'access hra': ['nyc.gov'], 'nycha': ['nycha.info'], 'tesco': ['tesco.com'], 'argos': ['argos.co.uk'],
    'primark': ['primark.com'], 'marks and spencer': ['marksandspencer.com'], 'm&s': ['marksandspencer.com'],
    'john lewis': ['johnlewis.com'], 'boots': ['boots.com'], 'sainsburys': ['sainsburys.co.uk'],
}


_PI_LEARNED = {'at': 0, 'map': {}}

def _pi_learned():
    """Websites managers set for titles the built-in list doesn't know (cached 60 s)."""
    if time.time() - _PI_LEARNED['at'] > 60:
        try:
            conn = get_db(); c = conn.cursor()
            c.execute('SELECT name, site FROM pi_site_names')
            _PI_LEARNED['map'] = {n: [x for x in (st or '').split(',') if x] for n, st in c.fetchall()}
            conn.close()
        except Exception:
            pass
        _PI_LEARNED['at'] = time.time()
    return _PI_LEARNED['map']


def _pi_name(title):
    """The title cleaned the same way for matching: 'ETSY (jo@gmail.com) login 2' -> 'etsy'."""
    import re as _re
    t = _re.sub(r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}', ' ', title or '').lower()
    t = _re.sub(r'\([^)]*\)', ' ', t)
    t = _re.sub(r'\b(new|old|login|log in|account|acct|the|my|2nd|second)\b', ' ', t)
    t = _re.sub(r'[\d#]+', ' ', t)
    return _re.sub(r'\s+', ' ', t).strip(' -:.,/')


def _pi_sites(title):
    import re as _re
    learned = _pi_learned().get(_pi_name(title))
    if learned:
        return learned
    # an email in the title ("ETSY (jo@gmail.com log in)") is the account, not the website
    title = _re.sub(r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}', ' ', title or '')
    t = title.lower().strip()
    t = _re.sub(r'\b(new|old|login|account|acct|the|my|2nd|second)\b', ' ', t)
    t = _re.sub(r'[\d#]+', ' ', t)
    t = _re.sub(r'\s+', ' ', t).strip(' -:.,/')
    if t in _PI_SITES:
        return _PI_SITES[t]
    if _re.match(r'\s*trump\s*(acc|acct|accounts?)\b(?!\s*\.)', title.lower()):
        return ['trumpaccount.com']            # the Treasury's own log-in website (without an s)
    # a website typed as the title: "walmart.com", "www.target.com"
    m = _re.search(r'([a-z0-9-]+\.)+(com|net|org|co\.uk|us|ca|app|gov|edu|io|co|biz|info|ai|shop|store|online)\b', (title or '').lower())
    if m:
        host = m.group(0)
        parts = host.split('.')
        return ['.'.join(parts[-3:]) if host.endswith('.co.uk') else '.'.join(parts[-2:])]
    for k, v in _PI_SITES.items():
        if len(k) >= 4 and _re.search(r'\b' + _re.escape(k) + r'\b', t):
            return v
    return []


_PI_PASS_LABEL = r'(?:pass\s*word|passwd|password|pass|pwd|pw|pword|passcode|p/w)'
_PI_USER_LABEL = r'(?:e-?mail(?:\s*address)?|user\s*name|username|user|login|log\s*in|id|account|phone|number|mobile)'


def _pi_user_only(text):
    """The email or user name in a note that has no password in it (a login
    added by phone: "Email: maria@gmail.com"). One clear value or None."""
    import re as _re
    raw = (text or '').replace('\r', '\n')
    emails = {e.lower() for e in _re.findall(r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}', raw)}
    if len(emails) == 1:
        return _re.findall(r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}', raw)[0]
    if emails:
        return None
    m = _re.search(r'(?im)^\s*(?:user ?name|username|user|login)\s*[:=]\s*(\S+)\s*$', raw)
    return m.group(1) if m else None


def _pi_parse(text):
    """The email/username and password in a Personal Info note, or the reason it
    can't be told apart. Notes are free text typed by agents, so only clear
    shapes are accepted — guessing wrong would type the wrong thing into a
    customer's account. Returns (user, password, how) or (None, None, reason)."""
    import re as _re
    raw = (text or '').replace('\r', '\n')
    lines = [l.strip() for l in raw.split('\n') if l.strip()]
    if not lines:
        return None, None, 'empty'
    parts = _login_parts(text)
    if parts and parts['method'] != 'password':      # saved as "code by email" etc.: there is no password
        return None, None, 'this customer logs in without a password (%s)' % parts['with'].lower()
    email_re = _re.compile(r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}')
    # a label is a word on its own — "Pass12!" is a password, not the label "pass"
    lab_pw = _re.compile(r'(?i)(?:^|[\s,;|])' + _PI_PASS_LABEL + r'(?![A-Za-z0-9])\s*(?:[:=\-–>]+|\bis\b)?\s*(\S+)')
    lab_user = _re.compile(r'(?i)(?:^|[\s,;|])' + _PI_USER_LABEL + r'(?![A-Za-z0-9])\s*(?:[:=\-–>]+|\bis\b)?\s*(\S+)')
    pws = []
    for l in lines:
        for m in lab_pw.finditer(' ' + l):
            v = m.group(1).strip().rstrip(',;')
            if v and not _re.fullmatch(r'(?i)' + _PI_PASS_LABEL, v):
                pws.append(v)
    emails = email_re.findall(raw)
    _not_pw = {'use', 'same', 'as', 'none', 'n/a', 'na', 'code', 'sent', 'text', 'from', 'email', 'via',
               'reset', 'changed', 'unknown', 'forgot', 'no', 'not', 'is', 'the'}
    if pws and all(p.lower().strip('.:') in _not_pw for p in pws):
        return None, None, "the note's password part isn't a password"
    pws = [p for p in pws if p.lower().strip('.:') not in _not_pw]
    if pws:
        if len(set(pws)) > 1:
            return None, None, 'more than one password in the note'
        pw = pws[0]
        user = None
        if len(set(e.lower() for e in emails)) == 1:
            user = emails[0]
        elif len(set(e.lower() for e in emails)) > 1:
            return None, None, 'more than one email in the note'
        else:
            for l in lines:
                m = lab_user.search(' ' + l)
                if m and not lab_pw.search(' ' + l[:m.start()]):
                    v = m.group(1).strip().rstrip(',;')
                    if v and v != pw:
                        user = v
                        break
        if not user:
            for l in lines:
                m = lab_pw.search(' ' + l)
                if m:
                    before = [t for t in (' ' + l)[:m.start() + 1].split() if not _re.match(r'^[\-–—=>:|/\\,;~.*]+$', t)]
                    if len(before) == 1 and before[0] != pw:
                        user = before[0].rstrip(',;:')
                    break
        if not user:
            return None, None, 'password found but no email/username'
        return user, pw, 'labelled'
    # Unlabelled. Separators agents put between the parts ("-", "->", "//", "||",
    # ":") are not parts; "phone: 845…"-style extras are set aside. What is left
    # must be exactly two parts: login, then password.
    sep = _re.compile(r'^[\-–—=>:|/\\,;~.*]+$')
    toks = [t.strip(',;') for t in raw.split() if t.strip(',;') and not sep.match(t)]
    if _re.search(r'(?i)\bcode\b', raw):
        return None, None, 'signs in with a code (no password saved)'
    if _re.search(r'(?i)\b(same|as)\b', raw) and _re.search(r'(?i)\b(pw|pass|password)\b', raw):
        return None, None, 'password refers to another login'
    kept, i = [], 0
    while i < len(toks):
        t = toks[i]
        if t.endswith(':') and _re.fullmatch(r'[A-Za-z][A-Za-z ]*:', t) and i + 1 < len(toks):
            i += 2              # "phone: 845…" — an extra detail, not the login
            continue
        kept.append(t)
        i += 1
    # "email password recovery phone 845…" - extra details written after the login and password
    # without a colon (recovery phone / email, backup code, security answer, PIN…) are set aside
    _extra = {'recovery', 'phone', 'cell', 'tel', 'backup', 'security', 'secret', 'question', 'answer',
              'pin', 'dob', 'birthday', 'zip', 'alt', 'alternate', 'mobile'}
    if len(kept) > 2 and kept[2].lower().strip('.:-()') in _extra:
        kept = kept[:2]
    if len(kept) == 1:
        return None, None, ('only an email/phone, no password' if (email_re.fullmatch(kept[0]) or
                            _re.fullmatch(r'\+?[\d\-()]{7,}', kept[0])) else 'only one part (no login)')
    if len(kept) == 2:
        a, b = kept
        if email_re.fullmatch(b):
            return None, None, 'two emails, no password'
        if _re.fullmatch(r'\+?[\d\-()]{10,}', b) and (email_re.fullmatch(a) or _re.fullmatch(r'\+?[\d\-()]{10,}', a)):
            return None, None, 'second part looks like a phone number'
        if len(a) >= 3:
            return a, b, 'two parts'
    if len(kept) > 2 and len(lines) > 2:
        return None, None, 'several lines without labels'
    return None, None, "can't tell which part is the password"


def _vault_cfg():
    return (os.getenv('VAULT_URL') or '').rstrip('/'), os.getenv('VAULT_CMS_KEY') or ''


def _vault_call(method, path, body=None, params=None, timeout=12):
    import requests as _rq
    url, key = _vault_cfg()
    if not url or not key:
        raise RuntimeError('Secure sign-in is not set up yet (VAULT_URL / VAULT_CMS_KEY).')
    t0 = time.time()
    try:
        r = _rq.request(method, url + path, json=body, params=params, timeout=timeout,
                        headers={'X-CMS-Key': key})
    finally:
        import cms_db
        cms_db._note_time('VAULT ' + method + ' ' + path, time.time() - t0)
    try:
        j = r.json()
    except Exception:
        j = {}
    if r.status_code >= 400:
        raise RuntimeError(j.get('error') or ('Vault said %s' % r.status_code))
    return j


@app.route('/api/personal-info/sites', methods=['POST'])
@portal_or_manager
def personal_info_sites():
    """Which website each saved login belongs to — so the page can switch on
    "Sign in" only when that website is open in the agent's browser."""
    import cms_db
    ids = [int(x) for x in (request.json or {}).get('ids', [])[:300] if str(x).isdigit()]
    out, nopw, how, users = {}, [], {}, {}
    if ids:
        conn = cms_db._connect(); cu = conn.cursor()
        try:
            cu.execute('SELECT Id, Title, Description FROM AccountPersonalInfo WHERE Id IN (%s)' % ','.join(str(i) for i in ids))
            for i, t, dsc in cu.fetchall():
                out[str(int(i))] = _pi_sites(t)
                try:
                    txt = cms_db.vault.decrypt(dsc or '')
                    if not _pi_parse(txt)[1]:
                        nopw.append(int(i))
                    p = _login_parts(txt)
                    if p:                  # only from the separate boxes, where it can never be a password
                        users[str(int(i))] = p['user']
                    if p and p['method'] != 'password':
                        how[str(int(i))] = {'method': p['method'], 'with': p['with'], 'user': p['user']}
                except Exception:
                    pass
        finally:
            conn.close()
    return jsonify({'sites': out, 'nopw': nopw, 'how': how, 'who': users, 'enabled': all(_vault_cfg())})


@app.route('/api/personal-info/site-name', methods=['POST'])
@portal_manager_only
def personal_info_site_name():
    """A manager tells the CMS which website a saved-login title is ("B&H" ->
    bhphotovideo.com). Applies to every saved login with that title."""
    import re as _re
    d = request.json or {}
    name = _pi_name(d.get('title', ''))
    site = (d.get('site') or '').strip().lower()
    site = _re.sub(r'^https?://', '', site).split('/')[0]
    if site.startswith('www.'):
        site = site[4:]
    if not name:
        return jsonify({'error': 'That title has no name in it'}), 400
    if not _re.fullmatch(r'([a-z0-9-]+\.)+[a-z]{2,}', site):
        return jsonify({'error': 'Type the website like bhphotovideo.com'}), 400
    who = _who()
    conn = get_db(); c = conn.cursor()
    c.execute('''INSERT INTO pi_site_names (name, site, set_by) VALUES (%s, %s, %s)
                 ON CONFLICT (name) DO UPDATE SET site = EXCLUDED.site, set_by = EXCLUDED.set_by, set_at = CURRENT_TIMESTAMP''',
              (name, site, str((who or {}).get('name') or (who or {}).get('user') or '')[:80]))
    conn.commit(); conn.close()
    _PI_LEARNED['at'] = 0
    return jsonify({'ok': True, 'name': name, 'site': site})


# ─── THE CUSTOMER ALLOWS EACH USE (testing: managers/admins) ─────────────────
# Sign in / Use on a live call: the customer hears "your agent would like to sign in
# to … press 1 to allow". The VAULT decides (it refuses the ticket until then); the
# CMS only passes on who is asking, and moves the call to the question.
def _is_mgr():
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if p:
        return bool(p.get('m') or p.get('a'))
    user = get_token_user(get_request_token())
    return bool((user and user.get('role') in ('admin', 'manager')) or session.get('logged_in'))


# The lock on phone numbers (testing: only the accounts chosen in the vault). The VAULT decides, with the phone
# number the phone server reports; the CMS only sends the account's main number and its own list of known phones.
_LOCKED = {'at': 0, 'list': set(), 'ids': set()}
_LOCK_MAIN = {}          # account id -> (when read, main numbers); a locked account is known to the vault by its id anyway


def _lock_numbers(account_id):
    """(main numbers, phones on the CMS's list) of an account."""
    import cms_db, phone_watch
    main, allowed = [], []
    try:
        at, main = _LOCK_MAIN.get(int(account_id), (0, []))
        if time.time() - at > 600:
            main = sorted(phone_watch.many(cms_db.account_main(account_id)))
            if len(_LOCK_MAIN) > 5000:
                _LOCK_MAIN.clear()
            _LOCK_MAIN[int(account_id)] = (time.time(), main)
    except Exception as e:                     # the vault still knows a locked account by its number
        print('[lock] main number not read: ' + str(e)[:120])
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('SELECT phone FROM allowed_phones WHERE account_id = %s AND ok', (int(account_id),))
        allowed = [r[0] for r in c.fetchall()]
        conn.close()
    except Exception as e:
        print('[lock] list not read: ' + str(e)[:120])
    return main, allowed


def _show_locked(account_id, ref):
    """The reason an old login may not be shown now, or None. Quick for every account that is not locked."""
    if not all(_vault_cfg()):
        return None
    if time.time() - _LOCKED['at'] > 60:
        try:
            x = _vault_call('GET', '/api/cms/locked-accounts', timeout=5)
            _LOCKED['list'], _LOCKED['ids'] = set(x.get('accounts') or []), set(x.get('ids') or [])
        except Exception as e:
            print('[lock] locked accounts not read: ' + str(e)[:120])
        _LOCKED['at'] = time.time()
    if not _LOCKED['list']:
        return None
    if int(account_id or 0) not in _LOCKED['ids'] and not set(_lock_numbers(account_id)[0]) & _LOCKED['list']:
        return None
    r = _vault_call('POST', '/api/cms/lock-check', dict(_permission_body(account_id), account_id=account_id, ref=ref,
                    agent=(_who() or {}).get('name')), timeout=20)
    return None if r.get('ok') else (r.get('message') or 'Locked.')


def _permission_body(account_id):
    """What the vault needs to know to check the customer's permission."""
    d = request.get_json(silent=True) or {}
    (main, allowed), ext, phones = _together(lambda: _lock_numbers(account_id), _my_extension, lambda: _account_phones(account_id))
    return {'manager': _is_mgr(), 'extension': ext, 'phones': phones, 'main': main, 'allowed': allowed,
            'permission_id': int(d.get('permission_id') or 0) or None, 'override': d.get('override') is True}


def _ask_permission(account_id, kind, ref, site):
    who = _who() or {}
    ext = _my_extension()
    if not ext:
        return jsonify({'error': 'Your CMS profile has no phone extension, so your call cannot be found.'}), 400
    try:
        r = _vault_call('POST', '/api/cms/phone-pw-request', {'account_id': account_id, 'kind': kind, 'ref': ref, 'site': site,
                        'agent': who.get('name'), 'extension': ext, 'phones': _account_phones(account_id)}, timeout=40)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    return jsonify({'request_id': r.get('request_id'), 'account_id': account_id})


@app.route('/api/personal-info/<int:info_id>/ask-permission', methods=['POST'])
@portal_or_manager
def personal_info_ask_permission(info_id):
    import cms_db
    try:
        info = cms_db.personal_info(info_id)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    sites = _pi_sites(info['title'])
    if not sites:
        return jsonify({'error': 'The website of this login is not known.'}), 400
    return _ask_permission(info['account_id'], 'allow_login', 'pi:%d' % info_id, sites[0])


@app.route('/api/customers/<int:account_id>/secure-cards/<int:card_id>/ask-permission', methods=['POST'])
@portal_or_manager
def secure_cards_ask_permission(account_id, card_id):
    site = str((request.get_json(silent=True) or {}).get('site') or '')[:120]
    return _ask_permission(account_id, 'allow_card', str(card_id), site)


@app.route('/api/permission-status', methods=['GET'])
@portal_or_manager
def permission_status():
    who = _who() or {}
    try:
        r = _vault_call('GET', '/api/cms/phone-pw-status',
                        params={'id': request.args.get('id'), 'account_id': request.args.get('account_id'),
                                'employee_id': who.get('employee_id') or 0})
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    ref = str(r.get('ref') or '')
    if r.get('ticket') and ref.startswith('pi:'):      # the customer said yes: the sign-in starts now
        _record_view_soon(int(ref[3:]), who.get('employee_id'))
    return jsonify(r)


def _record_view_soon(info_id, employee_id):
    """The old CMS's own record of the look, written in the background: it can take seconds and nobody has to wait for it."""
    import cms_write, threading

    def go():
        for i in range(3):
            try:
                return cms_write.record_personal_info_view(info_id, employee_id, 'Secure sign-in (password not shown)')
            except Exception as e:
                print('[secure-signin] CMS view record failed: ' + str(e)[:160])
                time.sleep(2)
    threading.Thread(target=go, daemon=True).start()


@app.route('/api/personal-info/<int:info_id>/signin', methods=['POST'])
@portal_or_manager
def personal_info_signin(info_id):
    """Secure sign-in with a saved login. Recorded first (like Show, marked
    secure); the login never comes back to this page — only a one-time ticket
    for this browser's Secure Fill extension."""
    import cms_db, cms_write, json
    who = _who()
    try:
        info = cms_db.personal_info(info_id)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    sites = _pi_sites(info['title'])
    if not sites:
        return jsonify({'error': "Don't know which website \"%s\" is — sign in by hand for now." % info['title'][:40]}), 400
    parts = _login_parts(info['value'])
    if parts and parts['method'] != 'password':
        return jsonify({'error': 'This customer logs in without a password: %s. Sign in by hand with %s.' % (parts['with'], parts['user'])}), 400
    user, pw, how = _pi_parse(info['value'])
    if not pw and not user:
        user = _pi_user_only(info['value'])
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit
                     (who, employee_id, action, table_name, row_id, before_json, after_json, committed)
                     VALUES (%s, %s, 'secure_signin_personal_info', 'AccountPersonalInfo', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), info_id,
                   json.dumps({'account_id': info['account_id'], 'title': info['title'], 'sites': sites,
                               'parsed': bool(pw), 'how': how,
                               'without_customer': bool((request.get_json(silent=True) or {}).get('override')),
                               'ip': request.headers.get('X-Forwarded-For', request.remote_addr)})))
        conn.commit(); conn.close()
    except Exception as e:
        return jsonify({'error': 'Could not record the sign-in, so it was not started. ' + str(e)[:120]}), 500
    def looked():
        try:
            return check_credential_view(info['account_id'], info['title'], who)
        except Exception as e:
            print('[secure-signin] security check failed: ' + str(e)[:160])

    # both at the same time; nothing goes to the vault before the security check has answered
    verdict, asked = _together(looked, lambda: _permission_body(info['account_id']))
    if isinstance(verdict, dict) and verdict.get('blocked'):
        return jsonify({'error': verdict['message'], 'blocked': True}), 403
    try:
        r = _vault_call('POST', '/api/cms/handoff', {
            **asked,
            'agent': who.get('name'), 'employee_id': who.get('employee_id'),
            'account_id': info['account_id'], 'title': info['title'], 'sites': sites,
            'username': user, 'password': pw, 'ref': 'pi:%d' % info_id}, timeout=20)
    except Exception as e:
        if not pw:      # nothing in the CMS text and no password given by phone either
            return jsonify({'error': "Couldn't tell the email and password apart in this saved login (%s). "
                                     "Sign in by hand for now." % how, 'unreadable': True}), 422
        return jsonify({'error': str(e)[:200]}), 502
    if r.get('need_permission'):
        return jsonify(dict(r, account_id=info['account_id'], site=sites[0]))
    _record_view_soon(info_id, who.get('employee_id'))
    return jsonify({'ticket': r.get('ticket'), 'sites': sites, 'expires_in': r.get('expires_in', 90)})


# ─── PASSWORDS BY PHONE (testing: managers/admins, test numbers only) ─────────
# "📞 By phone" on a saved login: the customer's call goes to the secure AI line
# on the phone system (the manager hears hold music), the customer says the
# password to the AI, it is read back, saved in the vault, and the customer comes
# back. Sign in then uses it. The phone system only allows the test numbers.
@app.route('/api/personal-info/<int:info_id>/phone-password', methods=['POST'])
@portal_manager_only
def personal_info_phone_password(info_id):
    import cms_db, json
    who = _who()
    try:
        info = cms_db.personal_info(info_id)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    ext = ''
    try:
        conn = cms_db._connect(); cu = conn.cursor()
        cu.execute('SELECT TOP 1 LTRIM(RTRIM(Extension)) FROM Employee WHERE Id = %s', (int(who.get('employee_id') or 0),))
        row = cu.fetchone(); conn.close()
        ext = (row[0] or '') if row else ''
    except Exception as e:
        print('[phone-password] extension lookup failed: ' + str(e)[:160])
    if not ext:
        return jsonify({'error': 'Your CMS profile has no phone extension, so your call cannot be found.'}), 400
    try:
        info['title'] = _name_website(info)
    except Exception as e:
        print('[login] website not added to the name: ' + str(e)[:140])
    sites = _pi_sites(info['title'])
    if not sites:                          # the customer must hear which website the password is for
        return jsonify({'error': 'Open the website of this login first (in this Chrome), then press it again.'}), 400
    user, _pw, _how = _pi_parse(info['value'])
    if not user:
        user = _pi_user_only(info['value'])
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit (who, employee_id, action, table_name, row_id, before_json, after_json, committed)
                     VALUES (%s, %s, 'phone_password_request', 'AccountPersonalInfo', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), info_id,
                   json.dumps({'account_id': info['account_id'], 'title': info['title'], 'extension': ext,
                               'ip': request.headers.get('X-Forwarded-For', request.remote_addr)})))
        conn.commit(); conn.close()
    except Exception as e:
        return jsonify({'error': 'Could not record it, so nothing was started. ' + str(e)[:120]}), 500
    try:
        r = _vault_call('POST', '/api/cms/phone-pw-request', {'phones': _account_phones(info['account_id']), 
            'account_id': info['account_id'], 'ref': 'pi:%d' % info_id, 'site': (sites[0] if sites else info['title']),
            'username': user or '', 'agent': who.get('name'), 'extension': ext}, timeout=40)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    return jsonify({'request_id': r.get('request_id'), 'account_id': info['account_id']})


@app.route('/api/customers/<int:account_id>/phone-login', methods=['POST'])
@portal_manager_only
def personal_info_add_by_phone(account_id):
    """"📞 Add by phone": the manager types the website and the email / user name,
    the customer says the password to the secure AI line. The saved login is
    added first (no password in it — the vault keeps that), then the call is
    moved. If the call can't be moved, the new login is taken off again."""
    import re as _re, cms_write
    d = request.json or {}
    site = (d.get('site') or '').strip()
    user = (d.get('user') or '').strip()
    if not site or not user:
        return jsonify({'error': 'Type the website and the email or user name.'}), 400
    if len(site) > 120 or len(user) > 200 or _re.search(r'\s', user):
        return jsonify({'error': 'That email or user name does not look right.'}), 400
    if not _pi_sites(site):
        return jsonify({'error': _NO_SITE % site[:60]}), 400
    label = 'Email' if '@' in user else 'User name'
    value = '%s: %s\n(password given by phone - kept in the vault, nobody saw it)' % (label, user)
    try:
        r = cms_write.add_personal_info(account_id, site, value, _who())
        info_id = int(r.get('row_id'))
    except Exception as e:
        return jsonify({'error': 'Could not add the login: ' + str(e)[:160]}), 400
    resp = personal_info_phone_password(info_id)
    code = resp[1] if isinstance(resp, tuple) else 200
    body = (resp[0] if isinstance(resp, tuple) else resp).get_json() or {}
    if code != 200 or body.get('error'):
        try:
            cms_write.delete_personal_info(info_id, _who())
        except Exception as e:
            print('[phone-login] could not remove the new login %s: %s' % (info_id, str(e)[:120]))
        return jsonify({'error': body.get('error') or 'Could not start the call.'}), code if code != 200 else 400
    body['info_id'] = info_id
    return jsonify(body)


# ---------------------------------------------------------- blocked callers --
# The phone system's own list (table blocked_callers on the phone server): a
# caller on it hears "you have dialed the wrong number" and is hung up on. The
# CMS cannot reach that database, so the phone server has one small page,
# blocklist.php, that only reads and changes this list, and only with the key in
# PHONE_BLOCKLIST_KEY. Managers and admins only. Every change is in cms_audit.
def _blocklist_call(body=None):
    url = (os.getenv('PHONE_BLOCKLIST_URL') or 'https://voice.myhellodesk.com/blocklist.php').strip()
    key = (os.getenv('PHONE_BLOCKLIST_KEY') or '').strip()
    if not key:
        raise RuntimeError('PHONE_BLOCKLIST_KEY is not set on the CMS server')
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method='POST' if body is not None else 'GET',
                                 headers={'X-Key': key, 'Content-Type': 'application/json', 'Accept': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=12) as r:
            return json.loads(r.read().decode('utf-8', 'replace') or '{}')
    except urllib.error.HTTPError as e:
        try:
            msg = json.loads(e.read().decode('utf-8', 'replace') or '{}').get('error')
        except Exception:
            msg = None
        raise RuntimeError(msg or ('phone server said %s' % e.code))


def _blocklist_audit(action, row_id, data):
    who = _who() or {}
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit (who, employee_id, action, table_name, row_id, before_json, after_json, committed)
                     VALUES (%s, %s, %s, 'blocked_callers', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), action, row_id, json.dumps(data)))
        conn.commit(); conn.close()
    except Exception as e:
        print('[blocklist] audit: ' + str(e)[:120])


@app.route('/api/blocked-callers', methods=['GET'])
@portal_manager_only
def blocked_callers_list():
    try:
        return jsonify(_blocklist_call())
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/blocked-callers', methods=['POST'])
@portal_manager_only
def blocked_callers_add():
    d = request.json or {}
    who = (_who() or {}).get('name') or ''
    try:
        r = _blocklist_call({'action': 'add', 'phone': d.get('phone') or '', 'note': (d.get('note') or '').strip(),
                             'account': (d.get('account') or 'ProClick').strip(), 'by': who})
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    _blocklist_audit('block_number', r.get('id'), {'phone': r.get('phone'), 'note': d.get('note') or ''})
    return jsonify(r)


@app.route('/api/blocked-callers/<int:row_id>/note', methods=['POST'])
@portal_manager_only
def blocked_callers_note(row_id):
    d = request.json or {}
    try:
        r = _blocklist_call({'action': 'note', 'id': row_id, 'note': (d.get('note') or '').strip(),
                             'by': (_who() or {}).get('name') or ''})
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    _blocklist_audit('blocked_number_note', row_id, {'note': d.get('note') or ''})
    return jsonify(r)


@app.route('/api/blocked-callers/<int:row_id>/remove', methods=['POST'])
@portal_manager_only
def blocked_callers_remove(row_id):
    try:
        r = _blocklist_call({'action': 'remove', 'id': row_id, 'by': (_who() or {}).get('name') or ''})
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    _blocklist_audit('unblock_number', row_id, r.get('removed') or {})
    return jsonify(r)


@app.route('/api/personal-info/phone-password-status', methods=['GET'])
@portal_manager_only
def personal_info_phone_password_status():
    try:
        return jsonify(_vault_call('GET', '/api/cms/phone-pw-status',
                                   params={'id': request.args.get('id'), 'account_id': request.args.get('account_id')}))
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/customers/<int:account_id>/phone-pws', methods=['GET'])
@portal_or_manager
def customer_phone_pws(account_id):
    """Which saved logins have a password the customer gave by phone (never the password)."""
    try:
        return jsonify(_vault_call('GET', '/api/cms/phone-pws', params={'account_id': account_id}))
    except Exception as e:
        return jsonify({'refs': {}, 'error': str(e)[:160]})


@app.route('/api/customers/<int:account_id>/signin-log', methods=['GET'])
@portal_or_manager
def customer_signin_log(account_id):
    """Everything that touched this account's saved logins, newest first:
    secure sign-ins (who, which website, how it went, any blocked reveal or
    copy) AND every time someone pressed Show or copied a saved login."""
    out, err = [], None
    show_all = request.args.get('all') == '1'      # "Show all": the whole history, not just the latest
    try:
        out = _vault_call('GET', '/api/cms/fills', params={'account_id': account_id,
                                                          'limit': 1000 if show_all else 50}).get('fills', [])
        for f in out:
            f['kind'] = 'signin'
    except Exception as e:
        err = str(e)[:160]
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT at, who, action, after_json FROM cms_audit
                     WHERE table_name = 'AccountPersonalInfo'
                       AND action IN ('view_personal_info', 'copy_personal_info')
                       AND (%s OR at >= NOW() - INTERVAL '90 days')
                       AND (after_json::json ->> 'account_id') = %s
                     ORDER BY at DESC LIMIT %s""", (show_all, str(account_id), 1000 if show_all else 50))
        for at, who, action, aj in c.fetchall():
            try:
                title = (json.loads(aj or '{}').get('title') or '')
            except Exception:
                title = ''
            out.append({'kind': 'copy' if action == 'copy_personal_info' else 'show',
                        'at': at.isoformat() + 'Z' if at else None, 'agent': who, 'site': title})
        conn.close()
    except Exception as e:
        err = err or ('views: ' + str(e)[:120])
    out.sort(key=lambda x: x.get('at') or '', reverse=True)
    return jsonify({'fills': out if show_all else out[:60], 'all': show_all, 'error': err})


# ─── CARDS FOR WEBSITES (ProClick Secure Fill) ───────────────────────────────
# The customer's card for paying on websites lives in the VAULT, not here: the
# customer types it on a texted link, the CMS only ever sees "Visa •••• 4242",
# and "Use" hands the extension a one-time ticket to fill the checkout page.
# (The Cardknox cards on file can't be used for this — they are tokens, not
# card numbers.)
def _sc_audit(action, account_id, detail):
    who = _who()
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit (who, employee_id, action, table_name, row_id, before_json, after_json, committed)
                     VALUES (%s, %s, %s, 'VaultCard', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), action, account_id,
                   json.dumps(dict(detail, account_id=account_id,
                                   ip=request.headers.get('X-Forwarded-For', request.remote_addr)))))
        conn.commit(); conn.close()
    except Exception as e:
        print('[secure-cards] audit failed: ' + str(e)[:160])
    return who


@app.route('/api/customers/<int:account_id>/secure-cards', methods=['GET'])
@portal_or_manager
def secure_cards(account_id):
    if not all(_vault_cfg()):
        return jsonify({'enabled': False, 'cards': [], 'uses': []})
    try:
        r = _vault_call('GET', '/api/cms/cards', params={'account_id': account_id})
    except Exception as e:
        return jsonify({'enabled': True, 'error': str(e)[:160], 'cards': [], 'uses': []})
    r['enabled'] = True
    return jsonify(r)


@app.route('/api/customers/<int:account_id>/secure-cards/link', methods=['POST'])
@portal_or_manager
def secure_cards_link(account_id):
    """A one-time link (24 hours) where the customer types their card. With
    send=true it is texted to the customer's number straight away."""
    import cms_write
    d = request.json or {}
    who = _sc_audit('vault_card_link', account_id, {'sent': bool(d.get('send'))})
    try:
        r = _vault_call('POST', '/api/cms/card-link', {'account_id': account_id, 'agent': who.get('name'),
                                                       'customer_name': (d.get('name') or '')[:80], 'hours': 24})
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 502
    out = {'url': r['url'], 'hours': r.get('hours', 24), 'sent': False}
    if d.get('send'):
        msg = ('ProClick: to save your card for us to use on websites, enter it here: %s\n'
               'Our team only ever sees the last 4 digits. The link works for 24 hours.' % r['url'])
        try:
            sent = cms_write.send_text(account_id, msg, who)
            out['sent'] = bool(sent.get('ok', True))
            if not out['sent']:
                out['send_error'] = sent.get('error') or 'not sent'
        except Exception as e:
            out['send_error'] = str(e)[:160]
    return jsonify(out)


@app.route('/api/customers/<int:account_id>/secure-cards/<int:card_id>/use', methods=['POST'])
@portal_or_manager
def secure_cards_use(account_id, card_id):
    d = request.get_json(silent=True) or {}
    site = str(d.get('site') or '')[:120]
    who = _sc_audit('vault_card_use', account_id, {'card_id': card_id, 'site': site, 'without_customer': bool(d.get('override'))})
    try:
        r = _vault_call('POST', '/api/cms/card-ticket', {**_permission_body(account_id), 'account_id': account_id, 'card_id': card_id,
                                                         'site': site, 'agent': who.get('name'), 'employee_id': who.get('employee_id')}, timeout=20)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    return jsonify(r)


@app.route('/api/customers/<int:account_id>/secure-cards/<int:card_id>/remove', methods=['POST'])
@portal_manager_only
def secure_cards_remove(account_id, card_id):
    who = _sc_audit('vault_card_remove', account_id, {'card_id': card_id})
    try:
        return jsonify(_vault_call('POST', '/api/cms/card-remove', {'account_id': account_id, 'card_id': card_id,
                                                                    'agent': who.get('name')}))
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/personal-info/signin-status', methods=['GET'])
@portal_or_manager
def personal_info_signin_status():
    """Live state of one sign-in started from this page (by its one-time
    ticket): running with its latest step, done with the result, or stuck."""
    t = (request.args.get('ticket') or '').strip()
    if not t or len(t) > 200:
        return jsonify({'state': 'unknown'}), 400
    try:
        return jsonify(_vault_call('GET', '/api/cms/signin-status', params={'ticket': t}))
    except Exception as e:
        return jsonify({'state': 'error', 'message': str(e)[:160]}), 502


def _pi_shape(text):
    """The SHAPE of a saved-login note with every real value replaced, so the
    common ways agents write logins can be seen without seeing any login:
    'email: <email> pass: <word9>' / '<email> | <mixed>'. Labels are kept
    (they are the shape); everything else becomes a placeholder."""
    import re as _re
    keep = _re.compile(r'(?i)^(?:' + _PI_PASS_LABEL + r'|' + _PI_USER_LABEL + r'|and|or|is|new|old|code|pin|security|question|answer|q|a)$')
    out_lines = []
    for line in (text or '').replace('\r', '\n').split('\n')[:6]:
        line = line.strip()
        if not line:
            continue
        toks = []
        for tok in _re.split(r'(\s+|[:=|/,;]+)', line):
            if not tok or tok.isspace():
                if tok and toks and toks[-1] != ' ':
                    toks.append(' ')
                continue
            if _re.fullmatch(r'[:=|/,;]+', tok):
                toks.append(tok); continue
            if _re.fullmatch(r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}', tok):
                toks.append('<email>'); continue
            if keep.match(tok.rstrip('.:-')):
                toks.append(tok.lower()); continue
            if _re.fullmatch(r'\+?[\d\-()]{7,}', tok):
                toks.append('<phone>'); continue
            kinds = ('a' if _re.search(r'[A-Za-z]', tok) else '') + ('9' if _re.search(r'\d', tok) else '') + \
                    ('!' if _re.search(r'[^A-Za-z0-9]', tok) else '')
            toks.append('<' + (kinds or '?') + '>')
        out_lines.append(''.join(toks).strip())
    return ' ⏎ '.join(out_lines)[:160] or '(empty)'


@app.route('/api/personal-info/parse-shapes', methods=['GET'])
@portal_manager_only
def personal_info_parse_shapes():
    """The most common shapes among saved logins secure sign-in can NOT read yet —
    placeholders only, never a value. ?n= how many newest to check (max 20000)."""
    import cms_db, vault as _v
    n = max(100, min(20000, int(request.args.get('n') or 5000)))
    conn = cms_db._connect(); cu = conn.cursor()
    cu.execute('SELECT TOP %d Description FROM AccountPersonalInfo ORDER BY Id DESC' % n)
    rows = cu.fetchall(); conn.close()
    shapes, unread = {}, 0
    for (desc,) in rows:
        try:
            txt = _v.decrypt(desc or '')
        except Exception:
            continue
        _u, pw, _how = _pi_parse(txt)
        if pw:
            continue
        unread += 1
        sh = _pi_shape(txt)
        shapes[sh] = shapes.get(sh, 0) + 1
    top = sorted(shapes.items(), key=lambda kv: -kv[1])[:60]
    return jsonify({'checked': len(rows), 'not_read': unread, 'shapes': [{'n': c, 'shape': k} for k, c in top]})


@app.route('/api/personal-info/parse-stats', methods=['GET'])
@portal_manager_only
def personal_info_parse_stats():
    """How many saved logins secure sign-in could read — counts only, never a value.
    ?n= how many of the newest to check (default 2000, max 20000)."""
    import cms_db, vault as _v
    n = max(100, min(20000, int(request.args.get('n') or 2000)))
    conn = cms_db._connect(); cu = conn.cursor()
    cu.execute('SELECT TOP %d Title, Description FROM AccountPersonalInfo ORDER BY Id DESC' % n)
    rows = cu.fetchall(); conn.close()
    by_how, by_title, no_site = {}, {}, {}
    for title, desc in rows:
        sites = _pi_sites(title)
        try:
            _u, pw, how = _pi_parse(_v.decrypt(desc or ''))
        except Exception:
            pw, how = None, 'could not decrypt'
        key = how if pw else 'NOT READ: ' + how
        by_how[key] = by_how.get(key, 0) + 1
        t = (title or '').strip().lower()[:30]
        e = by_title.setdefault(t, {'total': 0, 'read': 0, 'site': ', '.join(sites) or '—'})
        e['total'] += 1
        e['read'] += 1 if pw else 0
        if not sites:
            no_site[t] = no_site.get(t, 0) + 1
    top = sorted(by_title.items(), key=lambda kv: -kv[1]['total'])[:40]
    return jsonify({'checked': len(rows), 'read': sum(v for k, v in by_how.items() if not k.startswith('NOT')),
                    'by_result': dict(sorted(by_how.items(), key=lambda kv: -kv[1])),
                    'by_title': [{'title': k, **v} for k, v in top],
                    'unknown_website_titles': dict(sorted(no_site.items(), key=lambda kv: -kv[1])[:30])})


@app.route('/api/customers/<int:account_id>/personal-info', methods=['POST'])
@portal_or_manager
def personal_info_add(account_id):
    """The old one-big-box way ("Other info"). New logins are saved only in separate boxes, with the password in the vault."""
    return jsonify({'error': 'Logins are saved in the new form now. Press F5, then + Add.'}), 400


@app.route('/api/personal-info/<int:info_id>', methods=['PATCH'])
@portal_or_manager
def personal_info_edit(info_id):
    import cms_write, cms_db
    d = request.json or {}
    try:
        info = cms_db.personal_info(info_id)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    if _login_moved(info, d.get('title')):
        return jsonify({'error': _MOVED}), 400
    return _sms_call(cms_write.edit_personal_info, info_id, d.get('title'), d.get('value'), _who())


# ------------------------------------------------- logins with the password in the vault --
# New logins are saved in separate fields: the website and the email / user name go in the
# CMS (agents see them), the password goes only to the vault (encrypted; Sign in uses it,
# Show never shows it). Old logins stay as they are.
_PW_LINE = '(password saved in the vault - nobody can see it)'


def _login_note(user, note='', line=_PW_LINE):
    label = 'Email' if '@' in user else 'User name'
    out = '%s: %s\n%s' % (label, user, line)
    return out + ('\nNote: ' + note if note else '')


# Some websites have no password: they send a code, or use a Google / Apple account.
# The second line of the note says so ("Logs in with: Code by email").
def _login_parts(value):
    """The parts of a login saved in separate boxes, or None (an older note in free text)."""
    import re as _re
    m = _re.fullmatch(r'(?:Email|User name): (\S+)\n(\(password (?:saved in the vault|given by phone) - [^\n]*\)|Logs in with: [^\n]+)(?:\nNote: ([^\n]*))?',
                      (value or '').replace('\r\n', '\n').strip())
    if not m:
        return None
    out = {'user': m.group(1), 'line': m.group(2), 'note': m.group(3) or '', 'method': 'password', 'with': '', 'to': ''}
    if m.group(2).startswith('Logs in with: '):
        w = out['with'] = m.group(2)[14:].strip()
        t = _re.fullmatch(r'Code by text(?: to the phone ending (\d{4}))?', w)
        a = _re.fullmatch(r'(.+) account', w)
        if w == 'Code by email':
            out['method'] = 'email'
        elif t:
            out['method'], out['to'] = 'text', t.group(1) or ''
        else:
            out['method'], out['to'] = 'account', a.group(1) if a else w
    return out


# Nobody can see a vault password, so a login whose website is not known could not be used at all
_NO_SITE = 'We do not know which website "%s" is. In the first box, type the website address the customer logs in to, like amazon.com.'
_MOVED = 'The website is different, so the saved password is not used there. Type the password for it, or ask a manager to change the name.'


def _login_log(action, account_id, info_id, **what):
    """What was saved, for which website, which website was open - or why it was not saved. Never the password."""
    who = _who() or {}
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit (who, employee_id, action, table_name, row_id, before_json, after_json, committed)
                     VALUES (%s, %s, %s, 'AccountPersonalInfo', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), action, info_id, json.dumps(dict(what, account_id=account_id))))
        conn.commit(); conn.close()
    except Exception as e:
        print('[login] log failed: ' + str(e)[:140])


def _open_page():
    """The website the agent has open, as the page sent it ("" when it is not a website address)."""
    import re as _re
    x = str((request.get_json(silent=True) or {}).get('page') or '').strip().lower()[:100]
    return x if _re.fullmatch(r'([a-z0-9-]+\.)+[a-z]{2,}', x) or x == 'outlook' else ''


def _name_website(info):
    """An existing login whose name does not say which website it is ("trump acc") gets the website that is open, when
    its password is set: "trump acc (trumpaccount.com)". Returns the name to use."""
    import cms_write
    page = _open_page()
    if _pi_sites(info['title']) or not page:
        return info['title']
    title = ('%s (%s)' % ((info['title'] or '').strip()[:80], page)).strip()
    if not _pi_sites(title):
        return info['title']
    cms_write.edit_personal_info(info['id'], title, info['value'], _who() or {})
    _login_log('login_website_set', info['account_id'], info['id'], before=info['title'], title=title, open_page=page)
    return title


def _login_moved(info, title):
    """A login whose password nobody can see, renamed to another website: Sign in would type the
    password there. Only managers may do that without typing the password again."""
    p = _login_parts(info['value'])
    return bool(p and p['method'] == 'password' and sorted(_pi_sites(title or '')) != sorted(_pi_sites(info['title'] or '')) and not _is_mgr())


def _login_fields(d):
    """The Add / Edit login boxes, checked: (site, user, password, note, method, second line, error)."""
    import re as _re
    site = ' '.join((d.get('site') or '').split())
    user = (d.get('user') or '').strip()
    if _re.fullmatch(r'\+?[\d\s().-]{7,}', user):       # a phone number used as the user name: 845 555 1234
        user = _re.sub(r'[\s().-]', '', user)
    pw = d.get('password') or ''
    note = ' '.join((d.get('note') or '').split())[:300]
    method = d.get('method') or 'password'
    to = ' '.join((d.get('to') or '').split())
    line, err = _PW_LINE, None
    if not site or not user:
        err = 'Type the website and the email or user name.'
    elif len(site) > 120 or len(user) > 200 or _re.search(r'\s', user) or len(pw) > 200:
        err = 'That email / user name or password does not look right.'
    elif method == 'email':
        line = 'Logs in with: Code by email'
    elif method == 'text':
        if to and not _re.fullmatch(r'\d{4}', to):
            err = 'Type only the last 4 digits of the phone that gets the code, or leave it empty.'
        line = 'Logs in with: Code by text' + (' to the phone ending ' + to if to else '')
    elif method == 'account':
        to = _re.sub(r'(?i)\s*account$', '', to)[:40]
        if not to:
            err = 'Type which account they use, for example Google.'
        line = 'Logs in with: %s account' % to
    elif method != 'password':
        err = 'Choose how the customer logs in.'
    return site, user, pw, note, method, line, err


@app.route('/api/customers/<int:account_id>/login', methods=['POST'])
@portal_or_manager
def personal_info_add_login(account_id):
    import cms_write
    d = request.json or {}
    site, user, pw, note, method, line, err = _login_fields(d)
    if not err and method == 'password' and not pw:
        err = 'Type the password, or choose how the customer logs in without one.'
    if not err and method == 'password' and not _pi_sites(site):
        err = _NO_SITE % site[:60]
    if err:
        _login_log('login_not_saved', account_id, None, site=site[:80], open_page=_open_page(), why=err[:160])
        return jsonify({'error': err}), 400
    who = _who() or {}
    try:
        r = cms_write.add_personal_info(account_id, site, _login_note(user, note, line), who)
        info_id = int(r.get('row_id'))
    except Exception as e:
        return jsonify({'error': 'Could not add the login: ' + str(e)[:160]}), 400
    if method != 'password':
        return jsonify({'ok': True, 'info_id': info_id})
    try:
        _vault_call('POST', '/api/cms/login-password', {'account_id': account_id, 'ref': 'pi:%d' % info_id,
                    'password': pw, 'site': site, 'agent': who.get('name')})
    except Exception as e:
        try:
            cms_write.delete_personal_info(info_id, who)
        except Exception:
            pass
        _login_log('login_not_saved', account_id, info_id, site=site[:80], open_page=_open_page(), why=str(e)[:160])
        return jsonify({'error': 'The password could not be saved in the vault, so the login was not added: ' + str(e)[:160]}), 400
    _login_log('login_saved', account_id, info_id, site=site[:80], open_page=_open_page())
    return jsonify({'ok': True, 'info_id': info_id})


@app.route('/api/personal-info/<int:info_id>/login', methods=['PATCH'])
@portal_or_manager
def personal_info_edit_login(info_id):
    """Edit a login that was saved in separate boxes. An empty password keeps the one in the vault."""
    import cms_db, cms_write
    try:
        info = cms_db.personal_info(info_id)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    old = _login_parts(info['value'])
    if not old:
        return jsonify({'error': 'This is an older login: press F5 and edit it as text.'}), 400
    site, user, pw, note, method, line, err = _login_fields(request.json or {})
    if not err and method == 'password' and old['method'] != 'password' and not pw:
        err = 'Type the password.'
    if not err and method == 'password' and not _pi_sites(site) and (pw or site != info['title']):
        err = _NO_SITE % site[:60]
    if err:
        return jsonify({'error': err}), 400
    who = _who() or {}
    if method == 'password' and not pw:
        line = old['line']                     # same password as before ("saved in the vault" / "given by phone")
        if _login_moved(info, site):
            return jsonify({'error': _MOVED}), 400
    ref = 'pi:%d' % info_id
    try:
        cms_write.edit_personal_info(info_id, site, _login_note(user, note, line), who)
    except Exception as e:
        return jsonify({'error': 'Not saved: ' + str(e)[:160]}), 400
    try:
        if method == 'password' and pw:
            _vault_call('POST', '/api/cms/login-password', {'account_id': info['account_id'], 'ref': ref,
                        'password': pw, 'site': site, 'agent': who.get('name')})
        elif method != 'password' and old['method'] == 'password':
            _vault_call('POST', '/api/cms/login-password/remove', {'account_id': info['account_id'], 'ref': ref,
                        'agent': who.get('name')})
    except Exception as e:
        try:
            cms_write.edit_personal_info(info_id, info['title'], info['value'], who)      # back to how it was
        except Exception:
            pass
        return jsonify({'error': 'The vault could not be updated, so nothing was changed: ' + str(e)[:160]}), 400
    return jsonify({'ok': True})


@app.route('/api/personal-info/<int:info_id>/password', methods=['POST'])
@portal_or_manager
def personal_info_set_password(info_id):
    """A new password for a saved login (it changed, or the login had none): into the vault only."""
    import cms_db
    pw = (request.json or {}).get('password') or ''
    if not pw or len(pw) > 200:
        return jsonify({'error': 'Type the new password.'}), 400
    info = cms_db.personal_info(info_id)
    if not info:
        return jsonify({'error': 'That saved login is gone.'}), 404
    who = _who() or {}
    try:
        _vault_call('POST', '/api/cms/login-password', {'account_id': info['account_id'], 'ref': 'pi:%d' % info_id,
                    'password': pw, 'site': (info.get('title') if _pi_sites(info.get('title')) else _open_page() or info.get('title')) or '',
                    'agent': who.get('name')})
        try:                               # only now, so an older password is never tied to the website that is open
            info['title'] = _name_website(info)
        except Exception as e:
            print('[login] website not added to the name: ' + str(e)[:140])
    except Exception as e:
        _login_log('login_not_saved', info['account_id'], info_id, site=str(info.get('title') or '')[:80], open_page=_open_page(), why=str(e)[:160])
        return jsonify({'error': 'Not saved: ' + str(e)[:160]}), 400
    parts = _login_parts(info.get('value'))
    if parts and parts['method'] != 'password':      # it had no password until now: a normal login from here on
        try:
            import cms_write
            cms_write.edit_personal_info(info_id, info['title'], _login_note(parts['user'], parts['note']), who)
        except Exception as e:
            return jsonify({'error': 'The password is saved, but the login still says "%s". Press Edit and choose Password. (%s)'
                                     % (parts['with'], str(e)[:120])}), 400
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit (who, employee_id, action, table_name, row_id, before_json, after_json, committed)
                     VALUES (%s, %s, 'login_password_set', 'AccountPersonalInfo', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), info_id, json.dumps({'length': len(pw)})))
        conn.commit(); conn.close()
    except Exception as e:
        print('[login-pw] audit: ' + str(e)[:120])
    return jsonify({'ok': True})


# ------------------------------------------------------------- report a problem --
# "⚠ Report a problem" on every page: an agent picks what it is about, writes what
# happened, adds screenshots and says when. Admins see them all on "Problem Reports"
# (who, exact time, the page they were on) and mark them fixed. Screenshots stay in
# our own database (they can show customer details), and only admins can open them.
PR_CATEGORIES = ['Login / Sign in', 'Cards', 'Skin Block', 'Packaging form', 'Text messages', 'General']
_PR_READY = {'ok': False}


def _pr_tables():
    if _PR_READY['ok']:
        return
    conn = get_db(); c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS problem_reports (
        id SERIAL PRIMARY KEY, at TIMESTAMPTZ DEFAULT NOW(), who TEXT, employee_id INTEGER, category TEXT,
        text TEXT, happened TEXT, page TEXT, browser TEXT, status TEXT DEFAULT 'open',
        fixed_by TEXT, fixed_at TIMESTAMPTZ, admin_note TEXT)''')
    c.execute('''CREATE TABLE IF NOT EXISTS problem_report_files (
        id SERIAL PRIMARY KEY, report_id INTEGER, name TEXT, mime TEXT, data BYTEA)''')
    conn.commit(); conn.close()
    _PR_READY['ok'] = True


@app.route('/api/problem-reports', methods=['POST'])
@portal_or_manager
def problem_report_add():
    import base64 as _b64
    d = request.json or {}
    cat = d.get('category') if d.get('category') in PR_CATEGORIES else 'General'
    text = (d.get('text') or '').strip()[:4000]
    if len(text) < 5:
        return jsonify({'error': 'Write what happened (a few words at least).'}), 400
    files = []
    for f in (d.get('files') or [])[:6]:
        mime = str(f.get('mime') or '')
        if not mime.startswith('image/'):
            continue
        try:
            raw = _b64.b64decode(str(f.get('data') or '').split(',')[-1])
        except Exception:
            continue
        if len(raw) > 6 * 1024 * 1024:
            return jsonify({'error': 'A screenshot is too big (over 6 MB).'}), 400
        files.append((str(f.get('name') or 'screenshot.png')[:120], mime[:40], raw))
    who = _who() or {}
    try:
        _pr_tables()
        conn = get_db(); c = conn.cursor()
        c.execute('''INSERT INTO problem_reports (who, employee_id, category, text, happened, page, browser)
                     VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id''',
                  (who.get('name'), who.get('employee_id'), cat, text, str(d.get('happened') or 'just now')[:80],
                   str(d.get('page') or '')[:80], request.headers.get('User-Agent', '')[:200]))
        rid = c.fetchone()[0]
        for name, mime, raw in files:
            c.execute('INSERT INTO problem_report_files (report_id, name, mime, data) VALUES (%s,%s,%s,%s)',
                      (rid, name, mime, psycopg2.Binary(raw)))
        conn.commit(); conn.close()
    except Exception as e:
        return jsonify({'error': 'Could not send it: ' + str(e)[:160]}), 500
    return jsonify({'ok': True, 'id': rid})


@app.route('/api/problem-reports', methods=['GET'])
@portal_admin_only
def problem_report_list():
    st = request.args.get('status') or 'open'
    _pr_tables()
    conn = get_db(); c = conn.cursor()
    c.execute('''SELECT r.id, r.at, r.who, r.category, r.text, r.happened, r.page, r.browser, r.status, r.fixed_by,
                        r.fixed_at, r.admin_note,
                        COALESCE((SELECT json_agg(f.id ORDER BY f.id) FROM problem_report_files f WHERE f.report_id = r.id), '[]')
                 FROM problem_reports r WHERE (%s = 'all' OR r.status = %s) ORDER BY r.id DESC LIMIT 300''', (st, st))
    rows = c.fetchall()
    c.execute("SELECT COUNT(*) FROM problem_reports WHERE status = 'open'")
    n_open = c.fetchone()[0]
    conn.close()
    out = [{'id': r[0], 'at': r[1].isoformat() if r[1] else None, 'who': r[2], 'category': r[3], 'text': r[4],
            'happened': r[5], 'page': r[6], 'browser': r[7], 'status': r[8], 'fixed_by': r[9],
            'fixed_at': r[10].isoformat() if r[10] else None, 'note': r[11],
            'files': r[12] if isinstance(r[12], list) else json.loads(r[12] or '[]')} for r in rows]
    return jsonify({'reports': out, 'open': n_open, 'categories': PR_CATEGORIES})


@app.route('/api/problem-reports/file/<int:file_id>')
@portal_admin_only
def problem_report_file(file_id):
    _pr_tables()
    conn = get_db(); c = conn.cursor()
    c.execute('SELECT mime, data FROM problem_report_files WHERE id = %s', (file_id,))
    r = c.fetchone(); conn.close()
    if not r:
        return '', 404
    resp = make_response(bytes(r[1]))
    resp.headers['Content-Type'] = r[0] or 'image/png'
    resp.headers['Cache-Control'] = 'private, no-store'
    return resp


@app.route('/api/problem-reports/<int:rid>/status', methods=['POST'])
@portal_admin_only
def problem_report_status(rid):
    d = request.json or {}
    st = 'fixed' if d.get('status') == 'fixed' else 'open'
    who = _who() or {}
    _pr_tables()
    conn = get_db(); c = conn.cursor()
    c.execute('''UPDATE problem_reports SET status=%s, admin_note=COALESCE(%s, admin_note),
                 fixed_by=CASE WHEN %s='fixed' THEN %s ELSE NULL END, fixed_at=CASE WHEN %s='fixed' THEN NOW() ELSE NULL END
                 WHERE id=%s''', (st, (d.get('note') or None) and str(d.get('note'))[:1000], st, who.get('name'), st, rid))
    conn.commit(); conn.close()
    return jsonify({'ok': True})


# ------------------------------------------------------- SSN by phone, for the call only --
# "📞 SSN by phone": the customer says their Social Security number to the secure AI
# line. It is never saved — the vault holds it encrypted for 30 minutes so "🪪 Fill SSN"
# can type it into the website (behind dots), then wipes it. Nobody here sees it.
def _account_phones(account_id):
    """The customer's numbers (last 10 digits) — the phone server only moves an outgoing call to one of these."""
    try:
        import cms_db
        return cms_db.account_phone_tails(account_id)
    except Exception as e:
        print('[phone] numbers for %s: %s' % (account_id, str(e)[:120]))
        return []


def _my_extension():
    import cms_db
    who = _who() or {}
    try:
        conn = cms_db._connect(); cu = conn.cursor()
        cu.execute('SELECT TOP 1 LTRIM(RTRIM(Extension)) FROM Employee WHERE Id = %s', (int(who.get('employee_id') or 0),))
        row = cu.fetchone(); conn.close()
        return (row[0] or '') if row else ''
    except Exception as e:
        print('[ssn] extension lookup failed: ' + str(e)[:160])
        return ''


@app.route('/api/customers/<int:account_id>/ssn-by-phone', methods=['POST'])
@portal_manager_only
def customer_ssn_by_phone(account_id):
    who = _who() or {}
    ext = _my_extension()
    if not ext:
        return jsonify({'error': 'Your CMS profile has no phone extension, so your call cannot be found.'}), 400
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit (who, employee_id, action, table_name, row_id, before_json, after_json, committed)
                     VALUES (%s, %s, 'ssn_phone_request', 'Account', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), account_id, json.dumps({'extension': ext})))
        conn.commit(); conn.close()
    except Exception as e:
        return jsonify({'error': 'Could not record it, so nothing was started. ' + str(e)[:120]}), 500
    try:
        r = _vault_call('POST', '/api/cms/phone-pw-request', {'phones': _account_phones(account_id), 'account_id': account_id, 'kind': 'ssn', 'ref': 'ssn',
                        'site': 'Social Security number', 'agent': who.get('name'), 'extension': ext}, timeout=40)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    return jsonify({'request_id': r.get('request_id'), 'account_id': account_id})


@app.route('/api/customers/<int:account_id>/card-by-phone', methods=['POST'])
@portal_manager_only
def customer_card_by_phone(account_id):
    """💳 Add card by phone: the customer says the card to the secure AI line; it goes straight into the vault."""
    who = _who() or {}
    ext = _my_extension()
    if not ext:
        return jsonify({'error': 'Your CMS profile has no phone extension, so your call cannot be found.'}), 400
    try:
        _sc_audit('card_phone_request', account_id, {'extension': ext})
    except Exception as e:
        return jsonify({'error': 'Could not record it, so nothing was started. ' + str(e)[:120]}), 500
    try:
        r = _vault_call('POST', '/api/cms/phone-pw-request', {'phones': _account_phones(account_id), 'account_id': account_id, 'kind': 'card', 'ref': 'card',
                        'site': 'card', 'customer_name': ((request.json or {}).get('name') or '')[:80],
                        'agent': who.get('name'), 'extension': ext}, timeout=40)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    return jsonify({'request_id': r.get('request_id'), 'account_id': account_id})


@app.route('/api/customers/<int:account_id>/ssn', methods=['GET'])
@portal_or_manager
def customer_ssn_status(account_id):
    if not _is_mgr():                  # still being tested: managers and admins only
        return jsonify({'ready': False})
    try:
        return jsonify(_vault_call('GET', '/api/cms/ssn-status', params={'account_id': account_id}))
    except Exception as e:
        return jsonify({'ready': False, 'error': str(e)[:160]})


@app.route('/api/customers/<int:account_id>/ssn/fill', methods=['POST'])
@portal_manager_only
def customer_ssn_ticket(account_id):
    who = _who() or {}
    try:
        return jsonify(_vault_call('POST', '/api/cms/ssn-ticket', {'account_id': account_id, 'agent': who.get('name')}))
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/customers/<int:account_id>/ssn/erase', methods=['POST'])
@portal_or_manager
def customer_ssn_erase(account_id):
    try:
        return jsonify(_vault_call('POST', '/api/cms/ssn-erase', {'account_id': account_id, 'agent': (_who() or {}).get('name')}))
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/personal-info/<int:info_id>', methods=['DELETE'])
@portal_manager_only
def personal_info_delete(info_id):
    import cms_write, cms_db
    info = None
    try:
        info = cms_db.personal_info(info_id)
    except Exception:
        pass
    resp = _sms_call(cms_write.delete_personal_info, info_id, _who())
    if info and not isinstance(resp, tuple):   # deleted: its password in the vault goes too (if it had one)
        try:
            _vault_call('POST', '/api/cms/login-password/remove', {'account_id': info['account_id'], 'ref': 'pi:%d' % info_id,
                        'agent': (_who() or {}).get('name')})
        except Exception as e:
            print('[login-pw] remove: ' + str(e)[:120])
    return resp


@app.route('/api/credentials/<int:credential_id>', methods=['POST'])
@portal_or_manager
def credential_reveal(credential_id):
    """Shows a customer's stored login — and records who looked, first.

    Someone reading a customer's password is exactly the kind of thing an owner
    wants to be able to review afterwards, so the record is written BEFORE the
    value is handed over. If the logging fails, nothing is shown.
    """
    import cms_db, json
    who = _who()
    d = request.json or {}
    reason = (d.get('reason') or '').strip()[:200]
    action = 'copy_credential' if d.get('copied') else 'view_credential'
    try:
        info = cms_db.credential_fields(credential_id)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    try:
        shut = _show_locked(info.get('account_id'), 'cc:%d' % credential_id)
    except Exception as e:
        shut = 'The lock could not be checked: ' + str(e)[:160]
    if shut:
        return jsonify({'error': shut, 'locked': True}), 403
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit
                     (who, employee_id, action, table_name, row_id, before_json,
                      after_json, committed)
                     VALUES (%s, %s, %s, 'CustomerCredentials', %s, NULL, %s, TRUE)""",
                  (who.get('name'), who.get('employee_id'), action, credential_id,
                   json.dumps({'account_id': info.get('account_id'),
                               'title': info.get('title'),
                               'reason': reason,
                               'ip': request.headers.get('X-Forwarded-For', request.remote_addr)})))
        conn.commit(); conn.close()
    except Exception as e:
        # no record, no reveal
        return jsonify({'error': 'Could not record who is looking, so the login '
                                 'was not shown. ' + str(e)[:120]}), 500

    # Recorded. Now decide whether it deserves an alert — after logging and
    # before the value is returned, so a failure here can never stop somebody
    # seeing a login they are entitled to.
    try:
        verdict = check_credential_view(info.get('account_id'), info.get('title'), who)
        if isinstance(verdict, dict) and verdict.get('blocked'):
            # refused, locked, and the manager already told — the value never
            # leaves the server
            return jsonify({'error': verdict['message'], 'locked': verdict.get('locked'),
                            'blocked': True}), 403
    except Exception as e:
        print('[alert] credential check: ' + str(e)[:140])

    # The CMS keeps its own access record (PersonalInfoMetadata, which its
    # "who viewed personal info" report reads). Writing there too means both
    # systems show the same history instead of each holding half of it.
    try:
        if who.get('employee_id'):
            import cms_db
            conn2 = cms_db._connect(); cu2 = conn2.cursor()
            cu2.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
            cu2.execute("""INSERT INTO [PersonalInfoMetadata]
                           (PersonalInfoId, Created, AccessedBy, Reason, AccountWorkId)
                           VALUES (%s, GETDATE(), %s, %s,
                                   (SELECT TOP 1 Id FROM AccountWork
                                    WHERE EmployeeId = %s AND EndTime IS NULL
                                    ORDER BY StartTime DESC))""",
                        (credential_id, int(who['employee_id']),
                         (reason or 'Viewed in ProClick portal')[:800],
                         int(who['employee_id'])))
            conn2.commit(); conn2.close()
    except Exception as e:
        print('[credentials] could not write the CMS access record: ' + str(e)[:140])

    return jsonify({**info, 'logged_as': who.get('name')})


@app.route('/api/credential-access', methods=['GET'])
@portal_manager_only
def credential_access_log():
    """Who has looked at customer logins."""
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute("""SELECT at, who, employee_id, action, row_id, after_json
                 FROM cms_audit
                 WHERE action IN ('view_credential', 'copy_credential')
                 ORDER BY at DESC LIMIT 300""")
    rows = []
    import json as _json
    for r in c.fetchall():
        r = dict(r)
        try:
            extra = _json.loads(r.pop('after_json') or '{}')
        except Exception:
            extra = {}
        r['at'] = r['at'].isoformat() if r['at'] else None
        rows.append({**r, **extra})
    conn.close()
    return jsonify({'accesses': rows})


def _ci_cover_map():
    """Managers can force an entry covered or shown, whatever the guess says."""
    try:
        return {str(k): bool(v) for k, v in json.loads(_setting('company_info_cover', '') or '{}').items()}
    except Exception:
        return {}


@app.route('/api/company-info', methods=['GET'])
@portal_or_manager
def company_info_route():
    """Shared logins and reference details."""
    import cms_db
    try:
        out = cms_db.company_info()
        cover = _ci_cover_map()
        for i in out.get('items', []):
            if str(i['id']) in cover:
                i['sensitive'] = cover[str(i['id'])]
        out['can_edit'] = _ci_can_edit()
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


def _ci_can_edit():
    """Managers, admins and team leaders may add and change Info & Logins."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if p:
        return bool(p.get('m') or p.get('a') or _team_leader_agents(p.get('e')) is not None)
    user = get_token_user(get_request_token())
    return bool((user and user.get('role') in ('admin', 'manager')) or session.get('logged_in'))


@app.route('/api/company-info', methods=['POST'])
@app.route('/api/company-info/<int:item_id>', methods=['PUT'])
def company_info_save_route(item_id=None):
    """Add or change an entry — managers, admins and team leaders."""
    import cms_write
    if not _ci_can_edit():
        return jsonify({'ok': False, 'error': 'Only managers and team leaders can change this.'}), 403
    d = request.json or {}
    # a login or password is stored encrypted: what the manager chose with
    # "Keep covered", else what was chosen before, else the automatic guess
    import cms_db
    if 'covered' in d:
        secret = bool(d.get('covered'))
    elif item_id is not None and str(item_id) in _ci_cover_map():
        secret = _ci_cover_map()[str(item_id)]
    else:
        secret = cms_db._looks_secret(d.get('key'), d.get('value'))
    try:
        out = cms_write.company_info_save(item_id, d.get('key'), d.get('value'), _who(), secret=secret)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    if out.get('ok') and 'covered' in d and out.get('id'):
        cover = _ci_cover_map()
        cover[str(out['id'])] = bool(d.get('covered'))
        _put_setting('company_info_cover', json.dumps(cover))
    return jsonify(out), (200 if out.get('ok') else 400)


def _ci_secret(item_id, key, value):
    """Is this Info & Logins entry a login/password (so stored encrypted)?"""
    import cms_db
    cover = _ci_cover_map()
    if str(item_id) in cover:
        return cover[str(item_id)]
    return cms_db._looks_secret(key, value)


# ─── encrypted logins (vault.py) ───────────────────────────────────────────
@app.route('/api/vault/status', methods=['GET'])
@portal_admin_only
def vault_status():
    """Is the key set, and how much is encrypted in each place."""
    import vault, cms_write
    out = {'key_ok': vault.enabled(), 'problem': vault.key_problem(),
           'old_key_set': bool(vault._old_key()), 'last_sweep': _VAULT_LAST.get('v')}
    try:
        out['places'] = cms_write.vault_counts()
    except Exception as e:
        out['error'] = str(e)[:200]
    return jsonify(out)


@app.route('/api/vault/encrypt-now', methods=['POST'])
@portal_admin_only
def vault_encrypt_now():
    """Encrypt everything still plain, right now (the sweep also runs by
    itself every 10 minutes)."""
    import cms_write
    try:
        out = cms_write.vault_sweep(_ci_secret)
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:240]}), 500
    _VAULT_LAST['v'] = dict(out, at=datetime.utcnow().isoformat() + 'Z')
    _vault_audit('vault_encrypt_now', out)
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/vault/undo', methods=['POST'])
@portal_admin_only
def vault_undo():
    """Emergency only: put every value back to plain text. Needs the word
    DECRYPT, and stops the automatic sweep until the server restarts."""
    import cms_write
    if (request.json or {}).get('confirm') != 'DECRYPT':
        return jsonify({'ok': False, 'error': 'Send {"confirm": "DECRYPT"} to really do this.'}), 400
    _VAULT_LAST['paused'] = True
    try:
        out = cms_write.vault_sweep(_ci_secret, undo=True)
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:240]}), 500
    _vault_audit('vault_undo', out)
    return jsonify(out), (200 if out.get('ok') else 400)


_VAULT_LAST = {}
_VAULT_LOCK_KEY = 7461003


def _vault_audit(action, result):
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit (who, employee_id, action, table_name, row_id, before_json,
                                            after_json, committed)
                     VALUES (%s, %s, %s, 'vault', NULL, NULL, %s, TRUE)""",
                  ((_who() or {}).get('name'), (_who() or {}).get('employee_id'), action, json.dumps(result)))
        conn.commit(); conn.close()
    except Exception as e:
        print('[vault] audit: ' + str(e)[:120])


def _store_phone_live(cur, ast):
    """Every agent's live phone state from the phone system (ps_auths.ast_status,
    read every 20 s), with the time it was first seen in that state. The floor
    shows THIS — the phone system's own answer — not a guess from call records.
    Kept in app_settings 'phone_ast_live' as {ext: [state, since_iso_ny]}."""
    if not ast:
        return
    import cms_write
    now = cms_write._now_local().isoformat()
    cur.execute("SELECT value FROM app_settings WHERE key = 'phone_ast_live'")
    r = cur.fetchone()
    try:
        prev = json.loads(r[0]) if r else {}
    except Exception:
        prev = {}
    live = {}
    for ext, st in ast.items():
        p = prev.get(ext)
        live[ext] = [st, p[1] if (p and p[0] == st) else now]
    cur.execute("""INSERT INTO app_settings (key, value, updated_at) VALUES ('phone_ast_live', %s, NOW())
                   ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()""",
                (json.dumps(live),))


_PHONE_LIVE_CACHE = {'at': 0, 'data': {}, 'fresh': False}


def _phone_live():
    """The stored live phone states (cached 5 s per worker). Empty if stale."""
    import time as _t
    c = _PHONE_LIVE_CACHE
    if _t.time() - c['at'] < 5:
        return c['data'] if c['fresh'] else {}
    c['at'] = _t.time()
    try:
        cn = _pg_connect(); cu = cn.cursor()
        cu.execute("SELECT value, EXTRACT(EPOCH FROM (NOW() - updated_at)) FROM app_settings WHERE key = 'phone_ast_live'")
        r = cu.fetchone(); cn.close()
        c['data'] = json.loads(r[0]) if r else {}
        c['fresh'] = bool(r) and float(r[1] or 999) < 90
    except Exception:
        c['data'], c['fresh'] = {}, False
    return c['data'] if c['fresh'] else {}


_PHONE_SYNC_LOCK_KEY = 7461011


_PHONE_AVAIL_LOCK_KEY = 7461033


def _phone_availability_collector():
    """Keeps phone_status_snapshots filled — payroll's off-phone deduction reads
    it. Until Dec 21 2026 nothing filled it on a schedule, so pay runs silently
    deducted nothing. The phone system sends a row only when an agent's phone or
    CMS status CHANGES; we store every row. At start it catches up the last 35
    days, then every 10 minutes it re-reads the last 3 hours (repeats are ignored)."""
    import threading
    import phone_status as PS
    if not PS.configured():
        print('[phone-avail] PHONE_API_KEY not set - not collecting', flush=True)
        return

    def grab(a, b):
        conn = get_db()
        try:
            return PS.store(conn, PS.fetch(a.strftime('%Y-%m-%d %H:%M:%S'), b.strftime('%Y-%m-%d %H:%M:%S')))
        finally:
            conn.close()

    def loop():
        time.sleep(45)
        caught_up = False
        while True:
            try:
                lk = _pg_connect(); lk.autocommit = True; lc = lk.cursor()
                lc.execute('SELECT pg_try_advisory_lock(%s)', (_PHONE_AVAIL_LOCK_KEY,))
                if lc.fetchone()[0]:
                    try:
                        now = _local_now()
                        if not caught_up:
                            saved, day = 0, (now - timedelta(days=35)).replace(hour=0, minute=0, second=0, microsecond=0)
                            while day < now:
                                saved += grab(day, min(day + timedelta(days=1) - timedelta(seconds=1), now))
                                day += timedelta(days=1)
                            caught_up = True
                            print('[phone-avail] caught up 35 days: %d new rows' % saved, flush=True)
                        n = grab(now - timedelta(hours=3), now)
                        if n:
                            lc.execute("""INSERT INTO app_settings (key, value, updated_at) VALUES ('phone_avail_last', %s, NOW())
                                          ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()""",
                                       (json.dumps({'at': now.isoformat(), 'new_rows': n}),))
                    finally:
                        lc.execute('SELECT pg_advisory_unlock(%s)', (_PHONE_AVAIL_LOCK_KEY,))
                lk.close()
            except Exception as e:
                print('[phone-avail] failed: ' + str(e)[:160], flush=True)
            time.sleep(600)

    threading.Thread(target=loop, daemon=True, name='phone-avail').start()


def _phone_status_syncer():
    """Every 20 seconds one worker makes the phone system's agent status match
    the CMS (clock in/out, break, DND). Last result is kept in app_settings
    'phone_sync_last' and shown on /healthz."""
    import threading

    def loop():
        time.sleep(15)
        while True:
            try:
                lk = _pg_connect(); lk.autocommit = True; lc = lk.cursor()
                lc.execute('SELECT pg_try_advisory_lock(%s)', (_PHONE_SYNC_LOCK_KEY,))
                if lc.fetchone()[0]:
                    try:
                        import cms_write
                        try:
                            out = cms_write.phone_status_sync()
                        except Exception as ex:
                            out = {'ok': False, 'error': str(ex)[:200]}
                        out['at'] = datetime.utcnow().isoformat() + 'Z'
                        try:
                            lc.execute("SELECT value FROM app_settings WHERE key = 'worklink_last_id_v2'")
                            r1 = lc.fetchone()
                            wl = cms_write.link_work_to_calls(int(r1[0]) if r1 and r1[0] else None)
                            if wl.get('up_to') is not None:
                                lc.execute("""INSERT INTO app_settings (key, value, updated_at)
                                              VALUES ('worklink_last_id_v2', %s, NOW())
                                              ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()""",
                                           (str(wl['up_to']),))
                            out['worklink'] = wl
                        except Exception as e:
                            out['worklink'] = {'error': str(e)[:160]}
                        try:
                            _store_phone_live(lc, out.pop('ast', None) or {})
                        except Exception as e:
                            print('[phone-sync] live store: ' + str(e)[:120], flush=True)
                        if out.get('changed') or not out.get('ok'):
                            print('[phone-sync] %s' % json.dumps(out)[:600], flush=True)
                        lc.execute("""INSERT INTO app_settings (key, value, updated_at)
                                      VALUES ('phone_sync_last', %s, NOW())
                                      ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value,
                                                                      updated_at = NOW()""",
                                   (json.dumps({k: out.get(k) for k in
                                                ('ok', 'at', 'agents', 'on_phone', 'error', 'errors', 'summary', 'phones', 'orphans', 'worklink')}
                                               | {'changed': len(out.get('changed') or [])}),))
                    finally:
                        lc.execute('SELECT pg_advisory_unlock(%s)', (_PHONE_SYNC_LOCK_KEY,))
                lk.close()
            except Exception as e:
                print('[phone-sync] failed: ' + str(e)[:160], flush=True)
            time.sleep(20)

    threading.Thread(target=loop, daemon=True, name='phone-sync').start()


# ── Incoming texts from BulkVS (replaces the old CMS's ReceiveSMS) ───────
# BulkVS posts every incoming text to the URL of a webhook profile (WebHook1,
# WebHook2). Point those profiles at
#     https://cms.myhellodesk.com/api/bulkvs/inbound/<BULKVS_INBOUND_SECRET>
# Same rows the old CMS wrote in SMSLog: matched to the account whose smsNumber
# is the number texted (last 10 digits), InOut 'In', unread. A picture message
# gets one row per picture (as before) — but the text is kept on the first row
# instead of being thrown away. A repeat of the same text within 2 minutes
# (BulkVS retrying) is not saved twice.
def _keep_inbound_media(url):
    """Download a picture BulkVS sent and serve it from /media/ ourselves."""
    import urllib.request, mimetypes
    try:
        hdrs = {'User-Agent': 'ProClick-CMS'}
        data, ctype = None, ''
        for auth in (None, (os.getenv('BULKVS_AUTH') or '').strip()):
            h = dict(hdrs)
            if auth:
                h['Authorization'] = auth if auth.startswith('Basic ') else 'Basic ' + auth
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=10) as r:
                    data = r.read(5 * 1048576)
                    ctype = (r.headers.get('Content-Type') or '').split(';')[0].strip().lower()
                if data:
                    break
            except Exception:
                data = None
        if not data:
            return url
        ext = MEDIA_TYPES.get(ctype) or mimetypes.guess_extension(ctype or '') or \
            os.path.splitext(url.split('?')[0])[1][:6] or '.bin'
        name = secrets.token_urlsafe(16) + ext
        with open(os.path.join(MEDIA_DIR, name), 'wb') as fh:
            fh.write(data)
        base = (os.getenv('PUBLIC_BASE_URL') or 'https://cms.myhellodesk.com').rstrip('/')
        return base + '/media/' + name
    except Exception as e:
        print('[sms-in] picture not copied: ' + str(e)[:120], flush=True)
        return url


@app.route('/api/bulkvs/inbound/<secret>', methods=['POST'])
def bulkvs_inbound(secret):
    import hmac, cms_db
    from urllib.parse import unquote_plus
    want = (os.getenv('BULKVS_INBOUND_SECRET') or '').strip()
    if not want or not hmac.compare_digest(secret, want):
        return jsonify({'error': 'not found'}), 404
    d = request.get_json(silent=True) or request.form.to_dict() or {}
    # a delivery notice for a text WE sent — never saved as a customer's text
    import cms_write
    try:
        is_receipt = bool(cms_write.receipt_from(d))
    except Exception:
        is_receipt = False
    if is_receipt:
        try:
            rc = cms_write.record_receipt(d)
            print('[sms-dlr] ref=%s %s %s' % (rc.get('ref'), rc.get('status'), rc.get('detail')), flush=True)
            return jsonify({'ok': True, 'receipt': True})
        except Exception as e:
            print('[sms-dlr] not saved: %s · %s' % (str(e)[:160], json.dumps(d, default=str)[:300]), flush=True)
            return jsonify({'error': 'receipt not saved'}), 500     # BulkVS tries again; never saved as a text
    to = d.get('To') or d.get('to') or ''
    if isinstance(to, list):
        to = to[0] if to else ''
    to10 = ''.join(ch for ch in str(to) if ch.isdigit())[-10:]
    frm10 = ''.join(ch for ch in str(d.get('From') or d.get('from') or '') if ch.isdigit())[-10:]
    msg = d.get('Message') or d.get('message') or ''
    try:
        msg = unquote_plus(str(msg))
    except Exception:
        msg = str(msg)
    media = d.get('MediaURLs') or d.get('MediaUrls') or []
    if isinstance(media, str):
        media = [media] if media else []
    media = [str(u) for u in media if u][:10]
    # The old CMS showed customers' pictures as thumbnails; BulkVS's own links
    # don't open in a browser for long. Keep our own copy, like outgoing
    # pictures, and store that link (the original if copying fails).
    media = [_keep_inbound_media(u) for u in media]
    # Codes from Amazon, Microsoft, Walmart… come from SHORT codes (5-6 digits),
    # not 10-digit numbers — they must be kept too (Nov 24 2026: OTPs were
    # being dropped). Only the number texted (To) has to be a full number.
    if not frm10:
        frm10 = str(d.get('From') or d.get('from') or '').strip()[:20]
    if len(to10) < 10 or len(frm10) < 3:
        print('[sms-in] ignored, missing numbers: %s' % json.dumps(d)[:300], flush=True)
        return jsonify({'ok': True, 'ignored': True})
    conn = cms_db._connect()
    try:
        cu = conn.cursor()
        cu.execute("""SELECT TOP 1 Id FROM [Account]
                      WHERE ISNULL(Deleted,0) = 0 AND smsNumber IS NOT NULL
                        AND RIGHT(REPLACE(REPLACE(REPLACE(REPLACE(smsNumber,'-',''),' ',''),'(',''),')',''),10) = %s
                      ORDER BY Id DESC""", (to10,))
        r = cu.fetchone()
        account_id = int(r[0]) if r else None
        cu.execute("""SELECT COUNT(*) FROM [SMSLog]
                      WHERE InOut = 'In' AND AccountSMSNumber = %s AND ContactNumber = %s
                        AND ISNULL(message,'') = %s AND smsDate >= DATEADD(minute, -2, GETDATE())""",
                   (to10, frm10, msg if not media else (msg or '')))
        if cu.fetchone()[0]:
            conn.close()
            return jsonify({'ok': True, 'duplicate': True})
        cu.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        rows = media or [None]
        for i, u in enumerate(rows):
            cu.execute("""INSERT INTO [SMSLog]
                           (AccountId, AccountSMSNumber, ContactNumber, InOut,
                            message, smsDate, smsNotRead, MediaURL)
                           VALUES (%s, %s, %s, 'In', %s, GETDATE(), 1, %s)""",
                       (account_id, to10, frm10, msg if i == 0 else '', u))
        conn.commit()
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        print('[sms-in] save failed: ' + str(e)[:200], flush=True)
        return jsonify({'error': 'save failed'}), 500   # BulkVS will retry
    finally:
        try:
            conn.close()
        except Exception:
            pass
    print('[sms-in] %s -> %s account=%s media=%d' % (frm10[-4:], to10, account_id, len(media)), flush=True)
    return jsonify({'ok': True, 'account': account_id})


# ── The phone system's call reports (replaces the old CMS's PhoneSystem API) ─
# The phone server's cms_lib.php CMSAPI() POSTs to <apiUrl>PhoneSystem/<Action>
# with the fields both in the query string and form-encoded, and only looks at
# the HTTP status. apiUrl lives in /etc/asterisk/proclick/agi/config.json.new
# (was https://proclick.azurewebsites.net/api/). Only these five are used
# (cms_api_log, Nov 24 2026): StartCall, PickedUpCall, UpdateCall,
# UpdateQueueCall, EndCall. Allowed callers: PHONE_REPORT_IPS (comma list;
# defaults to the phone servers and the panel).
_PHONE_REPORT_IPS_DEFAULT = '51.222.139.149,165.22.150.97,51.222.84.115'


@app.route('/api/PhoneSystem/<action>', methods=['POST', 'GET'])
def phone_system_report(action):
    import phone_api
    allowed = [x.strip() for x in (os.getenv('PHONE_REPORT_IPS') or _PHONE_REPORT_IPS_DEFAULT).split(',') if x.strip()]
    ip = (request.headers.get('X-Forwarded-For') or request.remote_addr or '').split(',')[0].strip()
    if ip.count(':') == 1:
        ip = ip.rsplit(':', 1)[0]
    if allowed != ['*'] and ip not in allowed:
        return jsonify({'error': 'not allowed'}), 403
    fn = phone_api.ACTIONS.get((action or '').lower())
    if not fn:
        return jsonify({'error': 'unknown action'}), 404
    d = {}
    d.update(request.args.to_dict())
    d.update(request.form.to_dict())
    js = request.get_json(silent=True)
    if isinstance(js, dict):
        d.update({k: v for k, v in js.items() if not isinstance(v, (dict, list))})
    try:
        body, code = fn(d)
    except Exception as e:
        print('[phone-api] %s failed: %s' % (action, str(e)[:200]), flush=True)
        body, code = None, 500
    try:
        _PHONE_REPORTS[action.lower()] = _PHONE_REPORTS.get(action.lower(), 0) + 1
        _PHONE_REPORTS['last_at'] = datetime.utcnow().isoformat() + 'Z'
        if code >= 400:
            _PHONE_REPORTS['errors'] = _PHONE_REPORTS.get('errors', 0) + 1
    except Exception:
        pass
    if body is None:
        return ('', code) if code != 200 else ('', 200)
    return jsonify(body), code


_PHONE_REPORTS = {}


def _vault_sweeper():
    """Every 10 minutes one worker encrypts whatever is still plain — the old
    CMS keeps saving new logins in plain text, so this catches them."""
    import threading

    def loop():
        time.sleep(120)
        while True:
            try:
                import vault, cms_write
                if vault.enabled() and not _VAULT_LAST.get('paused'):
                    lk = _pg_connect(); lk.autocommit = True; lc = lk.cursor()
                    lc.execute('SELECT pg_try_advisory_lock(%s)', (_VAULT_LOCK_KEY,))
                    if lc.fetchone()[0]:
                        try:
                            out = cms_write.vault_sweep(_ci_secret)
                            _VAULT_LAST['v'] = dict(out, at=datetime.utcnow().isoformat() + 'Z')
                            if out.get('encrypted') or out.get('rekeyed') or out.get('too_long'):
                                print('[vault] sweep: %s' % out, flush=True)
                        finally:
                            lc.execute('SELECT pg_advisory_unlock(%s)', (_VAULT_LOCK_KEY,))
                    lk.close()
            except Exception as e:
                print('[vault] sweep failed: ' + str(e)[:160], flush=True)
            time.sleep(600)

    threading.Thread(target=loop, daemon=True, name='vault-sweep').start()


# ── Phone numbers the OWNER added by phone (main number, press 7) ────────────
# The list itself lives in the vault, where agents cannot change it. Once a minute one worker links new
# numbers to the account (so those callers are recognized), or unlinks removed ones.
_OWNER_NUMBERS_LOCK = 7461021


def _owner_numbers_pass():
    import cms_db
    changes = _vault_call('GET', '/api/cms/owner-numbers').get('changes') or []
    for c in changes:
        act, phone, main = c['act'], c['phone'], c['account']
        ids = [] if act == 'none' else cms_db.owner_number(main, phone, act == 'add')
        if ids:
            import phone_watch
            phone_watch.owner(get_db, ids, phone, act == 'add')
        note = {'add': 'linked to #' + ', #'.join(map(str, ids)) if ids else 'no account has this main number',
                'remove': 'unlinked', 'none': 'added again since'}[act]
        _vault_call('POST', '/api/cms/owner-numbers/done', {'id': c['id'], 'act': act, 'note': note})
        print('[owner-numbers] %s ..%s on ..%s: %s' % (act, phone[-4:], main[-4:], note), flush=True)
    return len(changes)


def _owner_numbers_loop():
    import threading

    def loop():
        time.sleep(60)
        while True:
            mine = False
            try:
                if all(_vault_cfg()):
                    lk = _pg_connect(); lk.autocommit = True
                    try:
                        lc = lk.cursor()
                        lc.execute('SELECT pg_try_advisory_lock(%s)', (_OWNER_NUMBERS_LOCK,))
                        mine = bool(lc.fetchone()[0])
                        if mine:
                            try:
                                _owner_numbers_pass()
                                time.sleep(50)      # the other workers skip this minute
                            finally:
                                lc.execute('SELECT pg_advisory_unlock(%s)', (_OWNER_NUMBERS_LOCK,))
                    finally:
                        lk.close()
            except Exception as e:
                print('[owner-numbers] ' + str(e)[:160], flush=True)
            time.sleep(10 if mine else 55)

    threading.Thread(target=loop, daemon=True, name='owner-numbers').start()


# ── Phone Check: WATCHING ONLY — which calls would have saved logins and cards locked (phone_watch.py) ──
_PHONE_WATCH_LOCK = 7461022


def _open_cms_long():
    """Its own connection: the first count reads 2 years, which the 12-second page connections cannot."""
    import cms_db, pymssql
    return pymssql.connect(server=cms_db.HOST, port=str(cms_db.PORT), database=cms_db.NAME, user=cms_db.USER,
                           password=cms_db.PASSWORD, login_timeout=20, timeout=120)


def _phone_watch_loop():
    import threading

    def loop():
        time.sleep(90)
        while True:
            try:
                import phone_watch, cms_db
                if cms_db.configured():
                    lk = _pg_connect(); lk.autocommit = True
                    try:
                        lc = lk.cursor()
                        lc.execute('SELECT pg_try_advisory_lock(%s)', (_PHONE_WATCH_LOCK,))
                        if lc.fetchone()[0]:
                            try:
                                phone_watch.turn(_open_cms_long, get_db)
                            finally:
                                lc.execute('SELECT pg_advisory_unlock(%s)', (_PHONE_WATCH_LOCK,))
                    finally:
                        lk.close()
            except Exception as e:
                print('[phone-watch] ' + str(e)[:160], flush=True)
            time.sleep(600)

    threading.Thread(target=loop, daemon=True, name='phone-watch').start()


@app.route('/api/phone-watch', methods=['GET'])
@portal_admin_only
def phone_watch_report():
    import phone_watch
    try:
        return jsonify(phone_watch.report(get_db, max(1, min(60, int(request.args.get('days') or 14)))))
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/packages', methods=['GET'])
@portal_or_manager
def packages_route():
    """The refill packages customers can buy."""
    import cms_db
    try:
        return jsonify(cms_db.packages())
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/employees/<int:employee_id>/qa', methods=['POST'])
@portal_manager_only
def employee_set_qa(employee_id):
    """Mark someone as a QA reviewer, or stop.

    This is the QA flag on their CMS employee record — the same one the CMS
    itself reads — so the two systems agree about who reviews calls. Only that
    flag is writable; nothing else about an employee can be changed here.
    """
    import cms_write
    d = request.json or {}
    is_qa = bool(d.get('qa'))
    try:
        out = cms_write.update('Employee', employee_id, {'QA': is_qa}, _who(),
                               dry_run=False)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not change the QA flag.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/teams', methods=['GET'])
@portal_manager_only
def teams_route():
    """Who leads which team, and who has no leader yet."""
    import cms_db
    try:
        agents = cms_db.agent_list(include_left=False)['agents']
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'leaders': []}), 400

    leaders, members = set(), {}
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('SELECT employee_id FROM team_leaders')
        leaders = {int(r[0]) for r in c.fetchall()}
        c.execute('SELECT agent_employee_id, leader_employee_id FROM team_members')
        members = {int(a): int(l) for a, l in c.fetchall()}
        conn.close()
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'leaders': []}), 400

    by_id = {int(a['id']): a for a in agents}
    out_leaders = []
    for lid in sorted(leaders):
        person = by_id.get(lid)
        team = [by_id[a] for a, l in members.items() if l == lid and a in by_id]
        out_leaders.append({
            'id': lid,
            'name': (person or {}).get('name') or '(no longer here)',
            'extension': (person or {}).get('extension'),
            'still_here': person is not None,
            'team': sorted([{'id': t['id'], 'name': t['name'], 'extension': t['extension']}
                            for t in team], key=lambda x: x['name']),
        })
    out_leaders.sort(key=lambda x: (-len(x['team']), x['name']))

    unassigned = [{'id': a['id'], 'name': a['name'], 'extension': a['extension']}
                  for a in agents
                  if int(a['id']) not in members and int(a['id']) not in leaders]
    return jsonify({
        'leaders': out_leaders,
        'unassigned': sorted(unassigned, key=lambda x: x['name']),
        'all_agents': sorted([{'id': a['id'], 'name': a['name'],
                               'extension': a['extension'],
                               'leader_id': members.get(int(a['id'])),
                               'is_leader': int(a['id']) in leaders}
                              for a in agents], key=lambda x: x['name']),
        'note': ('A team leader is the agent\'s own manager — one each. QA reviewers are '
                 'assigned separately and deliberately cover people outside their team.'),
    })


@app.route('/api/team-leaders/<int:employee_id>', methods=['POST', 'DELETE'])
@portal_manager_only
def set_team_leader(employee_id):
    """Make somebody a team leader, or stop them being one."""
    who = (_who() or {}).get('name')
    try:
        conn = get_db(); c = conn.cursor()
        if request.method == 'POST':
            c.execute("""INSERT INTO team_leaders (employee_id, added_by)
                         VALUES (%s, %s) ON CONFLICT (employee_id) DO NOTHING""",
                      (employee_id, who))
            message = 'They are now a team leader.'
        else:
            c.execute('SELECT COUNT(*) FROM team_members WHERE leader_employee_id = %s',
                      (employee_id,))
            had = int((c.fetchone() or [0])[0] or 0)
            # their agents are freed rather than left pointing at nobody
            c.execute('DELETE FROM team_members WHERE leader_employee_id = %s', (employee_id,))
            c.execute('DELETE FROM team_leaders WHERE employee_id = %s', (employee_id,))
            message = ('They are no longer a team leader'
                       + ('; their %d agents now have none.' % had if had else '.'))
        conn.commit(); conn.close()
        return jsonify({'ok': True, 'meaning': message})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:200]}), 400


@app.route('/api/teams/<int:agent_id>', methods=['POST'])
@portal_manager_only
def set_agent_team(agent_id):
    """Put an agent on a leader's team, or take them off one."""
    leader = (request.json or {}).get('leader_id')
    who = (_who() or {}).get('name')
    try:
        conn = get_db(); c = conn.cursor()
        if leader in (None, '', 0, '0'):
            c.execute('DELETE FROM team_members WHERE agent_employee_id = %s', (agent_id,))
            message = 'That agent is no longer on a team.'
        else:
            leader = int(leader)
            if leader == agent_id:
                conn.close()
                return jsonify({'ok': False,
                                'error': 'Somebody cannot lead their own team.'}), 400
            c.execute('SELECT 1 FROM team_leaders WHERE employee_id = %s', (leader,))
            if not c.fetchone():
                conn.close()
                return jsonify({'ok': False,
                                'error': 'That person is not a team leader yet.'}), 400
            # one leader per agent — a second assignment replaces the first
            c.execute("""INSERT INTO team_members
                         (agent_employee_id, leader_employee_id, assigned_by, assigned_at)
                         VALUES (%s, %s, %s, NOW())
                         ON CONFLICT (agent_employee_id) DO UPDATE
                         SET leader_employee_id = EXCLUDED.leader_employee_id,
                             assigned_by = EXCLUDED.assigned_by, assigned_at = NOW()""",
                      (agent_id, leader, who))
            message = 'Team updated.'
        conn.commit(); conn.close()
        return jsonify({'ok': True, 'meaning': message})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:200]}), 400


MIN_SAMPLE_SECONDS = 120        # a one-minute call is not a call worth reviewing
PER_AGENT_PER_MONTH = 2


@app.route('/api/review-sample', methods=['GET'])
@portal_or_manager
def review_sample():
    """This month's review list — two calls per agent, drawn at random.

    Drawn from calls of real length, so a thirty-second wrong number cannot be
    somebody's monthly review. Held in a table rather than picked fresh each
    time, so the list does not change under a reviewer halfway through, and so
    nobody can quietly choose their own easiest calls.
    """
    period = (request.args.get('period') or datetime.now().strftime('%Y-%m'))
    try:
        conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute("""SELECT s.*, c.overall_score, c.status, c.call_duration_seconds,
                            c.created_at AS call_at, c.recording_url
                     FROM review_sample s
                     LEFT JOIN calls c ON c.call_id = s.call_id
                     WHERE s.period = %s
                     ORDER BY s.agent_name, s.picked_at""", (period,))
        rows = [dict(r) for r in c.fetchall()]
        conn.close()
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'calls': []}), 400

    done = len([r for r in rows if r.get('reviewed_at')])
    agents = sorted({r['agent_name'] for r in rows})
    return jsonify({
        'period': period, 'calls': rows, 'count': len(rows),
        'reviewed': done, 'still_to_do': len(rows) - done,
        'agents_covered': len(agents),
        'per_agent': PER_AGENT_PER_MONTH,
    })


@app.route('/api/review-sample/draw', methods=['POST'])
@portal_manager_only
def draw_review_sample():
    """Pick this month's calls. Safe to press twice — it only tops up what is
    missing, so an agent who has already been drawn keeps their calls."""
    period = ((request.json or {}).get('period')
              or datetime.now().strftime('%Y-%m'))
    try:
        start = datetime.strptime(period + '-01', '%Y-%m-%d')
    except Exception:
        return jsonify({'ok': False, 'error': 'Give a month like 2026-09.'}), 400
    finish = (start.replace(day=28) + timedelta(days=5)).replace(day=1)

    try:
        conn = get_db(); c = conn.cursor()
        # who already has calls drawn for this month
        c.execute("""SELECT agent_name, COUNT(*) FROM review_sample
                     WHERE period = %s GROUP BY agent_name""", (period,))
        have = {r[0]: int(r[1]) for r in c.fetchall()}

        # every agent with real calls in the period
        c.execute("""SELECT DISTINCT agent_name FROM calls
                     WHERE created_at >= %s AND created_at < %s
                       AND agent_name IS NOT NULL AND agent_name <> ''
                       AND COALESCE(call_duration_seconds, 0) >= %s""",
                  (start, finish, MIN_SAMPLE_SECONDS))
        agents = [r[0] for r in c.fetchall()]

        picked = 0
        for agent in agents:
            need = PER_AGENT_PER_MONTH - have.get(agent, 0)
            if need <= 0:
                continue
            # random, but only from calls long enough to be worth reviewing
            c.execute("""SELECT call_id FROM calls
                         WHERE agent_name = %s
                           AND created_at >= %s AND created_at < %s
                           AND COALESCE(call_duration_seconds, 0) >= %s
                           AND call_id NOT IN (SELECT call_id FROM review_sample
                                               WHERE period = %s)
                         ORDER BY RANDOM() LIMIT %s""",
                      (agent, start, finish, MIN_SAMPLE_SECONDS, period, need))
            for (call_id,) in c.fetchall():
                c.execute("""INSERT INTO review_sample (period, agent_name, call_id)
                             VALUES (%s, %s, %s) ON CONFLICT DO NOTHING""",
                          (period, agent, call_id))
                picked += 1
        conn.commit(); conn.close()
        return jsonify({'ok': True, 'period': period, 'added': picked,
                        'agents': len(agents),
                        'meaning': ('Picked %d call%s across %d agents for %s.'
                                    % (picked, '' if picked == 1 else 's',
                                       len(agents), period))
                                   if picked else
                                   ('Everyone already has their %d calls for %s.'
                                    % (PER_AGENT_PER_MONTH, period))})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:220]}), 400


@app.route('/api/review-sample/<path:call_id>/done', methods=['POST'])
@portal_or_manager
def review_sample_done(call_id):
    """Mark a sampled call as reviewed."""
    who = (_who() or {}).get('name')
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""UPDATE review_sample SET reviewed_at = NOW(), reviewed_by = %s
                     WHERE call_id = %s AND reviewed_at IS NULL""", (who, call_id))
        conn.commit(); conn.close()
        return jsonify({'ok': True})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:200]}), 400


# ===================== manual reviews for team leaders =====================
# Nov 17 2026: nothing is scored by the AI on its own any more. A team leader
# (or QA reviewer) sees the calls of the agents assigned to them, picks one,
# presses "Send to AI", then goes through the AI's result and marks it
# reviewed. Managers set how many calls per agent must be reviewed each week
# or month. The switch back to automatic scoring is in the same settings, for
# when the AI is trusted.
_REVIEW_DEFAULTS = {'per_agent': 2, 'period': 'month', 'min_seconds': 120, 'scoring': 'manual'}
_REVIEW_SETTINGS_CACHE = {'at': 0, 'v': None}


def _review_settings(fresh=False):
    if not fresh and _REVIEW_SETTINGS_CACHE['v'] and time.time() - _REVIEW_SETTINGS_CACHE['at'] < 30:
        return dict(_REVIEW_SETTINGS_CACHE['v'])
    v = dict(_REVIEW_DEFAULTS)
    try:
        raw = _setting('review_settings', '')
        if raw:
            v.update({k: x for k, x in json.loads(raw).items() if k in _REVIEW_DEFAULTS})
    except Exception:
        pass
    _REVIEW_SETTINGS_CACHE.update(at=time.time(), v=v)
    return dict(v)


def _auto_scoring_on():
    """Only when a manager has switched scoring back to automatic."""
    return _review_settings().get('scoring') == 'auto'


def _review_period(which=None, kind=None):
    """(label, start, end) in New York time. which: None for the current one,
    'YYYY-MM' for a month or 'YYYY-Www' for a week."""
    kind = kind or _review_settings().get('period') or 'month'
    now = _ny_now()
    w = (which or '').strip()
    if re.match(r'^\d{4}-W\d{2}$', w):
        start = datetime.strptime(w + '-1', '%G-W%V-%u')
        return w, start, start + timedelta(days=7)
    if re.match(r'^\d{4}-\d{2}$', w):
        start = datetime.strptime(w + '-01', '%Y-%m-%d')
        return w, start, (start.replace(day=28) + timedelta(days=5)).replace(day=1)
    if kind == 'week':
        start = (now - timedelta(days=now.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
        return start.strftime('%G-W%V'), start, start + timedelta(days=7)
    start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return start.strftime('%Y-%m'), start, (start.replace(day=28) + timedelta(days=5)).replace(day=1)


def _review_viewer():
    """Who is asking and which agents are theirs. None = not allowed.
    {'all': True} for managers and admins."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if p:
        if p.get('m') or p.get('a'):
            return {'all': True, 'employee_id': p.get('e'), 'name': p.get('n'), 'manager': True}
        ids = set()
        try:
            conn = get_db(); c = conn.cursor()
            if p.get('e'):
                c.execute('SELECT agent_employee_id FROM team_members WHERE leader_employee_id = %s', (int(p['e']),))
                ids |= {int(r[0]) for r in c.fetchall()}
                c.execute('SELECT agent_employee_id FROM qa_assignments WHERE reviewer_employee_id = %s', (int(p['e']),))
                ids |= {int(r[0]) for r in c.fetchall()}
            conn.close()
        except Exception as e:
            print('[reviews] could not read assignments: ' + str(e)[:120])
        if not ids and not p.get('q') and _team_leader_agents(p.get('e')) is None:
            return None
        return {'all': False, 'ids': ids, 'employee_id': p.get('e'), 'name': p.get('n'), 'manager': False}
    user = get_token_user(get_request_token())
    if user and user.get('role') in ('admin', 'manager'):
        return {'all': True, 'employee_id': None, 'name': user.get('full_name') or user.get('username'),
                'manager': True}
    return None


def _review_agents(viewer, leader=None):
    """[{id, name, extension}] the viewer reviews (a manager may pick a leader)."""
    import cms_db
    people = [a for a in cms_db.agent_list()['agents'] if a.get('extension')]
    if viewer.get('all'):
        if leader:
            conn = get_db(); c = conn.cursor()
            c.execute('SELECT agent_employee_id FROM team_members WHERE leader_employee_id = %s', (int(leader),))
            ids = {int(r[0]) for r in c.fetchall()}
            c.execute('SELECT agent_employee_id FROM qa_assignments WHERE reviewer_employee_id = %s', (int(leader),))
            ids |= {int(r[0]) for r in c.fetchall()}
            conn.close()
            return [a for a in people if a['id'] in ids]
        return people
    return [a for a in people if a['id'] in viewer['ids']]


_NY_CREATED = "((calls.created_at AT TIME ZONE current_setting('TimeZone')) AT TIME ZONE 'America/New_York')"


def _review_call_row(r):
    st = (r.get('status') or '').strip()
    scored = bool(r.get('overall_score')) and st not in ('Processing', 'Failed', 'Paused',
                                                          'Not scored', 'Waiting for notes')
    return {
        'call_id': r['call_id'], 'at': (r['created_ny'].isoformat() if r.get('created_ny') else None),
        'seconds': int(r.get('call_duration_seconds') or 0), 'account': r.get('account_name'),
        'caller': r.get('caller_id'), 'status': st,
        'state': ('scored' if scored else 'scoring' if st == 'Processing'
                  else 'failed' if st == 'Failed' else 'new'),
        'score': (int(r['overall_score']) if scored else None),
        'error': (r.get('error_message') or '')[:200] if st == 'Failed' else None,
        'sent_at': (r['picked_at'].isoformat() if r.get('picked_at') else None),
        'sent_by': r.get('sent_by'),
        'reviewed_at': (r['reviewed_at'].isoformat() if r.get('reviewed_at') else None),
        'reviewed_by': r.get('reviewed_by'), 'note': r.get('note'),
    }


@app.route('/api/reviews', methods=['GET'])
def reviews_mine():
    """The review page: each of my agents, how many of their calls I have
    reviewed this period against the target, and their recent calls."""
    viewer = _review_viewer()
    if not viewer:
        return jsonify({'error': 'For team leaders, QA reviewers and managers.'}), 403
    st = _review_settings()
    label, start, end = _review_period(request.args.get('period'))
    try:
        leader = int(request.args.get('leader')) if request.args.get('leader') else None
    except ValueError:
        leader = None
    try:
        agents = _review_agents(viewer, leader if viewer.get('all') else None)
    except Exception as e:
        return jsonify({'error': 'Could not read the agent list from the CMS: ' + str(e)[:160]}), 400
    exts = [a['extension'] for a in agents]
    names = [a['name'] for a in agents]
    by_ext = {a['extension']: a for a in agents}
    by_name = {a['name'].lower(): a for a in agents}
    per_agent_calls = int(request.args.get('calls') or 12)
    out_agents = {a['id']: dict(a, calls=[], reviewed=0, sent=0) for a in agents}
    if agents:
        conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
        # what has been sent to the AI or reviewed this period, whatever its date
        c.execute("""SELECT s.call_id, s.picked_at, s.sent_by, s.reviewed_at, s.reviewed_by, s.note,
                            calls.agent_extension, calls.agent_name, calls.status, calls.overall_score,
                            calls.call_duration_seconds, calls.account_name, calls.caller_id,
                            calls.error_message, """ + _NY_CREATED + """ AS created_ny
                     FROM review_sample s JOIN calls ON calls.call_id = s.call_id
                     WHERE s.period = %s""", (label,))
        sent_rows = [dict(r) for r in c.fetchall()]
        # the latest calls of each agent, long enough to be worth a review
        c.execute("""SELECT * FROM (
                       SELECT calls.call_id, calls.agent_extension, calls.agent_name, calls.status,
                              calls.overall_score, calls.call_duration_seconds, calls.account_name,
                              calls.caller_id, calls.error_message, """ + _NY_CREATED + """ AS created_ny,
                              ROW_NUMBER() OVER (PARTITION BY COALESCE(NULLIF(TRIM(calls.agent_extension), ''),
                                                                       TRIM(calls.agent_name))
                                                 ORDER BY calls.created_at DESC) AS n
                       FROM calls
                       WHERE (TRIM(calls.agent_extension) = ANY(%s) OR TRIM(calls.agent_name) = ANY(%s))
                         AND COALESCE(calls.call_duration_seconds, 0) >= %s
                         AND """ + _NY_CREATED + """ >= %s AND """ + _NY_CREATED + """ < %s
                     ) x WHERE n <= %s""",
                  (exts, names, int(st.get('min_seconds') or 0), start, end, per_agent_calls))
        recent = [dict(r) for r in c.fetchall()]
        conn.close()

        def owner(r):
            return by_ext.get((r.get('agent_extension') or '').strip()) or \
                   by_name.get((r.get('agent_name') or '').strip().lower())

        sent_ids = set()
        for r in sent_rows:
            a = owner(r)
            if not a:
                continue
            sent_ids.add(r['call_id'])
            row = _review_call_row(r)
            oa = out_agents[a['id']]
            oa['calls'].append(row)
            oa['sent'] += 1
            if row['reviewed_at']:
                oa['reviewed'] += 1
        for r in recent:
            a = owner(r)
            if not a or r['call_id'] in sent_ids:
                continue
            out_agents[a['id']]['calls'].append(_review_call_row(r))
    target = int(st.get('per_agent') or 0)
    result = []
    for a in out_agents.values():
        a['calls'].sort(key=lambda x: x['at'] or '', reverse=True)
        a['target'] = target
        a['left'] = max(0, target - a['reviewed'])
        result.append(a)
    # who still needs reviews first, then by name
    result.sort(key=lambda a: (a['left'] == 0, a['name'].lower()))
    leaders = []
    if viewer.get('all'):
        try:
            import cms_db
            people = {x['id']: x['name'] for x in cms_db.agent_list()['agents']}
            conn = get_db(); c = conn.cursor()
            c.execute("""SELECT employee_id FROM team_leaders
                         UNION SELECT DISTINCT reviewer_employee_id FROM qa_assignments""")
            leaders = sorted([{'id': int(r[0]), 'name': people.get(int(r[0]), 'Employee %s' % r[0])}
                              for r in c.fetchall() if r[0] is not None], key=lambda x: x['name'].lower())
            conn.close()
        except Exception:
            leaders = []
    done = sum(min(a['reviewed'], target) for a in result)
    return jsonify({
        'period': label, 'period_kind': 'week' if 'W' in label else 'month',
        'from': start.date().isoformat(), 'to': (end - timedelta(days=1)).date().isoformat(),
        'settings': st, 'is_manager': bool(viewer.get('manager')), 'leaders': leaders,
        'agents': result, 'needed': target * len(result), 'done': done,
        'ai_out_of_credit_min': max(0, int((_credit_state().get('until', 0) - time.time()) // 60) + 1)
                                if _credit_state().get('until', 0) > time.time() else 0,
    })


def _review_call_allowed(viewer, call_id):
    """(call row, agent) when the viewer may review this call."""
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute("""SELECT call_id, agent_extension, agent_name, status, overall_score, transcript IS NOT NULL AS has_t
                 FROM calls WHERE call_id = %s""", (call_id,))
    r = c.fetchone(); conn.close()
    if not r:
        return None, None
    agents = _review_agents(viewer)
    ext = (r.get('agent_extension') or '').strip()
    nm = (r.get('agent_name') or '').strip().lower()
    for a in agents:
        if (ext and a['extension'] == ext) or a['name'].lower() == nm:
            return dict(r), a
    return dict(r), None


@app.route('/api/reviews/<path:call_id>/send', methods=['POST'])
def reviews_send(call_id):
    """Send one call to the AI. Only ever on a person's request."""
    viewer = _review_viewer()
    if not viewer:
        return jsonify({'error': 'For team leaders, QA reviewers and managers.'}), 403
    try:
        call, agent = _review_call_allowed(viewer, call_id)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    if not call:
        return jsonify({'error': 'Call not found'}), 404
    if not agent:
        return jsonify({'error': 'This agent is not one of yours.'}), 403
    label, _s, _e = _review_period()
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO review_sample (period, agent_name, call_id, reviewer_employee_id,
                                                sent_by, agent_employee_id)
                     VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (period, call_id) DO NOTHING""",
                  (label, agent['name'], call_id, viewer.get('employee_id'), viewer.get('name'), agent['id']))
        conn.commit(); conn.close()
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    st = (call.get('status') or '').strip()
    if call.get('overall_score') and call.get('has_t') and st not in ('Processing', 'Failed'):
        return jsonify({'ok': True, 'already_scored': True,
                        'meaning': 'The AI had already scored this call — it is ready to review.'})
    if st == 'Processing':
        return jsonify({'ok': True, 'already_running': True, 'meaning': 'This call is already being scored.'})
    # a person asked for it, so it is tried even while automatic scoring is
    # waiting out an out-of-credit spell: if credit was topped up, it works
    r = retry_single_call.__wrapped__(call_id)
    return r


@app.route('/api/reviews/<path:call_id>/done', methods=['POST'])
def reviews_done(call_id):
    """The reviewer went through the AI's result: mark it reviewed (or undo)."""
    viewer = _review_viewer()
    if not viewer:
        return jsonify({'error': 'For team leaders, QA reviewers and managers.'}), 403
    d = request.json or {}
    try:
        call, agent = _review_call_allowed(viewer, call_id)
        if not call:
            return jsonify({'error': 'Call not found'}), 404
        if not agent:
            return jsonify({'error': 'This agent is not one of yours.'}), 403
        conn = get_db(); c = conn.cursor()
        if d.get('undo'):
            c.execute("""UPDATE review_sample SET reviewed_at = NULL, reviewed_by = NULL
                         WHERE call_id = %s""", (call_id,))
        else:
            if not call.get('overall_score'):
                conn.close()
                return jsonify({'error': 'The AI has not scored this call yet — send it to the AI first.'}), 409
            note = (d.get('note') or '').strip()[:4000] or None
            c.execute("""UPDATE review_sample SET reviewed_at = NOW(), reviewed_by = %s, note = %s
                         WHERE call_id = %s""", (viewer.get('name'), note, call_id))
            if not c.rowcount:
                label, _s, _e = _review_period()
                c.execute("""INSERT INTO review_sample (period, agent_name, call_id, reviewer_employee_id,
                                                        sent_by, agent_employee_id, reviewed_at, reviewed_by, note)
                             VALUES (%s, %s, %s, %s, %s, %s, NOW(), %s, %s)""",
                          (label, agent['name'], call_id, viewer.get('employee_id'), viewer.get('name'),
                           agent['id'], viewer.get('name'), note))
        conn.commit(); conn.close()
        return jsonify({'ok': True})
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/reviews/settings', methods=['GET', 'POST'])
def reviews_settings():
    """How many calls per agent, per week or month — set by managers. Also
    whether the AI scores calls by itself (off for now: manual only)."""
    viewer = _review_viewer()
    if not viewer:
        return jsonify({'error': 'For team leaders, QA reviewers and managers.'}), 403
    if request.method == 'GET':
        return jsonify(_review_settings(fresh=True))
    if not viewer.get('manager'):
        return jsonify({'error': 'Managers only'}), 403
    d = request.json or {}
    v = _review_settings(fresh=True)
    try:
        if 'per_agent' in d:
            v['per_agent'] = max(0, min(100, int(d['per_agent'])))
        if 'min_seconds' in d:
            v['min_seconds'] = max(0, min(3600, int(d['min_seconds'])))
    except (TypeError, ValueError):
        return jsonify({'error': 'Numbers only.'}), 400
    if d.get('period') in ('week', 'month'):
        v['period'] = d['period']
    if d.get('scoring') in ('manual', 'auto'):
        v['scoring'] = d['scoring']
    _put_setting('review_settings', json.dumps(v))
    _REVIEW_SETTINGS_CACHE.update(at=0, v=None)
    print('[reviews] settings changed by %s: %s' % (viewer.get('name'), v))
    return jsonify({'ok': True, 'settings': v})


@app.route('/api/qa-assignments', methods=['GET'])
@portal_manager_only
def qa_assignments_get():
    """Who reviews whom.

    Reviewers exist in two places, so both are read: the QA users already set
    up in this system from the original QA dashboard, and anyone carrying the
    QA flag on their CMS record. They are matched by name where they are the
    same person, so nobody has to be created twice and someone who has been
    reviewing for months does not appear as a missing reviewer.
    """
    import cms_db
    people = cms_db.agent_list(include_left=False)['agents']

    def role_text(p):
        return ' '.join(p.get('roles') or []).lower()

    reviewers = []
    for p in people:
        if p.get('qa'):
            reviewers.append({'id': p['id'], 'name': p['name'],
                              'extension': p['extension'], 'source': 'CMS QA flag'})

    by_name = {r['name'].strip().lower(): r for r in reviewers}
    try:
        conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute("""SELECT id, username, full_name, status FROM users
                     WHERE role IN ('qa_user', 'reviewer')
                     ORDER BY full_name, username""")
        for u in c.fetchall():
            u = dict(u)
            name = (u.get('full_name') or u.get('username') or '').strip()
            match = by_name.get(name.lower())
            if match:
                match['voiceguard_user_id'] = u['id']
                match['source'] = 'both'
                continue
            emp = next((p for p in people
                        if p['name'].strip().lower() == name.lower()), None)
            reviewers.append({
                'id': (emp['id'] if emp else None),
                'voiceguard_user_id': u['id'],
                'name': name or u['username'],
                'extension': (emp['extension'] if emp else None),
                'source': 'QA dashboard',
                'needs_linking': emp is None,
                'inactive': (u.get('status') or 'active') != 'active'})
        conn.close()
    except Exception as e:
        print('[qa] could not read the QA users: ' + str(e)[:140])

    others = []
    for p in people:
        if p.get('qa'):
            continue
        if any(r.get('id') == p['id'] for r in reviewers):
            continue
        r = role_text(p)
        p['is_admin'] = 'admin' in r or 'owner' in r
        p['is_manager'] = 'manager' in r or 'supervisor' in r
        p['needs_reviewer'] = not (p['is_admin'] or p['is_manager'])
        others.append(p)

    pairs = {}
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('SELECT agent_employee_id, reviewer_employee_id FROM qa_assignments')
        pairs = {}
        for a, r in c.fetchall():
            pairs.setdefault(int(a), []).append(int(r))
        conn.close()
    except Exception as e:
        print('[qa] could not read assignments: ' + str(e)[:120])

    by_reviewer = {}
    for a in others:
        rids = pairs.get(a['id'], [])
        a['reviewer_ids'] = rids
        a['reviewer_id'] = (rids[0] if rids else None)   # kept for older callers
        for rid in rids:
            by_reviewer.setdefault(rid, []).append(a['id'])
    for r in reviewers:
        r['agent_ids'] = by_reviewer.get(r.get('id'), [])
        r['agent_count'] = len(r['agent_ids'])

    uncovered = [a for a in others if a['needs_reviewer'] and not a['reviewer_ids']]
    return jsonify({'reviewers': reviewers, 'agents': others,
                    'uncovered': [{'id': a['id'], 'name': a['name'],
                                   'extension': a['extension']} for a in uncovered],
                    'uncovered_count': len(uncovered),
                    'exempt': len([a for a in others if not a['needs_reviewer']])})


@app.route('/api/qa-assignments', methods=['POST'])
@portal_manager_only
def qa_assignments_set():
    """Set which agents a reviewer is responsible for.

    Replaces that reviewer's list. An agent belongs to one reviewer, so
    assigning them here takes them off whoever had them before.
    """
    d = request.json or {}
    try:
        reviewer_id = int(d.get('reviewer_id'))
    except Exception:
        return jsonify({'ok': False, 'error': 'reviewer_id required'}), 400
    agent_ids = [int(x) for x in (d.get('agent_ids') or [])]
    who = _who().get('name')
    try:
        conn = get_db(); c = conn.cursor()
        # only this reviewer's rows are touched — an agent's other reviewers
        # are left exactly as they were
        c.execute('DELETE FROM qa_assignments WHERE reviewer_employee_id = %s', (reviewer_id,))
        for aid in agent_ids:
            c.execute("""INSERT INTO qa_assignments
                         (agent_employee_id, reviewer_employee_id, assigned_by, assigned_at)
                         VALUES (%s, %s, %s, NOW())
                         ON CONFLICT (agent_employee_id, reviewer_employee_id) DO NOTHING""",
                      (aid, reviewer_id, who))
        conn.commit(); conn.close()
        return jsonify({'ok': True, 'assigned': len(agent_ids)})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:200]}), 400


@app.route('/api/agent-list', methods=['GET'])
@portal_or_manager
def agent_list_route():
    """Everyone and their extension."""
    import cms_db
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    full = (not p) or bool(p.get('m') or p.get('a'))
    try:
        out = cms_db.agent_list(full and request.args.get('include_left') == '1')
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400
    if not full:
        # agents get only who is who: the name, the name used on the phone, and the extension
        out = {'agents': [{'id': a['id'], 'name': a['name'], 'first': a['first'],
                           'phone_name': a['phone_name'], 'extension': a['extension'], 'left_firm': False}
                          for a in out['agents'] if (a.get('phone_name') or '').strip()],
               'includes_former': False}
    return jsonify(out)


def _who():
    """Who is making this change, for the audit log."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if p:
        return {'name': p.get('n'), 'employee_id': p.get('e')}
    u = get_token_user(get_request_token()) or {}
    return {'name': u.get('full_name') or u.get('username') or 'dashboard',
            'employee_id': None}


# ===================== Return pickup (the proclick-returns app) =====================
# ── Minutes balance for the phone system's low-balance whisper ───────────
# The phone server asks: which account is agent <ext> working on right now, and
# how many minutes does it have? (The customer may ask the agent to use another
# account than the one they called from, so the CMS's open job decides.)
# Returns ONLY account number + minutes — no names, no logins.
# Own key (Azure PHONE_BALANCE_KEY, header X-Api-Key) — NOT PHONE_API_KEY, which
# holds Igor's token for the phone API. PHONE_BALANCE_IPS: comma-separated
# addresses allowed to call (the phone servers). Change the key to cut it off.
#   GET /api/ext/minutes?extension=342
#   GET /api/ext/minutes?account=15367
def _balance_key_ok():
    import hmac
    key = (os.getenv('PHONE_BALANCE_KEY') or '').strip()
    if not key:
        return 'PHONE_BALANCE_KEY is not set', 503
    got = (request.headers.get('X-Api-Key') or '').strip()
    if not got or not hmac.compare_digest(got, key):
        return 'bad key', 401
    allowed = [x.strip() for x in (os.getenv('PHONE_BALANCE_IPS') or '').split(',') if x.strip()]
    if allowed:
        ip = (request.headers.get('X-Forwarded-For') or request.remote_addr or '').split(',')[0].strip()
        if ip.count(':') == 1:
            ip = ip.rsplit(':', 1)[0]          # Azure adds :port
        if ip not in allowed:
            return 'address not allowed', 403
    return None


@app.route('/api/ext/minutes', methods=['GET'])
def ext_minutes():
    bad = _balance_key_ok()
    if bad:
        return jsonify({'error': bad[0]}), bad[1]
    import cms_db
    ext = (request.args.get('extension') or '').strip()
    acct = (request.args.get('account') or '').strip()
    if not ext and not acct:
        return jsonify({'error': 'give extension=<agent> or account=<number>'}), 400
    conn = cms_db._connect()
    try:
        cu = conn.cursor()
        if ext:
            cu.execute("""SELECT TOP 1 w.AccountId, ISNULL(a.MinutesLeft,0), w.StartTime
                          FROM AccountWork w
                          JOIN Employee e ON e.Id = w.EmployeeId
                          JOIN [Account] a ON a.Id = w.AccountId
                          WHERE LTRIM(RTRIM(e.Extension)) = %s AND w.EndTime IS NULL
                            AND ISNULL(e.LeftFirm,0) = 0
                          ORDER BY w.StartTime DESC""", (ext,))
            r = cu.fetchone()
            if not r:
                return jsonify({'extension': ext, 'account': None,
                                'error': 'agent has no open job'}), 404
            return jsonify({'extension': ext, 'account': int(r[0]), 'minutes': float(r[1]),
                            'job_started': r[2].isoformat() if r[2] else None})
        try:
            aid = int(acct)
        except ValueError:
            return jsonify({'error': 'account must be a number'}), 400
        cu.execute("""SELECT Id, ISNULL(MinutesLeft,0) FROM [Account]
                      WHERE Id = %s AND ISNULL(Deleted,0) = 0""", (aid,))
        r = cu.fetchone()
        if not r:
            return jsonify({'error': 'account not found'}), 404
        return jsonify({'account': int(r[0]), 'minutes': float(r[1])})
    finally:
        conn.close()


# The "New Return Pickup" button on a customer's page opens the returns app's
# intake form in a popup. The app trusts who the agent and customer are because
# the link carries a signed token built HERE, on the server, with a key shared
# only between the two apps (Azure setting RETURNS_INTAKE_KEY) — never in the
# browser. Token: base64url(JSON {agent, account, customer, exp}) + "." +
# hex HMAC-SHA256(key, that text). Everything after that happens in the app.
RETURNS_INTAKE_URL = os.getenv('RETURNS_INTAKE_URL',
                               'https://proclick-returns.thedesktopny.workers.dev/intake')


def _returns_token(agent, account_id, customer, hours=4):
    import base64, hmac, hashlib
    key = (os.getenv('RETURNS_INTAKE_KEY') or '').strip()
    if not key:
        raise RuntimeError('The shared key is not set: add RETURNS_INTAKE_KEY to the Azure app settings.')
    body = json.dumps({'agent': agent, 'account': account_id, 'customer': customer,
                       'exp': int(time.time()) + int(hours * 3600)},
                      separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    payload = base64.urlsafe_b64encode(body).decode('ascii').rstrip('=')
    sig = hmac.new(key.encode('utf-8'), payload.encode('ascii'), hashlib.sha256).hexdigest()
    return payload + '.' + sig


@app.route('/api/returns/intake-link', methods=['POST'])
@portal_or_manager
def returns_intake_link():
    """A fresh signed link to the returns app's intake form for this customer."""
    d = request.json or {}
    # Opened from the menu with no customer on screen: the form starts empty
    # and the agent fills in who it is for. With a customer open, it is theirs.
    agent = _who().get('name') or 'agent'
    if d.get('account_id') in (None, '', 0):
        try:
            token = _returns_token(agent, None, '')
        except RuntimeError as e:
            return jsonify({'error': str(e)}), 400
        return jsonify({'ok': True, 'url': RETURNS_INTAKE_URL + '?t=' + token})
    try:
        account_id = int(d.get('account_id'))
    except (TypeError, ValueError):
        return jsonify({'error': 'That is not an account number.'}), 400
    customer = ''
    try:
        import cms_db
        conn = cms_db._connect()
        cu = conn.cursor()
        cu.execute('SELECT FirstName, LastName, Phone, Mobile FROM Account WHERE Id = %s', (account_id,))
        r = cu.fetchone()
        conn.close()
        if not r:
            return jsonify({'error': 'No customer with account %d.' % account_id}), 404
        customer = ('%s %s' % (r[0] or '', r[1] or '')).strip()
        # what everybody calls the account number is the main phone number, not the CMS's
        # own record number (9259). A phone box can hold two numbers: the first one is it.
        number = None
        for box in (r[2], r[3]):
            m = re.search(r'(?<!\d)(?:\+?1[\s.-]*)?(\(?[2-9]\d{2}\)?[\s.-]*\d{3}[\s.-]*\d{4})(?!\d)', str(box or ''))
            if m:
                number = re.sub(r'\D', '', m.group(1))
                break
    except Exception as e:
        return jsonify({'error': 'Could not read the customer from the CMS: ' + str(e)[:160]}), 400
    try:
        # no phone on the account: the box stays open, so the agent types the number
        token = _returns_token(agent, number, customer)
    except RuntimeError as e:
        return jsonify({'error': str(e)}), 400
    return jsonify({'ok': True, 'url': RETURNS_INTAKE_URL + '?t=' + token})


# ===================== birthdays, start dates, best of the month =====================
# None of this exists in the CMS, so it lives in our own database, tied to the
# CMS by the agent's Employee.Id or the customer's Account.Id — nothing in the
# CMS changes. Managers and admins enter it; everyone sees the celebrations.
def _celeb_tables(c):
    c.execute("""CREATE TABLE IF NOT EXISTS people_dates (
                   kind TEXT NOT NULL, ref_id INTEGER NOT NULL,
                   birth_month INTEGER, birth_day INTEGER, birth_year INTEGER,
                   start_date DATE, updated_by TEXT, updated_at TIMESTAMPTZ DEFAULT NOW(),
                   PRIMARY KEY (kind, ref_id))""")
    c.execute("""CREATE TABLE IF NOT EXISTS best_of_month (
                   month TEXT PRIMARY KEY, employee_id INTEGER NOT NULL, name TEXT,
                   note TEXT, chosen_by TEXT, chosen_at TIMESTAMPTZ DEFAULT NOW())""")


_CELEB_CACHE = {'at': 0, 'dates': None}


def _people_dates(force=False):
    """{('employee'|'account', id): row} — read at most once a minute."""
    import time as _t
    if not force and _CELEB_CACHE['dates'] is not None and _t.time() - _CELEB_CACHE['at'] < 60:
        return _CELEB_CACHE['dates']
    try:
        conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
        _celeb_tables(c); conn.commit()
        c.execute('SELECT * FROM people_dates')
        _CELEB_CACHE['dates'] = {(r['kind'], r['ref_id']): dict(r) for r in c.fetchall()}
        conn.close()
        _CELEB_CACHE['at'] = _t.time()
    except Exception as e:
        print('[celebrations] ' + str(e)[:120])
        if _CELEB_CACHE['dates'] is None:
            _CELEB_CACHE['dates'] = {}
    return _CELEB_CACHE['dates']


def _today_ny():
    from datetime import datetime as _dt
    return _dt.now(_ny_zone()).date()


def _is_birthday(row, today=None):
    today = today or _today_ny()
    if not row or not row.get('birth_month') or not row.get('birth_day'):
        return False
    m, d = int(row['birth_month']), int(row['birth_day'])
    if (m, d) == (today.month, today.day):
        return True
    # 29 February birthdays are celebrated on the 28th in other years
    import calendar
    return (m, d) == (2, 29) and not calendar.isleap(today.year) and (today.month, today.day) == (2, 28)


def _parse_birthday(text):
    """'03-14', '3/14', '1990-03-14' or '03/14/1990' -> (month, day, year or None)."""
    import re as _re
    t = str(text or '').strip()
    if not t:
        return None
    m = _re.match(r'^(\d{4})-(\d{1,2})-(\d{1,2})$', t)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    else:
        m = _re.match(r'^(\d{1,2})[/\-.](\d{1,2})(?:[/\-.](\d{2,4}))?$', t)
        if not m:
            raise ValueError('Write the birthday like 03/14 or 03/14/1990')
        mo, d = int(m.group(1)), int(m.group(2))
        y = int(m.group(3)) if m.group(3) else None
        if y is not None and y < 100:
            y += 1900 if y > 30 else 2000
    import datetime as _d
    try:
        _d.date(y or 2000, mo, d)        # refuses 02/31 and the like
    except ValueError:
        raise ValueError('That date does not exist — write it like 03/14 or 03/14/1990')
    if y and not (1900 <= y <= _today_ny().year):
        raise ValueError('That year does not look right')
    return mo, d, y


def _save_dates(kind, ref_id, d):
    sets, vals = [], []
    if 'birthday' in d:
        b = _parse_birthday(d.get('birthday'))
        sets += ['birth_month', 'birth_day', 'birth_year']
        vals += list(b) if b else [None, None, None]
    if 'start_date' in d and kind == 'employee':
        sd = (d.get('start_date') or '').strip() or None
        if sd:
            import datetime as _d
            _d.date.fromisoformat(sd)
        sets.append('start_date'); vals.append(sd)
    if not sets:
        return
    conn = get_db(); c = conn.cursor()
    _celeb_tables(c)
    cols = ', '.join(['kind', 'ref_id'] + sets + ['updated_by', 'updated_at'])
    ph = ', '.join(['%s'] * (len(sets) + 3)) + ', NOW()'
    upd = ', '.join('%s = EXCLUDED.%s' % (k, k) for k in sets + ['updated_by']) + ', updated_at = NOW()'
    c.execute('INSERT INTO people_dates (%s) VALUES (%s) ON CONFLICT (kind, ref_id) DO UPDATE SET %s'
              % (cols, ph, upd), [kind, int(ref_id)] + vals + [(_who() or {}).get('name')])
    conn.commit(); conn.close()
    _CELEB_CACHE['at'] = 0


def _fmt_birthday(row):
    if not row or not row.get('birth_month'):
        return None
    import calendar
    s = '%s %d' % (calendar.month_abbr[int(row['birth_month'])], int(row['birth_day']))
    return s + (', %d' % row['birth_year'] if row.get('birth_year') else '')


@app.route('/api/agents-celebrations', methods=['GET'])
@portal_or_manager
def agents_celebrations():
    """Everybody: today's agent birthdays, work anniversaries, and the best of
    the month."""
    import cms_db
    today = _today_ny()
    dates = _people_dates()
    try:
        people = {a['id']: a for a in cms_db.agent_list(False)['agents'] if not a.get('left_firm')}
    except Exception:
        people = {}
    birthdays, anniversaries = [], []
    for (kind, rid), row in dates.items():
        if kind != 'employee' or rid not in people:
            continue
        a = people[rid]
        nice = a.get('phone_name') or a.get('first') or a['name']
        if _is_birthday(row, today):
            birthdays.append({'employee_id': rid, 'name': a['name'], 'call_name': nice})
        sd = row.get('start_date')
        if sd and (sd.month, sd.day) == (today.month, today.day) and today.year > sd.year:
            anniversaries.append({'employee_id': rid, 'name': a['name'], 'call_name': nice,
                                  'years': today.year - sd.year})
    best = None
    try:
        conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
        _celeb_tables(c); conn.commit()
        c.execute('SELECT * FROM best_of_month WHERE month = %s', (today.strftime('%Y-%m'),))
        r = c.fetchone()
        if not r:   # early in a month, last month's winner stays up until a new one is picked
            prev = (today.replace(day=1) - __import__('datetime').timedelta(days=1)).strftime('%Y-%m')
            c.execute('SELECT * FROM best_of_month WHERE month = %s', (prev,))
            r = c.fetchone()
        conn.close()
        if r:
            a = people.get(r['employee_id']) or {}
            best = {'month': r['month'], 'employee_id': r['employee_id'],
                    'name': a.get('name') or r['name'],
                    'call_name': a.get('phone_name') or a.get('first') or r['name'],
                    'note': r['note'] or ''}
    except Exception as e:
        print('[celebrations] best: ' + str(e)[:120])
    return jsonify({'today': today.isoformat(), 'birthdays': birthdays,
                    'anniversaries': anniversaries, 'best': best})


@app.route('/api/agents-dates', methods=['GET'])
@portal_manager_only
def agents_dates():
    """Managers: every agent's birthday and start date (start date suggested
    from when their CMS account was made, until somebody sets the real one)."""
    import cms_db
    dates = _people_dates(force=True)
    out = {}
    try:
        for a in cms_db.agent_list(False)['agents']:
            row = dates.get(('employee', a['id'])) or {}
            b = None
            if row.get('birth_month'):
                b = ('%04d-%02d-%02d' % (row['birth_year'], row['birth_month'], row['birth_day'])
                     if row.get('birth_year') else '%02d/%02d' % (row['birth_month'], row['birth_day']))
            out[a['id']] = {'birthday': b, 'birthday_text': _fmt_birthday(row),
                            'start_date': row['start_date'].isoformat() if row.get('start_date') else None,
                            'start_suggested': (a.get('since') or '')[:10] or None}
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    return jsonify({'dates': out})


@app.route('/api/agents-dates/<int:employee_id>', methods=['POST'])
@portal_manager_only
def agents_dates_save(employee_id):
    try:
        _save_dates('employee', employee_id, request.json or {})
    except ValueError as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    return jsonify({'ok': True})


@app.route('/api/agents-best-of-month', methods=['POST'])
@portal_manager_only
def agents_best_of_month():
    """Pick (or clear, with no employee_id) this month's best agent."""
    d = request.json or {}
    month = (d.get('month') or _today_ny().strftime('%Y-%m'))[:7]
    conn = get_db(); c = conn.cursor()
    _celeb_tables(c)
    if not d.get('employee_id'):
        c.execute('DELETE FROM best_of_month WHERE month = %s', (month,))
    else:
        c.execute("""INSERT INTO best_of_month (month, employee_id, name, note, chosen_by)
                     VALUES (%s, %s, %s, %s, %s)
                     ON CONFLICT (month) DO UPDATE SET employee_id = EXCLUDED.employee_id,
                       name = EXCLUDED.name, note = EXCLUDED.note,
                       chosen_by = EXCLUDED.chosen_by, chosen_at = NOW()""",
                  (month, int(d['employee_id']), (d.get('name') or '')[:100],
                   (d.get('note') or '')[:200], (_who() or {}).get('name')))
    conn.commit(); conn.close()
    return jsonify({'ok': True})


@app.route('/api/customers/<int:account_id>/dates', methods=['GET'])
@portal_or_manager
def customer_dates(account_id):
    row = _people_dates().get(('account', account_id)) or {}
    return jsonify({'birthday_text': _fmt_birthday(row),
                    'birthday': ('%02d/%02d' % (row['birth_month'], row['birth_day'])
                                 + ('/%d' % row['birth_year'] if row.get('birth_year') else ''))
                                if row.get('birth_month') else None,
                    'birthday_today': _is_birthday(row)})


@app.route('/api/customers/<int:account_id>/dates', methods=['POST'])
@portal_manager_only
def customer_dates_save(account_id):
    try:
        _save_dates('account', account_id, request.json or {})
    except ValueError as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    return customer_dates(account_id)


@app.route('/api/customers', methods=['POST'])
@portal_or_manager
def customer_create():
    """Create a customer account. Send confirm=true to actually save it;
    without that it is rehearsed and rolled back."""
    import cms_write
    d = request.json or {}
    confirm = bool(d.pop('confirm', False))
    try:
        out = cms_write.create('Account', d, _who(), dry_run=not confirm)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        # never let a failure come back as a bare 500 — the form has nothing to
        # show for that, which is how a broken save looks like nothing happening
        return jsonify({'ok': False, 'error': 'The change could not be made.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/customers/<int:account_id>', methods=['PATCH'])
@portal_or_manager
def customer_update(account_id):
    """Change a customer's details."""
    import cms_write
    d = request.json or {}
    confirm = bool(d.pop('confirm', False))
    try:
        out = cms_write.update('Account', account_id, d, _who(), dry_run=not confirm)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        # never let a failure come back as a bare 500 — the form has nothing to
        # show for that, which is how a broken save looks like nothing happening
        return jsonify({'ok': False, 'error': 'The change could not be made.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/agents', methods=['POST'])
@portal_manager_only
def create_agent_route():
    """Create someone who can sign in and take calls.

    Rehearses by default — pass confirm: true to actually save.
    """
    import cms_write
    d = request.json or {}
    if not d.get('first_name') and d.get('name'):
        return add_agent()          # the old dashboard's form
    try:
        out = cms_write.create_agent(d, _who(), dry_run=not d.get('confirm'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The agent could not be created.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/agents/<int:employee_id>', methods=['PATCH'])
@portal_manager_only
def update_agent_route(employee_id):
    """Change an agent's details — name, extension, flags."""
    import cms_write
    d = request.json or {}
    allowed = {'FirstName': d.get('first_name'), 'LastName': d.get('last_name'),
               'Extension': d.get('extension'), 'QA': d.get('is_qa'),
               'WithCamera': d.get('with_camera'), 'Gender': d.get('gender'),
               'PhoneName': (d.get('phone_name').strip()[:50] if isinstance(d.get('phone_name'), str) else None)}
    values = {k: v for k, v in allowed.items() if v is not None}
    if not values:
        return jsonify({'ok': False, 'error': 'Nothing to change.'}), 400
    try:
        out = cms_write.update('Employee', employee_id, values, _who(),
                               dry_run=not d.get('confirm'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not save the change.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


def _employee_roles(employee_id):
    """The CMS roles behind an employee, lower-cased."""
    import cms_db
    conn = cms_db._connect(); cu = conn.cursor()
    try:
        cu.execute("""SELECT r.Name FROM Employee e
                      JOIN AspNetUserRoles ur ON ur.UserId = e.AspNetUserId
                      JOIN AspNetRoles r ON r.Id = ur.RoleId
                      WHERE e.Id = %s""", (int(employee_id),))
        return [str(x[0]).lower() for x in cu.fetchall()]
    finally:
        conn.close()


@app.route('/api/agents/<int:employee_id>/disable', methods=['POST'])
@portal_manager_only
def disable_agent_route(employee_id):
    """Someone has left: disable them, exactly as the old CMS does — LeftFirm
    set and their sign-in locked. Then the things the old CMS left hanging are
    tidied too: if they are on the clock the shift is ended, any session they
    have open here stops working at once, and they come off the schedule from
    today. Nothing is deleted; Enable undoes it."""
    import cms_write
    d = request.json or {}
    reason = (d.get('reason') or '').strip()[:200]
    who = _who()
    p = _portal_user(request.headers.get('X-Portal-Ticket', '')) or {}
    if p.get('e') and int(p.get('e')) == int(employee_id):
        return jsonify({'ok': False, 'error': 'You cannot disable yourself.'}), 400
    try:
        roles = ' '.join(_employee_roles(employee_id))
    except Exception:
        roles = ''
    if ('admin' in roles or 'owner' in roles or 'manager' in roles) and p and not p.get('a'):
        return jsonify({'ok': False, 'error': 'Only an admin can disable a manager or an admin.'}), 403

    # end their shift first, while they still count as an employee
    clocked = None
    try:
        st = cms_write.clock_status(employee_id)
        if st.get('status') in ('in', 'break'):
            r = cms_write.clock(employee_id, 'out', who, reason='disabled: ' + (reason or 'left'),
                                logged_out_by=who.get('name') or 'manager')
            clocked = bool(r.get('ok'))
    except Exception as e:
        print('[disable] could not clock out: ' + str(e)[:160])
        clocked = False
    try:
        out = cms_write.set_disabled(employee_id, True, who, reason)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not disable them.',
                        'raw_error': str(e)[:300]}), 400
    if out.get('ok'):
        if out.get('user_id'):
            revoke_portal_sessions(out['user_id'], 'disabled: ' + (reason or 'left'))
        try:
            _sync_left_firm_removals(force=True)
        except Exception as e:
            print('[disable] schedule sync: ' + str(e)[:160])
        try:
            _LIVE_SYNC_AT.clear(); _shared_bust()
        except Exception:
            pass
        out['clocked_out'] = clocked
        if clocked:
            out['meaning'] += ' Their shift was ended.'
        elif clocked is False:
            out['meaning'] += ' Their shift could NOT be ended — end it on Employee Clocker.'
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/agents/<int:employee_id>/enable', methods=['POST'])
@portal_manager_only
def enable_agent_route(employee_id):
    """Bring back someone who was disabled: LeftFirm cleared, sign-in unlocked,
    and back on the schedule if they were taken off it automatically."""
    import cms_write
    p = _portal_user(request.headers.get('X-Portal-Ticket', '')) or {}
    try:
        roles = ' '.join(_employee_roles(employee_id))
    except Exception:
        roles = ''
    if ('admin' in roles or 'owner' in roles or 'manager' in roles) and p and not p.get('a'):
        return jsonify({'ok': False, 'error': 'Only an admin can re-enable a manager or an admin.'}), 403
    try:
        out = cms_write.set_disabled(employee_id, False, _who())
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not enable them.',
                        'raw_error': str(e)[:300]}), 400
    if out.get('ok'):
        try:
            _sync_left_firm_removals(force=True)
        except Exception:
            pass
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/agents/<int:employee_id>/password', methods=['POST'])
@portal_manager_only
def set_agent_password_route(employee_id):
    """A manager sets a new password for someone who cannot reset their own.
    Only an admin can do it for a manager or an admin. The person is signed
    out everywhere and told by email."""
    import cms_write
    d = request.json or {}
    p = _portal_user(request.headers.get('X-Portal-Ticket', '')) or {}
    try:
        roles = ' '.join(_employee_roles(employee_id))
    except Exception:
        roles = ''
    if ('admin' in roles or 'owner' in roles or 'manager' in roles) and p and not p.get('a'):
        return jsonify({'ok': False, 'error': 'Only an admin can set a password for a manager or an admin.'}), 403
    who = _who()
    try:
        out = cms_write.set_password(d.get('password') or '', who, employee_id=employee_id,
                                     how='set by manager')
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The password could not be changed.',
                        'raw_error': str(e)[:300]}), 400
    if out.get('ok'):
        revoke_portal_sessions(out['user_id'], 'password set by ' + (who.get('name') or 'manager'))
        problem = _password_changed_email(out.get('email'), out.get('name'), who.get('name') or 'a manager')
        out['meaning'] += (' They were emailed about it.' if not problem else '')
        _raise_security_alert('password_set_by_manager',
                              'The password for %s was changed by %s' % (out.get('name'), who.get('name')),
                              {'employee_id': employee_id}, who, severity='info')
    out.pop('email', None)
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/clocker', methods=['GET'])
@portal_manager_only
def clocker_route():
    """The Employee Clocker: every clock-in, break and clock-out in a date
    range, plus who is on the clock right now."""
    import cms_db, json as _json
    today = _ny_now().date()
    df = (request.args.get('from') or '')[:10] or str(today)
    dt = (request.args.get('to') or '')[:10] or df
    try:
        if (datetime.fromisoformat(dt) - datetime.fromisoformat(df)).days > 62:
            return jsonify({'error': 'Pick two months or less.'}), 400
    except Exception:
        return jsonify({'error': 'Those dates are not right.'}), 400
    emp = request.args.get('employee_id')
    try:
        events = cms_db.clocker_events(df, dt, int(emp) if emp else None)
        now = cms_db.clocked_on_now()
    except Exception as e:
        return jsonify({'error': 'Could not read the CMS: ' + str(e)[:200]}), 400
    # who ended someone else's shift, and why — kept in our own audit log
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT row_id, who, after_json FROM cms_audit
                     WHERE action = 'clock_out_by_leader' AND committed
                       AND at >= %s::date - INTERVAL '1 day' AND at < %s::date + INTERVAL '2 day'""",
                  (df, dt))
        by_row = {}
        for rid, who, aj in c.fetchall():
            try:
                v = _json.loads(aj or '{}')
            except Exception:
                v = {}
            if rid:
                by_row[int(rid)] = {'by': v.get('logged_out_by') or who, 'reason': v.get('reason')}
        conn.close()
        for e in events:
            if e['id'] in by_row:
                e['ended_by'] = by_row[e['id']]['by']
                e['ended_reason'] = by_row[e['id']]['reason']
    except Exception as e:
        print('[clocker] audit: ' + str(e)[:140])
    return jsonify({'from': df, 'to': dt, 'events': events, 'on_now': now,
                    'truncated': len(events) >= 3000})


EDITABLE_SETTINGS = {'PaymentType', 'CallStatusSelection', 'Question',
                     'TableCompanies', 'FeedbackConfig', 'Packages'}


@app.route('/api/cms-settings/<table>/<int:row_id>', methods=['PATCH'])
@portal_admin_only
def edit_setting(table, row_id):
    """Change one row in a settings table.

    Only the tables in EDITABLE_SETTINGS, and within those only the columns the
    write layer allows. AdminSettings is deliberately absent — it holds the
    live payment key, and editing credentials from a web page is a different
    class of risk from renaming a payment type.
    """
    import cms_write
    if table not in EDITABLE_SETTINGS:
        return jsonify({'ok': False,
                        'error': '%s cannot be edited from here.' % table}), 400
    values = {k: v for k, v in (request.json or {}).items()
              if k not in ('confirm',) and v is not None}
    if not values:
        return jsonify({'ok': False, 'error': 'Nothing to change.'}), 400
    try:
        if table == 'Packages':
            values = cms_write._check_package(values)
        out = cms_write.update(table, row_id, values, _who(),
                               dry_run=not (request.json or {}).get('confirm'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not save that.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/cms-settings/<table>', methods=['POST'])
@portal_admin_only
def add_setting(table):
    """Add a row to a settings table."""
    import cms_write
    if table not in EDITABLE_SETTINGS:
        return jsonify({'ok': False, 'error': '%s cannot be added to here.' % table}), 400
    values = {k: v for k, v in (request.json or {}).items()
              if k not in ('confirm',) and v not in (None, '')}
    if not values:
        return jsonify({'ok': False, 'error': 'Fill in at least one field.'}), 400
    try:
        if table == 'Packages':
            values = cms_write._check_package(values)
        out = cms_write.create(table, values, _who(),
                               dry_run=not (request.json or {}).get('confirm'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not add that.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/cms-settings/editable', methods=['GET'])
@portal_or_manager
def editable_settings():
    """Which settings tables can be changed, and which columns in each — so the
    page shows an edit button only where one would work."""
    import cms_write
    out = {}
    for table in sorted(EDITABLE_SETTINGS):
        allowed = cms_write.WRITABLE.get(table)
        if allowed:
            out[table] = sorted(allowed[0])
    return jsonify({'tables': out,
                    'note': 'AdminSettings is not editable here — it holds live keys.'})


@app.route('/api/packages', methods=['POST'])
@portal_manager_only
def create_package_route():
    """Add a refill option customers can buy."""
    import cms_write
    d = request.json or {}
    values = cms_write._check_package({
        'Name': (d.get('name') or '').strip(),
        'Minutes': d.get('minutes'), 'Price': d.get('price_cents'),
        'Currency': (d.get('currency') or 'usd'),
    })
    try:
        out = cms_write.create('Packages', values, _who(), dry_run=not d.get('confirm'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The package could not be created.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/packages/<int:package_id>', methods=['PATCH'])
@portal_manager_only
def update_package_route(package_id):
    """Change a package. Note this affects what future buyers are charged;
    sales already made keep the price they were sold at."""
    import cms_write
    d = request.json or {}
    values = {}
    if d.get('name') is not None:
        values['Name'] = d['name']
    if d.get('minutes') is not None:
        values['Minutes'] = d['minutes']
    if d.get('price_cents') is not None:
        values['Price'] = d['price_cents']
    if d.get('currency') is not None:
        values['Currency'] = d['currency']
    if not values:
        return jsonify({'ok': False, 'error': 'Nothing to change.'}), 400
    try:
        values = cms_write._check_package(values)
        out = cms_write.update('Packages', package_id, values, _who(),
                               dry_run=not d.get('confirm'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not save the package.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/customers/<int:account_id>/cards', methods=['GET'])
@portal_or_manager
def customer_cards(account_id):
    """The cards this customer has on file. Tokens only — no card numbers."""
    import cms_write
    try:
        return jsonify({'cards': cms_write.saved_cards(account_id)})
    except Exception as e:
        return jsonify({'cards': [], 'error': str(e)[:200]}), 400


@app.route('/api/customers/<int:account_id>/free-minutes', methods=['POST'])
@portal_or_manager
def customer_free_minutes(account_id):
    """Give minutes without charging. Recorded like any other sale, so it
    shows up wherever payments are reviewed."""
    import cms_write
    d = request.json or {}
    try:
        out = cms_write.give_free_minutes(account_id, d.get('minutes'),
                                          d.get('reason'), _who())
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The minutes could not be added.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/payments/<int:payment_id>/refund', methods=['POST'])
@portal_or_manager
def payment_refund(payment_id):
    """Refund a package sale and take the minutes back."""
    import cms_write
    d = request.json or {}
    amount = d.get('amount_cents')
    try:
        out = cms_write.refund_payment(payment_id, d.get('reason'), _who(),
                                       amount_cents=(int(amount) if amount else None))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The refund could not be completed.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


# ─── SECURITY ALERTS ─────────────────────────────────────────────────────────
# Every look at a customer's stored login has been recorded for a while, but
# recorded is not the same as noticed. These are the things worth an email the
# moment they happen: somebody opening a customer's password when they are not
# working on that customer, or not even on shift, or working through several
# customers in a row.
#
# SendGrid carries these because that is what the CMS already uses for its
# admin warnings — same sender, so they land where such things already do.
SENDGRID_URL = 'https://api.sendgrid.com/v3/mail/send'


def _send_alert_email(subject, lines, to=None):
    """Emails an admin. Returns None on success, or why it failed."""
    key = os.getenv('SENDGRID_KEY', '').strip()
    if not key:
        return 'SENDGRID_KEY is not set'
    recipient = (to or os.getenv('ALERT_EMAIL', '') or '').strip()
    if not recipient:
        return 'ALERT_EMAIL is not set — nobody to send to'
    sender = os.getenv('SENDGRID_FROM', 'proclickemail@gmail.com').strip()
    text = '\n'.join(lines)
    html = ('<div style="font-family:-apple-system,Segoe UI,Roboto,Arial,sans-serif;'
            'font-size:14px;color:#1b1f33;line-height:1.65;">'
            '<div style="background:#F24E4E;color:#fff;padding:14px 20px;'
            'border-radius:10px 10px 0 0;font-weight:700;">ProClick — security alert</div>'
            '<div style="border:1px solid #e4e6f0;border-top:0;border-radius:0 0 10px 10px;'
            'padding:20px;">' +
            ''.join('<p style="margin:0 0 8px;">%s</p>' % l for l in lines if l) +
            '</div></div>')
    body = {
        'personalizations': [{'to': [{'email': a.strip()} for a in recipient.split(',') if a.strip()]}],
        'from': {'email': sender, 'name': 'ProClick'},
        'subject': subject,
        'content': [{'type': 'text/plain', 'value': text},
                    {'type': 'text/html', 'value': html}],
    }
    try:
        req = urllib.request.Request(
            SENDGRID_URL, data=json.dumps(body).encode(),
            headers={'Authorization': 'Bearer ' + key,
                     'Content-Type': 'application/json'})
        with urllib.request.urlopen(req, timeout=20) as resp:
            if resp.status not in (200, 202):
                return 'SendGrid answered %s' % resp.status
        return None
    except Exception as e:
        return str(e)[:160]


def _raise_security_alert(kind, headline, detail, who, account_id=None, severity='warning'):
    """Records an alert and emails it. Recording happens first, so an email
    failure never loses the fact that something happened."""
    import threading
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO security_alerts
                     (kind, severity, headline, detail, who_name, employee_id,
                      account_id, created_at)
                     VALUES (%s,%s,%s,%s,%s,%s,%s, NOW()) RETURNING id""",
                  (kind, severity, headline, json.dumps(detail),
                   (who or {}).get('name'), (who or {}).get('employee_id'), account_id))
        row = c.fetchone()
        conn.commit(); conn.close()
        alert_id = int(row[0]) if row else None
    except Exception as e:
        print('[alert] could not record: ' + str(e)[:140])
        alert_id = None

    def send():
        lines = ['<b>%s</b>' % headline, '']
        for k, v in (detail or {}).items():
            lines.append('%s: %s' % (k.replace('_', ' ').capitalize(), v))
        lines += ['', 'Seen at %s (server time).' % datetime.now().strftime('%d %b %Y, %H:%M'),
                  'Every look at a stored login is recorded — the full list is on the '
                  'Connections page of the portal.']
        problem = _send_alert_email('ProClick alert: ' + headline, lines)
        if problem:
            print('[alert] email not sent: ' + problem)
            try:
                conn2 = get_db(); c2 = conn2.cursor()
                c2.execute('UPDATE security_alerts SET email_error = %s WHERE id = %s',
                           (problem[:200], alert_id))
                conn2.commit(); conn2.close()
            except Exception:
                pass
        elif alert_id:
            try:
                conn2 = get_db(); c2 = conn2.cursor()
                c2.execute('UPDATE security_alerts SET emailed = TRUE WHERE id = %s', (alert_id,))
                conn2.commit(); conn2.close()
            except Exception:
                pass

    threading.Thread(target=send, daemon=True).start()
    return alert_id


def _send_alert_sms(text):
    """Texts the owner. Uses BulkVS, the same service the CMS texts customers
    with, from one of the numbers already on the account."""
    import urllib.parse as _p
    auth = os.getenv('BULKVS_AUTH', '').strip()
    to_numbers = [n.strip() for n in os.getenv('ALERT_SMS_TO', '').split(',') if n.strip()]
    from_number = os.getenv('ALERT_SMS_FROM', '').strip()
    if not auth:
        return 'BULKVS_AUTH is not set'
    if not to_numbers or not from_number:
        return 'ALERT_SMS_TO and ALERT_SMS_FROM are not set'
    body = {'From': from_number, 'To': to_numbers, 'Message': text[:900]}
    try:
        req = urllib.request.Request(
            'https://portal.bulkvs.com/api/v1.0/messageSend',
            data=json.dumps(body).encode(),
            headers={'Authorization': 'Basic ' + auth,
                     'Content-Type': 'application/json'})
        with urllib.request.urlopen(req, timeout=20) as resp:
            answer = json.loads(resp.read().decode() or '{}')
        results = answer.get('Results') or []
        ok = any(str(x.get('Status', '')).upper() in ('SUCCESS', 'OK', 'QUEUED')
                 for x in results if isinstance(x, dict))
        if not (ok or answer.get('RefId') or answer.get('RefID')):
            return 'the texting service did not accept it: %s' % str(answer)[:120]
        return None
    except Exception as e:
        return str(e)[:160]


def check_credential_view(account_id, title, who):
    """Decides whether this look at a stored login deserves an alert.

    The CMS has the same idea in IsEmployeeWorkingOnAccount; this adds the
    shift question, because looking at customer passwords when you are not
    even working is the clearer signal.
    """
    import cms_db
    employee_id = (who or {}).get('employee_id')
    if not employee_id:
        return None
    try:
        ctx = cms_db.employee_context(employee_id, account_id)
    except Exception as e:
        print('[alert] could not judge the context: ' + str(e)[:140])
        return None

    name = (who or {}).get('name') or 'Someone'

    # Somebody marked ExcludeSecurity in the CMS is exempt, exactly as the CMS
    # itself treats them. This is checked before anything else — an exempt
    # person is never locked out and never generates an alert.
    if ctx.get('exclude_security'):
        return None

    detail = {'who': name, 'employee_id': employee_id,
              'account_id': account_id, 'credential': title or '(untitled)',
              'on_shift': ctx['on_shift'], 'working_on_this_account': ctx['working_on_account']}

    if not ctx['on_shift']:
        # Locking comes FIRST — before the password is handed over, and before
        # anything is emailed. An alert that arrives after the person already
        # has the login is a record of a theft, not a prevention of one.
        import cms_write
        locked, lock_note = False, ''
        try:
            out = cms_write.lock_login(
                employee_id,
                'opened a customer login while not on shift', who)
            locked = bool(out.get('ok'))
            lock_note = out.get('error') or ''
            # locking the login is not enough on its own — they are already
            # signed in, and that ticket would keep working for hours
            if locked and out.get('user_id'):
                revoke_portal_sessions(out['user_id'], 'locked: off-shift credential access')
        except Exception as e:
            lock_note = str(e)[:160]
        detail['account_locked'] = locked
        if not locked:
            detail['lock_failed'] = lock_note

        headline = ('%s tried to open a customer login while NOT ON SHIFT — '
                    'their account has been locked' % name) if locked else \
                   ('%s tried to open a customer login while NOT ON SHIFT — '
                    'THE LOCK FAILED, act now' % name)
        _raise_security_alert('credential_off_shift', headline, detail, who,
                              account_id, severity='high')

        # and a text, because this is the one that should not wait for an inbox
        def text_it():
            msg = ('ProClick: %s tried to open a customer login while not on shift. '
                   'Customer #%s, "%s". %s They were NOT shown the login. '
                   'Unlock them in the portal under Security alerts.'
                   % (name, account_id, (title or 'a stored login'),
                      'Their account is now locked.' if locked
                      else 'THE LOCK FAILED — check immediately.'))
            problem = _send_alert_sms(msg)
            if problem:
                print('[alert] text not sent: ' + problem)
        import threading
        threading.Thread(target=text_it, daemon=True).start()

        # nothing is revealed
        return {'blocked': True, 'locked': locked,
                'message': ('You are not on shift, so this login was not shown. '
                            'Your account has been locked and a manager has been told.')}

    if not ctx['working_on_account']:
        other = ctx.get('open_work_account_id')
        detail['currently_working_on'] = other or 'nothing'
        return _raise_security_alert(
            'credential_wrong_account',
            ('%s viewed customer info while working on a different account' % name),
            detail, who, account_id, severity='warning')
    return None


@app.route('/api/employees/<int:employee_id>/unlock', methods=['POST'])
@portal_manager_only
def unlock_employee(employee_id):
    """Let a locked-out person back in. Managers and admins only."""
    import cms_write
    try:
        out = cms_write.unlock_login(employee_id, _who())
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not unlock.',
                        'raw_error': str(e)[:300]}), 400
    if out.get('ok'):
        _raise_security_alert('account_unlocked',
                              '%s was unlocked by %s' % (out.get('name'),
                                                         (_who() or {}).get('name')),
                              {'employee_id': employee_id}, _who(),
                              severity='info')
    return jsonify(out), (200 if out.get('ok') else 400)


def _bulkvs(method, path, body=None):
    """One place that talks to BulkVS, so the credential and the shape of the
    request are not repeated four times."""
    auth = os.getenv('BULKVS_AUTH', '').strip()
    if not auth:
        return None, 'BULKVS_AUTH is not set'
    try:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            'https://portal.bulkvs.com/api/v1.0' + path, data=data,
            headers={'Authorization': 'Basic ' + auth,
                     'Content-Type': 'application/json'},
            method=method)
        with urllib.request.urlopen(req, timeout=25) as resp:
            text = resp.read().decode()
        try:
            return (json.loads(text) if text.strip() else {}), None
        except Exception:
            return text[:500], None
    except Exception as e:
        return None, str(e)[:200]


@app.route('/api/sms-numbers', methods=['GET'])
@portal_admin_only
def sms_numbers_route():
    """Every SMS number we hold, with what the CMS knows about each."""
    import cms_db
    try:
        out = cms_db.sms_numbers_all()
        out['bulkvs_configured'] = bool(os.getenv('BULKVS_AUTH', '').strip())
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'numbers': []}), 400


@app.route('/api/sms-numbers/<number>/check', methods=['GET'])
@portal_admin_only
def sms_number_check(number):
    """Does BulkVS actually have this number, and how is it set up.

    Asked for by the number itself with no other filter — their portal list
    filters by trunk group and webhook, so a number can be perfectly present
    and still appear missing.
    """
    digits = ''.join(ch for ch in number if ch.isdigit())[-10:]

    # The filter is ?Number=, not ?TN= — the CMS's own DisableSMS uses that.
    # With the wrong parameter BulkVS IGNORES it and hands back the first
    # record in the account, which looked like a successful match for a number
    # that was not even the one asked about. So whatever comes back is now
    # checked against the number requested before it is believed.
    tried = []
    for path, candidate in (('/tnRecord?Number=1' + digits, '1' + digits),
                            ('/tnRecord?Number=' + digits, digits),
                            ('/tnRecord?TN=1' + digits, '1' + digits)):
        answer, problem = _bulkvs('GET', path)
        tried.append({'asked': path, 'error': problem})
        if not answer:
            continue
        records = answer if isinstance(answer, list) else [answer]
        for record in records:
            if not isinstance(record, dict):
                continue
            got = ''.join(ch for ch in str(record.get('TN', '')) if ch.isdigit())
            if got[-10:] != digits:
                continue                      # a different number — not a match
            messaging = record.get('Messaging') or {}
            routing = record.get('Routing') or {}
            return jsonify({
                'found': True, 'as': got, 'record': record,
                'webhook': messaging.get('Webhook') or record.get('Webhook'),
                'trunk_group': routing.get('Trunk Group') or record.get('Trunk Group'),
                'sms_enabled': messaging.get('Sms'),
                'mms_enabled': messaging.get('Mms'),
                'status': record.get('Status'),
                'warning': (None if messaging.get('Sms') else
                            'SMS is switched OFF for this number at BulkVS — messages '
                            'from it will not send, whatever the CMS believes.'),
            })
        # something came back but it was not this number
        first = records[0] if records and isinstance(records[0], dict) else None
        if first:
            tried[-1]['returned_instead'] = first.get('TN')

    # No filter worked — BulkVS appears to ignore them on this endpoint and
    # hand back the first record regardless. So ask for the whole list and find
    # the number in it ourselves. Slower, but it cannot report a match on
    # somebody else's record, which is what the filtered version was doing.
    everything, problem = _bulkvs('GET', '/tnRecord')
    records = everything if isinstance(everything, list) else (
        [everything] if isinstance(everything, dict) else [])
    for record in records:
        if not isinstance(record, dict):
            continue
        got = ''.join(ch for ch in str(record.get('TN', '')) if ch.isdigit())
        if got[-10:] == digits:
            messaging = record.get('Messaging') or {}
            routing = record.get('Routing') or {}
            return jsonify({
                'found': True, 'as': got, 'record': record,
                'found_by': 'searching the whole list — their filters are ignored',
                'webhook': messaging.get('Webhook') or record.get('Webhook'),
                'trunk_group': routing.get('Trunk Group') or record.get('Trunk Group'),
                'sms_enabled': messaging.get('Sms'),
                'mms_enabled': messaging.get('Mms'),
                'status': record.get('Status'),
                'warning': (None if messaging.get('Sms') else
                            'SMS is switched OFF for this number at BulkVS — messages '
                            'from it will not send, whatever the CMS believes.'),
            })

    return jsonify({'found': False, 'tried': tried,
                    'numbers_in_the_account': len(records),
                    'error': problem,
                    'meaning': ('This number is not in your BulkVS account. Their filters '
                                'are ignored on this endpoint — a filtered request returns '
                                'the first record whatever you ask for — so the whole list '
                                'was searched and it is not there. If the CMS shows it '
                                'active, it was added to the pool by hand rather than '
                                'ordered, and messages from it cannot send.')})


@app.route('/api/sms-numbers/<number>/webhook', methods=['POST'])
@portal_admin_only
def sms_number_webhook(number):
    """Move a number between webhook profiles."""
    d = request.json or {}
    webhook = (d.get('webhook') or '').strip()
    if webhook not in ('WebHook1', 'WebHook2'):
        return jsonify({'ok': False,
                        'error': 'The webhook must be WebHook1 or WebHook2.'}), 400
    digits = ''.join(ch for ch in number if ch.isdigit())[-10:]
    body = {'TN': '1' + digits, 'Webhook': webhook,
            'Lidb': (d.get('lidb') or 'PROCLICK')}
    answer, problem = _bulkvs('POST', '/tnRecord', body)
    if problem:
        return jsonify({'ok': False, 'error': problem}), 400
    _log_admin_action('sms_webhook', {'number': digits, 'webhook': webhook})
    return jsonify({'ok': True, 'answer': answer,
                    'meaning': 'That number is now on %s.' % webhook})


@app.route('/api/sms-numbers/<number>/test', methods=['POST'])
@portal_admin_only
def sms_number_test(number):
    """Send a real message from this number, to prove it works end to end."""
    d = request.json or {}
    # David's own phone unless another number is given
    to = ''.join(ch for ch in (d.get('to') or os.getenv('SMS_TEST_TO', '3476752334')) if ch.isdigit())
    if len(to) < 10:
        return jsonify({'ok': False, 'error': 'Give a number to send the test to.'}), 400
    frm = ''.join(ch for ch in number if ch.isdigit())[-10:]
    text = (d.get('message') or ('ProClick test from %s-%s-%s — if you got this, the number can send.'
                                 % (frm[:3], frm[3:6], frm[6:])))[:300]

    auth = os.getenv('BULKVS_AUTH', '').strip()
    if not auth:
        return jsonify({'ok': False, 'error': 'BULKVS_AUTH is not set'}), 400
    import cms_write
    campaign = None
    if d.get('leave_campaign'):
        # a plain test: send as the number is now and change nothing about it
        try:
            rec = cms_write.bv_record(frm)
            campaign = ('on %s' % cms_write._rec_tcr(rec)) if rec and cms_write._rec_tcr(rec) else \
                       'NOT on a campaign — carriers usually block texts from a number with no campaign'
        except Exception:
            campaign = None
    else:
        # the same campaign step a real send takes, so a test proves the real path
        try:
            plan = cms_write.campaign_plan(frm)
            if plan['step'] in ('join', 'swap'):
                cms_write.apply_campaign_plan(frm, plan)
            campaign = plan.get('meaning')
        except Exception as e:
            campaign = 'Campaign step failed: ' + str(e)[:160]
    try:
        # a test is ONE try — a real send waits up to a minute for a number
        # that is still being registered, which made each test take minutes
        answer = cms_write._send_via_bulkvs({'From': frm, 'To': [to[-10:]], 'Message': text},
                                            tries=1)
    except Exception as e:
        err = str(e)[:240]
        if 'not associated to a messaging campaign' in err.lower():
            campaign = 'NOT on a campaign — BulkVS will not send from it until it is put on one'
        cms_write.sms_event('test_send', frm, None, None, False, _who(), to=to[-10:],
                            campaign_now=campaign, error=err)
        _sms_test_record(frm, to[-10:], False, campaign or err)
        return jsonify({'ok': False, 'error': err, 'campaign': campaign or err}), 200
    if not isinstance(answer, dict):
        answer = {}
    results = answer.get('Results') or []
    ok = any(str(x.get('Status', '')).upper() in ('SUCCESS', 'OK', 'QUEUED', 'ACCEPTED')
             for x in results if isinstance(x, dict)) or bool(
                 (answer or {}).get('RefId') or (answer or {}).get('RefID'))
    _log_admin_action('sms_test', {'from': frm, 'to': to[-10:], 'accepted': ok})
    _sms_test_record(frm, to[-10:], bool(ok), campaign)
    cms_write.sms_event('test_send', frm, None, None, bool(ok), _who(), to=to[-10:],
                        ref=(answer or {}).get('RefId') or (answer or {}).get('RefID'),
                        campaign_now=campaign, answer=str(answer)[:300])
    return jsonify({'ok': ok, 'answer': answer, 'campaign': campaign, 'to': to[-10:],
                    'meaning': (('Sent from %s to %s.' % (frm, to[-10:])) if ok
                                else 'The texting service did not accept it.')
                               + ('\n   campaign: ' + campaign if campaign else '')})


# ---- testing which numbers can text ----------------------------------------
# One row per test message. Whether it ARRIVED can only be known from the phone
# it was sent to: either the person marks it, or they reply to the text and the
# reply coming in marks it automatically.
def _sms_tests_table(c):
    c.execute("""CREATE TABLE IF NOT EXISTS sms_number_tests (
                     id SERIAL PRIMARY KEY, number TEXT NOT NULL, to_number TEXT,
                     sent_at TIMESTAMPTZ DEFAULT NOW(), accepted BOOLEAN, campaign TEXT,
                     received BOOLEAN, marked_at TIMESTAMPTZ, marked_by TEXT, how TEXT)""")
    c.execute('CREATE INDEX IF NOT EXISTS sms_number_tests_num ON sms_number_tests(number, sent_at DESC)')


def _sms_test_record(number, to, accepted, campaign):
    try:
        conn = get_db(); c = conn.cursor()
        _sms_tests_table(c)
        c.execute("""INSERT INTO sms_number_tests (number, to_number, accepted, campaign, received, how)
                     VALUES (%s, %s, %s, %s, %s, %s)""",
                  (number, to, accepted, (campaign or '')[:300],
                   None if accepted else False, None if accepted else 'refused by BulkVS'))
        conn.commit(); conn.close()
    except Exception as e:
        print('[sms test] could not record: ' + str(e)[:120])


@app.route('/api/sms-numbers/tests', methods=['GET'])
@portal_admin_only
def sms_number_tests():
    """The latest test of every number, and whether it arrived. A test still
    waiting is marked as arrived automatically when a reply from the phone it
    went to comes in on that number."""
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    _sms_tests_table(c)
    conn.commit()
    c.execute("""SELECT DISTINCT ON (number) id, number, to_number, sent_at, accepted, campaign,
                        received, marked_at, marked_by, how
                 FROM sms_number_tests ORDER BY number, sent_at DESC""")
    rows = [dict(r) for r in c.fetchall()]
    waiting = [r for r in rows if r['accepted'] and r['received'] is None]
    if waiting:
        try:
            import cms_db
            tos = sorted({r['to_number'] for r in waiting if r['to_number']})
            ms = cms_db._connect(); cu = ms.cursor()
            got = set()
            for t in tos:
                cu.execute("""SELECT DISTINCT RIGHT(AccountSMSNumber, 10) FROM SMSLog
                              WHERE InOut = 'In' AND ContactNumber LIKE %s
                                AND smsDate >= DATEADD(day, -3, GETDATE())""", ('%' + t,))
                got |= {(t, str(x[0])) for x in cu.fetchall() if x[0]}
            ms.close()
            for r in waiting:
                if (r['to_number'], r['number']) in got:
                    c.execute("""UPDATE sms_number_tests SET received = TRUE, marked_at = NOW(),
                                     how = 'reply came in' WHERE id = %s""", (r['id'],))
                    r['received'] = True; r['how'] = 'reply came in'
            conn.commit()
        except Exception as e:
            print('[sms test] reply check failed: ' + str(e)[:120])
    conn.close()
    for r in rows:
        for k in ('sent_at', 'marked_at'):
            if r.get(k):
                r[k] = r[k].isoformat()
    return jsonify({'tests': {r['number']: r for r in rows}})


@app.route('/api/sms-numbers/<number>/test-result', methods=['POST'])
@portal_admin_only
def sms_number_test_result(number):
    """'I got it' / 'It didn't come' for the latest test of a number."""
    d = request.json or {}
    frm = ''.join(ch for ch in number if ch.isdigit())[-10:]
    received = d.get('received')
    conn = get_db(); c = conn.cursor()
    _sms_tests_table(c)
    c.execute("""UPDATE sms_number_tests SET received = %s, marked_at = NOW(), marked_by = %s,
                        how = 'marked by hand'
                 WHERE id = (SELECT id FROM sms_number_tests WHERE number = %s
                             ORDER BY sent_at DESC LIMIT 1)""",
              (None if received is None else bool(received), (_who() or {}).get('name'), frm))
    n = c.rowcount
    conn.commit(); conn.close()
    return jsonify({'ok': bool(n), 'error': None if n else 'No test found for that number yet.'})


def _log_admin_action(what, detail):
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO cms_audit (who, employee_id, action, table_name,
                                            row_id, before_json, after_json, committed)
                     VALUES (%s, %s, %s, 'BulkVS', 0, NULL, %s, TRUE)""",
                  ((_who() or {}).get('name'), (_who() or {}).get('employee_id'),
                   what, json.dumps(detail)))
        conn.commit(); conn.close()
    except Exception as e:
        print('[audit] ' + str(e)[:120])


# ─── TEXTING: the old CMS's number and campaign handling ─────────────────────
def _sms_call(fn, *a, **k):
    import cms_write
    try:
        out = fn(*a, **k)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except cms_write.BulkVSError as e:
        return jsonify({'ok': False, 'error': str(e), 'code': e.code}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'That did not work: ' + str(e)[:240]}), 400
    if isinstance(out, dict) and out.get('ok') is False:
        return jsonify(out), 400
    return jsonify(out)


@app.route('/api/sms/log', methods=['GET'])
@portal_manager_only
def sms_log_route():
    """Everything that happened to texting numbers, newest first."""
    import cms_write
    a = request.args
    try:
        return jsonify(cms_write.sms_log(a.get('number') or None, a.get('kind') or None,
                                         min(1000, int(a.get('limit') or 300)),
                                         before=(int(a['before']) if (a.get('before') or '').isdigit() else None)))
    except Exception as e:
        return jsonify({'error': str(e)[:240], 'events': []}), 400


@app.route('/api/sms/health', methods=['GET'])
@portal_manager_only
def sms_health_route():
    """The whole texting setup on one page — read only."""
    import cms_write
    return _sms_call(cms_write.sms_health)


@app.route('/api/sms/plan/<number>', methods=['GET'])
@portal_manager_only
def sms_plan_route(number):
    """What would happen to this number's campaign if it sent now. Changes nothing."""
    import cms_write
    return _sms_call(cms_write.campaign_plan, number)


@app.route('/api/sms/plan/<number>/apply', methods=['POST'])
@portal_manager_only
def sms_plan_apply_route(number):
    """Do that campaign step now, without sending anything — for testing."""
    import cms_write

    def go():
        plan = cms_write.campaign_plan(number)
        if plan['step'] in ('missing', 'stuck'):
            raise cms_write.WriteRefused(plan['meaning'])
        cms_write.apply_campaign_plan(number, plan)
        _log_admin_action('sms_campaign_' + plan['step'],
                          {'number': cms_write._ten(number), 'tcr': plan.get('tcr'),
                           'moved_out': plan.get('move_out')})
        return dict(plan, ok=True, done=True)
    return _sms_call(go)


@app.route('/api/sms/activity', methods=['GET'])
@portal_manager_only
def sms_activity_route():
    """Every texting number with its last sent and received message."""
    import cms_write
    return _sms_call(cms_write.sms_activity, fresh=(request.args.get('fresh') == '1'))


@app.route('/api/sms/activity.csv', methods=['GET'])
@portal_manager_only
def sms_activity_csv():
    """The same list as a spreadsheet."""
    import cms_write, csv, io
    try:
        d = cms_write.sms_activity()
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:200]}), 400
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(['Number', 'Customer', 'Account id', 'Where', 'Texting on', 'Static campaign',
                'On campaign now', 'At BulkVS', 'Last sent', 'Last received', 'Last activity',
                'Messages last 90 days', 'Messages ever'])
    for x in d['numbers']:
        w.writerow([x['number'], x['customer'] or '', x['account_id'] or '', x['where'],
                    '' if x['active'] is None else ('yes' if x['active'] else 'no'),
                    x['static_tcr'] or '', x['campaign'] or '',
                    '' if x['at_bulkvs'] is None else ('yes' if x['at_bulkvs'] else 'no'),
                    (x['last_sent'] or '')[:16].replace('T', ' '),
                    (x['last_received'] or '')[:16].replace('T', ' '),
                    (x['last_activity'] or '')[:16].replace('T', ' '),
                    x['messages_90d'], x['messages_total']])
    from flask import Response
    return Response(buf.getvalue(), mimetype='text/csv',
                    headers={'Content-Disposition': 'attachment; filename=texting-numbers-activity.csv'})


@app.route('/api/sms/number/<number>', methods=['GET'])
@portal_manager_only
def sms_number_info_route(number):
    """Everything about one texting number. Changes nothing."""
    import cms_write
    return _sms_call(cms_write.number_info, number)


@app.route('/api/sms/number/<number>/campaign', methods=['POST'])
@portal_admin_only
def sms_number_campaign_route(number):
    """Take a number off its campaign, put it on one, or make it static or
    not — admins only, with the guardrails in cms_write."""
    import cms_write
    d = request.json or {}
    return _sms_call(cms_write.number_campaign_action, number, (d.get('action') or '').strip(),
                     _who(), tcr=d.get('tcr'), reason=d.get('reason'))


@app.route('/api/sms/number/<number>/unpool', methods=['POST'])
@portal_admin_only
def sms_number_unpool_route(number):
    """Take a spare out of the pool, for use outside the CMS — admins only."""
    import cms_write
    d = request.json or {}
    return _sms_call(cms_write.remove_from_pool, number, _who(), d.get('reason'))


@app.route('/api/sms/number/<number>/handover', methods=['POST'])
@portal_admin_only
def sms_number_handover_route(number):
    """Take a working number from its customer (kept at BulkVS) — admins only."""
    import cms_write
    d = request.json or {}
    return _sms_call(cms_write.hand_over_number, number, _who(), d.get('reason'),
                     d.get('give_new', True) is not False)


@app.route('/api/sms/order', methods=['POST'])
@portal_manager_only
def sms_order_route():
    """Buy a number in an area code into the spare pool. Costs money."""
    import cms_write
    d = request.json or {}
    return _sms_call(cms_write.order_number, d.get('area_code'), _who())


@app.route('/api/customers/<int:account_id>/texting/on', methods=['POST'])
@portal_or_manager
def customer_texting_on(account_id):
    """Give this customer a texting number, as the old CMS's Activate SMS."""
    import cms_write
    d = request.json or {}
    return _sms_call(cms_write.activate_texting, account_id, _who(), d.get('area_code'))


@app.route('/api/customers/<int:account_id>/texting/off', methods=['POST'])
@portal_manager_only
def customer_texting_off(account_id):
    """Turn texting off and release the number at BulkVS. Managers and admins."""
    import cms_write
    return _sms_call(cms_write.disable_texting, account_id, _who())


@app.route('/api/sms-number-lookup', methods=['GET'])
@portal_manager_only
def sms_number_lookup():
    """Ask BulkVS directly about one number, and the CMS about the same one.

    A number can look missing at BulkVS simply because their list view filters
    by trunk group and webhook — a number on WebHook2 will not appear in a
    WebHook1 list. This asks for the number itself, with no filter, and shows
    what the CMS believes alongside it.
    """
    import cms_db
    digits = ''.join(ch for ch in (request.args.get('number') or '') if ch.isdigit())
    if len(digits) < 10:
        return jsonify({'error': 'Give the full ten-digit number.'}), 400
    ten = digits[-10:]
    out = {'number': ten}

    # what our own database says
    try:
        conn = cms_db._connect(); cu = conn.cursor()
        cu.execute("""SELECT TOP 3 Id, FirstName, LastName, smsNumber,
                             ISNULL(smsActivate, 0), SMSDateEnd
                      FROM Account
                      WHERE RIGHT(ISNULL(smsNumber,''), 10) = %s""", (ten,))
        rows = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            rows.append({'account_id': int(r[0]),
                         'customer': ('%s %s' % (r[1] or '', r[2] or '')).strip(),
                         'sms_number': r[3], 'active': bool(r[4]),
                         'ends': str(r[5])[:10] if r[5] else None})
        out['on_accounts'] = rows
        cu.execute("SELECT COUNT(*) FROM SMSNumberTable WHERE RIGHT([%s], 10) = %%s" % cms_db.pool_col(), (ten,))
        out['still_in_the_spare_pool'] = int((cu.fetchone() or [0])[0] or 0) > 0
        conn.close()
    except Exception as e:
        out['cms_error'] = str(e)[:180]

    # what BulkVS says, asked for by number with no other filter
    auth = os.getenv('BULKVS_AUTH', '').strip()
    if not auth:
        out['bulkvs_error'] = 'BULKVS_AUTH is not set, so BulkVS cannot be asked'
        return jsonify(out)
    for candidate in (ten, '1' + ten):
        try:
            req = urllib.request.Request(
                'https://portal.bulkvs.com/api/v1.0/tnRecord?TN=' + candidate,
                headers={'Authorization': 'Basic ' + auth,
                         'Content-Type': 'application/json'})
            with urllib.request.urlopen(req, timeout=20) as resp:
                body = resp.read().decode()
            try:
                answer = json.loads(body or 'null')
            except Exception:
                answer = body[:400]
            if answer:
                out['bulkvs_found_as'] = candidate
                out['bulkvs'] = answer
                break
        except Exception as e:
            out.setdefault('bulkvs_tries', []).append('%s: %s' % (candidate, str(e)[:120]))

    if 'bulkvs' not in out:
        out['meaning'] = ('BulkVS does not return this number on either format. If the CMS '
                          'shows it active, the number may have been added to the pool by '
                          'hand rather than ordered, or it sits under a different BulkVS '
                          'account.')
    else:
        out['meaning'] = ('BulkVS has it. If it is not visible in their portal list, the '
                          'list is filtered — check the Trunk Group and WebHook columns '
                          'below against the filter you are using.')
    return jsonify(out)


@app.route('/api/our-sms-numbers', methods=['GET'])
@portal_manager_only
def our_sms_numbers_route():
    """Which numbers we could send alerts from, and which are already a
    customer's."""
    import cms_db
    try:
        out = cms_db.our_sms_numbers()
        out['currently_set'] = os.getenv('ALERT_SMS_FROM', '') or None
        out['alerts_go_to'] = [n.strip() for n in
                               os.getenv('ALERT_SMS_TO', '').split(',') if n.strip()]
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'spare': []}), 400


@app.route('/api/security-alerts', methods=['GET'])
@portal_manager_only
def security_alerts_route():
    """What has been flagged, newest first."""
    try:
        days = min(90, max(1, int(request.args.get('days') or 14)))
    except Exception:
        days = 14
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT id, kind, severity, headline, detail, who_name,
                            account_id, emailed, email_error, seen, created_at
                     FROM security_alerts
                     WHERE created_at > NOW() - (%s || ' days')::interval
                     ORDER BY created_at DESC LIMIT 200""", (str(days),))
        rows = []
        for r in c.fetchall():
            try:
                detail = json.loads(r[4] or '{}')
            except Exception:
                detail = {}
            rows.append({'id': r[0], 'kind': r[1], 'severity': r[2], 'headline': r[3],
                         'detail': detail, 'who': r[5], 'account_id': r[6],
                         'emailed': bool(r[7]), 'email_error': r[8],
                         'seen': bool(r[9]),
                         'when': r[10].isoformat() if r[10] else None})
        c.execute("""SELECT COUNT(*) FROM security_alerts
                     WHERE created_at > NOW() - INTERVAL '7 days'""")
        week = int((c.fetchone() or [0])[0] or 0)
        conn.close()
        return jsonify({'alerts': rows, 'days': days, 'last_7_days': week,
                        'email_set': bool(os.getenv('SENDGRID_KEY', '').strip()
                                          and os.getenv('ALERT_EMAIL', '').strip())})
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'alerts': []}), 400


@app.route('/api/security-alerts/test', methods=['POST'])
@portal_manager_only
def security_alerts_test():
    """Sends a real alert email, to prove the wiring works."""
    to = (request.json or {}).get('to') or os.getenv('ALERT_EMAIL', '')
    problem = _send_alert_email(
        'ProClick alert: this is a test',
        ['<b>This is a test alert.</b>', '',
         'Nothing has happened — somebody pressed the test button in the portal.',
         'Real alerts look like this and arrive the moment they happen.'],
        to=to)
    return jsonify({'ok': problem is None, 'error': problem,
                    'sent_to': to or '(nowhere — ALERT_EMAIL is not set)'}), \
           (200 if problem is None else 400)


@app.route('/api/two-step-debug', methods=['GET'])
def two_step_debug():
    """Why a code is being refused. Needs the key, so it is not open to all."""
    if request.args.get('key', '') != os.getenv('PHONE_EVENT_KEY', 'no-key-set'):
        return jsonify({'error': 'wrong key'}), 403
    out = {}
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT to_regclass('public.portal_2fa') IS NOT NULL")
        out['table_exists'] = bool((c.fetchone() or [False])[0])
        c.execute("""SELECT COUNT(*), SUM(CASE WHEN used THEN 1 ELSE 0 END),
                            SUM(CASE WHEN expires_at > NOW() THEN 1 ELSE 0 END)
                     FROM portal_2fa WHERE created_at > NOW() - INTERVAL '1 hour'""")
        r = c.fetchone()
        out['last_hour'] = {'codes': int(r[0] or 0), 'used': int(r[1] or 0),
                            'still_valid': int(r[2] or 0)}
        c.execute("""SELECT user_id, attempts, used, expires_at > NOW(), created_at
                     FROM portal_2fa ORDER BY id DESC LIMIT 5""")
        out['recent'] = [{'user': x[0][:8] + '…', 'attempts': x[1], 'used': x[2],
                          'still_valid': x[3],
                          'when': x[4].isoformat() if x[4] else None}
                         for x in c.fetchall()]
        c.execute('SELECT user_id, revoked_epoch FROM portal_revocations LIMIT 10')
        import time as _t
        out['revocations'] = [{'user': x[0][:8] + '…', 'revoked_epoch': int(x[1] or 0),
                               'seconds_ago': int(_t.time()) - int(x[1] or 0)}
                              for x in c.fetchall()]
        out['now_epoch'] = int(_t.time())
        conn.close()
    except Exception as e:
        out['error'] = str(e)[:250]
    return jsonify(out)


@app.route('/api/two-step-check', methods=['GET', 'POST'])
@portal_manager_only
def two_step_check():
    """Is two-step sign-in actually working.

    GET reports whether the settings have reached the running app; POST sends
    a real code to the address given, because a token that looks present can
    still be rejected by Postmark and only a real send proves otherwise.
    """
    token = os.environ.get('POSTMARK_TOKEN')
    state = {
        'enabled': os.getenv('PORTAL_2FA', 'on').lower() not in ('off', '0', 'false'),
        'sender': os.getenv('POSTMARK_FROM', 'david@myhellodesk.com'),
        'app_started': _APP_STARTED,
        'app_started_note': 'server time (UTC) — a setting saved after this needs a restart',
    }
    if token is None:
        state.update({'token': False, 'why': 'POSTMARK_TOKEN is not present at all'})
    elif not token.strip():
        state.update({'token': False, 'why': 'POSTMARK_TOKEN is present but empty'})
    elif token.strip() != token:
        state.update({'token': True, 'length': len(token.strip()),
                      'why': 'it has spaces or a line break around it — that will be sent too'})
    else:
        state.update({'token': True, 'length': len(token),
                      'starts': token[:8] + '…',
                      'why': ('looks right — Postmark tokens are 36 characters'
                              if len(token) == 36 else
                              'present, but Postmark tokens are usually 36 characters')})

    if request.method == 'POST':
        to = (request.json or {}).get('to') or ''
        if '@' not in to:
            return jsonify(dict(state, sent=False,
                                error='Give an address to send the test to.')), 400
        import secrets
        code = '%06d' % secrets.randbelow(1000000)
        problem = _send_code_email(to, code, 'test')
        state.update({'sent': problem is None, 'error': problem,
                      'note': ('A real code was sent to %s — it is a test and will not '
                               'sign anyone in.' % to) if not problem else None})
        return jsonify(state), (200 if not problem else 400)

    # count how many people have actually signed in with a code
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT COUNT(*), SUM(CASE WHEN used THEN 1 ELSE 0 END)
                     FROM portal_2fa WHERE created_at > NOW() - INTERVAL '7 days'""")
        row = c.fetchone()
        c.execute("SELECT COUNT(*) FROM portal_trusted_devices WHERE expires_at > NOW()")
        devices = int((c.fetchone() or [0])[0] or 0)
        conn.close()
        state.update({'codes_sent_7d': int(row[0] or 0),
                      'codes_used_7d': int(row[1] or 0),
                      'remembered_devices': devices})
    except Exception as e:
        state['history_error'] = str(e)[:160]
    return jsonify(state)


@app.route('/api/card-fields', methods=['GET'])
@portal_or_manager
def card_fields_config():
    """What the browser needs to show the card fields.

    Only the public iFields key — the one designed to sit in a web page. The
    real gateway key stays on the server and never goes near a browser.
    """
    def describe(name):
        """Says whether a setting is really there, without revealing it.

        'Not set up' can mean four different things — missing, misspelt, still
        holding a placeholder, or set but the app not restarted — and they need
        different fixes.
        """
        raw = os.environ.get(name)
        if raw is None:
            return {'set': False, 'why': 'not present at all'}
        v = raw.strip()
        if not v:
            return {'set': False, 'why': 'present but empty'}
        if raw != v:
            return {'set': True, 'length': len(v),
                    'why': 'has spaces or a line break around it — that will be sent too'}
        if v.lower().startswith(('replace', 'your_', 'xxx', '<')):
            return {'set': False, 'why': 'still holding the placeholder text'}
        return {'set': True, 'length': len(v),
                'starts': v[:4] + '…', 'why': 'looks fine',
                'value_shape': v}

    gateway = describe('CARDKNOX_KEY')
    fields = describe('CARDKNOX_IFIELDS_KEY')

    # The two keys look nothing alike, and putting the gateway key in the
    # browser-facing setting would both fail and expose the real key in a web
    # page — so it is worth saying so rather than only reporting "not working".
    warnings = []
    fv = (fields.pop('value_shape', '') or '')
    gv = (gateway.pop('value_shape', '') or '')
    if fv and fv.lower().startswith('proc') and len(fv) < 60:
        warnings.append('The value in CARDKNOX_IFIELDS_KEY looks like the GATEWAY key '
                        '(it starts "proc"). The iFields key is a different, longer value '
                        'from the Cardknox portal. Putting the gateway key here would also '
                        'send it to the browser, which it must never be.')
    if gv and not gv.lower().startswith('proc'):
        warnings.append('CARDKNOX_KEY does not start the way the gateway key does — '
                        'worth checking the two were not swapped.')
    if any(k.startswith('APPSETTING_') for k in os.environ
           if 'CARDKNOX' in k.upper()):
        warnings.append('Azure also exposes each setting as APPSETTING_<name>; that is '
                        'normal and not a duplicate.')
    # anything named nearly right — a common cause of "but I added it"
    similar = sorted(k for k in os.environ
                     if 'CARD' in k.upper() and k not in ('CARDKNOX_KEY', 'CARDKNOX_IFIELDS_KEY'))
    return jsonify({
        'ifields_key': os.getenv('CARDKNOX_IFIELDS_KEY', '').strip(),
        'version': os.getenv('CARDKNOX_IFIELDS_VERSION', '2.15.2503.2601'),
        'ready': bool(fields['set']) and bool(gateway['set']),
        'gateway_key': gateway,
        'fields_key': fields,
        'similar_names_found': similar,
        'warnings': warnings,
        'app_started': _APP_STARTED,
        'app_started_note': 'server time (UTC) — Azure does not run on your clock',
    })


@app.route('/api/customers/<int:account_id>/cards', methods=['POST'])
@portal_or_manager
def customer_add_card(account_id):
    """Keep a new card on file.

    Receives a single-use token from Cardknox, not a card number — the number
    went from the customer's browser straight to Cardknox and never came here.
    """
    import cms_write
    d = request.json or {}
    try:
        # A card number arrives only when hosted fields are not configured.
        # It is passed straight through and never held anywhere.
        typed = (d.get('card_number') or '').replace(' ', '').replace('-', '')
        out = cms_write.save_card(
            account_id,
            card_token=(d.get('card_token') or typed),
            exp_month=d.get('exp_month'),
            exp_year=d.get('exp_year'),
            who=_who(),
            cvv_token=(d.get('cvv_token') or d.get('cvv') or None),
            cardholder=d.get('name'),
            zip_code=d.get('zip'),
            direct=bool(typed and not d.get('card_token')))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The card could not be saved.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/customers/<int:account_id>/cards/<int:card_id>', methods=['DELETE'])
@portal_or_manager
def customer_remove_card(account_id, card_id):
    """Take a saved card off the account (as the old CMS's "Delete bank card")."""
    import cms_write
    try:
        out = cms_write.remove_card(account_id, card_id, _who())
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The card could not be removed.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/customers/<int:account_id>/buy', methods=['POST'])
@portal_or_manager
def customer_buy_package(account_id):
    """Sell a package: charge a saved card and add the minutes."""
    import cms_write
    d = request.json or {}
    try:
        out = cms_write.buy_package(account_id, d.get('package_id'),
                                    d.get('card_id'), _who(), note=d.get('note'),
                                    confirmed=bool(d.get('confirmed')))
    except cms_write.NeedsConfirm as e:
        return jsonify({'ok': False, 'needs_confirm': True, 'error': str(e)}), 409
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The purchase could not be completed.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


def _is_team_leader_now(p=None):
    p = p if p is not None else _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not (p and p.get('e')):
        return False
    hit = _TL_CACHE.get(p['e'])
    if hit and time.time() - hit[0] < 300:
        return hit[1]
    ok = _team_leader_agents(p['e']) is not None
    _TL_CACHE[p['e']] = (time.time(), ok)
    return ok


def portal_manager_or_tl(f):
    """Managers, admins and team leaders."""
    from functools import wraps
    @wraps(f)
    def decorated(*args, **kwargs):
        p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
        if p and (p.get('m') or p.get('a') or _is_team_leader_now(p)):
            return f(*args, **kwargs)
        if p:
            return jsonify({'error': 'Only team leaders, managers and admins can change minutes.'}), 403
        return portal_manager_only(f)(*args, **kwargs)
    return decorated


@app.route('/api/customers/<int:account_id>/minutes', methods=['POST'])
@portal_manager_or_tl
def customer_adjust_minutes(account_id):
    """Change an account's minute balance, the way the CMS does — with a proper
    entry in the balance history. Team leaders, managers and admins."""
    import cms_write
    d = request.json or {}
    confirm = bool(d.get('confirm', False))
    try:
        out = cms_write.adjust_minutes(
            account_id,
            minutes_added=int(d.get('minutes') or 0),
            reason=d.get('reason'),
            who=_who(),
            dry_run=not confirm)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The balance could not be changed.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/calls/account', methods=['GET'])
@portal_or_manager
def call_account_lookup():
    """Whose account is this number — in the CMS's three groups."""
    import cms_db
    phone = request.args.get('phone')
    try:
        if not phone and request.args.get('call_id'):
            conn = cms_db._connect(); cu = conn.cursor()
            cu.execute('SELECT Phone FROM PhoneCallsLog WHERE Id = %s',
                       (int(request.args['call_id']),))
            r = cu.fetchone(); conn.close()
            phone = r[0] if r else None
        return jsonify(cms_db.find_account_by_phone(phone))
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'primary': None,
                        'others': [], 'associated': []}), 400


# ---------------------------------------------------------------- live calls --
# The CMS writes a PhoneCallsLog row the instant Asterisk reports a pickup, so
# the row is there within milliseconds. The delay was ours: a browser asking
# every few seconds. Instead one background reader watches the table a few
# times a second and pushes to whoever is connected, so an agent sees the
# caller as the phone is answered rather than seconds later.
_LIVE_CALLS = {'by_ext': {}, 'at': None, 'error': None}


def _live_calls_reader():
    """Reads the calls that are open right now, a few times a second."""
    import threading as _t, time as _time
    import cms_db

    def run():
        while True:
            try:
                conn = cms_db._connect(); cu = conn.cursor()
                cu.execute("""SELECT c.Id, c.Phone, c.Started, c.PickedUpTime,
                                     c.PickedUpBy, c.Agent, c.IsOutbound,
                                     c.DialStatus, c.CalledExtension,
                                     c.PreselectedAccountPhone, c.AccountToUse,
                                     c.AstriskUniqId,
                                     CASE WHEN c.Ended IS NULL THEN 0 ELSE 1 END
                              FROM PhoneCallsLog c
                              WHERE c.Started >= DATEADD(hour, -4, GETDATE())
                                AND (c.Ended IS NULL OR c.Ended >= DATEADD(minute, -15, GETDATE()))
                              ORDER BY c.Id""")
                by_ext = {}
                ended_uniqs = set()
                open_uniqs = set()
                while True:
                    r = cu.fetchone()
                    if not r:
                        break
                    if not r[12] and r[11]:
                        open_uniqs.add(str(r[11]).strip())
                    if r[12]:
                        # finished in the last 15 minutes — remembered so a
                        # worker that never heard "call ended" drops it now
                        if r[11]:
                            ended_uniqs.add(str(r[11]).strip())
                        continue
                    call = {'call_id': int(r[0]), 'phone': r[1],
                            'started': cms_db._plain(r[2]),
                            'picked_up': cms_db._plain(r[3]),
                            'outbound': bool(r[6]), 'status': r[7],
                            'called': r[8], 'live': True,
                            # the account the caller picked on the phone menu —
                            # how the old CMS knew the caller "verified"
                            'preselected': ((r[9] or r[10] or '').strip() or None),
                            'uniq': (str(r[11]).strip() if r[11] else None)}
                    for ext in {(r[4] or '').strip(), (r[5] or '').strip()}:
                        if ext:
                            # rows come oldest first, so the NEWEST open call
                            # wins. Before, the first one found won — and a call
                            # the CMS never closed kept beating the real one,
                            # which is how an agent saw the previous caller.
                            by_ext[ext] = call
                conn.close()
                table_by_uniq = {c['uniq']: c for c in by_ext.values() if c.get('uniq')}
                now_t = _time.time()
                # anything the phone system reported directly is fresher than
                # the table, so it wins — but only while the table agrees the
                # call is still open, or for a few seconds while the table
                # catches up. The app runs several workers and the "call ended"
                # message reaches only one of them; without this the others
                # kept showing a finished call until the next one arrived.
                for k, v in list(_LIVE_CALLS['by_ext'].items()):
                    if not v.get('from_phone_system'):
                        continue
                    if str(v.get('uniq') or '') in ended_uniqs:
                        continue                  # the CMS says this call is over
                    t = table_by_uniq.get(str(v.get('uniq') or ''))
                    if t and v.get('ringing') and by_ext.get(k) is not t:
                        # it rang here, but the CMS shows somebody else took
                        # it — stop showing it on this phone. Only the worker
                        # that heard the pickup used to clear this, so the
                        # others kept popping it up for the whole call.
                        continue
                    if t:
                        v['call_id'] = v.get('call_id') or t['call_id']
                        if t.get('preselected') and not v.get('preselected'):
                            v['preselected'] = t['preselected']
                    elif now_t - (v.get('event_t') or 0) > 20:
                        continue                  # over, or another worker heard the end
                    by_ext[k] = v
                # look the callers up now, while the phone rings, so the popup
                # has the account ready instead of waiting for it
                for c in by_ext.values():
                    _who_prefetch(c.get('phone'))
                    _who_prefetch(c.get('preselected'))
                _LIVE_CALLS['by_ext'] = by_ext
                # The calls the phone system told us about stay in memory until
                # "call ended" arrives — but that message reaches ONE worker, so
                # every other worker kept the call forever (up to 400 of them).
                # They were then counted as extra callers waiting: on Nov 17 the
                # page said 35 waiting while the phone system's queue had 7.
                # Now the CMS table decides: a call it shows as ended goes, and
                # one it does not show as open goes after two minutes (the
                # table normally has a call within a second).
                for u, c in list((_LIVE_CALLS.get('by_uniq') or {}).items()):
                    if u in ended_uniqs:
                        _LIVE_CALLS['by_uniq'].pop(u, None)
                    elif u not in open_uniqs and now_t - (c.get('event_t') or 0) > 120:
                        _LIVE_CALLS['by_uniq'].pop(u, None)
                _LIVE_CALLS['at'] = datetime.now()
                _LIVE_CALLS['error'] = None
            except Exception as e:
                _LIVE_CALLS['error'] = str(e)[:200]
                _time.sleep(3)          # back off when the database is unhappy
            # every worker runs this, so keep it gentle on the CMS
            _time.sleep(2.0)

    _t.Thread(target=run, daemon=True).start()


# NOTE: there was a Server-Sent Events stream here that pushed the caller to
# the agent as it happened. It held one worker per connected browser, and this
# app runs a small number of workers — so a few open tabs consumed all of them
# and the whole app stopped responding. Removed deliberately.
#
# Polling /api/my-call every couple of seconds costs almost nothing now that
# the phone system posts events straight into memory: the answer is a
# dictionary lookup, not a database query. The delay is a second or two rather
# than instant, which is the right trade for an app that stays up.


def _phone_live_note(uniq, event, phone=None):
    """Write what the phone system just said about a call where every worker
    can see it. Never allowed to slow down or break the event itself."""
    if not uniq:
        return
    try:
        conn = get_db(); cu = conn.cursor()
        if event == 'end':
            cu.execute("""INSERT INTO phone_live_calls (uniq, phone, ended_at, last_at)
                          VALUES (%s, %s, NOW(), NOW())
                          ON CONFLICT (uniq) DO UPDATE SET ended_at = NOW(), last_at = NOW()""",
                       (uniq, phone))
        elif event == 'pickup':
            cu.execute("""INSERT INTO phone_live_calls (uniq, phone, picked_up, last_at)
                          VALUES (%s, %s, TRUE, NOW())
                          ON CONFLICT (uniq) DO UPDATE SET picked_up = TRUE, last_at = NOW()""",
                       (uniq, phone))
        else:
            cu.execute("""INSERT INTO phone_live_calls (uniq, phone, last_at)
                          VALUES (%s, %s, NOW())
                          ON CONFLICT (uniq) DO UPDATE SET last_at = NOW(),
                            phone = COALESCE(phone_live_calls.phone, EXCLUDED.phone)""",
                       (uniq, phone))
        import random
        if random.random() < 0.01:
            cu.execute("DELETE FROM phone_live_calls WHERE last_at < NOW() - INTERVAL '2 days'")
        conn.commit(); conn.close()
    except Exception as e:
        print('[phone-event] could not record %s: %s' % (event, str(e)[:120]), flush=True)


_PHONE_STATES = {'at': 0, 'v': (False, {})}


def _phone_states():
    """(feed_on, {uniq: 'open' | 'answered' | 'ended'}) for the last few hours,
    the same for every worker. Cached for 3 seconds."""
    if time.time() - _PHONE_STATES['at'] < 3:
        return _PHONE_STATES['v']
    feed_on, states = False, {}
    try:
        conn = get_db(); cu = conn.cursor()
        cu.execute("""SELECT uniq, picked_up, ended_at IS NOT NULL,
                             last_at > NOW() - INTERVAL '10 minutes'
                      FROM phone_live_calls WHERE last_at > NOW() - INTERVAL '4 hours'""")
        for u, picked, ended, recent in cu.fetchall():
            states[str(u)] = 'ended' if ended else ('answered' if picked else 'open')
            feed_on = feed_on or bool(recent)
        conn.close()
    except Exception as e:
        print('[phone-states] ' + str(e)[:120], flush=True)
    _PHONE_STATES.update(at=time.time(), v=(feed_on, states))
    return feed_on, states


def _split_hung_up(waiting):
    """Callers the phone system has already said goodbye to are not waiting,
    even if the CMS never closed their call. Only positive word from the phone
    system takes a caller out — a call we heard nothing about stays counted."""
    feed_on, states = _phone_states()
    still, gone = [], []
    for w in waiting:
        st = states.get(str(w.get('uniq') or ''))
        w['phone_state'] = st
        (gone if st in ('ended', 'answered') else still).append(w)
    return still, gone, feed_on


@app.route('/api/phone-event', methods=['POST'])
def phone_event():
    """Every stage of a call, as Asterisk reports it.

    Accepts the CMS's own parameter names so the phone system can post the
    identical body to both places. The stages are:

      start    a call arrived, nobody is ringing yet
      queue    this extension is being tried right now
      pickup   this extension answered
      update   the caller chose an account or a gender
      end      the call is over

    Held in memory only. Nothing here decides anything about the call — the
    CMS keeps that job. This is so an agent's screen can keep up.
    """
    key = os.getenv('PHONE_EVENT_KEY', '')
    if key and request.headers.get('X-Event-Key') != key:
        return jsonify({'error': 'bad key'}), 403

    d = {}
    d.update(request.form.to_dict() or {})
    try:
        d.update(request.json or {})
    except Exception:
        pass
    low = {str(k).lower(): v for k, v in d.items()}

    def pick(*names):
        for n in names:
            v = low.get(n.lower())
            if v not in (None, ''):
                return v
        return None

    uniq = str(pick('AstriskUniqId', 'AsteriskUniqId', 'asteriskUniqueId', 'uniqueid') or '')
    status = str(pick('DialStatus', 'status') or '').strip()
    event = str(pick('event', 'type') or '').strip().lower()
    ext = str(pick('PickedUpBy', 'extension', 'exten') or '').strip()
    agent = str(pick('Agent') or '').strip()

    if not event:
        if pick('HungUpBy') or pick('AsteriskStateInfo'):
            event = 'end'
        elif pick('PickedUpBy'):
            event = 'pickup'
        elif pick('extension', 'exten'):
            event = 'queue'
        elif pick('AccountToUse', 'Gender', 'NewClient'):
            event = 'update'
        else:
            event = 'start'

    # New York time, like every call time read from the CMS. The server runs
    # on UTC, so datetime.now() put these 5 hours ahead of the CMS's own times
    # and a call that had just started showed "on a call · -17967s" (Nov 16).
    try:
        from zoneinfo import ZoneInfo
        now = datetime.now(ZoneInfo('America/New_York')).replace(tzinfo=None).isoformat()
    except Exception:
        now = (datetime.utcnow() - timedelta(hours=5)).isoformat()
    calls = _LIVE_CALLS.setdefault('by_uniq', {})
    # count each kind as it arrives, so it is obvious at a glance when the
    # phone system is sending some events but not others
    _seen = _LIVE_CALLS.setdefault('events_seen', {})
    _seen[event] = _seen.get(event, 0) + 1

    _phone_live_note(uniq, event, pick('Phone', 'CallerID', 'caller'))

    if event == 'end':
        import cms_db as _c
        gone = calls.pop(uniq, None)
        # the CMS works out IsMissed from the dial status when a call ends, so
        # the same status tells us straight away — no waiting for the table
        missed = _c.is_missed_status(status) and not (gone or {}).get('outbound')
        if missed:
            rec = dict(gone or {}, uniq=uniq, status=status,
                       ended=now, hung_up_by=pick('HungUpBy'))
            _LIVE_CALLS.setdefault('missed', []).insert(0, rec)
            del _LIVE_CALLS['missed'][60:]
        for k, v in list(_LIVE_CALLS['by_ext'].items()):
            if (uniq and str(v.get('uniq') or '') == uniq) or (ext and k == ext):
                _LIVE_CALLS['by_ext'].pop(k, None)
        _LIVE_CALLS['ended'] = {'uniq': uniq, 'at': now, 'status': status,
                                'hung_up_by': pick('HungUpBy'), 'missed': missed}
        return jsonify({'ok': True, 'event': 'end', 'missed': missed,
                        'was_tracking': bool(gone)})

    call = calls.get(uniq) or {
        'uniq': uniq, 'call_id': None, 'started': now,
        'phone': None, 'caller_name': None, 'called': None,
        'ringing_at': [], 'picked_up': None, 'live': True,
        'from_phone_system': True,
    }
    for field, names in (('phone', ('Phone', 'CallerID', 'caller')),
                         ('caller_name', ('CallersName', 'caller_name')),
                         ('called', ('CalledExtension', 'called')),
                         ('recording', ('RecordingFileUrl',)),
                         ('account_to_use', ('AccountToUse',)),
                         ('gender', ('Gender',)),
                         ('new_client', ('NewClient',))):
        v = pick(*names)
        if v not in (None, ''):
            call[field] = v
    if status:
        call['status'] = status
    if agent:
        call['outbound'] = True
        call['agent'] = agent
    import time as _tm
    call['event_t'] = _tm.time()
    _who_prefetch(call.get('phone'))
    _who_prefetch(call.get('account_to_use'))

    if event == 'queue' and ext:
        # this extension's phone is ringing right now
        call['ringing_at'] = [ext]
        call['picked_up'] = None
        _LIVE_CALLS['by_ext'][ext] = dict(call, ringing=True)
    elif event == 'pickup' and ext:
        call['picked_up'] = now
        call['answered_by'] = ext
        call['ringing_at'] = []
        # whoever was ringing but did not answer should stop showing it
        for k, v in list(_LIVE_CALLS['by_ext'].items()):
            if str(v.get('uniq') or '') == uniq and k != ext:
                _LIVE_CALLS['by_ext'].pop(k, None)
        _LIVE_CALLS['by_ext'][ext] = dict(call, ringing=False)
    elif event == 'start':
        pass                      # arrived, nobody ringing yet

    calls[uniq] = call
    # forget anything that never ended, after an hour
    if len(calls) > 400:
        for k in list(calls)[:100]:
            calls.pop(k, None)
    return jsonify({'ok': True, 'event': event, 'extension': ext or None})


@app.route('/api/dnd-check', methods=['GET'])
@portal_or_manager
def dnd_check_route():
    """Everyone on Do Not Disturb, for comparing against the CMS."""
    import cms_db
    try:
        return jsonify(cms_db.dnd_check())
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'on_dnd': []}), 400


@app.route('/api/staffing/clocker-check', methods=['GET'])
@portal_manager_only
def staffing_clocker_check():
    """What is really in the clock-in table — for when coverage reads as empty."""
    import cms_db
    try:
        return jsonify(cms_db.clocker_check(int(request.args.get('weeks') or 4)))
    except Exception as e:
        return jsonify({'error': str(e)[:250]}), 400


@app.route('/api/staffing', methods=['GET'])
@portal_manager_only
def staffing_route():
    """Where you are short of agents, where you have too many, and what to do.

    Turns the half-hour picture into something worth acting on: runs of hours
    that are short, how many are missing, and whether the shortfall can be
    covered by moving people from a quiet stretch on the same day or needs
    somebody extra.
    """
    import cms_db
    try:
        weeks = min(12, max(1, int(request.args.get('weeks') or 4)))
        target = float(request.args.get('service_level') or 0.80)
    except Exception:
        weeks, target = 4, 0.80
    try:
        picture = cms_db.staffing_picture(weeks=weeks, target_answered=target)
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'slots': []}), 400

    days = {1: 'Sunday', 2: 'Monday', 3: 'Tuesday', 4: 'Wednesday',
            5: 'Thursday', 6: 'Friday', 7: 'Saturday'}
    by_day = {}
    for s_ in picture['slots']:
        by_day.setdefault(s_['day'], []).append(s_)

    advice = []
    for dow, slots in sorted(by_day.items()):
        slots.sort(key=lambda x: x['minute'])
        # gather neighbouring short periods into one stretch, because "short at
        # 12:00, 12:30 and 13:00" is one problem, not three
        runs, current = [], None
        for s_ in slots:
            short = s_['gap'] <= -1
            if short and current:
                current['slots'].append(s_)
            elif short:
                current = {'slots': [s_]}
            elif current:
                runs.append(current); current = None
        if current:
            runs.append(current)

        surplus = [s_ for s_ in slots if s_['gap'] >= 1]
        spare_total = round(sum(s_['gap'] for s_ in surplus), 1)

        for run in runs:
            worst = min(s_['gap'] for s_ in run['slots'])
            short_by = int(round(abs(worst)))
            missed = round(sum(s_['missed_per_day'] for s_ in run['slots']), 1)
            start = run['slots'][0]['time']
            end_min = run['slots'][-1]['minute'] + picture['slot_minutes']
            # a stretch ending at midnight is the end of the day, not the start
            # of it — "00:00–00:00" told us nothing
            end = ('24:00' if end_min >= 24 * 60
                   else '%02d:%02d' % (end_min // 60, end_min % 60))
            hours = len(run['slots']) * picture['slot_minutes'] / 60.0

            # can a quiet stretch on the same day cover it?
            movable = [s_ for s_ in surplus
                       if s_['minute'] < run['slots'][0]['minute']
                       or s_['minute'] > run['slots'][-1]['minute']]
            can_move = min(short_by, int(spare_total)) if movable else 0
            where_from = ''
            if can_move:
                spots = sorted(movable, key=lambda x: -x['gap'])[:2]
                where_from = ' and '.join('%s (%s spare)' % (x['time'], x['gap']) for x in spots)

            if can_move >= short_by:
                what = ('Move %d agent%s into %s–%s from %s — the cover exists, '
                        'it is in the wrong place.'
                        % (short_by, '' if short_by == 1 else 's', start, end, where_from))
            elif can_move:
                what = ('Move %d from %s, and %d more still needed for %s–%s.'
                        % (can_move, where_from, short_by - can_move, start, end))
            else:
                what = ('%d more agent%s needed for %s–%s — there is no spare '
                        'anywhere else that day.'
                        % (short_by, '' if short_by == 1 else 's', start, end))

            advice.append({
                'day': days.get(dow, dow), 'day_number': dow,
                'from': start, 'to': end, 'hours': round(hours, 1),
                'short_by': short_by, 'missed_per_day': missed,
                'can_move': can_move, 'suggestion': what,
                'priority': round(missed * 2 + short_by * hours, 1),
            })

    over = []
    for dow, slots in sorted(by_day.items()):
        runs, current = [], None
        for s_ in sorted(slots, key=lambda x: x['minute']):
            spare = s_['gap'] >= 1
            if spare and current:
                current.append(s_)
            elif spare:
                current = [s_]
            elif current:
                runs.append(current); current = None
        if current:
            runs.append(current)
        for run in runs:
            if len(run) * picture['slot_minutes'] < 60:
                continue                     # half an hour spare is not a finding
            end_min = run[-1]['minute'] + picture['slot_minutes']
            over.append({
                'day': days.get(dow, dow),
                'from': run[0]['time'],
                'to': ('24:00' if end_min >= 24 * 60
                       else '%02d:%02d' % (end_min // 60, end_min % 60)),
                'spare': round(min(x['gap'] for x in run), 1),
                'calls_per_day': round(sum(x['calls_per_day'] for x in run), 1),
            })

    advice.sort(key=lambda a: -a['priority'])
    if picture.get('coverage_warning'):
        # without knowing who was working, "you are short 31 agents" is not a
        # finding, it is a broken query. Better to say nothing than to say that.
        return jsonify({
            'slots': picture['slots'], 'weeks': weeks, 'target': picture['target'],
            'coverage_warning': picture['coverage_warning'],
            'coverage_error': picture.get('coverage_error'),
            'clocker_rows': picture.get('clocker_rows', 0),
            'shortfalls': [], 'overstaffed': [],
            'total_short_hours': 0, 'missed_a_day': 0})
    return jsonify({
        'slots': picture['slots'], 'weeks': weeks, 'target': picture['target'],
        'shortfalls': advice[:20], 'overstaffed': sorted(over, key=lambda x: -x['spare'])[:12],
        'total_short_hours': round(sum(a['hours'] * a['short_by'] for a in advice), 1),
        'missed_a_day': round(sum(a['missed_per_day'] for a in advice), 1),
    })


@app.route('/api/callbacks/compare', methods=['GET'])
@portal_manager_only
def callbacks_compare():
    """Counts under each possible rule, to find the one matching the old CMS."""
    import cms_db
    try:
        return jsonify(cms_db.callback_compare(
            int(request.args.get('hours') or 48)))
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/work-note-shape', methods=['GET'])
@portal_or_manager
def work_note_shape_route():
    """Which column the old system puts the long text in — settles whether our
    note and title are the wrong way round."""
    import cms_db
    try:
        return jsonify(cms_db.work_note_shape())
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/callbacks', methods=['GET'])
@portal_or_manager
def callbacks_route():
    """Who still needs calling back."""
    import cms_db
    try:
        hours = min(168, max(1, int(request.args.get('hours') or 48)))
    except Exception:
        hours = 48
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    # Everyone sees ProClick's lines only. The Manager line's calls go to
    # managers and admins, and to anyone the CMS has enrolled on that line.
    scope = 'manager' if (not p or p.get('m') or p.get('a')) else 'proclick'
    if scope == 'proclick' and p and p.get('e'):
        try:
            if any('manager' in n.lower() for n in cms_db.employee_company_names(p.get('e'))):
                scope = 'manager'
        except Exception:
            pass
    ours = _callback_lines()
    try:
        out = _shared('callbacks:%s:%s' % (hours, scope), 15,
                      lambda: cms_db.callback_list(hours=hours, scope=scope, ours=ours))
        if p and not (p.get('m') or p.get('a')):
            out.pop('lines', None)       # the line list is for managers and admins
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'calls': [], 'count': 0}), 400


def _callback_lines():
    """The business lines whose missed calls go on the call-back list, as a
    manager chose them — or None for the default (ProClick's own lines)."""
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'callback_lines'")
        r = c.fetchone(); conn.close()
        if r and r[0]:
            v = json.loads(r[0])
            if isinstance(v, list):
                return [int(x) for x in v]
    except Exception:
        pass
    return None


@app.route('/api/callbacks/lines', methods=['POST'])
@portal_manager_only
def callback_lines_save():
    """Which business lines count as ours on the call-back list."""
    d = request.json or {}
    try:
        ids = sorted({int(x) for x in (d.get('ids') or [])})
    except Exception:
        return jsonify({'ok': False, 'error': 'Bad list.'}), 400
    conn = get_db(); c = conn.cursor()
    if d.get('reset'):
        c.execute("DELETE FROM app_settings WHERE key = 'callback_lines'")
    else:
        c.execute('''INSERT INTO app_settings (key, value, updated_at)
                     VALUES ('callback_lines', %s, CURRENT_TIMESTAMP)
                     ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=CURRENT_TIMESTAMP''',
                  (json.dumps(ids),))
    conn.commit(); conn.close()
    _shared_bust()
    try:
        import cms_write
        cms_write._log(_who(), {'table': 'app_settings', 'action': 'callback_lines',
                                'values': {'ids': ids, 'reset': bool(d.get('reset'))},
                                'committed': True})
    except Exception:
        pass
    return jsonify({'ok': True, 'meaning': 'Saved — the call-back list now counts %s.'
                    % ('ProClick\'s own lines' if d.get('reset') else '%d line(s)' % len(ids))})


@app.route('/api/callbacks/<int:call_id>/done', methods=['POST'])
@portal_or_manager
def callback_done(call_id):
    """Mark a missed call as dealt with — the same thing the CMS's
    MarkCallResolved does, so both systems agree on what is outstanding."""
    import cms_write
    who = _who()
    _shared_bust()
    try:
        out = cms_write.update('PhoneCallsLog', call_id,
                               {'Resolved': True,
                                'ResolvedBy': (who or {}).get('employee_id')},
                               who, dry_run=False)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not mark it done.',
                        'raw_error': str(e)[:300]}), 400
    _shared_bust()
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/agent-presence', methods=['GET'])
def agent_presence_feed():
    """Who was logged in to the CMS between two moments — for AgentMonitor's
    Coverage page, which checks every logged-in minute was screen-recorded.

    GET /api/agent-presence?from=2026-11-26T05:00:00&to=2026-11-27T05:00:00&key=...
    Same key as /api/agent-calls. At most 2 days per request.
    """
    import cms_db
    key = request.args.get('key', '')
    expected = (os.getenv('AGENT_MONITOR_KEY', '').strip()
                or os.getenv('PHONE_EVENT_KEY', '').strip())
    if not expected or key != expected:
        return jsonify({'error': 'wrong or missing key'}), 403
    try:
        frm = datetime.strptime((request.args.get('from') or '').replace('Z', '').replace('T', ' ')[:19], '%Y-%m-%d %H:%M:%S')
        to = datetime.strptime((request.args.get('to') or '').replace('Z', '').replace('T', ' ')[:19], '%Y-%m-%d %H:%M:%S')
    except Exception:
        return jsonify({'error': 'from and to must look like 2026-11-26T05:00:00'}), 400
    if to <= frm or (to - frm) > timedelta(days=2):
        return jsonify({'error': 'to must be after from, at most 2 days apart'}), 400
    try:
        out = cms_db._retrying(lambda: cms_db.presence_between(frm.strftime('%Y-%m-%d %H:%M:%S'),
                                                              to.strftime('%Y-%m-%d %H:%M:%S')))
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400
    return jsonify(out)


@app.route('/api/agent-calls', methods=['GET'])
def agent_calls_feed():
    """Every call across every extension since a moment in time.

    For AgentMonitor's poller. Machine-to-machine, so it takes a key rather
    than a sign-in.

    GET /api/agent-calls?since=2026-09-03T22:00:00Z&key=...

    Returns calls whose START or END falls after `since`, so a call that began
    before the cursor and finished after it is not missed — that is the normal
    case at any cycle boundary. Calls still running come back with ended null
    and in_progress true, and will appear again on a later pass once they end,
    which makes the feed safe to replay: every row carries call_id, so the
    receiving end can upsert rather than insert.

    `next_since` is what to send on the following call. It is deliberately a
    little BEHIND the newest row (by one second) because two calls can share a
    timestamp — moving the cursor exactly to the newest would skip the second
    one. Overlap is harmless when rows are upserted; a gap is not.
    """
    import cms_db
    key = request.args.get('key', '')
    expected = (os.getenv('AGENT_MONITOR_KEY', '').strip()
                or os.getenv('PHONE_EVENT_KEY', '').strip())
    if not expected or key != expected:
        return jsonify({'error': 'wrong or missing key'}), 403

    since = (request.args.get('since') or '').strip()
    if not since:
        return jsonify({'error': 'give a since timestamp, e.g. '
                                 'since=2026-09-03T22:00:00Z'}), 400
    try:
        cleaned = since.replace('Z', '').replace('T', ' ').split('+')[0].strip()
        datetime.strptime(cleaned[:19], '%Y-%m-%d %H:%M:%S')
    except Exception:
        return jsonify({'error': 'since must look like 2026-09-03T22:00:00Z'}), 400

    try:
        limit = min(2000, max(1, int(request.args.get('limit') or 500)))
    except Exception:
        limit = 500

    try:
        calls = cms_db.calls_since(cleaned[:19], limit=limit)
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'calls': []}), 400

    # recordings come back as a path; resolve them so the caller does not have
    # to know where they live
    base = RECORDING_BASE_DEFAULT
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'recording_base_url'")
        row = c.fetchone()
        conn.close()
        if row and row[0]:
            base = row[0]
    except Exception:
        pass
    for call in calls:
        url = call.get('recording_file_url') or ''
        call['recording_url'] = (
            url if url.lower().startswith(('http://', 'https://'))
            else (base.rstrip('/') + '/' + url.lstrip('/')) if url else None)

    newest = None
    for call in calls:
        for field in ('ended', 'started'):
            v = call.get(field)
            if v and (newest is None or v > newest):
                newest = v

    next_since = since
    if newest:
        try:
            t = datetime.strptime(str(newest)[:19], '%Y-%m-%dT%H:%M:%S')
            next_since = (t - timedelta(seconds=1)).strftime('%Y-%m-%dT%H:%M:%SZ')
        except Exception:
            next_since = str(newest)

    return jsonify({
        'calls': calls,
        'count': len(calls),
        'since': since,
        'next_since': next_since,
        'has_more': len(calls) >= limit,
        'server_time': datetime.now().strftime('%Y-%m-%dT%H:%M:%SZ'),
        'note': ('More calls were waiting than the limit — poll again straight '
                 'away with next_since before returning to your normal interval.'
                 if len(calls) >= limit else None),
    })


@app.route('/api/call-search', methods=['GET'])
@portal_or_manager
def call_search_route():
    """Find old calls by number or extension."""
    import cms_db
    try:
        days = min(730, max(1, int(request.args.get('days') or 90)))
    except Exception:
        days = 90
    try:
        return jsonify(cms_db.call_search(
            phone=(request.args.get('phone') or '').strip() or None,
            extension=(request.args.get('extension') or '').strip() or None,
            days=days))
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'calls': []}), 400


@app.route('/api/waiting', methods=['GET'])
@portal_or_manager
def waiting_route():
    """How many callers are holding right now."""
    import cms_db
    try:
        # every open screen asks this all day long: read once, given to all
        out = _shared('waiting', 2, cms_db.waiting_now, 6)
        if not out.get('error'):
            still, gone, _feed = _split_hung_up(out['waiting'])
            out['waiting'] = still
            out['count'] = len(still)
            out['longest_seconds'] = max([w['seconds'] for w in still] or [0])
            out['hung_up_not_closed'] = len(gone)
        # anything the phone system has told us but the table has not caught up
        # with — a call that has started and not been picked up
        # Only for the first moments of a call (the table normally catches up
        # within a second), and matched by the call's phone-system id as well —
        # a call the table already shows is not counted twice.
        live_extra = 0
        now_t = time.time()
        in_table = {str(w.get('uniq') or '') for w in out['waiting']} - {''}
        for call in list(_LIVE_CALLS.get('by_uniq', {}).values()):
            if call.get('picked_up') or call.get('ended') or call.get('outbound'):
                continue
            # still in the menu: the phone system has not offered it to an agent yet
            if not call.get('ringing_at'):
                continue
            if now_t - (call.get('event_t') or 0) > 90:
                continue
            if str(call.get('uniq') or '') in in_table:
                continue
            if any(w['call_id'] == call.get('call_id') for w in out['waiting']):
                continue
            live_extra += 1
        out['also_ringing'] = live_extra
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'count': 0, 'waiting': []}), 400


@app.route('/api/waiting/why', methods=['GET'])
@portal_or_manager
def waiting_why_route():
    """Why each caller is still waiting: the line they dialled, who it already
    rang, and what everyone who answers that line is doing right now."""
    import cms_db
    if not _can_hear_recordings():
        return jsonify({'error': 'For team leaders, QA and managers.'}), 403
    try:
        out = _shared('waiting_why', 5, lambda: cms_db.waiting_why(_overlay_calls))
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'waiting': []}), 400
    # Does the phone system itself still show the caller? Only worth saying when
    # it is actually sending us events; otherwise we simply do not know.
    # What the phone system said about each caller, from the shared record
    # (every worker sees the same). True = still holding, False = it already
    # ended or was answered and the CMS never closed it, None = no word.
    out = dict(out)
    still, gone, feed_on = _split_hung_up(list(out.get('waiting', [])))
    for x in still:
        x['phone_system_still_has_it'] = True if x.get('phone_state') == 'open' else None
    for x in gone:
        x['phone_system_still_has_it'] = False
    out['waiting'] = still
    out['hung_up_not_closed'] = [{'phone': x.get('phone'), 'caller_name': x.get('caller_name'),
                                  'seconds': x.get('seconds'), 'called': x.get('called'),
                                  'line': x.get('line'), 'phone_state': x.get('phone_state')} for x in gone]
    out['phone_feed_on'] = feed_on
    return jsonify(out)


@app.route('/api/queue-kinds', methods=['GET'])
@portal_manager_only
def queue_kinds_route():
    """What the queue log really contains — for working out whether an express
    queue is distinguishable at all."""
    import cms_db
    try:
        return jsonify(cms_db.queue_kinds())
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/call-flow', methods=['GET'])
@portal_or_manager
def call_flow_route():
    """Calls as they happen, with what the phone system has told us directly
    merged in — so a call that is ringing right now shows which extensions it
    is trying before any of it reaches the database."""
    import cms_db
    # search: q is a phone number (5+ digits), an extension (up to 4 digits)
    # or a name; ext = one agent; kind = answered / missed / outbound; days
    # reaches back past the live three hours
    q = (request.args.get('q') or '').strip()[:60]
    ext = (request.args.get('ext') or '').strip()[:6]
    kind = (request.args.get('kind') or '').strip().lower()
    kind = kind if kind in ('answered', 'missed', 'outbound') else None
    qd = ''.join(ch for ch in q if ch.isdigit())
    phone = name = None
    if q and qd and len(qd) == len(q.replace(' ', '').replace('-', '').replace('(', '').replace(')', '').replace('+', '')):
        if len(qd) >= 5: phone = qd
        elif not ext: ext = qd
    elif q:
        name = q
    try:
        days = max(0, min(90, int(request.args.get('days') or 0)))
    except ValueError:
        days = 0
    searching = bool(phone or ext or kind or name or days)
    minutes = days * 1440 if days else int(request.args.get('minutes') or 180)
    try:
        def read():
            return cms_db.call_flow(minutes, limit=(100 if searching else 40),
                                    phone=phone, ext=ext, kind=kind, name=name)
        # the plain view is the same for everyone and asked for all day long: read once, given to all
        out = read() if searching else _shared('call_flow:%d' % minutes, 2, read)
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'calls': []}), 400
    out['searching'] = searching

    # anything the phone system reported that has not reached the table yet
    known = {str(c.get('uniq') or '') for c in out['calls']}
    live = []
    for call in _LIVE_CALLS.get('by_uniq', {}).values():
        if str(call.get('uniq') or '') in known:
            continue
        # a search only shows the live calls that fit it
        if name or (kind and kind != ('outbound' if call.get('outbound') else 'answered')):
            continue
        if phone and phone[-10:] not in ''.join(ch for ch in str(call.get('phone') or '') if ch.isdigit()):
            continue
        if ext and str(call.get('answered_by') or '') != ext and ext not in [str(e) for e in (call.get('ringing_at') or [])]:
            continue
        live.append({
            'call_id': call.get('call_id'), 'uniq': call.get('uniq'),
            'phone': call.get('phone'), 'caller_name': call.get('caller_name'),
            'started': call.get('started'), 'ended': None,
            'picked_up': call.get('picked_up'),
            'answered_by': call.get('answered_by'),
            'status': call.get('status') or ('IN PROGRESS' if call.get('picked_up') else 'RINGING'),
            'outbound': bool(call.get('outbound')), 'called': call.get('called'),
            'recording': call.get('recording'), 'missed': False,
            'live': True, 'from_phone_system': True,
            'tried': [{'extension': e, 'result': 'ringing now'}
                      for e in (call.get('ringing_at') or [])],
        })
    # Everything in ONE list sorted by time. Putting the memory-only calls in
    # front meant a call ringing right now could appear below one that started
    # two minutes earlier — the feed looked out of order because it was.
    out['calls'] = live + out['calls']
    out['calls'].sort(key=lambda c: str(c.get('started') or ''), reverse=True)
    out['live_now'] = len([c for c in out['calls'] if c.get('live')])
    out['ringing_now'] = len([c for c in out['calls']
                              if c.get('live') and not c.get('answered_by')])
    return jsonify(out)


_CB_CACHE = {}


def _callback_api(hours):
    """Igor's missed-call / callback API on the phone system (Nov 15).

    Settings (Azure → Environment variables):
      CALLBACK_API_URL  the full address of the endpoint
      CALLBACK_API_KEY  the key he gives us (sent as X-API-Key and as a Bearer token)
    It takes from / to (default: last 48 hours, at most 31 days) and returns
    one row per ProClick missed call: call_id, caller_number, missed_at,
    callback_status (waiting / postponed till morning / dialed),
    callback_dialed_at, callback_agent, callback_call_id, callback_answered,
    callback_talk_seconds. Cached 30 seconds — the Live badge asks often."""
    url = os.getenv('CALLBACK_API_URL', '').strip()
    if not url:
        return None
    hours = max(1, min(int(hours), 31 * 24))
    hit = _CB_CACHE.get(hours)
    if hit and time.time() - hit[0] < 30:
        return hit[1]
    # the phone system keeps New York time; this server runs on UTC
    try:
        from zoneinfo import ZoneInfo
        now = datetime.now(ZoneInfo('America/New_York')).replace(tzinfo=None)
    except Exception:
        now = datetime.utcnow() - timedelta(hours=5)
    q = urllib.parse.urlencode({'from': (now - timedelta(hours=hours)).strftime('%Y-%m-%d %H:%M:%S'),
                                'to': now.strftime('%Y-%m-%d %H:%M:%S')})
    key = os.getenv('CALLBACK_API_KEY', '').strip()
    headers = {'Accept': 'application/json', 'User-Agent': 'ProClick-CMS/1.0'}
    if key:
        headers['X-API-Key'] = key
        headers['Authorization'] = 'Bearer ' + key
    req = urllib.request.Request(url + ('&' if '?' in url else '?') + q, headers=headers)
    with urllib.request.urlopen(req, timeout=12) as resp:
        data = json.loads(resp.read().decode('utf-8', 'replace') or '[]')
    if isinstance(data, dict):           # {"calls": [...]} or {"data": [...]}
        data = next((data[k] for k in ('calls', 'data', 'items', 'results', 'missed_calls')
                     if isinstance(data.get(k), list)), [])
    rows = [r for r in data if isinstance(r, dict)]
    _CB_CACHE[hours] = (time.time(), rows)
    return rows


def _cb_from_api(r):
    """One row of Igor's API, in words, as (state, text, when)."""
    st = str(r.get('callback_status') or '').strip().lower()
    when = r.get('callback_dialed_at') or None
    agent = str(r.get('callback_agent') or '').strip()
    if st.startswith('postpon'):
        return 'later', 'missed after hours \u2014 called back in the morning', None
    if st == 'dialed':
        who = (' by ext ' + agent) if agent.isdigit() else ''
        ans = r.get('callback_answered')
        if ans is True or str(ans).lower() in ('1', 'true', 'yes'):
            talk = int(r.get('callback_talk_seconds') or 0)
            return 'answered', 'callback answered%s \u00b7 talked %d:%02d' % (who, talk // 60, talk % 60), when
        if ans is False or str(ans).lower() in ('0', 'false', 'no'):
            return 'noanswer', 'callback dialed%s \u2014 no answer' % who, when
        return 'dialed', 'callback dialed' + who, when
    return 'waiting', 'waiting for the automatic callback', None


def _add_callback_status(out, hours):
    """Says, for each missed call, what the automatic callback did about it
    (from Igor's API), and counts each person once — their newest missed call
    decides. Matched by the call's phone-system id, or by the caller's number."""
    calls = out.get('calls') or []
    try:
        rows = _callback_api(hours)
    except Exception as e:
        out['callback_error'] = "Couldn't reach the phone system's callback API: " + str(e)[:160]
        return
    if rows is None:
        return                                   # not set up yet: the plain view
    digits = lambda v: ''.join(ch for ch in str(v or '') if ch.isdigit())[-10:]
    by_id, by_num = {}, {}
    for r in sorted(rows, key=lambda x: str(x.get('missed_at') or ''), reverse=True):
        cid = str(r.get('call_id') or '')
        if cid:
            by_id.setdefault(cid, r)
        d = digits(r.get('caller_number'))
        if len(d) == 10:
            by_num.setdefault(d, r)              # newest for that caller
    for c in calls:
        d = digits(c.get('phone'))
        r = by_id.get(c.get('uniq') or '') or (by_num.get(d) if len(d) == 10 else None)
        if r is None:
            c['cb'] = {'state': 'gone', 'text': 'not on the callback list'}
        else:
            st, text, when = _cb_from_api(r)
            c['cb'] = {'state': st, 'text': text, 'when': when}
    people = {}
    for c in calls:
        if c.get('resolved_by'):
            continue
        d = digits(c.get('phone')) or str(c.get('call_id'))
        people.setdefault(d, (c.get('cb') or {}).get('state', 'gone'))
    n = lambda *states: sum(1 for v in people.values() if v in states)
    out['callback'] = {
        'people': len(people),
        'in_line': n('waiting'), 'later': n('later'),
        'dialed': n('dialed'), 'answered': n('answered'), 'noanswer': n('noanswer'),
        'gone': n('gone'), 'manager': 0, 'through': 0, 'business': 0,
        'rows_read': len(rows),
    }


@app.route('/api/missed-calls', methods=['GET'])
@portal_or_manager
def missed_calls_route():
    """Callers nobody reached, and whether they have got through since."""
    import cms_db
    try:
        hours = min(720, max(1, int(request.args.get('hours') or 48)))
    except Exception:
        hours = 48
    try:
        out = cms_db.missed_calls(hours,
                                  include_resolved=(request.args.get('all') == '1'))
        # anything the phone system told us in the last few minutes, before the
        # CMS has written it
        out['just_now'] = _LIVE_CALLS.get('missed', [])[:10]
        # what the automatic callback did — from Igor's API, never his databases
        try:
            _add_callback_status(out, hours)
        except Exception as e:
            out['callback_error'] = 'Callback status: ' + str(e)[:160]
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'calls': []}), 400


@app.route('/api/missed-calls/pattern', methods=['GET'])
@portal_or_manager
def missed_calls_pattern():
    """Which hours of the day calls go unanswered."""
    import cms_db
    try:
        return jsonify(cms_db.missed_by_hour(int(request.args.get('days') or 7)))
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'by_hour': []}), 400


@app.route('/api/phone-event/check', methods=['GET'])
def phone_event_check():
    """Lets whoever wired up the phone system confirm events are arriving.

    Guarded by the same key they already have, so they can check their own
    work without needing an account here.
    """
    key = os.getenv('PHONE_EVENT_KEY', '')
    if key and request.args.get('key') != key and request.headers.get('X-Event-Key') != key:
        return jsonify({'error': 'bad key'}), 403
    calls = list(_LIVE_CALLS.get('by_uniq', {}).values())
    missed = _LIVE_CALLS.get('missed', [])
    seen = _LIVE_CALLS.setdefault('events_seen', {})
    return jsonify({
        'received_anything': bool(calls or missed or _LIVE_CALLS.get('ended')),
        # which kinds have ever arrived — the quickest way to see that the
        # phone system is sending some events but not others
        'events_seen': seen,
        'missing_events': [e for e in ('start', 'queue', 'pickup', 'end')
                           if not seen.get(e)],
        'agents_showing_a_caller': len(_LIVE_CALLS['by_ext']),
        'calls_being_tracked': len(calls),
        'recent': [{'uniq': c.get('uniq'), 'phone': c.get('phone'),
                    'ringing_at': c.get('ringing_at'),
                    'answered_by': c.get('answered_by')} for c in calls[-10:]],
        'last_ended': _LIVE_CALLS.get('ended'),
        'recent_missed': [{'phone': m.get('phone'), 'status': m.get('status'),
                           'ended': m.get('ended')} for m in missed[:5]],
        'now': datetime.now().isoformat(),
    })


@app.route('/api/phone-event/recent', methods=['GET'])
@portal_or_manager
def phone_event_recent():
    """What the phone system has told us — for checking the wiring works."""
    calls = _LIVE_CALLS.get('by_uniq', {})
    return jsonify({
        'live_calls': list(calls.values())[-25:],
        'by_extension': {k: {'phone': v.get('phone'), 'ringing': v.get('ringing'),
                             'answered': bool(v.get('picked_up'))}
                         for k, v in _LIVE_CALLS['by_ext'].items()},
        'last_ended': _LIVE_CALLS.get('ended'),
        'reader_last_ran': (_LIVE_CALLS['at'].isoformat() if _LIVE_CALLS.get('at') else None),
        'reader_error': _LIVE_CALLS.get('error'),
    })


# Small caches so a poll costs nothing. Without these, every agent asking
# "am I on a call?" opened a CMS connection and ran five queries — thirty
# agents once a second would be a hundred and fifty queries a second against
# the phone system's database, which is why polling felt expensive.
_EXT_CACHE = {}          # employee id -> (extension, when we looked)
_WHO_CACHE = {}          # phone number -> (accounts, when we looked)


def _extension_for(employee_id, max_age=600):
    """An agent's extension. Looked up once and kept — it does not change
    during a shift, and re-reading it every second is pure waste."""
    import time as _t
    import cms_db
    key = int(employee_id)
    hit = _EXT_CACHE.get(key)
    if hit and (_t.time() - hit[1]) < max_age:
        return hit[0]
    try:
        conn = cms_db._connect(); cu = conn.cursor()
        cu.execute('SELECT Extension FROM Employee WHERE Id = %s', (key,))
        r = cu.fetchone(); conn.close()
        ext = (r[0] or '').strip() if r else None
    except Exception:
        return hit[0] if hit else None       # keep using the old one
    _EXT_CACHE[key] = (ext, _t.time())
    return ext


def _who_key(phone):
    d = ''.join(ch for ch in str(phone or '') if ch.isdigit())
    return d[-10:] if len(d) >= 7 else str(phone or '')


_WHO_PENDING = set()
_WHO_SLOTS = None
_WHO_KEEP = 1800          # who a number belongs to does not change during a call


# The minutes on an account change all day (work, a new package), so the popup never
# takes them from the 30-minute memory above: they are read again for every call.
_MIN_CACHE = {}          # account id -> (minutes or None if they could not be read, when)
_MIN_PENDING = set()
_MIN_SEEN = {}           # call -> when this worker first showed it


def _who_accounts(who):
    who = who or {}
    return [a for a in [who.get('primary')] + (who.get('others') or []) + (who.get('associated') or []) if a]


def _who_ids(who):
    return [a['id'] for a in _who_accounts(who)]


def _minutes_refresh(ids):
    """Read these accounts' minutes in the background, unless they were read in the last 20 seconds."""
    import time as _t, threading as _th
    now = _t.time()
    ids = [i for i in ids if i not in _MIN_PENDING and now - _MIN_CACHE.get(i, (0, 0))[1] > 20]
    if not ids:
        return
    _MIN_PENDING.update(ids)

    def run():
        try:
            import cms_db
            got = cms_db.minutes_left(ids)
        except Exception as e:
            print('[popup] minutes not read: ' + str(e)[:120])
            got = {}
        for i in ids:
            _MIN_CACHE[i] = (got.get(i), _t.time())
            _MIN_PENDING.discard(i)
        if len(_MIN_CACHE) > 3000:
            for k in list(_MIN_CACHE)[:1000]:
                _MIN_CACHE.pop(k, None)
    _th.Thread(target=run, daemon=True).start()


def _popup_minutes(call, who, ver):
    """(who, verification, ready) with the minutes as they are on this call. Not ready = being read."""
    import time as _t
    acc = (ver or {}).get('account')
    ids = set(_who_ids(who)) | ({acc['id']} if acc else set())
    if not ids:
        return who, ver, True
    key = str(call.get('uniq') or call.get('call_id') or call.get('phone') or '')
    first = _MIN_SEEN.setdefault(key, _t.time())
    if len(_MIN_SEEN) > 1000:
        for k in list(_MIN_SEEN)[:500]:
            _MIN_SEEN.pop(k, None)
    _minutes_refresh(ids)
    if any(_MIN_CACHE.get(i, (0, 0))[1] < first - 21 for i in ids):
        return who, ver, False
    fresh = lambda a: dict(a, minutes_left=_MIN_CACHE[a['id']][0])
    if who:
        who = dict(who, primary=fresh(who['primary']) if who.get('primary') else None,
                   others=[fresh(a) for a in who.get('others') or []],
                   associated=[fresh(a) for a in who.get('associated') or []])
    if acc:
        ver = dict(ver, account=fresh(acc))
    return who, ver, True


def _who_prefetch(phone):
    """Start looking a number up in the background, if it is not known yet.
    Never waits — the popup must not sit behind a database search."""
    import time as _t, threading as _th
    global _WHO_SLOTS
    key = _who_key(phone)
    if len(key) < 7 or key in _WHO_PENDING or len(_WHO_PENDING) > 20:
        return
    hit = _WHO_CACHE.get(key)
    if hit and (_t.time() - hit[1]) < _WHO_KEEP:
        _minutes_refresh(_who_ids(hit[0]))   # who it is stays the same; the minutes do not
        return
    if _WHO_SLOTS is None:
        _WHO_SLOTS = _th.BoundedSemaphore(2)   # at most two searches at once per worker
    _WHO_PENDING.add(key)

    def run():
        try:
            with _WHO_SLOTS:
                _who_is_calling(phone, max_age=_WHO_KEEP)
        finally:
            _WHO_PENDING.discard(key)
    _th.Thread(target=run, daemon=True).start()


def _who_now(phone):
    """(accounts, ready) from what is already known; starts a lookup if not."""
    key = _who_key(phone)
    hit = _WHO_CACHE.get(key)
    if hit:
        return hit[0], True
    if len(key) < 7:
        return {'phone': phone, 'primary': None, 'others': [], 'associated': []}, True
    _who_prefetch(phone)
    return None, False


def _who_is_calling(phone, max_age=120):
    """Who a number belongs to. Cached briefly, because the answer cannot
    change during one call and this is three queries each time."""
    import time as _t
    import cms_db
    key = _who_key(phone)
    hit = _WHO_CACHE.get(key)
    if hit and (_t.time() - hit[1]) < max_age:
        return hit[0]
    try:
        who = cms_db.find_account_by_phone(phone)
    except Exception:
        if not hit:
            # remember the failure for a few seconds so the popup is not stuck
            # on "looking up"; it is tried again shortly
            _WHO_CACHE[key] = (None, _t.time() - max_age + 10)
        return hit[0] if hit else None
    _WHO_CACHE[key] = (who, _t.time())
    for a in _who_accounts(who):
        _MIN_CACHE[a['id']] = (a['minutes_left'], _t.time())
    if len(_WHO_CACHE) > 500:
        for k in list(_WHO_CACHE)[:200]:
            _WHO_CACHE.pop(k, None)
    return who


@app.route('/api/my-scores', methods=['GET'])
@portal_or_manager
def my_scores():
    """An agent's OWN QA scores, so they can follow their own progress.

    Only ever the signed-in person's calls (matched by their extension) — never
    anyone else's — and without the recording or the full transcript: what was
    scored, the coaching, and which rules were missed. A rule QA marked as the
    AI's mistake is left out, so an agent is never shown a flag that was
    overturned."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not (p and p.get('e')):
        return jsonify({'error': 'Sign in to the CMS to see your scores.'}), 403
    ext = _extension_for(p['e'])
    if not ext:
        return jsonify({'error': 'Your employee record has no extension, so your calls cannot be found.'}), 400
    try:
        days = max(1, min(180, int(request.args.get('days') or 30)))
    except Exception:
        days = 30
    scored = "status IN ('Passed', 'Review', 'Critical') AND overall_score IS NOT NULL"
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    try:
        c.execute("""SELECT COUNT(*) AS calls, ROUND(AVG(overall_score)) AS avg_score,
                            ROUND(AVG(notes_score)) AS avg_notes,
                            SUM(CASE WHEN status = 'Critical' THEN 1 ELSE 0 END) AS critical,
                            MIN(overall_score) AS worst, MAX(overall_score) AS best
                     FROM calls WHERE agent_extension = %s AND """ + scored + """
                       AND created_at >= NOW() - (%s || ' days')::interval""", (ext, str(days)))
        totals = dict(c.fetchone() or {})
        # the same figures for the period before, to show the direction
        c.execute("""SELECT COUNT(*) AS calls, ROUND(AVG(overall_score)) AS avg_score
                     FROM calls WHERE agent_extension = %s AND """ + scored + """
                       AND created_at >= NOW() - (%s || ' days')::interval
                       AND created_at < NOW() - (%s || ' days')::interval""",
                  (ext, str(days * 2), str(days)))
        before = dict(c.fetchone() or {})
        c.execute("""SELECT to_char(date_trunc('week', created_at AT TIME ZONE 'UTC' AT TIME ZONE 'America/New_York'), 'YYYY-MM-DD') AS week,
                            COUNT(*) AS calls, ROUND(AVG(overall_score)) AS avg_score,
                            ROUND(AVG(notes_score)) AS avg_notes
                     FROM calls WHERE agent_extension = %s AND """ + scored + """
                       AND created_at >= NOW() - INTERVAL '12 weeks'
                     GROUP BY 1 ORDER BY 1""", (ext,))
        weeks = [dict(r) for r in c.fetchall()]
        c.execute("""SELECT call_id, created_at, account_name, duration, overall_score, status,
                            notes_score, notes_feedback, coaching_notes, positive_highlights, summary
                     FROM calls WHERE agent_extension = %s AND """ + scored + """
                       AND created_at >= NOW() - (%s || ' days')::interval
                     ORDER BY created_at DESC LIMIT 60""", (ext, str(days)))
        rows = [dict(r) for r in c.fetchall()]
        ids = [r['call_id'] for r in rows]
        missed = {}
        common = []
        if ids:
            c.execute("""SELECT rr.call_id, rr.rule_description, rr.severity, rr.evidence
                         FROM rule_results rr
                         WHERE rr.call_id = ANY(%s) AND rr.passed = FALSE
                           AND NOT EXISTS (SELECT 1 FROM flag_reviews f
                                           WHERE f.call_id = rr.call_id AND f.marked_ai_mistake
                                             AND f.flag_rule = rr.rule_description)""", (ids,))
            for r in c.fetchall():
                missed.setdefault(r['call_id'], []).append(
                    {'rule': r['rule_description'], 'severity': r['severity'],
                     'evidence': (r['evidence'] or '')[:300]})
            from collections import Counter
            cnt = Counter(m['rule'] for lst in missed.values() for m in lst)
            common = [{'rule': k, 'times': v} for k, v in cnt.most_common(5)]
    finally:
        conn.close()
    calls_out = []
    for r in rows:
        calls_out.append({
            'when': (r['created_at'].isoformat() + 'Z') if r.get('created_at') else None,
            'customer': r.get('account_name'), 'duration': r.get('duration'),
            'score': r.get('overall_score'), 'status': r.get('status'),
            'notes_score': r.get('notes_score'), 'notes_feedback': r.get('notes_feedback'),
            'coaching': r.get('coaching_notes'), 'well_done': r.get('positive_highlights'),
            'summary': r.get('summary'), 'missed': missed.get(r['call_id'], [])})
    num = lambda v: (int(v) if v is not None else None)
    return jsonify({
        'days': days, 'name': p.get('n'), 'extension': ext,
        'totals': {k: num(v) for k, v in totals.items()},
        'before': {k: num(v) for k, v in before.items()},
        'weeks': [{'week': w['week'], 'calls': num(w['calls']), 'avg_score': num(w['avg_score']),
                   'avg_notes': num(w['avg_notes'])} for w in weeks],
        'common_misses': common, 'calls': calls_out})


@app.route('/api/my-call', methods=['GET'])
@portal_or_manager
def my_current_call():
    """The call this agent is on, and who it appears to be.

    Answered from memory: the phone system posts events straight in, and a
    background reader keeps the same map current from the call log. So the
    usual case — no call, or the same call as a moment ago — touches no
    database at all, which is what makes asking every second reasonable.
    """
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not (p and p.get('e')):
        return jsonify({'call': None, 'reason': 'no CMS sign-in'})
    ext = _extension_for(p['e'])
    if not ext:
        return jsonify({'call': None, 'reason': 'no extension on this employee record'})

    call = _LIVE_CALLS['by_ext'].get(ext)
    if not call:
        return jsonify({'call': None, 'extension': ext})
    # answer at once with whatever is known; the account search runs in the
    # background and the next poll (a second or two later) carries it. Before,
    # this request waited for the search, and a slow one held the popup back
    # until the call was nearly over.
    who, ready = _who_now(call.get('phone'))
    ver = _call_verification(call, who) if ready else None
    if ver is False:
        ready, ver = False, None
    if ready:
        who, ver, ready = _popup_minutes(call, who, ver)
    out = dict(call)
    out.pop('event_t', None)
    try:
        prim = (who or {}).get('primary') or {}
        if prim.get('id') and _is_birthday(_people_dates().get(('account', int(prim['id'])))):
            who = dict(who); who['primary'] = dict(prim, birthday_today=True)
    except Exception:
        pass
    return jsonify({'call': out, 'who': who, 'extension': ext,
                    'looking_up': not ready, 'verification': ver})


def _call_verification(call, who):
    """Did the caller verify an account — exactly the old CMS's three cases.

    * They picked an account on the phone menu, and their number belongs to it
      (its main number, one of its other numbers, or linked to it before):
      verified — "do NOT ask for the account number again".
    * They picked one, but this number is not on that account: "account is not
      verified with this number — verify the name on the account".
    * They picked nothing: "the caller did not verify an account".
    The old CMS did this in the browser (IsAssociatedAccount); here it is one
    lookup on the server, cached with the rest of the caller information."""
    if call.get('outbound'):
        return None
    sel = ''.join(ch for ch in str(call.get('preselected') or call.get('account_to_use') or '') if ch.isdigit())[-10:]
    if len(sel) < 7:
        return {'state': 'not_verified', 'text': 'Caller did not verify an account'}
    chosen, ready = _who_now(sel)
    if not ready:
        return False                    # still looking; the next poll has it
    chosen = chosen or {}
    acc = chosen.get('primary')            # the account whose main number they entered
    if not acc:
        return {'state': 'not_created', 'selected': sel,
                'text': 'Caller chose account %s — there is no account with that number' % sel}
    who = who or {}
    mine = {a['id'] for a in ([who['primary']] if who.get('primary') else [])
            + (who.get('others') or []) + (who.get('associated') or [])}
    base = {'selected': sel, 'account': acc}
    if acc['id'] in mine:
        return dict(base, state='verified',
                    text='Caller chose account %s and is calling from its number — do NOT ask for the account number again' % sel)
    return dict(base, state='not_matching',
                text='Caller chose account %s, but this number is not on that account — verify the name on the account' % sel)


def _plain_dt(v):
    try:
        return v.isoformat()
    except Exception:
        return (str(v) if v is not None else None)


@app.route('/api/my-call/why', methods=['GET'])
@portal_or_manager
def why_no_popup():
    """Why the caller popup is not appearing for this agent.

    There are five separate reasons it can stay silent and they look identical
    from the outside, so this reports which one it is rather than leaving it to
    be guessed at.
    """
    import cms_db
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    out = {'signed_in_as': (p or {}).get('n'), 'employee_id': (p or {}).get('e')}
    if not (p and p.get('e')):
        out['problem'] = 'Signed in, but this account is not linked to a CMS employee record.'
        return jsonify(out)

    ext = _extension_for(p['e'])
    out['extension'] = ext
    if not ext:
        out['problem'] = ('This employee record has no extension, so no call can be '
                          'matched to them. Add one on the Agents page.')
        return jsonify(out)

    # what the phone system has told us, for anybody
    by_ext = _LIVE_CALLS.get('by_ext', {})
    out['extensions_with_a_live_call'] = sorted(by_ext.keys())
    out['this_extension_has_a_call'] = ext in by_ext
    out['calls_tracked'] = len(_LIVE_CALLS.get('by_uniq', {}))
    out['last_event_seen'] = _LIVE_CALLS.get('last_event')

    # and what the call log says, independently of the events
    try:
        cu = cms_db._connect().cursor()
        cu.execute("""SELECT TOP 3 Id, Phone, Started, PickedUpBy, Agent, Ended
                      FROM PhoneCallsLog
                      WHERE (PickedUpBy = %s OR Agent = %s)
                        AND Started >= DATEADD(hour, -2, GETDATE())
                      ORDER BY Started DESC""", (ext, ext))
        rows = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            rows.append({'call_id': int(r[0]), 'phone': r[1], 'started': _plain_dt(r[2]),
                         'picked_up_by': r[3], 'agent': r[4],
                         'ended': _plain_dt(r[5])})
        out['their_recent_calls'] = rows
    except Exception as e:
        out['call_log_error'] = str(e)[:180]

    if out['this_extension_has_a_call']:
        out['problem'] = None
        out['note'] = 'A call IS showing for this extension — the popup should be visible.'
    elif not out['extensions_with_a_live_call']:
        out['problem'] = ('The phone system has not reported ANY live call to us. Either no '
                          'call is happening, or Igor is not posting queue/pickup events.')
    elif out.get('their_recent_calls'):
        out['problem'] = ('Calls exist for this extension in the log, but no live event has '
                          'arrived for it. The pickup event may not be sent for this agent.')
    else:
        out['problem'] = ('Other extensions have live calls but this one does not — most '
                          'likely the extension on the employee record does not match the '
                          'one the phone system uses.')
    return jsonify(out)


@app.route('/api/calls/associate', methods=['POST'])
@portal_or_manager
def associate_caller_number():
    """Link a number to an account so the caller is recognised next time."""
    import cms_db
    d = request.json or {}
    try:
        added = cms_db.associate_number(d.get('account_id'), d.get('phone'))
        return jsonify({'ok': True, 'linked': added})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:200]}), 400


@app.route('/api/work/start', methods=['POST'])
@portal_or_manager
def work_start():
    """Begin working on an account."""
    import cms_write
    d = request.json or {}
    who = _who()
    if not who.get('employee_id'):
        return jsonify({'ok': False,
                        'error': 'Starting work needs a CMS sign-in, so the work is '
                                 'recorded against the right person.'}), 400
    try:
        out = cms_write.start_work(d.get('account_id'), who['employee_id'],
                                   call_id=d.get('call_id'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Work could not be started.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/work/<int:work_id>/end', methods=['POST'])
@portal_or_manager
def work_end(work_id):
    """Finish a piece of work and charge the minutes."""
    import cms_write
    d = request.json or {}
    confirm = bool(d.get('confirm', False))
    try:
        out = cms_write.end_work(work_id, d.get('minutes_billed'), d.get('note'),
                                 _who(), task=d.get('task'), dry_run=not confirm)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The work could not be finished.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/work/<int:work_id>/pause', methods=['POST'])
@portal_or_manager
def work_pause(work_id):
    """Stop or restart the clock on a piece of work."""
    import cms_write
    d = request.json or {}
    try:
        out = cms_write.pause_resume_work(work_id, bool(d.get('pause', True)), _who())
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not change the pause.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


# Pictures sent by text have to live somewhere the texting service can fetch
# them from — it takes a URL, not an upload — so they are kept here and served
# without a login. Nothing else about them is public: the names are random, so
# a link cannot be guessed.
def _media_dir():
    for path in (os.getenv('MEDIA_DIR'), '/home/text_media',
                 os.path.join(os.getenv('HOME', '.'), 'text_media')):
        if not path:
            continue
        try:
            os.makedirs(path, exist_ok=True)
            probe = os.path.join(path, '.writable')
            with open(probe, 'w') as fh:
                fh.write('x')
            os.remove(probe)
            return path
        except Exception:
            continue
    return os.path.join('.', 'text_media')


MEDIA_DIR = _media_dir()
# 500 KB is what carriers reliably deliver; beyond about a megabyte many drop
# the message silently, which is worse than refusing it here.
MEDIA_MAX_BYTES = 900 * 1024
MEDIA_TYPES = {
    'image/jpeg': '.jpg', 'image/jpg': '.jpg', 'image/png': '.png',
    'image/gif': '.gif', 'image/bmp': '.bmp', 'application/pdf': '.pdf',
    'text/vcard': '.vcf', 'text/x-vcard': '.vcf', 'video/mp4': '.mp4', 'audio/mpeg': '.mp3',
}
# what each kind of file must actually start with — a renamed file is refused
_MEDIA_MAGIC = {
    '.jpg': (b'\xff\xd8\xff',), '.png': (b'\x89PNG',), '.gif': (b'GIF8',), '.bmp': (b'BM',),
    '.pdf': (b'%PDF',), '.vcf': (b'BEGIN:VCARD', b'\xef\xbb\xbfBEGIN:VCARD'),
}


@app.route('/api/media/upload', methods=['POST'])
@portal_or_manager
def media_upload():
    """Takes a picture for a text message and gives back a link to it."""
    import secrets
    f = request.files.get('file')
    if not f:
        return jsonify({'ok': False, 'error': 'No file arrived.'}), 400

    kind = (f.mimetype or '').lower().split(';')[0]
    if kind not in MEDIA_TYPES:
        return jsonify({'ok': False,
                        'error': 'Texts cannot carry that kind of file (%s). '
                                 'Pictures, PDFs and contact cards work.' % (kind or 'unknown')}), 400

    data = f.read()
    if not data:
        return jsonify({'ok': False, 'error': 'That file is empty.'}), 400
    if len(data) > MEDIA_MAX_BYTES:
        return jsonify({'ok': False,
                        'error': 'That is %.1f MB. Texts cannot carry more than about '
                                 '900 KB, and under 500 KB is safest.'
                                 % (len(data) / 1048576.0)}), 400

    magic = _MEDIA_MAGIC.get(MEDIA_TYPES[kind])
    if magic and not any(data.lstrip()[:16].upper().startswith(m.upper()) if MEDIA_TYPES[kind] == '.vcf'
                         else data.startswith(m) for m in magic):
        return jsonify({'ok': False, 'error': 'That file is not really a %s — it was not attached.'
                        % MEDIA_TYPES[kind].lstrip('.').upper()}), 400

    name = secrets.token_urlsafe(16) + MEDIA_TYPES[kind]
    try:
        with open(os.path.join(MEDIA_DIR, name), 'wb') as out:
            out.write(data)
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not keep the file: ' + str(e)[:120]}), 400

    # Azure hands the app plain http behind its own https, so url_root says
    # "http://…". The texting service fetches the picture from this link, and
    # an http link only gets a redirect — so the link is always https unless
    # we are running on this machine for testing.
    host = request.host or ''
    if os.getenv('PUBLIC_BASE_URL'):
        base = os.getenv('PUBLIC_BASE_URL').rstrip('/')
    elif host.split(':')[0] in ('localhost', '127.0.0.1'):
        base = request.url_root.rstrip('/')
    else:
        base = 'https://' + host
    return jsonify({'ok': True, 'url': base + '/media/' + name,
                    'bytes': len(data), 'type': kind,
                    'warn': ('Over 500 KB — some carriers may not deliver it.'
                             if len(data) > 500 * 1024 else None)})


@app.route('/media/<path:name>')
def media_serve(name):
    """Serves a picture so the texting service can fetch it. Deliberately open
    — it has to be — but the names are random and unguessable."""
    if '/' in name or '\\' in name or '..' in name:
        return '', 404
    try:
        resp = make_response(send_from_directory(MEDIA_DIR, name))
        resp.headers['Cache-Control'] = 'public, max-age=604800'
        return resp
    except Exception:
        return '', 404


@app.route('/api/customers/<int:account_id>/texts', methods=['POST'])
@portal_or_manager
def customer_send_text(account_id):
    """Text a customer from the number already assigned to them.

    Does not set up a number for an account that has none — that is done in
    the CMS, deliberately.
    """
    import cms_write
    d = request.json or {}
    try:
        out = cms_write.send_text(account_id, d.get('message'), _who(),
                                  media_url=d.get('media_urls') or d.get('media_url'), to=d.get('to'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The message could not be sent.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/customers/<int:account_id>/texts/read', methods=['POST'])
@portal_or_manager
def customer_texts_read(account_id):
    """Opening a conversation marks its messages read."""
    import cms_write
    try:
        return jsonify(cms_write.mark_texts_read(account_id, (request.json or {}).get('contact')))
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:200]}), 400


@app.route('/api/texts/recent', methods=['GET'])
@portal_or_manager
def texts_recent():
    """Everything that has arrived lately, unfiltered — for working out why a
    message someone sent is not showing where they expect."""
    import cms_db
    try:
        return jsonify(cms_db.recent_texts(int(request.args.get('minutes') or 180)))
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'messages': []}), 400


@app.route('/api/texts/unread', methods=['GET'])
@portal_or_manager
def texts_unread():
    """Customers who texted and have not been answered."""
    import cms_db
    try:
        hours = min(720, max(1, int(request.args.get('hours') or 72)))
    except Exception:
        hours = 72
    try:
        return jsonify(cms_db.unread_texts(hours))
    except Exception as e:
        return jsonify({'error': str(e)[:200], 'conversations': [],
                        'waiting': 0, 'unread_messages': 0}), 400


@app.route('/api/work/open', methods=['GET'])
@portal_or_manager
def work_open():
    """Whatever the signed-in person currently has open."""
    import cms_db
    who = _who()
    if not who.get('employee_id'):
        return jsonify({'work': None})
    try:
        conn = cms_db._connect(); cu = conn.cursor()
        # The time worked is counted by the CMS's own clock. The agent's
        # computer is in another time zone, and working it out there from a
        # bare start time was out by hours.
        cu.execute("""SELECT TOP 1 w.Id, w.AccountId, w.StartTime, w.PhoneCallId,
                             a.FirstName, a.LastName, a.Phone, ISNULL(a.MinutesLeft,0),
                             DATEDIFF(second, w.StartTime, GETDATE())
                      FROM AccountWork w LEFT JOIN Account a ON a.Id = w.AccountId
                      WHERE w.EmployeeId = %s AND w.EndTime IS NULL
                      ORDER BY w.StartTime DESC""", (int(who['employee_id']),))
        r = cu.fetchone(); conn.close()
        if not r:
            return jsonify({'work': None})
        work = {'id': int(r[0]), 'account_id': int(r[1]),
                'started': cms_db._plain(r[2]), 'call_id': int(r[3] or 0),
                'account': ('%s %s' % (r[4] or '', r[5] or '')).strip(),
                'phone': r[6], 'minutes_left': int(r[7] or 0),
                'elapsed_seconds': max(0, int(r[8] or 0))}
        try:
            work.update(cms_db.work_pause_state(work['id']))
        except Exception:
            pass
        return jsonify({'work': work})
    except Exception as e:
        return jsonify({'work': None, 'error': str(e)[:200]})


@app.route('/api/work/<int:work_id>', methods=['PATCH'])
@portal_or_manager
def work_note_update(work_id):
    """Write or change the note on a piece of work — what happened on that call.

    This is the note agents write after a call; it belongs to the work record,
    which is tied to the call itself. The minutes billed are not touched.
    """
    import cms_write
    d = request.json or {}
    confirm = bool(d.pop('confirm', True))
    values = {}
    if 'note' in d:
        values['Note'] = (d.get('note') or '').strip()
    if 'task' in d:
        values['TaskDescription'] = (d.get('task') or '').strip()
    try:
        out = cms_write.update('AccountWork', work_id, values, _who(), dry_run=not confirm)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The note could not be saved.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/customers/<int:account_id>/notes', methods=['POST'])
@portal_or_manager
def customer_add_note(account_id):
    """Write a note against an account."""
    import cms_write
    d = request.json or {}
    confirm = bool(d.pop('confirm', True))     # notes save straight away
    who = _who()
    values = {'AccountId': account_id, 'Note': (d.get('note') or '').strip()}
    if who.get('employee_id'):
        values['CreatedBy'] = who['employee_id']
    try:
        out = cms_write.create('AccountNotes', values, who, dry_run=not confirm)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        # never let a failure come back as a bare 500 — the form has nothing to
        # show for that, which is how a broken save looks like nothing happening
        return jsonify({'ok': False, 'error': 'The change could not be made.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/customers/<int:account_id>/notes/<int:note_id>', methods=['DELETE'])
@portal_manager_only
def customer_delete_note(account_id, note_id):
    """Managers and admins only — enforced here, not just by hiding the button.
    The note's text is kept in the change log (CMS Tables / audit)."""
    import cms_write
    try:
        out = cms_write.delete_account_note(account_id, note_id, _who())
    except Exception as e:
        return jsonify({'ok': False, 'error': 'The note could not be deleted.',
                        'raw_error': str(e)[:300]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/cms-audit', methods=['GET'])
@portal_manager_only
def cms_audit_list():
    """Everything this system has changed in the CMS."""
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute("""SELECT at, who, action, table_name, row_id, before_json,
                        after_json, committed, error
                 FROM cms_audit ORDER BY at DESC LIMIT 200""")
    rows = [dict(r) for r in c.fetchall()]
    conn.close()
    for r in rows:
        r['at'] = r['at'].isoformat() if r['at'] else None
    return jsonify({'changes': rows})


@app.route('/api/customers/recent', methods=['GET'])
@portal_or_manager
def customers_recent():
    """What to show before anyone searches: just worked on, and just created."""
    import cms_db
    try:
        return jsonify(cms_db.recent_accounts())
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/customers/search', methods=['GET'])
@portal_or_manager
def customers_search():
    """Find an account by name, phone or email."""
    import cms_db
    try:
        return jsonify({'items': cms_db.customer_search(request.args.get('q', ''))})
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/customers/<int:account_id>', methods=['GET'])
@portal_or_manager
def customer_profile_route(account_id):
    """Everything held about one account."""
    import cms_db
    try:
        out = cms_db.customer_profile(account_id)
        if isinstance(out, dict) and out.get('sms'):
            _texts_delivery(account_id, out['sms'])
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400
    # How much a customer has paid over the years is for managers and admins.
    # Hiding the card in the page would not be enough — the figure would still
    # travel in this reply — so it is taken out here for everyone else.
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if p and not (p.get('m') or p.get('a')):
        t = out.get('totals')
        if isinstance(t, dict):
            for k in ('collected_cents', 'refunded_cents'):
                t.pop(k, None)
        out['can_see_money'] = False
    else:
        out['can_see_money'] = True
    if isinstance(out, dict):
        out['access'] = _access_flags()
    return jsonify(out)


def _access_flags():
    """What the new Logins & cards page may show this person. Features still being tested are for managers
    and admins only. ACCESS_VIEW (Azure): managers (default) = only they get the new page, all = everyone, off = nobody."""
    mgr = _is_mgr()
    view = (os.getenv('ACCESS_VIEW') or 'managers').strip().lower()
    money = mgr or (os.getenv('BANK_SCOPE') or '').strip().lower() == 'all'
    return {'view': view == 'all' or (view != 'off' and mgr), 'phone': mgr, 'money': money}


@app.route('/api/customers/<int:account_id>/texts/delete', methods=['POST'])
@portal_manager_only
def customer_texts_delete(account_id):
    """Delete chosen messages for good — managers and admins only."""
    import cms_write
    d = request.json or {}
    try:
        return jsonify(cms_write.delete_texts(account_id, d.get('ids') or [], _who()))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:240]}), 400


def _texts_delivery(account_id, sms):
    """Puts ✓ delivered / ✗ failed on the texts WE sent: each sent text is matched to the send in the texting
    log (same customer, same number, within 3 minutes) and that send's delivery notice from BulkVS."""
    try:
        import cms_write
        outs = [m for m in (sms or []) if str(m.get('direction') or '').lower() == 'out' and m.get('when')]
        if not outs:
            return sms
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT id, at, kind, number, ok, detail FROM sms_events
                     WHERE kind = 'send' AND account_id = %s AND at > NOW() - INTERVAL '60 days'
                     ORDER BY at DESC LIMIT 600""", (int(account_id),))
        sends = [{'id': r[0], 'at': r[1].isoformat(), 'kind': r[2], 'number': r[3], 'ok': r[4], 'detail': r[5] or {}, '_t': r[1]}
                 for r in c.fetchall()]
        conn.close()
        got = cms_write.delivery_for(sends)
        if not got:
            return sms
        from datetime import timezone
        for m in outs:
            try:
                when = datetime.fromisoformat(str(m['when']).replace('Z', '+00:00'))
            except Exception:
                continue
            to = ''.join(ch for ch in str(m.get('from_to') or '') if ch.isdigit())[-10:]
            best = None
            for e in sends:
                if e['id'] not in got or ''.join(ch for ch in str(e['detail'].get('to') or '') if ch.isdigit())[-10:] != to:
                    continue
                t = e['_t']
                w = when if when.tzinfo else when.replace(tzinfo=t.tzinfo)
                gap = abs((t - w).total_seconds())
                if when.tzinfo is None:          # the CMS keeps New York time without a zone: try both readings
                    gap = min(gap, abs((t.astimezone(timezone.utc).replace(tzinfo=None) - when).total_seconds()),
                              *[abs((t.replace(tzinfo=None) - when).total_seconds() - h * 3600) for h in (4, 5)])
                if gap <= 180 and (best is None or gap < best[0]):
                    best = (gap, got[e['id']])
            if best:
                m['delivery'] = best[1]
    except Exception as e:
        print('[texts] delivery: ' + str(e)[:160], flush=True)
    return sms


def _sweep_receipts_later():
    import cms_write
    for wait in (20, 300):
        time.sleep(wait)
        try:
            cms_write.sweep_receipts_saved_as_texts()
        except Exception as e:
            print('[sms-dlr] sweep: ' + str(e)[:160], flush=True)


if os.getenv('CMS_DB_HOST'):
    threading.Thread(target=_sweep_receipts_later, daemon=True, name='dlr-sweep').start()


@app.route('/api/sms/receipts', methods=['GET'])
@portal_admin_only
def sms_receipts_route():
    """The newest delivery notices from BulkVS, raw — to check their format."""
    import cms_write
    return jsonify({'receipts': cms_write.recent_receipts(int(request.args.get('limit') or 50))})


@app.route('/api/customers/<int:account_id>/texts/latest', methods=['GET'])
@portal_or_manager
def customer_texts_latest(account_id):
    """Just the texts, for the Texts tab's check for new messages."""
    import cms_db
    try:
        contact = request.args.get('contact')
        if contact:
            # one whole conversation — for people whose messages are older than
            # the newest 300 the tab loads
            return jsonify({'sms': _texts_delivery(account_id, cms_db.contact_texts(account_id, contact)), 'contact': contact})
        sms, contacts = cms_db.account_texts(account_id, with_contacts=True)
        _texts_delivery(account_id, sms)
        return jsonify({'sms': sms, 'sms_contacts': contacts if len(sms) >= 250 else None})
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


_AST_STATUS = {'at': 0.0, 'map': {}, 'error': None}
_AST_GUARD = threading.Lock()


def _asterisk_status_all():
    """Every extension's live phone state, straight from the phone system —
    Igor's API (Nov 16):  POST https://voice.myhellodesk.com/admin/api/agents
    header api-key, body {"status":"all"} → [{"Agent":"506","asteriskStatus":"IN_USE"}, …]
      IN_USE = busy / on a call · NOT_IN_USE = available · UNAVAILABLE = phone not registered
    Key: PHONE_AGENTS_KEY, or PHONE_API_KEY (Igor's token we already use).
    Asked at most every 3 seconds per worker; on failure the last answer is
    kept for up to a minute, then we say we don't know rather than guess."""
    now = time.time()
    if now - _AST_STATUS['at'] < 3:
        return _AST_STATUS['map']
    with _AST_GUARD:
        if time.time() - _AST_STATUS['at'] < 3:
            return _AST_STATUS['map']
        url = os.getenv('PHONE_AGENTS_URL', 'https://voice.myhellodesk.com/admin/api/agents').strip()
        key = (os.getenv('PHONE_AGENTS_KEY') or os.getenv('PHONE_API_KEY') or '').strip()
        try:
            if not key:
                raise RuntimeError('no PHONE_API_KEY set')
            req = urllib.request.Request(url, data=json.dumps({'status': 'all'}).encode(),
                                         headers={'api-key': key, 'Content-Type': 'application/json',
                                                  'Accept': 'application/json'}, method='POST')
            with urllib.request.urlopen(req, timeout=6) as resp:
                rows = json.loads(resp.read().decode('utf-8', 'replace') or '[]')
            if isinstance(rows, dict):
                rows = next((rows[k] for k in ('agents', 'data', 'items') if isinstance(rows.get(k), list)), [])
            m = {}
            for r in rows:
                if isinstance(r, dict) and r.get('Agent') is not None:
                    m[str(r.get('Agent')).strip()] = str(r.get('asteriskStatus') or '').strip().upper()
            _AST_STATUS.update(at=time.time(), map=m, error=None, ok_at=time.time())
        except Exception as e:
            _AST_STATUS['error'] = str(e)[:160]
            _AST_STATUS['at'] = time.time()
            if time.time() - _AST_STATUS.get('ok_at', 0) > 60:
                _AST_STATUS['map'] = {}
        return _AST_STATUS['map']


def _overlay_calls(agents):
    """Correct each agent's phone state from the call records themselves.

    The floor's phone state comes from the CMS table Tmp_LiveEmployeesStatusFinal,
    and that column lags: agents taking call after call showed "free" (and once
    "unavailable") for long stretches (Nov 15-16). The phone system writes a
    PhoneCallsLog row when a call starts and fills Ended when it finishes, and
    tells us directly as it rings and connects — the same records the caller
    popup runs on (_LIVE_CALLS, refreshed every 2 seconds). An open call on an
    extension means that agent IS on that call, so it wins over the table.
    Nothing here guesses from earlier calls: no open call, no change."""
    calls = dict(_LIVE_CALLS.get('by_ext') or {})
    try:
        from zoneinfo import ZoneInfo
        now_ny = datetime.now(ZoneInfo('America/New_York')).replace(tzinfo=None)
    except Exception:
        now_ny = datetime.utcnow() - timedelta(hours=5)
    for a in agents or []:
        c = calls.get(str(a.get('extension') or '').strip())
        if not c:
            continue
        # a call row the CMS never closed must not keep someone "on a call"
        # for hours: past 90 minutes, believe it only if the table agrees
        try:
            started = datetime.fromisoformat(str(c.get('started') or '')[:19])
            stale = (now_ny - started).total_seconds() > 90 * 60
        except Exception:
            stale = False
        if stale and str(a.get('phone') or '').upper() != 'IN_USE':
            continue
        a['phone_table'] = a.get('phone')          # what the CMS table said, kept for checking
        if c.get('ringing'):
            if str(a.get('phone') or '').upper() not in ('IN_USE', 'BUSY', 'ONHOLD'):
                a['phone'] = 'RINGING'
        else:
            a['phone'] = 'IN_USE'
            a['phone_since'] = c.get('picked_up') or c.get('started') or a.get('phone_since')
            if c.get('phone'):
                a['last_call_phone'] = c.get('phone')
        a['phone_source'] = 'call records'
    # The phone system's own word on each phone beats both the CMS table and
    # the call records: IN_USE / NOT_IN_USE / UNAVAILABLE, exactly as it sees it.
    try:
        live = _asterisk_status_all()
    except Exception:
        live = {}
    for a in agents or []:
        st = live.get(str(a.get('extension') or '').strip())
        if not st:
            continue
        if 'phone_table' not in a:
            a['phone_table'] = a.get('phone')
        if st != str(a.get('phone') or '').upper():
            if st == 'IN_USE':
                c = calls.get(str(a.get('extension') or '').strip())
                a['phone_since'] = (c and (c.get('picked_up') or c.get('started'))) or None
            elif st != 'RINGING':
                a['phone_since'] = None      # the table's time belonged to its wrong state
        a['phone'] = st
        a['phone_source'] = 'phone system'
    # On a call "since" can never be older than the start of their latest
    # call. The CMS table's phone time sometimes stays put for days while the
    # phone keeps going busy and free (Nov 20: Eric showed "on a call 4d"
    # 18 minutes after clocking in, in the middle of a normal call).
    def _t(v):
        try:
            return datetime.fromisoformat(str(v)[:19]) if v else None
        except Exception:
            return None
    live = _phone_live()
    for a in agents or []:
        x = live.get(str(a.get('extension') or '').strip())
        if x and x[0]:
            st = str(x[0]).upper()
            if st != str(a.get('phone') or '').upper():
                a['phone'] = st
                a['phone_since'] = x[1]
            a['phone_source'] = 'phone system'
    for a in agents or []:
        if str(a.get('phone') or '').upper() != 'IN_USE':
            continue
        ps, lc = _t(a.get('phone_since')), _t(a.get('last_call_at'))
        if lc and (ps is None or lc > ps):
            a['phone_since'] = a.get('last_call_at')
    return agents


@app.route('/api/live', methods=['GET'])
@portal_or_manager
def live_route():
    """The whole floor in one read — agents, calls in progress, and the feed."""
    import cms_db
    try:
        # when the CMS database has a slow moment, the last picture (its time is on the
        # page) is better than a screen that hangs
        out = _shared('live', 8, lambda: dict(cms_db.live_snapshot(),
                                              as_of=datetime.utcnow().isoformat() + 'Z'), 45)
        # never change the shared cached copy in place — work on our own
        out = dict(out)
        out['agents'] = _overlay_calls([dict(a) for a in (out.get('agents') or [])])
        out['phone_status_error'] = _AST_STATUS.get('error')

        # Money is for admins. Agents have no reason to see the day's takings,
        # and hiding the card in the page would not do — the figure travels in
        # this reply, and anybody can open it. So it is removed here, at the
        # source, and the page simply has nothing to show.
        p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
        is_admin = bool(p and p.get('a'))
        if not is_admin:
            user = current_user()
            is_admin = bool(user and user.get('role') == 'admin')
        out['can_see_money'] = is_admin
        if not is_admin:
            today = out.get('today')
            if isinstance(today, dict):
                today.pop('collected_cents', None)
                today.pop('payments', None)
            # the feed lists individual payments too, which is the same
            # information one row at a time
            if isinstance(out.get('feed'), list):
                out['feed'] = [f for f in out['feed']
                               if str(f.get('kind', '')).lower() not in
                               ('payment', 'payments', 'package', 'sale')]
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/agents/live', methods=['GET'])
@portal_or_manager
def agents_live_route():
    """Who is on shift and on the phone right now."""
    import cms_db
    try:
        out = dict(_shared('agents_live', 5, lambda: {
            'agents': cms_db.agents_live(), 'as_of': datetime.utcnow().isoformat() + 'Z'}, 45))
        out['agents'] = _overlay_calls([dict(a) for a in (out.get('agents') or [])])
        out['phone_status_error'] = _AST_STATUS.get('error')
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/agents/<int:employee_id>/detail', methods=['GET'])
@portal_or_manager
def agent_detail_route(employee_id):
    """One agent's calls, notes, clock events and sales for a date range."""
    import cms_db
    a = request.args
    today = datetime.now().strftime('%Y-%m-%d')
    try:
        return jsonify(cms_db.agent_detail(
            employee_id, (a.get('date_from') or today)[:10], (a.get('date_to') or today)[:10]))
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/recording-link', methods=['GET'])
@portal_or_manager
def recording_link():
    """Turns a stored recording path into a link that opens.

    The CMS keeps a relative path like recordings/2026/08/20/abc.wav; the base
    address it hangs off is a setting so it can be corrected without a deploy.
    """
    if not _can_hear_recordings():
        return jsonify({'error': 'Recordings are for team leaders, QA and managers.'}), 403
    path = (request.args.get('path') or '').strip()
    if not path:
        return jsonify({'error': 'path required'}), 400
    base = ''
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'recording_base_url'")
        r = c.fetchone(); conn.close()
        base = ((r[0] if r and r[0] else '')
                or os.getenv('RECORDING_BASE_URL', '') or RECORDING_BASE_DEFAULT)
    except Exception:
        base = os.getenv('RECORDING_BASE_URL', '') or RECORDING_BASE_DEFAULT
    if path.lower().startswith(('http://', 'https://')):
        return jsonify({'url': path})          # already a full address

    if not base:
        # Nobody set it, so work it out rather than refusing. The candidates are
        # tried against this very recording, and the one that answers is saved.
        tried = []
        # getremail.com is where recordings are actually served from — Igor
        # confirmed it with a working file. The rest are kept as fallbacks in
        # case an older recording lives somewhere else.
        for cand in ('https://getremail.com',
                     'https://panel.myhellodesk.com',
                     'https://cms.myhellodesk.com',
                     'https://myhellodesk.com'):
            url = cand.rstrip('/') + '/' + path.lstrip('/')
            try:
                req = urllib.request.Request(url, method='HEAD',
                                             headers={'User-Agent': 'VoiceGuard/1.0'})
                with urllib.request.urlopen(req, timeout=6) as r:
                    ctype = r.headers.get('Content-Type', '')
                    if r.status < 400 and 'html' not in ctype.lower():
                        base = cand
                        try:
                            conn = get_db(); c = conn.cursor()
                            c.execute("""INSERT INTO app_settings (key, value)
                                         VALUES ('recording_base_url', %s)
                                         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""",
                                      (base,))
                            conn.commit(); conn.close()
                        except Exception:
                            pass
                        break
                    tried.append('%s → HTTP %d %s' % (cand, r.status, ctype[:24]))
            except Exception as e:
                tried.append('%s → %s' % (cand, str(e)[:60]))
        if not base:
            return jsonify({
                'error': 'The address recordings are served from is not known yet.',
                'path': path,
                'tried': tried,
                'fix': ('Ask Igor for the address these files are served from, then add a '
                        'setting called recording_base_url with it. The file is at: ' + path),
            }), 400

    return jsonify({'url': base.rstrip('/') + '/' + path.lstrip('/'), 'base': base})


@app.route('/api/payments/unlock', methods=['POST'])
@portal_admin_only
def payments_unlock():
    """Check the code and hand back a pass that expires."""
    code = str((request.json or {}).get('code') or '').strip()
    import time
    time.sleep(0.4)                      # slows down anyone trying codes in bulk
    if code != _payments_code():
        return jsonify({'ok': False, 'error': 'That code is not right.'}), 403
    return jsonify({'ok': True, 'ticket': _payments_ticket(), 'minutes': 45})


@app.route('/api/payments/data', methods=['GET'])
@portal_admin_only
@require_payments_code
def payments_data():
    """Everything the payments page shows, for the chosen dates and filters."""
    import cms_db
    a = request.args
    try:
        return jsonify(cms_db.payments(
            (a.get('date_from') or '')[:10], (a.get('date_to') or '')[:10],
            employee_id=a.get('employee_id') or None,
            account_id=a.get('account_id') or None,
            account_search=(a.get('account_search') or '').strip() or None))
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/payments/people', methods=['GET'])
@portal_admin_only
@require_payments_code
def payments_people():
    """Names for the agent and account pickers."""
    import cms_db
    try:
        return jsonify({'items': cms_db.payment_people(
            request.args.get('kind', 'agents'), request.args.get('q', ''))})
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/cms-db/schema', methods=['GET'])
@require_manager
def cms_db_schema():
    """The whole shape of a database — tables, columns, keys and how they link.
    Returned as JSON, or as plain text with ?format=text for downloading."""
    import cms_db
    try:
        rep = cms_db.schema_report(
            request.args.get('database') or None,
            include_samples=(request.args.get('samples') == '1'))
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400
    if request.args.get('format') == 'text':
        from flask import Response
        return Response(cms_db.schema_markdown(rep), mimetype='text/plain')
    return jsonify(rep)


@app.route('/api/cms-db/find-topic', methods=['GET'])
@require_manager
def cms_db_find_topic():
    """Which tables hold a kind of data — payments, orders, customers — judged
    by column names rather than a specific value."""
    import cms_db
    try:
        return jsonify(cms_db.find_topic(request.args.get('topic', ''),
                                         request.args.get('database') or None))
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/cms-db/find-value', methods=['GET'])
@require_manager
def cms_db_find_value():
    """Search the database for a value you can see on a CMS screen — an
    extension, an email, a name — and report which table and column holds it.
    Much more reliable than guessing table names."""
    import cms_db
    try:
        return jsonify(cms_db.find_value(
            request.args.get('value', ''),
            request.args.get('database') or None,
            all_databases=(request.args.get('all') == '1')))
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/cms-db/sample', methods=['GET'])
@require_manager
def cms_db_sample():
    """Columns and rows of one table, from any database on the server."""
    import cms_db
    table = request.args.get('table', '')
    db = request.args.get('database') or None
    try:
        out = cms_db.sample(table, request.args.get('limit', 15), db)
        try:
            out.update(cms_db.columns(table, db))
        except Exception:
            pass
        out['database'] = db or cms_db.NAME
        return jsonify(out)
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/cms-db/mapping', methods=['GET', 'POST'])
@require_manager
def cms_db_mapping():
    """Which table and columns hold the clock events. Saved once, then reused
    by every import — every CMS names these differently."""
    conn = get_db(); c = conn.cursor()
    if request.method == 'POST':
        m = request.json or {}
        keep = {k: (m.get(k) or '') for k in
                ('table', 'employee', 'time', 'status', 'break_minutes', 'break_reason')}
        c.execute("""INSERT INTO app_settings (key, value) VALUES ('cms_db_mapping', %s)
                     ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""",
                  (json.dumps(keep),))
        conn.commit(); conn.close()
        return jsonify({'saved': True, 'mapping': keep})
    c.execute("SELECT value FROM app_settings WHERE key = 'cms_db_mapping'")
    r = c.fetchone(); conn.close()
    try:
        return jsonify({'mapping': json.loads(r[0]) if r and r[0] else {}})
    except Exception:
        return jsonify({'mapping': {}})


@app.route('/api/cms-db/preview', methods=['GET'])
@require_manager
def cms_db_preview():
    """Read clock events for a date range and just show them — nothing is saved.

    This is the "does the data look right?" step. It returns the same fields the
    uploaded spreadsheet has, so it can be compared against a familiar export
    before anything is trusted or stored.
    """
    import cms_db
    date_from = (request.args.get('date_from') or '')[:10]
    date_to = (request.args.get('date_to') or '')[:10]
    if not date_from or not date_to:
        return jsonify({'error': 'Choose both dates'}), 400

    conn = get_db(); c = conn.cursor()
    c.execute("SELECT value FROM app_settings WHERE key = 'cms_db_mapping'")
    r = c.fetchone(); conn.close()
    try:
        mapping = json.loads(r[0]) if r and r[0] else {}
    except Exception:
        mapping = {}
    if not mapping.get('table'):
        return jsonify({'error': 'Set the table and columns first (step 2 and 3 above)'}), 400

    try:
        events = cms_db.fetch_events(mapping, date_from, date_to)
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400

    by_agent = {}
    by_status = {}
    for e in events:
        by_agent[e['employee_name']] = by_agent.get(e['employee_name'], 0) + 1
        by_status[e['status']] = by_status.get(e['status'], 0) + 1
    days = sorted({(e['event_time'] or '')[:10] for e in events if e['event_time']})
    return jsonify({
        'events': events[:5000],
        'total': len(events),
        'truncated': len(events) > 5000,
        'agents': sorted(by_agent.items(), key=lambda x: -x[1]),
        'statuses': sorted(by_status.items(), key=lambda x: -x[1]),
        'days': days,
        'date_from': date_from, 'date_to': date_to,
        'stored': False,
    })


@app.route('/api/cms-db/import', methods=['POST', 'GET'])
@require_manager
def cms_db_import():
    """Pull clock events for a date range straight from the CMS and store them
    exactly as the spreadsheet upload does — so shifts, overtime and pay are
    calculated the same way, with no manual export step.

    Safe to re-run: identical events are ignored rather than duplicated.
    """
    import cms_db
    d = (request.json or {}) if request.method == 'POST' else {}
    date_from = (d.get('date_from') or request.args.get('date_from') or '')[:10]
    date_to = (d.get('date_to') or request.args.get('date_to') or '')[:10]
    if not date_from or not date_to:
        return jsonify({'error': 'date_from and date_to are required'}), 400

    conn = get_db(); c = conn.cursor()
    c.execute("SELECT value FROM app_settings WHERE key = 'cms_db_mapping'")
    r = c.fetchone()
    mapping = {}
    try:
        mapping = json.loads(r[0]) if r and r[0] else {}
    except Exception:
        pass
    if not mapping.get('table'):
        conn.close()
        return jsonify({'error': 'No column mapping saved yet — set it on the Time Report page first'}), 400

    try:
        events = cms_db.fetch_events(mapping, date_from, date_to)
    except Exception as e:
        conn.close()
        return jsonify({'error': str(e)[:240]}), 400

    stored = 0
    for e in events:
        try:
            c.execute("""INSERT INTO clocker_events_cms
                            (employee_name, event_time, status, break_minutes, break_reason)
                         VALUES (%s,%s,%s,%s,%s)
                         ON CONFLICT (employee_name, event_time, status) DO NOTHING""",
                      (e['employee_name'], e['event_time'], e['status'],
                       e['break_minutes'], e['break_reason']))
            stored += c.rowcount
        except Exception as ex:
            print('[cms_db] skipped an event: ' + str(ex)[:120])
    conn.commit(); conn.close()
    return jsonify({'fetched': len(events), 'stored': stored,
                    'already_had': len(events) - stored,
                    'date_from': date_from, 'date_to': date_to,
                    'agents': len({e['employee_name'] for e in events})})


@app.route('/api/phone-status/collect', methods=['POST', 'GET'])
@require_manager
def phone_status_collect():
    """Pull availability snapshots from the phone system and store them.

    Called on a schedule for 'today', and used with an explicit range to backfill
    history — the API only serves 7 days, so anything older exists only if we
    collected it. Re-running a range is safe; duplicates are ignored.
    """
    import phone_status as PS
    if not PS.configured():
        return jsonify({'error': 'PHONE_API_KEY is not set on the server'}), 400
    d = (request.json or {}) if request.method == 'POST' else {}
    today = datetime.now().strftime('%Y-%m-%d')
    date_from = (d.get('date_from') or request.args.get('date_from') or today)[:10]
    date_to = (d.get('date_to') or request.args.get('date_to') or today)[:10]
    conn = get_db()
    try:
        result = PS.collect(conn, date_from, date_to)
        result['interval_seconds'] = PS.detect_interval(conn)
    finally:
        conn.close()
    result['date_from'], result['date_to'] = date_from, date_to
    return jsonify(result)


@app.route('/api/phone-status/status', methods=['GET'])
@require_manager_or_portal
def phone_status_status():
    """What availability data we hold, so it's obvious whether a gap in the
    report is an agent being offline or us simply not having collected."""
    import phone_status as PS
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    out = {'configured': PS.configured(), 'api_url': PS.API_URL}
    try:
        c.execute("""SELECT COUNT(*) AS rows, MIN(snapshot_at) AS oldest,
                            MAX(snapshot_at) AS newest,
                            COUNT(DISTINCT employee_id) AS agents
                     FROM phone_status_snapshots""")
        r = dict(c.fetchone())
        out.update({
            'rows': r['rows'],
            'agents': r['agents'],
            'oldest': r['oldest'].isoformat() if r['oldest'] else None,
            'newest': r['newest'].isoformat() if r['newest'] else None,
        })
        out['interval_seconds'] = PS.detect_interval(conn)
    except Exception as e:
        out['error'] = str(e)[:200]
    finally:
        conn.close()
    return jsonify(out)


# ─── PAYROLL: live CMS data, name links, pay runs ────────────────────────────
def _local_now():
    """The call centre's own clock (New York), as a plain datetime — the same
    kind of value clock-ins are stored in. The server itself runs on UTC."""
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo('America/New_York')).replace(tzinfo=None)
    except Exception:
        return datetime.utcnow() - timedelta(hours=4)


_PAYROLL_TABLES_READY = {'ok': False}


def _payroll_tables():
    """Created on their own connection, once — a failure here must never take
    the rest of start-up down with it."""
    if _PAYROLL_TABLES_READY['ok']:
        return
    conn = get_db()
    try:
        c = conn.cursor()
        c.execute("""CREATE TABLE IF NOT EXISTS payroll_people (
                        employee_id INTEGER PRIMARY KEY,
                        employee_name TEXT,
                        first_name TEXT, last_name TEXT, extension TEXT,
                        hourly_rate NUMERIC(10,4), payment_type TEXT,
                        left_firm BOOLEAN DEFAULT FALSE,
                        link_source TEXT,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        c.execute("""CREATE TABLE IF NOT EXISTS clocker_live (
                        seq BIGSERIAL,
                        employee_id INTEGER NOT NULL,
                        event_time TIMESTAMP NOT NULL,
                        status TEXT NOT NULL,
                        break_minutes NUMERIC, break_reason TEXT,
                        UNIQUE (employee_id, event_time, status))""")
        c.execute("CREATE INDEX IF NOT EXISTS clocker_live_time_idx ON clocker_live (event_time)")
        c.execute('ALTER TABLE clocker_live ADD COLUMN IF NOT EXISTS cms_id BIGINT')
        c.execute("""CREATE TABLE IF NOT EXISTS pay_runs (
                        id SERIAL PRIMARY KEY,
                        period_start DATE NOT NULL, period_end DATE NOT NULL,
                        status TEXT NOT NULL DEFAULT 'approved',
                        total_pay NUMERIC(12,2), paid_hours NUMERIC(12,2), agents INTEGER,
                        snapshot TEXT,
                        approved_by TEXT, approved_at TIMESTAMP,
                        paid_by TEXT, paid_at TIMESTAMP, paid_note TEXT,
                        UNIQUE (period_start, period_end))""")
        conn.commit()
        _PAYROLL_TABLES_READY['ok'] = True
    finally:
        conn.close()


def _known_report_names(c):
    """Every name the report already knows a person by — from uploaded clock
    data, schedules and rates. A live CMS employee is tied to one of these
    wherever possible, so their schedule and rate carry straight over."""
    names = set()
    for sql in ('SELECT DISTINCT employee_name FROM clocker_events',
                'SELECT DISTINCT employee_name FROM recurring_schedules',
                'SELECT DISTINCT employee_name FROM week_schedules',
                'SELECT DISTINCT employee_name FROM agent_schedules',
                'SELECT DISTINCT employee_name FROM agent_rates'):
        try:
            c.execute(sql)
            names.update(r[0] for r in c.fetchall() if r[0])
        except Exception:
            try: c.connection.rollback()
            except Exception: pass
    return names


def _link_people(conn, people, match_events):
    """Give every CMS employee the name the report uses for them.

    The safest evidence is the clock data itself: if employee 41's clock-ins in
    the CMS land on the same minutes as "Alfredo"'s in the uploaded file, then
    41 IS Alfredo, whatever the CMS calls him. Names are only compared when
    there is no overlap to go on. A link, once made, is never changed here.
    """
    c = conn.cursor()
    c.execute('SELECT employee_id, employee_name FROM payroll_people')
    linked = {r[0]: r[1] for r in c.fetchall() if r[1]}
    taken = {v.lower() for v in linked.values()}
    known = _known_report_names(c)
    known_lower = {n.lower(): n for n in known}

    by_emp = {}
    for e in match_events or []:
        by_emp.setdefault(e['employee_id'], []).append(e)
    todo = [p for p in people if p['employee_id'] not in linked
            and (p['employee_id'] in by_emp or not p['left_firm'])]

    # uploaded events, bucketed to the minute, for the overlap test
    uploaded = {}
    if any(p['employee_id'] in by_emp for p in todo):
        times = [e['event_time'] for evs in by_emp.values() for e in evs]
        try:
            c.execute("""SELECT employee_name, event_time, status FROM clocker_events
                         WHERE event_time >= %s AND event_time <= %s""",
                      (min(times) - timedelta(minutes=2), max(times) + timedelta(minutes=2)))
            for nm, t, st in c.fetchall():
                uploaded.setdefault((st, t.replace(second=0, microsecond=0)), set()).add(nm)
        except Exception:
            conn.rollback()

    matched_any = False
    result = {}
    # 1) by overlap of the clock data
    for p in todo:
        evs = by_emp.get(p['employee_id']) or []
        if not evs or not uploaded:
            continue
        votes = {}
        for e in evs:
            base = e['event_time'].replace(second=0, microsecond=0)
            seen = set()
            for d in (-1, 0, 1):
                seen |= uploaded.get((e['status'], base + timedelta(minutes=d)), set())
            for nm in seen:
                votes[nm] = votes.get(nm, 0) + 1
        ranked = sorted(votes.items(), key=lambda x: -x[1])
        if ranked and ranked[0][1] >= 3 and (len(ranked) == 1 or ranked[0][1] >= 2 * ranked[1][1]) \
                and ranked[0][0].lower() not in taken:
            result[p['employee_id']] = (ranked[0][0], 'matched by clock-ins')
            taken.add(ranked[0][0].lower()); matched_any = True

    # 2) by name, 3) a new name
    firsts = {}
    for p in people:
        if not p['left_firm']:
            firsts[p['first_name'].lower()] = firsts.get(p['first_name'].lower(), 0) + 1
    for p in todo:
        if p['employee_id'] in result:
            continue
        first, last = p['first_name'], p['last_name']
        full = ('%s %s' % (first, last)).strip()
        choice = None
        for cand in (full, first, last):
            if cand and cand.lower() in known_lower and cand.lower() not in taken:
                choice = (known_lower[cand.lower()], 'matched by name'); break
        if not choice:
            cand = first if (first and firsts.get(first.lower(), 0) <= 1
                             and first.lower() not in taken) else full
            if not cand or cand.lower() in taken:
                cand = '%s #%d' % (full or 'Employee', p['employee_id'])
            choice = (cand, 'new')
        result[p['employee_id']] = choice
        taken.add(choice[0].lower())

    from psycopg2.extras import execute_values
    _vals = []
    for p in people:
        eid = p['employee_id']
        name, src = result.get(eid, (linked.get(eid), None))
        _vals.append((eid, name, p['first_name'], p['last_name'], p['extension'],
                      p['hourly_rate'], p['payment_type'], p['left_firm'], src))
    if _vals:
        execute_values(c, """INSERT INTO payroll_people
                        (employee_id, employee_name, first_name, last_name, extension,
                         hourly_rate, payment_type, left_firm, link_source)
                     VALUES %s
                     ON CONFLICT (employee_id) DO UPDATE SET
                        employee_name = COALESCE(payroll_people.employee_name, EXCLUDED.employee_name),
                        first_name = EXCLUDED.first_name, last_name = EXCLUDED.last_name,
                        extension = EXCLUDED.extension, hourly_rate = EXCLUDED.hourly_rate,
                        payment_type = EXCLUDED.payment_type, left_firm = EXCLUDED.left_firm,
                        link_source = COALESCE(payroll_people.link_source, EXCLUDED.link_source),
                        updated_at = NOW()""", _vals, page_size=500)
    conn.commit()
    # uploaded data covered these clock-ins, yet nobody lined up — the two
    # sources disagree about times, and that must be said rather than hidden
    return {'new_links': len(result), 'overlap_possible': bool(uploaded), 'matched_any': matched_any}


_LIVE_SYNC_AT = {}
import threading as _threading
_LIVE_SYNC_LOCK = _threading.Lock()


def _payroll_live_sync(date_from, date_to, force=False):
    """Bring the CMS's clock events for a period into clocker_live.

    The period's rows are replaced, not added to, so a correction made in the
    CMS shows up here and nothing is ever held twice. Returns {'ok', 'note'};
    any failure leaves the report to fall back on the uploaded file.
    """
    import time as _time
    if not date_from or not date_to:
        return {'ok': False, 'note': 'Choose both dates to read live from the CMS.'}
    try:
        import cms_db
        if not cms_db.configured():
            return {'ok': False, 'note': 'The CMS database is not connected — using the uploaded Clocker file.'}
    except Exception as e:
        return {'ok': False, 'note': 'CMS reader unavailable (%s) — using the uploaded Clocker file.' % str(e)[:80]}

    key = (date_from, date_to)
    last = _LIVE_SYNC_AT.get(key)
    if last and not force and _time.time() - last['at'] < 300:
        return last['result']

    # One CMS read at a time. If another request is already reading, use what
    # is stored rather than queue a second copy of the same slow work behind it
    # (two of those used to be enough to tie up the whole site).
    if not _LIVE_SYNC_LOCK.acquire(blocking=False):
        if last:
            return last['result']
        if not _LIVE_SYNC_LOCK.acquire(timeout=40):
            return {'ok': True, 'note': 'Live from the CMS (another refresh was running).'}
    try:
        return _payroll_live_sync_locked(date_from, date_to, key)
    finally:
        _LIVE_SYNC_LOCK.release()


def _payroll_live_sync_locked(date_from, date_to, key):
    import time as _time
    import cms_db
    try:
        _payroll_tables()
        d0 = datetime.strptime(date_from, '%Y-%m-%d') - timedelta(days=1)
        d1 = datetime.strptime(date_to, '%Y-%m-%d') + timedelta(days=3)
        people = cms_db.payroll_people()
        events = cms_db.clocker_between(d0, d1)

        conn = get_db()
        try:
            c = conn.cursor()
            c.execute('SELECT employee_id FROM payroll_people WHERE employee_name IS NOT NULL')
            have = {r[0] for r in c.fetchall()}
            unlinked = {e['employee_id'] for e in events} - have
            match_events = events
            c.execute('SELECT 1 FROM clocker_events LIMIT 1')
            if unlinked and c.fetchone():
                # a wider look back, once, so someone whose uploaded history is
                # older than this period can still be recognised by it
                try:
                    wide = cms_db.clocker_between(_local_now() - timedelta(days=75), _local_now())
                    match_events = [e for e in wide if e['employee_id'] in unlinked] + events
                except Exception as e:
                    print('[payroll] wide match read failed: ' + str(e)[:120])
            link = _link_people(conn, people, match_events)

            c.execute('DELETE FROM clocker_live WHERE event_time >= %s AND event_time < %s', (d0, d1))
            # all rows in a handful of round trips, not one per event
            from psycopg2.extras import execute_values
            execute_values(c, """INSERT INTO clocker_live (employee_id, event_time, status, break_minutes, break_reason, cms_id)
                                VALUES %s ON CONFLICT DO NOTHING""",
                           [(e['employee_id'], e['event_time'], e['status'],
                             e['break_minutes'], e['break_reason'], e.get('cms_id')) for e in events], page_size=1000)
            conn.commit()
        finally:
            conn.close()

        note = 'Live from the CMS — %d clock events.' % len(events)
        if link.get('new_links') and link.get('overlap_possible') and not link.get('matched_any'):
            note += (' Check names: the CMS clock times did not line up with the uploaded file, '
                     'so new people were linked by name only.')
        result = {'ok': True, 'note': note, 'events': len(events)}
    except Exception as e:
        print('[payroll] live sync failed: ' + str(e)[:200])
        result = {'ok': False,
                  'note': 'Could not read the CMS (%s) — showing the uploaded Clocker file instead.' % str(e)[:120]}
    _LIVE_SYNC_AT[key] = {'at': _time.time(), 'result': result}
    return result


def _payroll_people_by_name():
    out = {}
    try:
        _payroll_tables()
        conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('SELECT * FROM payroll_people WHERE employee_name IS NOT NULL')
        for r in c.fetchall():
            d = dict(r)
            d['hourly_rate'] = float(d['hourly_rate']) if d.get('hourly_rate') is not None else None
            out[d['employee_name']] = d
        conn.close()
    except Exception as e:
        print('[payroll] people unavailable: ' + str(e)[:120])
    return out


_CALLS_CACHE = {}


def _payroll_calls_by_name(date_from, date_to):
    """{report name: [(start, end)]} of calls taken, or None if it can't be read."""
    import time as _time
    key = (date_from, date_to)
    hit = _CALLS_CACHE.get(key)
    if hit and _time.time() - hit['at'] < 120:
        return hit['data']
    data = None
    try:
        import cms_db
        d0 = datetime.strptime(date_from, '%Y-%m-%d') - timedelta(days=1)
        d1 = datetime.strptime(date_to, '%Y-%m-%d') + timedelta(days=3)
        by_id = cms_db.calls_between(d0, d1)
        names = {p['employee_id']: n for n, p in _payroll_people_by_name().items()}
        data = {}
        for eid, spans in by_id.items():
            if eid in names:
                data.setdefault(names[eid], []).extend(spans)
    except Exception as e:
        print('[payroll] calls unavailable: ' + str(e)[:160])
        data = None
    _CALLS_CACHE[key] = {'at': _time.time(), 'data': data}
    return data


# ── pay runs ────────────────────────────────────────────────────────────────
PAY_RUN_DAYS = 14
PAY_RUN_ANCHOR_DEFAULT = '2026-08-31'       # a Monday; runs are two weeks, Mon–Sun


def _pay_run_anchor():
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'payroll_anchor'")
        r = c.fetchone(); conn.close()
        if r and r[0]:
            return datetime.strptime(r[0][:10], '%Y-%m-%d').date()
    except Exception:
        pass
    return datetime.strptime(PAY_RUN_ANCHOR_DEFAULT, '%Y-%m-%d').date()


def _payroll_who():
    try:
        return (_who() or {}).get('name') or 'manager'
    except Exception:
        return 'manager'


@app.route('/api/payroll/runs', methods=['GET'])
@portal_manager_only
def payroll_runs():
    """Every two-week pay run from the first one to the current one, newest
    first. A run that has been approved carries its locked totals; an open one
    is calculated when it is opened."""
    _payroll_tables()
    anchor = _pay_run_anchor()
    today = _local_now().date()
    saved = {}
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute("""SELECT id, period_start, period_end, status, total_pay, paid_hours, agents,
                        approved_by, approved_at, paid_by, paid_at, paid_note FROM pay_runs""")
    for r in c.fetchall():
        saved[(str(r['period_start']), str(r['period_end']))] = dict(r)
    conn.close()

    runs = []
    start = anchor
    while start <= today:
        end = start + timedelta(days=PAY_RUN_DAYS - 1)
        row = saved.pop((str(start), str(end)), None)
        runs.append(_pay_run_row(start, end, row, today))
        start += timedelta(days=PAY_RUN_DAYS)
    for (_s, _e), row in saved.items():          # any run saved with other dates
        runs.append(_pay_run_row(row['period_start'], row['period_end'], row, today))
    runs.sort(key=lambda r: r['period_start'], reverse=True)
    return jsonify({'runs': runs, 'period_days': PAY_RUN_DAYS, 'anchor': str(anchor)})


def _pay_run_row(start, end, row, today):
    out = {'period_start': str(start), 'period_end': str(end),
           'in_progress': str(start) <= str(today) <= str(end),
           'status': 'open', 'total_pay': None, 'paid_hours': None, 'agents': None}
    if row:
        out.update({
            'status': row['status'],
            'total_pay': float(row['total_pay']) if row['total_pay'] is not None else None,
            'paid_hours': float(row['paid_hours']) if row['paid_hours'] is not None else None,
            'agents': row['agents'],
            'approved_by': row['approved_by'],
            'approved_at': row['approved_at'].isoformat() if row['approved_at'] else None,
            'paid_by': row['paid_by'],
            'paid_at': row['paid_at'].isoformat() if row['paid_at'] else None,
            'paid_note': row['paid_note'],
        })
    return out


@app.route('/api/payroll/run', methods=['GET'])
@portal_manager_only
def payroll_run():
    """One pay run. Open: calculated now. Approved or paid: the figures exactly
    as they were when it was approved, however the data has changed since."""
    _payroll_tables()
    start = (request.args.get('start') or '')[:10]
    end = (request.args.get('end') or '')[:10]
    if not start or not end:
        return jsonify({'error': 'Choose a pay run'}), 400
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM pay_runs WHERE period_start = %s AND period_end = %s', (start, end))
    row = c.fetchone(); conn.close()
    if row and row['status'] in ('approved', 'paid') and row.get('snapshot'):
        try:
            data = json.loads(row['snapshot'])
            data['run'] = _pay_run_row(row['period_start'], row['period_end'], dict(row), _local_now().date())
            data['locked'] = True
            return jsonify(data)
        except Exception as e:
            print('[payroll] snapshot unreadable: ' + str(e)[:120])
    try:
        data = _time_report_data(start, end, '', int(request.args.get('grace_minutes', 5) or 5),
                                 request.args.get('source', 'auto'))
    except Exception as e:
        import traceback
        print('[payroll] run failed:\n' + traceback.format_exc())
        return jsonify({'error': 'Could not calculate this pay run: ' + str(e)[:240]}), 500
    data['run'] = _pay_run_row(start, end, None, _local_now().date())
    data['locked'] = False
    return jsonify(data)


@app.route('/api/payroll/run/approve', methods=['POST'])
@portal_manager_only
def payroll_run_approve():
    """Lock a pay run. It is recalculated on the server at this moment — never
    taken from what a browser sends — and stored whole, so what was approved
    can always be shown again exactly."""
    _payroll_tables()
    d = request.json or {}
    start, end = (d.get('start') or '')[:10], (d.get('end') or '')[:10]
    if not start or not end:
        return jsonify({'error': 'Choose a pay run'}), 400
    if end >= str(_local_now().date()) and not d.get('confirm_unfinished'):
        return jsonify({'error': 'This pay period has not finished yet.', 'unfinished': True}), 409
    conn = get_db(); c = conn.cursor()
    c.execute('SELECT status FROM pay_runs WHERE period_start = %s AND period_end = %s', (start, end))
    r = c.fetchone()
    if r and r[0] == 'paid':
        conn.close()
        return jsonify({'error': 'This pay run is already marked paid.'}), 409
    data = _time_report_data(start, end, '', int(d.get('grace_minutes') or 5), 'auto')
    t = data.get('totals') or {}
    total = t.get('adjusted_total_pay', t.get('total_pay') or 0)
    hours = round((t.get('regular_hours') or 0) + (t.get('overtime_hours') or 0), 2)
    c.execute("""INSERT INTO pay_runs (period_start, period_end, status, total_pay, paid_hours,
                                       agents, snapshot, approved_by, approved_at)
                 VALUES (%s,%s,'approved',%s,%s,%s,%s,%s,%s)
                 ON CONFLICT (period_start, period_end) DO UPDATE SET
                    status='approved', total_pay=EXCLUDED.total_pay, paid_hours=EXCLUDED.paid_hours,
                    agents=EXCLUDED.agents, snapshot=EXCLUDED.snapshot,
                    approved_by=EXCLUDED.approved_by, approved_at=EXCLUDED.approved_at""",
              (start, end, total, hours, len(data.get('per_agent') or []),
               json.dumps(data, default=str), _payroll_who(), _local_now()))
    conn.commit(); conn.close()
    return jsonify({'approved': True, 'total_pay': total})


@app.route('/api/payroll/run/reopen', methods=['POST'])
@portal_admin_only
def payroll_run_reopen():
    """Unlock an approved run so it recalculates. A paid run stays as it is."""
    _payroll_tables()
    d = request.json or {}
    conn = get_db(); c = conn.cursor()
    c.execute("""DELETE FROM pay_runs WHERE period_start = %s AND period_end = %s
                 AND status = 'approved'""", ((d.get('start') or '')[:10], (d.get('end') or '')[:10]))
    n = c.rowcount
    conn.commit(); conn.close()
    if not n:
        return jsonify({'error': 'Only an approved, unpaid run can be reopened.'}), 409
    return jsonify({'reopened': True})


@app.route('/api/payroll/run/mark-paid', methods=['POST'])
@portal_admin_only
def payroll_run_mark_paid():
    """Record that an approved run has been paid. This moves no money — it is a
    record, so the same run cannot be paid twice by mistake."""
    _payroll_tables()
    d = request.json or {}
    conn = get_db(); c = conn.cursor()
    c.execute("""UPDATE pay_runs SET status='paid', paid_by=%s, paid_at=%s, paid_note=%s
                 WHERE period_start = %s AND period_end = %s AND status = 'approved'""",
              (_payroll_who(), _local_now(), (d.get('note') or '')[:300],
               (d.get('start') or '')[:10], (d.get('end') or '')[:10]))
    n = c.rowcount
    conn.commit(); conn.close()
    if not n:
        return jsonify({'error': 'Approve the run first — only an approved run can be marked paid.'}), 409
    return jsonify({'paid': True})


# ─── CLOCK IN / BREAK / CLOCK OUT (portal) ───────────────────────────────────
@app.route('/api/clock/me', methods=['GET'])
def clock_me():
    """Where the signed-in person stands: out, in, or on a break, and since when."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not p or not p.get('e'):
        return jsonify({'error': 'Sign in to the CMS first'}), 401
    import cms_write
    try:
        st = cms_write.clock_status(p['e'])
    except Exception as e:
        return jsonify({'error': 'Could not read your status: ' + str(e)[:160]}), 400
    st['enabled'] = True     # clocking lives in the CMS database only; no phone-server login needed
    try:
        st['dnd'] = cms_write.dnd_state(p['e'])
    except Exception as e:
        st['dnd'] = {'on': False, 'error': str(e)[:120]}
    return jsonify(st)


@app.route('/api/clock/dnd-types', methods=['GET'])
def clock_dnd_types():
    """The kinds of Do Not Disturb people use in the CMS, to choose from."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not p:
        return jsonify({'error': 'Sign in to the CMS first'}), 401
    import cms_write
    try:
        return jsonify({'types': cms_write.dnd_types()})
    except Exception as e:
        return jsonify({'types': [], 'error': str(e)[:160]})


@app.route('/api/clock/dnd', methods=['POST'])
def clock_dnd():
    """Go on Do Not Disturb (with a reason) or come off it — for yourself."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not p or not p.get('e'):
        return jsonify({'ok': False, 'error': 'Sign in to the CMS first'}), 401
    import cms_write
    d = request.json or {}
    try:
        out = cms_write.dnd(p['e'], bool(d.get('on')), _who(), reason=d.get('reason'), kind=d.get('type'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not save that: ' + str(e)[:200]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/clock', methods=['POST'])
def clock_action():
    """Start a shift, go on a break, come back, or end the shift — for the
    person signed in, never for someone else."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if not p or not p.get('e'):
        return jsonify({'ok': False, 'error': 'Sign in to the CMS first'}), 401
    import cms_write
    d = request.json or {}
    action = (d.get('action') or '').strip()
    # agents start and end their shift by signing in and out; only managers
    # and admins clock themselves in and out by hand
    if action in ('in', 'out') and not (p.get('m') or p.get('a')):
        return jsonify({'ok': False, 'error': 'Your shift starts when you sign in and ends when you sign out.'}), 403
    try:
        out = cms_write.clock(p['e'], action, _who(),
                              minutes=d.get('minutes'), reason=d.get('reason'))
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not save that: ' + str(e)[:200]}), 400
    # the Live floor and the Timesheet read these rows — let them see it at once
    try:
        _LIVE_SYNC_AT.clear(); _shared_bust()
    except Exception:
        pass
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/clock/agent-out', methods=['POST'])
def clock_agent_out():
    """A team leader, manager or admin ends someone else's shift — the same
    clock-out the agent would do themselves, with who did it and why kept in
    the log. Team leaders may do it for any agent, since agents move between
    team leaders when one is out."""
    viewer = _timesheet_viewer()
    if not viewer:
        return jsonify({'ok': False, 'error': 'Only team leaders, managers and admins can log an agent out.'}), 403
    import cms_write
    d = request.json or {}
    try:
        agent_id = int(d.get('employee_id'))
    except Exception:
        return jsonify({'ok': False, 'error': 'Which agent?'}), 400
    reason = (d.get('reason') or '').strip()[:300]
    if len(reason) < 3:
        return jsonify({'ok': False, 'error': 'Write why you are logging them out.'}), 400
    who = _who()
    try:
        st = cms_write.clock_status(agent_id)
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not read their status: ' + str(e)[:160]}), 400
    if st.get('status') not in ('in', 'break'):
        return jsonify({'ok': False, 'error': '%s is already logged out.' % (st.get('name') or 'This agent')}), 400
    try:
        out = cms_write.clock(agent_id, 'out', who, reason=reason,
                              logged_out_by=who.get('name') or 'team leader')
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not log them out: ' + str(e)[:200]}), 400
    try:
        _LIVE_SYNC_AT.clear(); _shared_bust()
    except Exception:
        pass
    out['agent'] = st.get('name')
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/live/phone-reset', methods=['POST'])
def live_phone_reset():
    """A team leader, manager or admin frees an extension that the phone system
    shows as "in use" when the agent has no call — the agent then gets calls
    and can dial out again.

    It must never free someone who is really on a call, and never make a phone
    that is not connected look available. So, before anything changes:
      1. a call that is still open on this extension in the CMS's call log
         (any open call from the last three hours — no real call lasts longer,
         and a stuck status has no open call behind it) refuses the reset;
      2. an "in use" that started only minutes ago refuses it too — a call that
         has just been answered may not be in the log yet;
      3. the phone system is asked whether the agent's phone app is connected
         (registered); if it is not, nothing changes — they need to open it.
    """
    # Turned off Nov 15: it wrote ps_auths on the phone server directly, which
    # Igor asked us never to do. A stuck extension goes to him for now.
    return jsonify({'ok': False, 'error': 'Resetting a phone from the CMS is switched off. '
                    'Ask Igor to free the extension.'}), 410
    if not _timesheet_viewer():
        return jsonify({'ok': False, 'error': 'Only team leaders, managers and admins can reset a phone.'}), 403
    import cms_write, cms_db
    d = request.json or {}
    ext = ''.join(ch for ch in str(d.get('extension') or '') if ch.isdigit())[:6]
    if not ext:
        return jsonify({'ok': False, 'error': 'Which extension?'}), 400

    # 1. a real call open on this extension
    try:
        conn = cms_db._connect(); cu = conn.cursor()
        cu.execute("""SELECT TOP 1 c.Phone, DATEDIFF(minute, c.Started, GETDATE())
                      FROM PhoneCallsLog c
                      WHERE c.Ended IS NULL
                        AND (c.PickedUpBy = %s OR c.Agent = %s)
                        AND c.Started >= DATEADD(hour, -3, GETDATE())
                      ORDER BY c.Started DESC""", (ext, ext))
        open_call = cu.fetchone()
        # 2. how long the CMS has seen this extension "in use"
        cu.execute("""SELECT TOP 1 DATEDIFF(minute, SipPhoneTime, GETDATE())
                      FROM Tmp_LiveEmployeesStatusFinal WHERE Extension = %s""", (ext,))
        row = cu.fetchone()
        conn.close()
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not check the call log, so nothing was changed: ' + str(e)[:160]}), 400
    if open_call:
        return jsonify({'ok': False, 'open_call': True,
                        'error': 'Extension %s has a real call open (%s, %d min). It was NOT reset. '
                                 'If the agent is truly not on it, ask them to close and reopen their phone app.'
                                 % (ext, open_call[0] or 'unknown number', int(open_call[1] or 0))}), 409
    in_use_min = int(row[0]) if row and row[0] is not None else None
    if in_use_min is not None and in_use_min < 10:
        return jsonify({'ok': False,
                        'error': 'Extension %s has only been "in use" for %d min — it may be a call that is just '
                                 'starting. Wait until it has been 10 minutes with no call, then reset.' % (ext, in_use_min)}), 409

    # 3. is the phone app connected?
    try:
        connected = cms_write.asterisk_phone_connected(ext)
    except Exception as e:
        connected = None
        print('[phone-reset] could not check registration: ' + str(e)[:160])
    if connected is False:
        return jsonify({'ok': False, 'not_connected': True,
                        'error': 'Extension %s\'s phone app is not connected to the phone system, so it was NOT '
                                 'made available. Ask the agent to open their phone app (or restart it); it will '
                                 'show available by itself once it connects.' % ext}), 409
    if connected is None and not d.get('phone_checked'):
        # the phone system does not say — the person resetting confirms it
        return jsonify({'ok': False, 'need_phone_check': True,
                        'error': 'The phone system could not tell whether the phone app is connected.'}), 409

    try:
        out = cms_write.asterisk_reset_in_use(ext, _who(), reason=d.get('reason') or '')
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not reach the phone system: ' + str(e)[:200]}), 400
    out['phone_connected'] = connected
    try:
        _LIVE_SYNC_AT.clear(); _shared_bust()
    except Exception:
        pass
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/cms-db/status-origin', methods=['GET'])
@portal_manager_only
def cms_status_origin():
    """How the agent-status table the phone system reads gets filled. Read only."""
    import cms_db
    try:
        return jsonify(cms_db.status_table_origin())
    except Exception as e:
        return jsonify({'error': str(e)[:240]}), 400


@app.route('/api/clock/phone-check', methods=['GET'])
@portal_manager_only
def clock_phone_check():
    """Is the phone system's database reachable? Read-only — for setting up."""
    return jsonify({'ok': False, 'error': 'Direct access to the phone system database is switched off.'}), 410
    import cms_write
    if not cms_write.asterisk_configured():
        return jsonify({'ok': False, 'error': 'ASTERISK_DB_HOST / ASTERISK_DB_USER are not set on the server.'}), 400
    try:
        return jsonify({'ok': True, 'sample': cms_write.asterisk_check(request.args.get('extension'))})
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:240]}), 400


@app.route('/api/payroll/pay-methods', methods=['GET'])
@portal_manager_only
def payroll_pay_methods():
    """Everyone still working, with how they are paid — read live from the CMS."""
    import cms_db
    try:
        types = cms_db.payment_types()
        people = cms_db.payroll_people()
    except Exception as e:
        return jsonify({'error': 'Could not read the CMS: ' + str(e)[:200]}), 400
    names = {}
    try:
        _payroll_tables()
        conn = get_db(); c = conn.cursor()
        c.execute('SELECT employee_id, employee_name FROM payroll_people')
        names = dict(c.fetchall()); conn.close()
    except Exception:
        pass
    show_left = request.args.get('include_left') == '1'
    out = []
    for p in people:
        if p['left_firm'] and not show_left:
            continue
        out.append({'employee_id': p['employee_id'],
                    'name': ('%s %s' % (p['first_name'], p['last_name'])).strip(),
                    'report_name': names.get(p['employee_id']),
                    'extension': p['extension'], 'left_firm': p['left_firm'],
                    'payment_type_id': p.get('payment_type_id'),
                    'payment_type': p.get('payment_type')})
    out.sort(key=lambda x: (x['payment_type'] is not None, (x['name'] or '').lower()))
    return jsonify({'types': types, 'people': out})


@app.route('/api/payroll/pay-methods/set', methods=['POST'])
@portal_manager_only
def payroll_pay_method_set():
    """Change how one person is paid. Saved in the CMS itself, so the old
    system and the new one always agree."""
    import cms_write
    d = request.json or {}
    try:
        out = cms_write.set_payment_type(d.get('employee_id'), d.get('payment_type_id'), _who())
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except (TypeError, ValueError):
        return jsonify({'ok': False, 'error': 'Choose a person and a pay method.'}), 400
    if out.get('ok'):
        # the payroll's own copy follows at once, without waiting for a re-read
        try:
            _payroll_tables()
            conn = get_db(); c = conn.cursor()
            c.execute('UPDATE payroll_people SET payment_type = %s WHERE employee_id = %s',
                      (out.get('payment_type'), int(d.get('employee_id'))))
            conn.commit(); conn.close()
        except Exception:
            pass
        _LIVE_SYNC_AT.clear(); _shared_bust()
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/payroll/pay-methods/add-type', methods=['POST'])
@portal_manager_only
def payroll_pay_method_add():
    """Add a new pay method (a PaymentType row) — e.g. "Wise"."""
    import cms_db, cms_write
    name = ((request.json or {}).get('name') or '').strip()
    if not name or len(name) > 40:
        return jsonify({'ok': False, 'error': 'Type a name for the pay method (up to 40 characters).'}), 400
    try:
        if any(t['name'].lower() == name.lower() for t in cms_db.payment_types()):
            return jsonify({'ok': False, 'error': '"%s" already exists.' % name}), 409
        out = cms_write.create('PaymentType', {'Type': name}, _who(), dry_run=False)
    except cms_write.WriteRefused as e:
        return jsonify({'ok': False, 'error': str(e)}), 400
    except Exception as e:
        return jsonify({'ok': False, 'error': 'Could not add it: ' + str(e)[:200]}), 400
    return jsonify(out), (200 if out.get('ok') else 400)


@app.route('/api/payroll/people', methods=['GET', 'POST'])
@portal_manager_only
def payroll_people_links():
    """Who the CMS says each person is, and the name the report uses for them.
    POST {employee_id, employee_name} re-points one person — for the rare case
    where the automatic match picked the wrong name."""
    _payroll_tables()
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    if request.method == 'POST':
        d = request.json or {}
        name = (d.get('employee_name') or '').strip()
        try:
            eid = int(d.get('employee_id'))
        except Exception:
            conn.close(); return jsonify({'error': 'Which person?'}), 400
        if not name:
            conn.close(); return jsonify({'error': 'Type the name the report should use'}), 400
        c.execute('SELECT employee_id FROM payroll_people WHERE LOWER(employee_name) = LOWER(%s) AND employee_id <> %s',
                  (name, eid))
        if c.fetchone():
            conn.close()
            return jsonify({'error': '"%s" is already used for someone else.' % name}), 409
        c.execute("UPDATE payroll_people SET employee_name = %s, link_source = 'set by hand' WHERE employee_id = %s",
                  (name, eid))
        conn.commit(); conn.close()
        _LIVE_SYNC_AT.clear(); _shared_bust(); _CALLS_CACHE.clear()
        return jsonify({'saved': True})
    c.execute("""SELECT employee_id, employee_name, first_name, last_name, extension,
                        hourly_rate, payment_type, left_firm, link_source
                 FROM payroll_people ORDER BY left_firm, employee_name""")
    people = []
    for r in c.fetchall():
        d = dict(r); d['hourly_rate'] = float(d['hourly_rate']) if d['hourly_rate'] is not None else None
        people.append(d)
    names = sorted(_known_report_names(conn.cursor()))
    conn.close()
    return jsonify({'people': people, 'known_names': names})


def _team_leader_agents(employee_id):
    """The CMS employee ids on this team leader's team, or None if they are
    not a team leader."""
    if not employee_id:
        return None
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('SELECT 1 FROM team_leaders WHERE employee_id = %s', (int(employee_id),))
        if not c.fetchone():
            conn.close(); return None
        c.execute('SELECT agent_employee_id FROM team_members WHERE leader_employee_id = %s', (int(employee_id),))
        ids = [r[0] for r in c.fetchall()]
        conn.close()
        return ids
    except Exception as e:
        print('[timesheet] team lookup failed: ' + str(e)[:120])
        return None


def _timesheet_viewer():
    """'full' for managers and admins (from either sign-in), a team leader's
    team for a team leader, None for anyone else."""
    p = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if p:
        if p.get('m') or p.get('a'):
            return {'level': 'full'}
        team = _team_leader_agents(p.get('e'))
        if team is not None:
            return {'level': 'team', 'employee_id': p.get('e'), 'team': team}
        return None
    user = get_token_user(get_request_token())
    if not user and (session.get('role') in ('admin', 'manager') or session.get('admin')):
        user = {'role': session.get('role', 'admin')}
    if user and user.get('role') in ('manager', 'admin'):
        return {'level': 'full'}
    return None


_MONEY_KEYS = {'hourly_rate', 'regular_pay', 'overtime_pay', 'total_pay', 'old_cms_pay',
               'pay_reduction', 'adjusted_pay', 'original_pay', 'adjusted_total_pay',
               'phone_pay_reduction', 'cms_rate', 'rate_source', 'pay_group', 'no_rate'}


def _without_money(obj):
    """The same report with every rate and dollar figure taken out."""
    if isinstance(obj, dict):
        return {k: _without_money(v) for k, v in obj.items() if k not in _MONEY_KEYS}
    if isinstance(obj, list):
        return [_without_money(v) for v in obj]
    return obj


@app.route('/api/time-report', methods=['GET'])
def time_report():
    viewer = _timesheet_viewer()
    if not viewer:
        return jsonify({'error': 'Managers, admins and team leaders only'}), 403
    if viewer['level'] == 'team':
        try:
            data = _time_report_data(
                request.args.get('date_from', ''), request.args.get('date_to', ''),
                '', int(request.args.get('grace_minutes', 5) or 5), 'auto')
        except Exception as e:
            import traceback
            print(f"[time_report] team view FAILED:\n{traceback.format_exc()}")
            return jsonify({'error': f'Timesheet failed: {str(e)[:300]}', 'report': [], 'per_agent': [], 'totals': {}}), 500
        # Every agent, not just their own team: when a team leader is off,
        # their agents go to whichever leader is on, and that leader has to be
        # able to answer about attendance for anyone.
        names = {a['employee_name'] for a in data.get('per_agent', [])}
        emp = request.args.get('employee', '')
        if emp:
            names = {n for n in names if n == emp}
        data['report'] = [r for r in data.get('report', []) if r['employee_name'] in names]
        data['per_agent'] = [a for a in data.get('per_agent', []) if a['employee_name'] in names]
        # totals rebuilt from the team alone — nothing about the rest of the floor
        pa = data['per_agent']
        data['totals'] = {
            'agents': len(pa),
            'regular_hours': round(sum(a.get('regular_hours') or 0 for a in pa), 2),
            'overtime_hours': round(sum(a.get('overtime_hours') or 0 for a in pa), 2),
            'clocked_hours': round(sum(a.get('clocked_hours') or 0 for a in pa), 2),
            'break_unpaid_minutes': round(sum(a.get('break_unpaid_minutes') or 0 for a in pa)),
            'ot_dropped_hours': round(sum(a.get('ot_dropped_hours') or 0 for a in pa), 2),
            'phone_deducted_minutes': round(sum(a.get('deducted_minutes') or 0 for a in pa), 1),
        }
        data['team_view'] = True
        # pay multipliers are pay information too: "(2h @1.5x)" comes out of the notes
        import re as _re
        for r in data['report']:
            r['issues'] = [_re.sub(r'\s*\([^()]*@[\d.]+x[^()]*\)', '', i) for i in (r.get('issues') or [])]
            r.pop('ot_breakdown', None)
        for a in data['per_agent']:
            a.pop('ot_breakdown', None)
        data.pop('default_ot_multiplier', None)
        data.pop('active_ot_periods', None)
        return jsonify(_without_money(data))
    try:
        return _time_report_impl()
    except Exception as e:
        import traceback
        tb = traceback.format_exc()
        print(f"[time_report] FAILED:\n{tb}")
        return jsonify({'error': f'Time report failed: {str(e)[:300]}',
                        'report': [], 'count': 0,
                        'totals': {}, 'per_agent': []}), 500

def _load_snapshots(conn, start, end):
    """Every phone snapshot in a window, in one read, indexed by extension and
    by employee id — so a report does not go back to the database per shift."""
    c = conn.cursor()
    c.execute("""SELECT snapshot_at, agent_ext, employee_id, phone_status, cms_status
                 FROM phone_status_snapshots
                 WHERE snapshot_at >= %s AND snapshot_at < %s
                 ORDER BY snapshot_at""", (start, end))
    by_ext, by_id = {}, {}
    for t, ext, eid, p, m in c.fetchall():
        rec = (t, p, m)
        if ext:
            by_ext.setdefault(str(ext).strip(), []).append(rec)
        if eid is not None:
            by_id.setdefault(eid, []).append(rec)
    return {'ext': by_ext, 'id': by_id}


def _availability_for_shift(conn, ext, emp_id, start, end, interval, snaps=None):
    """Availability inside one shift, matched on extension or employee id.

    The phone system sends a row only when an agent's phone or CMS status
    CHANGES (not a snapshot every minute), so each state lasts from its row to
    the next one. The state at clock-in is the last change before it (looked for
    up to 16 hours back); if there is none, the shift is measured from its first
    change and the time before that is not counted against anyone."""
    if start is None or end is None or (not ext and emp_id is None):
        return None
    look_back = start - timedelta(hours=16)
    if snaps is not None:
        import bisect
        seq = snaps['ext'].get(str(ext or '').strip()) or snaps['id'].get(emp_id) or []
        times = [r[0] for r in seq]
        i0 = bisect.bisect_right(times, start)
        i1 = bisect.bisect_left(times, end)
        prior = seq[i0 - 1] if i0 > 0 and times[i0 - 1] >= look_back else None
        inside = seq[i0:i1]
    else:
        c = conn.cursor()
        c.execute("""SELECT snapshot_at, phone_status, cms_status FROM phone_status_snapshots
                     WHERE snapshot_at > %s AND snapshot_at < %s
                       AND (agent_ext = %s OR (employee_id IS NOT NULL AND employee_id = %s))
                     ORDER BY snapshot_at""",
                  (start, end, ext or '', emp_id))
        inside = c.fetchall()
        c.execute("""SELECT snapshot_at, phone_status, cms_status FROM phone_status_snapshots
                     WHERE snapshot_at <= %s AND snapshot_at >= %s
                       AND (agent_ext = %s OR (employee_id IS NOT NULL AND employee_id = %s))
                     ORDER BY snapshot_at DESC LIMIT 1""",
                  (start, look_back, ext or '', emp_id))
        prior = c.fetchone()
    if prior is None and not inside:
        return None

    # the shift as back-to-back stretches: (from, to, phone, cms)
    marks = ([(start, prior[1], prior[2])] if prior is not None else []) + [(t, p, m) for t, p, m in inside]
    segs = []
    for k, (t, p, m) in enumerate(marks):
        t2 = marks[k + 1][0] if k + 1 < len(marks) else end
        if t2 > t:
            segs.append((t, t2, p, m))
    if not segs:
        return None
    measured_from = segs[0][0]

    def _reason(p, m):
        # ONLY a phone that is not connected (MicroSIP not registered on the
        # phone server - phone_status 0) is taken off pay. DND and "not active
        # in CMS" are shown but never deducted (David, Dec 21 2026). A phone
        # that is off during a CMS break is not counted either: break time is
        # already out of net hours.
        if not p and m != 2:
            return 'phone offline'
        return None

    mins = lambda a, b: (b - a).total_seconds() / 60.0
    av = sum(mins(a, b) for a, b, p, m in segs if p and m == 1)
    br = sum(mins(a, b) for a, b, p, m in segs if p and m == 2)
    dnd = sum(mins(a, b) for a, b, p, m in segs if p and m == 3)
    off = sum(mins(a, b) for a, b, p, m in segs if not p)

    ready_at = next((a for a, b, p, m in segs if p and m == 1), None)
    last_ready = next((b for a, b, p, m in reversed(segs) if p and m == 1), None)
    late_min = round(mins(start, ready_at), 1) if ready_at else None
    early_off_min = round(mins(last_ready, end), 1) if last_ready else None

    # every stretch where they couldn't take a call; CMS break is deliberately
    # not counted — it is already out of net hours
    gaps, cur = [], None
    for a, b, p, m in segs:
        why = _reason(p, m)
        if why:
            if cur is None:
                cur = {'from': a, 'to': b, 'reason': why}
            else:
                cur['to'] = b
                if cur['reason'] != why:
                    cur['reason'] = 'mixed'
        elif cur is not None:
            gaps.append(cur); cur = None
    if cur is not None:
        gaps.append(cur)
    gaps = [{'from': g['from'].isoformat(), 'to': g['to'].isoformat(),
             'minutes': round(mins(g['from'], g['to']), 1), 'reason': g['reason']} for g in gaps]

    shift_min = max(0.0, mins(start, end))
    known = max(0.0, mins(measured_from, end))
    return {
        'gaps': gaps,
        'unavailable_minutes': round(sum(g['minutes'] for g in gaps), 1),
        'ready_at': ready_at.isoformat() if ready_at else None,
        'last_ready_at': last_ready.isoformat() if last_ready else None,
        'late_to_phone_minutes': max(0.0, late_min) if late_min is not None else None,
        'early_off_phone_minutes': max(0.0, early_off_min) if early_off_min is not None else None,
        'available_minutes': round(av, 1),
        'available_hours': round(av / 60.0, 2),
        'break_minutes': round(br, 1),
        'dnd_minutes': round(dnd, 1),
        'offline_minutes': round(off, 1),
        'available_pct': round(av / known * 100, 1) if known else None,
        'coverage_pct': round(min(100.0, known / shift_min * 100), 1) if shift_min else None,
        'samples': len(inside) + (1 if prior is not None else 0),
    }


def _phone_grace_minutes():
    """Minutes of slack before a late phone start is deducted — a phone takes a
    moment to register, and nobody should lose pay for that."""
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'phone_grace_minutes'")
        r = c.fetchone(); conn.close()
        if r and r[0] is not None:
            return max(0.0, min(60.0, float(r[0])))
    except Exception:
        pass
    return 5.0


def _phone_min_gap_minutes():
    """Time off the phone only counts from this many minutes up. Anything
    shorter — under a minute by default — is never taken off pay."""
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("SELECT value FROM app_settings WHERE key = 'phone_min_gap_minutes'")
        r = c.fetchone(); conn.close()
        if r and r[0] is not None:
            return max(0.0, min(30.0, float(r[0])))
    except Exception:
        pass
    return 1.0


def _phone_identity_map():
    """VoiceGuard knows agents by NAME; the phone system reports an extension and
    a numeric EmployeeId. This builds name -> (extension, employee_id).

    The link comes from the agents table, which already carries each agent's
    extension from the call webhook. Anyone without an extension there simply has
    no availability figure — better a blank than a wrong number attached to the
    wrong person.
    """
    ext_by_name, id_by_ext = {}, {}
    conn = get_db()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        try:
            c.execute("SELECT name, extension FROM agents WHERE extension IS NOT NULL AND extension <> ''")
            for r in c.fetchall():
                ext = str(r['extension']).strip()
                if ext and ext != '—':
                    ext_by_name[str(r['name']).strip().lower()] = ext
        except Exception as e:
            print('[time_report] agents table unavailable for phone mapping: ' + str(e)[:120])
        try:
            c.execute("""SELECT DISTINCT agent_ext, employee_id FROM phone_status_snapshots
                         WHERE employee_id IS NOT NULL""")
            for r in c.fetchall():
                id_by_ext[str(r['agent_ext']).strip()] = r['employee_id']
        except Exception:
            pass
    finally:
        conn.close()
    return ext_by_name, id_by_ext


def _time_report_impl():
    """Query params: date_from, date_to (YYYY-MM-DD), employee (optional),
    grace_minutes, source (auto | cms | upload)."""
    return jsonify(_time_report_data(
        request.args.get('date_from', ''), request.args.get('date_to', ''),
        request.args.get('employee', ''), int(request.args.get('grace_minutes', 5) or 5),
        request.args.get('source', 'auto')))


def _leader_outs(rows, date_from, date_to):
    """Adds "Logged out by X: reason" to the shift that someone else ended."""
    import json as _json
    conn = get_db(); c = conn.cursor()
    try:
        c.execute("""SELECT after_json, who FROM cms_audit
                     WHERE action = 'clock_out_by_leader' AND committed
                       AND at >= %s::date - INTERVAL '1 day' AND at < %s::date + INTERVAL '2 day'""",
                  (str(date_from)[:10], str(date_to)[:10]))
        outs = c.fetchall()
        if not outs:
            return
        names = {}
        try:
            c.execute('SELECT employee_id, employee_name FROM payroll_people')
            names = {int(r[0]): r[1] for r in c.fetchall() if r[0] is not None}
        except Exception:
            conn.rollback()
    finally:
        conn.close()
    for aj, who in outs:
        try:
            v = _json.loads(aj or '{}')
            at = datetime.fromisoformat(str(v.get('at'))[:19])
        except Exception:
            continue
        name = names.get(int(v.get('EmployeeId') or 0))
        if not name:
            continue
        key = name.strip().lower()
        best = None
        for r in rows:
            if (r.get('employee_name') or '').strip().lower() != key or not r.get('actual_in'):
                continue
            try:
                a_in = datetime.fromisoformat(r['actual_in'][:19])
                a_out = datetime.fromisoformat(r['actual_out'][:19]) if r.get('actual_out') else None
            except Exception:
                continue
            if a_in <= at + timedelta(minutes=2) and (a_out is None or a_out >= at - timedelta(minutes=2)):
                best = r
                break
        if best is not None:
            note = 'Logged out by %s at %s' % (v.get('logged_out_by') or who or 'a team leader',
                                                at.strftime('%-I:%M %p'))
            if v.get('reason'):
                note += ': ' + str(v['reason'])
            best.setdefault('issues', []).append(note)
            best['logged_out_by'] = v.get('logged_out_by') or who


def _time_report_data(date_from, date_to, employee='', grace=5, source='auto'):
    """
    Builds the attendance report: reconstructs actual shifts from clock events and
    compares each against the matching schedule, then prices them.

    Clock events come live from the CMS when it can be reached (source 'cms'),
    and from the uploaded Clocker file otherwise ('upload'). The two are never
    mixed inside one report, so an event can never be counted twice.
    """
    grace = int(grace or 0)
    live = _payroll_live_sync(date_from, date_to) if source in ('auto', 'cms') else \
        {'ok': False, 'note': 'Using the uploaded Clocker file, as chosen.'}
    use_live = bool(live.get('ok'))
    people_by_name = _payroll_people_by_name() if use_live else {}

    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)

    # Pull events with a 1-day pad so shifts crossing midnight are complete
    if use_live:
        q = """SELECT p.employee_name, l.event_time, l.status, l.break_minutes,
                      COALESCE(l.cms_id, l.seq) AS ord
               FROM clocker_live l JOIN payroll_people p ON p.employee_id = l.employee_id"""
        col = 'l.event_time'; namecol = 'p.employee_name'
    else:
        q = 'SELECT employee_name, event_time, status, break_minutes, id AS ord FROM clocker_events'
        col = 'event_time'; namecol = 'employee_name'
    params, where = [], []
    if date_from: where.append(col + " >= %s::date - INTERVAL '1 day'"); params.append(date_from)
    if date_to: where.append(col + " <= %s::date + INTERVAL '2 days'"); params.append(date_to)
    if employee: where.append(namecol + ' = %s'); params.append(employee)
    if where: q += ' WHERE ' + ' AND '.join(where)
    # two events in the same second keep the order they were recorded in, so
    # the same data always builds the same shifts
    q += ' ORDER BY 1, 2, 5'
    c.execute(q, params)
    all_events = [dict(r) for r in c.fetchall()]

    # Who has a schedule at all. Someone with none has nothing to be "outside
    # of", so their hours are ordinary hours rather than overtime.
    scheduled_names = set()
    for _t in ('recurring_schedules', 'week_schedules', 'agent_schedules'):
        try:
            c.execute('SELECT DISTINCT employee_name FROM ' + _t)
            scheduled_names.update(r['employee_name'] for r in c.fetchall())
        except Exception:
            try: conn.rollback()
            except Exception: pass

    # Pull schedules for the window — specific dates plus expanded recurring patterns
    # A shift that starts the evening before this period and runs past midnight
    # belongs to the day it started — i.e. to the period before. Schedules are
    # read a day either side so those minutes are placed with their own shift
    # instead of turning up here as a separate "unscheduled" line.
    def _shift_day(d, n):
        return str(datetime.strptime(d, '%Y-%m-%d').date() + timedelta(days=n)) if d else d
    schedules_wide = _resolve_schedules(_shift_day(date_from, -1), _shift_day(date_to, 1), employee)
    schedules = [s_ for s_ in schedules_wide
                 if (not date_from or str(s_['shift_date']) >= date_from)
                 and (not date_to or str(s_['shift_date']) <= date_to)]

    # Pay rates and any manager-declared special overtime periods.
    # Wrapped so a missing/not-yet-migrated table degrades to "no pay data"
    # instead of failing the whole report.
    rates, ot_periods = {}, []
    try:
        c.execute('SELECT employee_name, hourly_rate, effective_from FROM agent_rates ORDER BY employee_name, effective_from')
        for r in c.fetchall():
            rates.setdefault(r['employee_name'], []).append(
                {'hourly_rate': float(r['hourly_rate']), 'effective_from': r['effective_from']})
    except Exception as e:
        print(f"[time_report] agent_rates unavailable: {str(e)[:120]}")
        try: conn.rollback()
        except Exception: pass
    try:
        c.execute('SELECT * FROM ot_multiplier_periods ORDER BY starts_at')
        ot_periods = [dict(r) for r in c.fetchall()]
    except Exception as e:
        print(f"[time_report] ot_multiplier_periods unavailable: {str(e)[:120]}")
        try: conn.rollback()
        except Exception: pass

    adjustments = {}
    try:
        aq = 'SELECT * FROM shift_adjustments'
        aparams, awhere = [], []
        if date_from: awhere.append('shift_date >= %s'); aparams.append(date_from)
        if date_to: awhere.append('shift_date <= %s'); aparams.append(date_to)
        if employee: awhere.append('employee_name = %s'); aparams.append(employee)
        if awhere: aq += ' WHERE ' + ' AND '.join(awhere)
        c.execute(aq, aparams)
        for r in c.fetchall():
            adjustments[(r['employee_name'], str(r['shift_date']), r['block_no'] or 1)] = dict(r)
    except Exception as e:
        print(f"[time_report] shift_adjustments unavailable: {str(e)[:120]}")
        try: conn.rollback()
        except Exception: pass
    conn.close()

    # A rate set here (with its effective date) wins. Anyone without one falls
    # back to the rate the CMS already holds, so nobody is priced at zero just
    # because the rate was never typed in a second time.
    rate_source, rate_mismatch = {}, {}
    for _name, _p in people_by_name.items():
        _cms_rate = _p.get('hourly_rate')
        # a rate row of zero is "never filled in", not a decision to pay nothing
        if rates.get(_name) and float(rates[_name][-1]['hourly_rate'] or 0) > 0:
            rate_source[_name] = 'set here'
            _cur = rates[_name][-1]['hourly_rate']
            if _cms_rate and abs(float(_cms_rate) - _cur) > 0.004:
                rate_mismatch[_name] = float(_cms_rate)
        elif _cms_rate:
            rates[_name] = [{'hourly_rate': float(_cms_rate), 'effective_from': datetime(2000, 1, 1)}]
            rate_source[_name] = 'CMS'

    # When each agent was on a call — overtime is only paid where they took one.
    # None means "no call data for this person", which is reported, not guessed.
    calls_by_name = _payroll_calls_by_name(date_from, date_to) if use_live else None
    now_local = _local_now()

    def _pay_opts(_name):
        _calls = None
        if calls_by_name is not None:
            _calls = calls_by_name.get(_name)
            # someone with no calls at all in the period is far more likely to
            # be unmatched (or not a phone agent) than to have taken none
            if not _calls:
                _calls = None
        return {'unscheduled_is_ot': _name in scheduled_names, 'calls': _calls}

    # The night the clocks change, put the times of any shift running through
    # the change onto the clock it started on, so its hours are the hours
    # actually worked (see _dst_fix).
    dst_marks = {}
    try:
        dst_marks = _dst_fix(all_events)
        if dst_marks and calls_by_name:
            calls_by_name = _dst_fix_calls(calls_by_name, dst_marks)
    except Exception as _e:
        print('[time_report] clock-change fix skipped: ' + str(_e)[:160])

    # Group events per employee and reconstruct shifts
    by_emp = {}
    for e in all_events:
        by_emp.setdefault(e['employee_name'], []).append(e)
    shifts_by_emp = {name: _build_shifts_from_events(evs) for name, evs in by_emp.items()}

    rows = []
    matched_shift_keys = set()

    # Pre-assign each worked segment to exactly ONE scheduled block — the block whose
    # start time it's closest to. This keeps split shifts (e.g. 7am-12pm and 7pm-12am)
    # from stealing each other's segments, while still letting several segments of the
    # same block merge together (mid-shift logout and re-login).
    MAX_ASSIGN_HOURS = 6
    assignment = {}  # id(segment) -> schedule key
    for name, segs in shifts_by_emp.items():
        emp_scheds = [s for s in schedules_wide if s['employee_name'] == name]
        for seg in segs:
            best_key, best_delta = None, None
            for s in emp_scheds:
                sched_in, sched_out = s['scheduled_in'], s['scheduled_out']
                # Distance to the block: 0 if the login falls inside the block
                if sched_in <= seg['login'] <= sched_out:
                    delta = 0
                else:
                    delta = min(abs((seg['login'] - sched_in).total_seconds()),
                                abs((seg['login'] - sched_out).total_seconds()))
                if delta <= MAX_ASSIGN_HOURS*3600 and (best_delta is None or delta < best_delta):
                    best_delta = delta
                    best_key = (name, str(s['shift_date']), s.get('block_no') or 1)
            if best_key:
                assignment[id(seg)] = best_key

    # Time placed with a shift just outside the period is that period's to pay
    _in_range = {(s_['employee_name'], str(s_['shift_date']), s_.get('block_no') or 1) for s_ in schedules}
    for name, segs in shifts_by_emp.items():
        for seg in segs:
            k = assignment.get(id(seg))
            if k and k not in _in_range:
                matched_shift_keys.add((name, seg['login'].isoformat()))

    # 1) Every scheduled shift — matched against actual
    for s in schedules:
        name = s['employee_name']
        sched_in, sched_out = s['scheduled_in'], s['scheduled_out']
        break_allowed = s['break_minutes'] or 0
        sched_key = (name, str(s['shift_date']), s.get('block_no') or 1)

        segments = [seg for seg in shifts_by_emp.get(name, [])
                    if assignment.get(id(seg)) == sched_key]
        segments.sort(key=lambda x: x['login'])
        best = segments[0] if segments else None

        issues = []
        row = {
            'employee_name': name,
            'shift_date': str(s['shift_date']),
            'scheduled_in': sched_in.isoformat(),
            'scheduled_out': sched_out.isoformat(),
            'break_allowed': break_allowed,
            'block_no': s.get('block_no') or 1,
            'from_recurring': s.get('from_recurring', False),
            'schedule_source': s.get('schedule_source') or ('weekly pattern' if s.get('from_recurring') else 'one-off'),
            # breaks are paid up to the allowance, so the scheduled paid time is
            # the whole block
            'scheduled_net_hours': round((sched_out - sched_in).total_seconds()/3600, 2),
        }

        if not best:
            # A shift that has not started yet is not an absence.
            _upcoming = sched_in > now_local
            row.update({'status': 'Upcoming' if _upcoming else 'No Show', 'actual_in': None, 'actual_out': None,
                        'break_taken': 0, 'break_count': 0, 'gross_hours': None,
                        'net_hours': None, 'late_minutes': None, 'early_out_minutes': None,
                        'net_variance': None, 'away_minutes': 0, 'segment_count': 0,
                        'regular_hours': 0, 'overtime_hours': 0, 'regular_pay': 0,
                        'overtime_pay': 0, 'total_pay': 0, 'ot_breakdown': {},
                        'hourly_rate': (rates.get(name) or [{}])[-1].get('hourly_rate', 0),
                        'issues': [] if _upcoming else ['No clock-in found for this scheduled shift']})
            rows.append(row); continue

        # Mark every merged segment as consumed so it isn't double-reported as unscheduled
        for seg in segments:
            matched_shift_keys.add((name, seg['login'].isoformat()))

        # Apply a manager adjustment if one exists for this shift. The raw clocker
        # data is untouched — we clone the segments and override the boundaries,
        # keeping the originals so the report can show both.
        adj = adjustments.get(sched_key)
        original_in = segments[0]['login']
        original_out = segments[-1]['logout']
        original_break = sum(b['minutes'] for seg in segments for b in seg['breaks'])

        if adj:
            import copy
            segments = copy.deepcopy(segments)
            if adj.get('adjusted_in'):
                segments[0]['login'] = adj['adjusted_in']
            if adj.get('adjusted_out'):
                segments[-1]['logout'] = adj['adjusted_out']
            if adj.get('adjusted_break_minutes') is not None:
                target = float(adj['adjusted_break_minutes'])
                current = sum(b['minutes'] for seg in segments for b in seg['breaks'])
                if segments[0]['breaks']:
                    # Apply the difference to the first break so totals match exactly
                    delta = target - current
                    b0 = segments[0]['breaks'][0]
                    b0['minutes'] = max(0, b0['minutes'] + delta)
                    if b0.get('end') and b0.get('start'):
                        b0['end'] = b0['start'] + timedelta(minutes=b0['minutes'])
                elif target > 0:
                    segments[0]['breaks'].append({
                        'start': segments[0]['login'], 'end': segments[0]['login'] + timedelta(minutes=target),
                        'declared_minutes': target, 'minutes': target, 'closed': True})

        login = segments[0]['login']
        logout = segments[-1]['logout']
        break_taken = sum(b['minutes'] for seg in segments for b in seg['breaks'])
        break_declared = sum(b.get('declared_minutes', 0) for seg in segments for b in seg['breaks'])
        break_count = sum(len(seg['breaks']) for seg in segments)

        # Flag breaks that ran longer than the agent said they would
        for seg in segments:
            for b in seg['breaks']:
                dec = b.get('declared_minutes', 0)
                act = b['minutes']
                if dec > 0 and act - dec > grace:
                    issues.append(
                        f"Break ran {act:.0f}m vs {dec:.0f}m declared "
                        f"(+{act-dec:.0f}m, from {b['start'].strftime('%-I:%M %p')})"
                    )
                if not b.get('closed'):
                    issues.append(f"Break at {b['start'].strftime('%-I:%M %p')} never closed — using declared {dec:.0f}m")

        # Time actually clocked in = sum of each segment, so mid-shift gaps don't count
        worked_seconds = 0
        for seg in segments:
            if seg['logout']:
                worked_seconds += (seg['logout'] - seg['login']).total_seconds()

        # Gaps between sessions. Only the part that falls INSIDE the scheduled
        # block is time away from the shift; logging out at the end of the shift
        # and coming back later for extra time is not "mid-shift".
        _t = lambda x: x.strftime('%-I:%M %p')
        away_minutes = 0
        for prev, nxt in zip(segments, segments[1:]):
            if not prev['logout']:
                continue
            g0, g1 = prev['logout'], nxt['login']
            if g1 <= g0:
                continue
            inside = max(0.0, (min(g1, sched_out) - max(g0, sched_in)).total_seconds() / 60)
            if inside >= 1:
                away_minutes += inside
                issues.append(f"Logged out mid-shift for {inside:.0f} min "
                              f"({_t(max(g0, sched_in))}–{_t(min(g1, sched_out))})")
            if g1 > sched_out and g0 >= sched_out - timedelta(minutes=grace):
                issues.append(f"Left at {_t(g0)} and came back at {_t(g1)} for extra time")
            elif g0 < sched_in and g1 <= sched_in + timedelta(minutes=grace):
                issues.append(f"Logged in early at {_t(segments[0]['login'])}, out at {_t(g0)}, back at {_t(g1)}")

        late_min = (login - sched_in).total_seconds()/60
        if late_min > grace: issues.append(f'Late login by {late_min:.0f} min')

        # minutes actually WORKED outside the block, not the span from the
        # block's end to the last logout (which counted the time she was gone)
        def _worked_outside(before):
            tot = 0.0
            for seg in segments:
                a_, b_ = seg['login'], seg['logout'] or seg['login']
                if before:
                    tot += max(0.0, (min(b_, sched_in) - a_).total_seconds())
                else:
                    tot += max(0.0, (b_ - max(a_, sched_out)).total_seconds())
            return tot / 60
        _early_work = _worked_outside(True)
        if late_min < -grace and _early_work > grace:
            issues.append(f'Worked {_early_work:.0f} min before the shift started')

        early_out_min = None
        gross = net = None
        if logout:
            early_out_min = (sched_out - logout).total_seconds()/60
            if early_out_min > grace: issues.append(f'Left early by {early_out_min:.0f} min')
            elif early_out_min < -grace:
                _late_work = _worked_outside(False)
                if _late_work > grace:
                    issues.append(f'Worked {_late_work:.0f} min after the shift ended (last out {_t(logout)})')
            gross = (logout - login).total_seconds()/3600           # full span of the shift
        else:
            # still clocked in right now is normal; only an old open shift is a problem
            if (now_local - login).total_seconds() > 20 * 3600:
                issues.append('Never clocked out')
            else:
                issues.append('Still clocked in')

        if any(seg.get('partial') for seg in segments):
            issues.append('Login not captured in the clock data')

        pay = _compute_pay(segments, (sched_in, sched_out), rates.get(name, []), ot_periods, _pay_opts(name))
        if logout:
            # paid time: everything clocked, less only the break time past the allowance
            net = worked_seconds/3600 - pay['break_unpaid_minutes']/60
        row['break_allowed'] = round(pay['break_allowance_minutes'])
        if pay['break_unpaid_minutes'] >= 1:
            issues.append(f"Break {break_taken:.0f}m is over the {pay['break_allowance_minutes']:.0f}m paid allowance — "
                          f"{pay['break_unpaid_minutes']:.0f} min unpaid")
        if pay['overtime_hours'] > 0:
            mults = ', '.join(f"{h}h @{m}x" for m, h in pay['ot_breakdown'].items())
            issues.append(f"Overtime {pay['overtime_hours']}h ({mults})"
                          + (' — calls could not be checked' if pay['ot_unverified'] else ''))
        if pay['ot_dropped_hours'] > 0:
            issues.append(f"Outside scheduled hours for {pay['ot_dropped_hours']}h with no calls taken — not paid")
        if pay['makeup_minutes'] >= 1:
            issues.append(f"Missed {pay['missed_minutes']} min of the scheduled shift (late or logged out), so "
                          f"{pay['makeup_minutes']} min of the extra time counts as regular hours, not overtime")

        if adj:
            issues.append(f"⚠️ Times adjusted by {adj.get('adjusted_by_name','manager')}: {adj.get('reason','')}")

        row.update({
            'status': 'OK' if not [i for i in issues if i != 'Still clocked in'] else 'Variance',
            'actual_in': login.isoformat(),
            'actual_out': logout.isoformat() if logout else None,
            'is_adjusted': bool(adj),
            'adjustment_id': adj['id'] if adj else None,
            'adjustment_reason': adj.get('reason') if adj else None,
            'adjusted_by_name': adj.get('adjusted_by_name') if adj else None,
            'adjusted_at': adj['created_at'].isoformat() if adj and adj.get('created_at') else None,
            'original_in': original_in.isoformat() if original_in else None,
            'original_out': original_out.isoformat() if original_out else None,
            'original_break': round(original_break),
            'break_taken': round(break_taken),
            'break_declared': round(break_declared),
            'break_count': break_count,
            'away_minutes': round(away_minutes),
            'segment_count': len(segments),
            # the stretches of this shift that are PAID: clocked in and inside
            # the scheduled block. Off-phone time is only deducted inside these
            # (time logged out or after the shift is already unpaid).
            'paid_windows': [[max(sg['login'], sched_in).isoformat(), min(sg['logout'], sched_out).isoformat()]
                             for sg in segments if sg['logout'] and min(sg['logout'], sched_out) > max(sg['login'], sched_in)],
            'gross_hours': round(gross,2) if gross is not None else None,
            'net_hours': round(net,2) if net is not None else None,
            'late_minutes': round(late_min),
            'early_out_minutes': round(early_out_min) if early_out_min is not None else None,
            'net_variance': round(net - row['scheduled_net_hours'],2) if net is not None else None,
            'issues': issues,
            **pay,
        })
        rows.append(row)

    # 2) Worked shifts with NO matching schedule (unscheduled work).
    # Sessions with a short gap between them are ONE shift — logging out and
    # back in a few minutes later, or just after midnight, is not a second day
    # of work. The shift is dated by when it started.
    UNSCHED_JOIN_MINUTES = 120
    for name, shs in shifts_by_emp.items():
        loose = sorted([sh for sh in shs if (name, sh['login'].isoformat()) not in matched_shift_keys],
                       key=lambda x: x['login'])
        groups = []
        for sh in loose:
            if groups:
                last = groups[-1][-1]
                if last['logout'] and (sh['login'] - last['logout']).total_seconds() <= UNSCHED_JOIN_MINUTES * 60:
                    groups[-1].append(sh); continue
            groups.append([sh])
        for grp in groups:
            first, last = grp[0], grp[-1]
            # Only include if it started inside the requested window
            d = first['login'].date()
            if date_from and str(d) < date_from: continue
            if date_to and str(d) > date_to: continue
            break_taken = sum(b['minutes'] for sh in grp for b in sh['breaks'])
            gross = net = None
            # For an agent who HAS a schedule, working outside it is overtime.
            # For someone with no schedule at all it is simply their hours.
            unsched_pay = _compute_pay(grp, None, rates.get(name, []), ot_periods, _pay_opts(name))
            worked_secs = sum((sh['logout'] - sh['login']).total_seconds() for sh in grp if sh['logout'])
            away = 0.0
            _has_sched = name in scheduled_names
            unsched_issues = ['Worked on a day with no scheduled shift' if _has_sched
                              else 'No schedule set for this agent']
            for prev, nxt in zip(grp, grp[1:]):
                gap = (nxt['login'] - prev['logout']).total_seconds() / 60
                if gap > 0:
                    away += gap
                    unsched_issues.append(f"Logged out for {gap:.0f} min "
                                          f"({prev['logout'].strftime('%-I:%M %p')}–{nxt['login'].strftime('%-I:%M %p')})")
            if last['logout']:
                gross = (last['logout'] - first['login']).total_seconds()/3600
                net = worked_secs/3600 - unsched_pay['break_unpaid_minutes']/60
            else:
                unsched_issues.append('Never clocked out' if (now_local - last['login']).total_seconds() > 20 * 3600
                                      else 'Still clocked in')
            if unsched_pay['break_unpaid_minutes'] >= 1:
                unsched_issues.append(f"Break {break_taken:.0f}m is over the {unsched_pay['break_allowance_minutes']:.0f}m paid allowance — "
                                      f"{unsched_pay['break_unpaid_minutes']:.0f} min unpaid")
            if unsched_pay['overtime_hours'] > 0:
                mults = ', '.join(f"{h}h @{m}x" for m, h in unsched_pay['ot_breakdown'].items())
                unsched_issues.append(f"All overtime — {unsched_pay['overtime_hours']}h ({mults})"
                                      + (' — calls could not be checked' if unsched_pay['ot_unverified'] else ''))
            if unsched_pay['ot_dropped_hours'] > 0:
                unsched_issues.append(f"Outside scheduled hours for {unsched_pay['ot_dropped_hours']}h with no calls taken — not paid")
            rows.append({
                'employee_name': name, 'shift_date': str(d),
                'scheduled_in': None, 'scheduled_out': None,
                'break_allowed': round(unsched_pay['break_allowance_minutes']),
                'block_no': 1, 'from_recurring': False, 'schedule_source': None,
                'scheduled_net_hours': None,
                'status': 'Unscheduled' if _has_sched else 'No schedule',
                'actual_in': first['login'].isoformat(),
                'actual_out': last['logout'].isoformat() if last['logout'] else None,
                'break_taken': round(break_taken), 'break_count': sum(len(sh['breaks']) for sh in grp),
                'away_minutes': round(away), 'segment_count': len(grp),
                'paid_windows': ([[sh['login'].isoformat(), sh['logout'].isoformat()] for sh in grp if sh['logout']]
                                 if (unsched_pay.get('overtime_hours') or 0) > 0 else []),
                'gross_hours': round(gross,2) if gross is not None else None,
                'net_hours': round(net,2) if net is not None else None,
                'late_minutes': None, 'early_out_minutes': None, 'net_variance': None,
                'issues': unsched_issues,
                **unsched_pay,
            })

    rows.sort(key=lambda r: (r['shift_date'], r['employee_name']), reverse=True)

    # Payroll totals for the whole range, and per agent
    totals = {
        'regular_hours': round(sum(r.get('regular_hours') or 0 for r in rows), 2),
        'overtime_hours': round(sum(r.get('overtime_hours') or 0 for r in rows), 2),
        'regular_pay': round(sum(r.get('regular_pay') or 0 for r in rows), 2),
        'overtime_pay': round(sum(r.get('overtime_pay') or 0 for r in rows), 2),
        'total_pay': round(sum(r.get('total_pay') or 0 for r in rows), 2),
    }
    per_agent = {}
    for r in rows:
        a = per_agent.setdefault(r['employee_name'], {
            'employee_name': r['employee_name'], 'hourly_rate': r.get('hourly_rate', 0),
            'regular_hours': 0, 'overtime_hours': 0, 'regular_pay': 0,
            'overtime_pay': 0, 'total_pay': 0, 'ot_breakdown': {},
            'clocked_hours': 0, 'break_minutes': 0, 'break_unpaid_minutes': 0,
            'ot_dropped_hours': 0, 'ot_unverified': False,
            'days_worked': 0, 'no_shows': 0, 'upcoming': 0,
        })
        if not a['hourly_rate'] and r.get('hourly_rate'):
            a['hourly_rate'] = r['hourly_rate']
        a['clocked_hours'] += r.get('clocked_hours') or 0
        a['break_minutes'] += r.get('break_taken') or 0
        a['break_unpaid_minutes'] += r.get('break_unpaid_minutes') or 0
        a['ot_dropped_hours'] += r.get('ot_dropped_hours') or 0
        a['ot_unverified'] = a['ot_unverified'] or bool(r.get('ot_unverified'))
        if r.get('actual_in'): a['days_worked'] += 1
        if r.get('status') == 'No Show': a['no_shows'] += 1
        if r.get('status') == 'Upcoming': a['upcoming'] += 1
        a['regular_hours'] += r.get('regular_hours') or 0
        a['overtime_hours'] += r.get('overtime_hours') or 0
        a['regular_pay'] += r.get('regular_pay') or 0
        a['overtime_pay'] += r.get('overtime_pay') or 0
        a['total_pay'] += r.get('total_pay') or 0
        for m, h in (r.get('ot_breakdown') or {}).items():
            a['ot_breakdown'][m] = round(a['ot_breakdown'].get(m, 0) + h, 2)
    for a in per_agent.values():
        for k in ('regular_hours','overtime_hours','regular_pay','overtime_pay','total_pay',
                  'clocked_hours','ot_dropped_hours'):
            a[k] = round(a[k], 2)
        a['break_minutes'] = round(a['break_minutes'])
        a['break_unpaid_minutes'] = round(a['break_unpaid_minutes'])
        a['paid_hours'] = round(a['regular_hours'] + a['overtime_hours'], 2)
        _nm = a['employee_name']
        _person = people_by_name.get(_nm) or {}
        # the rate in force now, so an agent with nothing worked yet still shows one
        if not a['hourly_rate'] and rates.get(_nm):
            a['hourly_rate'] = rates[_nm][-1]['hourly_rate']
        a['pay_group'] = _person.get('payment_type') or 'Not set'
        a['employee_id'] = _person.get('employee_id')
        a['full_name'] = (('%s %s' % (_person.get('first_name') or '', _person.get('last_name') or '')).strip()
                          or _nm)
        a['rate_source'] = rate_source.get(_nm) or ('none' if not a['hourly_rate'] else 'set here')
        a['cms_rate'] = rate_mismatch.get(_nm)
        a['has_schedule'] = _nm in scheduled_names
        # What the old CMS would have paid: every clocked hour at the base
        # rate, nothing else. Shown beside the new figure for checking.
        a['old_cms_pay'] = round(a['clocked_hours'] * float(a['hourly_rate'] or 0), 2)
    totals['clocked_hours'] = round(sum(a['clocked_hours'] for a in per_agent.values()), 2)
    totals['break_unpaid_minutes'] = round(sum(a['break_unpaid_minutes'] for a in per_agent.values()))
    totals['ot_dropped_hours'] = round(sum(a['ot_dropped_hours'] for a in per_agent.values()), 2)
    totals['old_cms_pay'] = round(sum(a['old_cms_pay'] for a in per_agent.values()), 2)
    totals['agents'] = len(per_agent)
    totals['no_rate'] = sorted(a['employee_name'] for a in per_agent.values()
                               if not a['hourly_rate'] and a['clocked_hours'] > 0)
    totals['ot_unverified'] = sorted(a['employee_name'] for a in per_agent.values() if a['ot_unverified'])

    # ---- phone availability -------------------------------------------
    # Per shift: how much of it the agent was actually reachable — phone online
    # AND CMS active. A shift with no snapshots gets None rather than zero, so
    # "we didn't collect" can never be read as "they did nothing".
    try:
        import phone_status as _PS
        from datetime import datetime as _dtx
        _ext_by_name, _id_by_ext = _phone_identity_map()
        for _pn, _pp in people_by_name.items():
            if _pp.get('extension'):
                _ext_by_name.setdefault(_pn.strip().lower(), str(_pp['extension']))
                _id_by_ext.setdefault(str(_pp['extension']), _pp.get('employee_id'))
        _conn2 = get_db()
        try:
            _interval = _PS.detect_interval(_conn2)
            _grace = float(_phone_grace_minutes())
            _min_gap = float(_phone_min_gap_minutes())
            _snaps = None
            try:
                if date_from and date_to:
                    _snaps = _load_snapshots(_conn2,
                                             datetime.strptime(date_from, '%Y-%m-%d') - timedelta(days=1),
                                             datetime.strptime(date_to, '%Y-%m-%d') + timedelta(days=3))
            except Exception as _e:
                print('[time_report] snapshot preload failed: ' + str(_e)[:120])
                try: _conn2.rollback()
                except Exception: pass
            for _row in rows:
                _row['availability'] = None
                _ai, _ao = _row.get('actual_in'), _row.get('actual_out')
                if not _ai or not _ao:
                    continue
                _ext = _ext_by_name.get(str(_row.get('employee_name') or '').strip().lower())
                _eid = _id_by_ext.get(_ext) if _ext else None
                if not _ext and _eid is None:
                    continue
                _av = _availability_for_shift(
                    _conn2, _ext, _eid,
                    _dtx.fromisoformat(_ai), _dtx.fromisoformat(_ao), _interval, _snaps)
                _row['availability'] = _av
                if not _av:
                    continue

                # ---- payroll deduction ----------------------------------
                # Any stretch where they couldn't take a call comes off paid
                # time — the slow start after clocking in, the early finish,
                # and anything in the middle of the shift. CMS break is not
                # counted: it's already out of net hours, so deducting it here
                # would charge the same minutes twice.
                #
                # Everything is reported side by side — hours worked, each gap,
                # what was deducted, and the pay before and after — so the
                # figure can always be explained to the agent.
                _late = _av.get('late_to_phone_minutes') or 0.0
                _early = _av.get('early_off_phone_minutes') or 0.0

                _wins = [(_dtx.fromisoformat(_a), _dtx.fromisoformat(_b)) for _a, _b in (_row.get('paid_windows') or [])]
                _counted, _ignored = [], 0.0
                for _g in (_av.get('gaps') or []):
                    # only the part of the gap that falls in PAID time counts:
                    # time logged out, or outside the scheduled block, is
                    # already unpaid and must not be taken off a second time
                    _g0, _g1 = _dtx.fromisoformat(_g['from']), _dtx.fromisoformat(_g['to'])
                    _mins = round(sum(max(0.0, (min(_g1, _b) - max(_g0, _a)).total_seconds() / 60.0) for _a, _b in _wins), 1)
                    if _mins <= 0:
                        continue
                    _at_start = _g['from'] == _ai or abs(
                        (_dtx.fromisoformat(_g['from']) - _dtx.fromisoformat(_ai)).total_seconds()) < 90
                    # the start gap gets the grace allowance (a phone takes a
                    # moment to register); brief blips anywhere are ignored as
                    # snapshot noise rather than real absence
                    _at_end = abs((_dtx.fromisoformat(_g['to']) -
                                   _dtx.fromisoformat(_ao)).total_seconds()) < 90
                    _charge = max(0.0, _mins - _grace) if _at_start else _mins
                    if _charge <= 0 or _mins < _min_gap:
                        _ignored += _mins
                        continue
                    _where = 'start' if _at_start else ('end' if _at_end else 'middle')
                    _ov = [(max(_g0, _a), min(_g1, _b)) for _a, _b in _wins if min(_g1, _b) > max(_g0, _a)]
                    _counted.append({**_g, 'from': _ov[0][0].isoformat(), 'to': _ov[-1][1].isoformat(),
                                     'minutes': _mins, 'deducted_minutes': round(_charge, 1),
                                     'at_shift_start': _at_start, 'where': _where})
                _ded = round(sum(_g['deducted_minutes'] for _g in _counted), 1)

                _net = _row.get('net_hours')
                _rate = float(_row.get('hourly_rate') or 0)
                _orig_pay = _row.get('total_pay')
                _reduction = round(_ded / 60.0 * _rate, 2) if _rate else 0.0
                _row['phone_deduction'] = {
                    'original_net_hours': _net,
                    'original_pay': _orig_pay,
                    'gaps_counted': _counted,
                    'gaps_ignored_minutes': round(_ignored, 1),
                    'late_start_minutes': round(max(0.0, _late - _grace), 1),
                    'early_finish_minutes': round(sum(
                        _g['deducted_minutes'] for _g in _counted if _g['where'] == 'end'), 1),
                    'midshift_minutes': round(sum(
                        _g['deducted_minutes'] for _g in _counted if _g['where'] == 'middle'), 1),
                    'total_minutes': _ded,
                    'grace_minutes': _grace,
                    'min_gap_minutes': _min_gap,
                    'payable_hours': round(max(0.0, (_net or 0) - _ded / 60.0), 2) if _net is not None else None,
                    'pay_reduction': _reduction,
                    'adjusted_pay': round(max(0.0, float(_orig_pay or 0) - _reduction), 2)
                                    if _orig_pay is not None else None,
                }
                if _ded > 0:
                    def _hm(iso):
                        _t = _dtx.fromisoformat(iso)
                        return _t.strftime('%I:%M %p').lstrip('0')
                    _why = {'phone offline': 'MicroSIP not connected'}
                    _row.setdefault('issues', []).append(
                        "Off the phone %.0f min, taken off pay: %s"
                        % (_ded, '; '.join('%s\u2013%s %s (%.0fm)' % (_hm(_g['from']), _hm(_g['to']),
                                                                       _why.get(_g['reason'], _g['reason']), _g['deducted_minutes'])
                                          for _g in _counted)))
                if _av.get('available_pct') is not None and _av['available_pct'] < 60:
                    _row.setdefault('issues', []).append(
                        "Available on the phone only %.0f%% of the shift" % _av['available_pct'])
        finally:
            _conn2.close()
    except Exception as _e:
        print('[time_report] availability unavailable: ' + str(_e)[:160])

    # Roll the phone deductions up per agent and across the whole report, so the
    # payroll table can show what was earned, what came off, and what's payable.
    _tot_ded_min, _tot_ded_pay = 0.0, 0.0
    for r in rows:
        pd = r.get('phone_deduction')
        if not pd:
            continue
        a = per_agent.get(r['employee_name'])
        if a is not None:
            a['deducted_minutes'] = round(a.get('deducted_minutes', 0) + (pd['total_minutes'] or 0), 1)
            a['pay_reduction'] = round(a.get('pay_reduction', 0) + (pd['pay_reduction'] or 0), 2)
            a['adjusted_total_pay'] = round(a['total_pay'] - a['pay_reduction'], 2)
            a['payable_hours'] = round(
                a.get('payable_hours', a['regular_hours'] + a['overtime_hours'])
                - (pd['total_minutes'] or 0) / 60.0, 2)
        _tot_ded_min += pd['total_minutes'] or 0
        _tot_ded_pay += pd['pay_reduction'] or 0
    for a in per_agent.values():
        a.setdefault('deducted_minutes', 0)
        a.setdefault('pay_reduction', 0)
        a.setdefault('adjusted_total_pay', a['total_pay'])
    totals['phone_deducted_minutes'] = round(_tot_ded_min, 1)
    totals['phone_pay_reduction'] = round(_tot_ded_pay, 2)
    totals['adjusted_total_pay'] = round((totals.get('total_pay') or 0) - _tot_ded_pay, 2)

    if dst_marks:
        try:
            _dst_notes(rows, dst_marks)
        except Exception as _e:
            print('[time_report] clock-change notes: ' + str(_e)[:160])

    # Shifts a team leader or manager ended for the agent: say so on the shift,
    # with who did it and why, so the early finish is not read as the agent's.
    try:
        _leader_outs(rows, date_from, date_to)
    except Exception as _e:
        print('[time_report] leader log-outs unavailable: ' + str(_e)[:160])

    # Any special overtime rate currently in force
    now = now_local
    active_ot = [p for p in ot_periods if p['starts_at'] <= now and (p['ends_at'] is None or p['ends_at'] >= now)]

    return ({
        'report': rows, 'count': len(rows),
        'totals': totals,
        'per_agent': sorted(per_agent.values(), key=lambda x: x['employee_name']),
        'date_from': date_from, 'date_to': date_to,
        'data_source': 'cms' if use_live else 'upload',
        'source_note': live.get('note') or '',
        'calls_checked': calls_by_name is not None,
        'break_minutes_per_hour': PAID_BREAK_MINUTES_PER_HOUR,
        'phone_min_gap_minutes': _phone_min_gap_minutes(),
        'default_ot_multiplier': DEFAULT_OT_MULTIPLIER,
        'active_ot_periods': [
            {'id': p['id'], 'multiplier': float(p['multiplier']),
             'starts_at': p['starts_at'].isoformat(),
             'ends_at': p['ends_at'].isoformat() if p['ends_at'] else None,
             'note': p.get('note','')}
            for p in active_ot
        ],
    })

@app.route('/api/clocker-employees', methods=['GET'])
@require_manager_or_portal
def clocker_employees():
    """Distinct employee names seen in uploaded clocker data — for the schedule dropdown."""
    conn = get_db(); c = conn.cursor()
    c.execute('SELECT DISTINCT employee_name FROM clocker_events ORDER BY employee_name')
    names = [r[0] for r in c.fetchall()]
    conn.close()
    return jsonify({'employees': names})

@app.route('/api/manager-queue', methods=['GET'])
@require_manager
def get_manager_queue():
    """Returns all flag reviews marked as AI mistakes that are pending manager decision."""
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('''
        SELECT fr.*, c.agent_name, c.account_name, c.recording_url, c.overall_score
        FROM flag_reviews fr
        LEFT JOIN calls c ON c.call_id = fr.call_id
        WHERE fr.marked_ai_mistake = TRUE AND fr.manager_status = 'pending'
        ORDER BY fr.reviewed_at DESC
    ''')
    queue = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'queue': queue})

@app.route('/api/manager-queue/count', methods=['GET'])
@require_login
def get_manager_queue_count():
    """Lightweight count for the sidebar badge."""
    conn = get_db()
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM flag_reviews WHERE marked_ai_mistake=TRUE AND manager_status='pending'")
    count = c.fetchone()[0]
    conn.close()
    return jsonify({'count': count})

@app.route('/api/manager-suggest-rule-fix', methods=['POST'])
@require_manager
def manager_suggest_rule_fix():
    """
    AI-assisted rule rewriter: given the rule that mis-fired and a description of the
    situation it got wrong, ask Claude to propose a more precise rule wording that would
    NOT flag this situation while preserving the rule's original intent.
    """
    data = request.json or {}
    current_rule = data.get('current_rule', '')
    situation = data.get('situation', '')
    if not current_rule:
        return jsonify({'error': 'current_rule required'}), 400

    try:
        import anthropic
        client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY, timeout=120.0, max_retries=2)
        prompt = f"""You are helping refine a call-center QA rule that produced a false positive.

CURRENT RULE: "{current_rule}"

SITUATION THE AI WRONGLY FLAGGED: {situation or "(manager did not describe a specific situation; infer a likely false-positive scenario for this rule)"}

Propose a single improved version of this rule that:
1. Keeps the rule's original protective intent
2. Adds just enough precision so this specific kind of situation is NOT wrongly flagged
3. Stays one clear sentence, written the same plain style as the original

Respond ONLY with valid JSON:
{{"suggested_rule":"the improved rule text","explanation":"one sentence on what changed and why this stops the false positive"}}"""

        resp = client.messages.create(
            model='claude-sonnet-4-6', max_tokens=500,
            messages=[{'role':'user','content':prompt}]
        )
        text = resp.content[0].text.strip()
        if text.startswith('```'):
            import re as _re
            text = _re.sub(r'^```(?:json)?\s*','',text); text = _re.sub(r'\s*```$','',text)
        suggestion = json.loads(text)
        return jsonify(suggestion)
    except Exception as e:
        return jsonify({'error': f'Could not generate suggestion: {str(e)[:200]}'}), 500

@app.route('/api/manager-decision/<int:review_id>', methods=['POST'])
@require_manager
def manager_decision(review_id):
    """
    Manager approves or rejects an AI-mistake flag.
    On approve, the manager chooses resolution_type:
      - 'rule_fix': update the rule's wording (data.new_rule_text + rule_id)
      - 'exception': add a learned exception (data.exception_text + rule_id)
    On reject: the flag stands, nothing learned.
    """
    user = current_user()
    data = request.json or {}
    decision = data.get('decision')  # 'approve' or 'reject'
    resolution_type = data.get('resolution_type')  # 'rule_fix' or 'exception' (when approving)
    manager_note = (data.get('manager_note') or '').strip()

    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM flag_reviews WHERE id=%s', (review_id,))
    review = c.fetchone()
    if not review:
        conn.close()
        return jsonify({'error': 'Review not found'}), 404

    if decision == 'reject':
        c.execute('''UPDATE flag_reviews SET manager_status='rejected', manager_id=%s, manager_note=%s
                     WHERE id=%s''', (user.get('id') if user else None, manager_note, review_id))
        conn.commit()
        conn.close()
        return jsonify({'success': True, 'status': 'rejected'})

    # decision == 'approve' — apply the chosen resolution
    rule_id = data.get('rule_id')

    # If rule_id wasn't provided (flags don't always carry one), resolve it from the
    # flag's stored rule/title text by matching against the rules table.
    if not rule_id:
        flag_text = (review.get('flag_rule') or review.get('flag_title') or '').strip()
        if flag_text:
            # Try exact match first, then a loose contains match
            c.execute('SELECT id FROM rules WHERE description = %s LIMIT 1', (flag_text,))
            rr = c.fetchone()
            if not rr:
                c.execute("SELECT id FROM rules WHERE description ILIKE %s LIMIT 1", (f'%{flag_text[:40]}%',))
                rr = c.fetchone()
            if rr:
                rule_id = rr['id']

    if resolution_type == 'rule_fix':
        new_rule_text = (data.get('new_rule_text') or '').strip()
        if not new_rule_text:
            conn.close()
            return jsonify({'error': 'rule_fix requires new_rule_text'}), 400
        if not rule_id:
            conn.close()
            return jsonify({'error': 'Could not match this flag to a specific rule. Use "Add exception" instead, or fix the rule manually in Rules Engine.'}), 400
        c.execute('UPDATE rules SET description=%s WHERE id=%s', (new_rule_text, rule_id))

    elif resolution_type == 'exception':
        exception_text = (data.get('exception_text') or '').strip()
        if not exception_text:
            conn.close()
            return jsonify({'error': 'exception requires exception_text'}), 400
        # Look up rule description for storage
        rule_desc = ''
        if rule_id:
            c.execute('SELECT description FROM rules WHERE id=%s', (rule_id,))
            rr = c.fetchone()
            rule_desc = rr['description'] if rr else ''
        else:
            # No rule matched — store the flag text so the text-fallback in load_active_exceptions can still work
            rule_desc = (review.get('flag_rule') or review.get('flag_title') or '')
        c.execute('''INSERT INTO learned_exceptions
            (rule_id, rule_description, exception_text, source_call_id, approved_by, active)
            VALUES (%s,%s,%s,%s,%s,TRUE)''',
            (rule_id, rule_desc, exception_text, review['call_id'], user.get('id') if user else None))
    else:
        conn.close()
        return jsonify({'error': 'approve requires resolution_type of rule_fix or exception'}), 400

    c.execute('''UPDATE flag_reviews SET manager_status='approved', manager_id=%s, manager_note=%s, resolution_type=%s
                 WHERE id=%s''', (user.get('id') if user else None, manager_note, resolution_type, review_id))
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'status': 'approved', 'resolution_type': resolution_type})

@app.route('/api/flag-reviews/<call_id>', methods=['GET'])
@require_login
def get_flag_reviews(call_id):
    """Get all saved flag reviews for a call."""
    conn = get_db()
    c = conn.cursor(cursor_factory=RealDictCursor)
    c.execute('SELECT * FROM flag_reviews WHERE call_id=%s ORDER BY flag_index', (call_id,))
    reviews = [dict(r) for r in c.fetchall()]
    conn.close()
    return jsonify({'reviews': reviews})

@app.route('/api/flag-reviews/<call_id>', methods=['POST'])
@require_login
def save_flag_reviews(call_id):
    """
    Save per-flag resolution notes + AI-mistake flags for a call.
    Expects: {reviews: [{flag_index, flag_title, flag_rule, resolution_note, marked_ai_mistake}]}
    Every flag must have a non-empty note unless marked as an AI mistake.
    """
    user = current_user()
    data = request.json or {}
    reviews = data.get('reviews', [])

    # a team leader who is not also QA or a manager reviews their own agents
    if user and user.get('portal') and not user.get('is_qa') and not user.get('is_manager'):
        try:
            _call, mine = _review_call_allowed(_review_viewer(), call_id)
        except Exception:
            mine = None
        if not mine:
            return jsonify({'error': "This call is not one of your team's agents."}), 403

    # Validate: each flag needs either a note OR to be marked an AI mistake
    for r in reviews:
        note = (r.get('resolution_note') or '').strip()
        is_mistake = r.get('marked_ai_mistake', False)
        if not note and not is_mistake:
            return jsonify({'error': f"Flag '{r.get('flag_title','?')}' needs a resolution note or must be marked as an AI mistake."}), 400

    conn = get_db()
    c = conn.cursor()
    # Clear existing reviews for this call, then re-insert (full replace on save)
    c.execute('DELETE FROM flag_reviews WHERE call_id=%s', (call_id,))
    for r in reviews:
        is_mistake = bool(r.get('marked_ai_mistake', False))
        manager_status = 'pending' if is_mistake else 'none'
        c.execute('''INSERT INTO flag_reviews
            (call_id, flag_index, flag_title, flag_rule, resolution_note, marked_ai_mistake,
             reviewed_by, reviewer_name, manager_status, reviewed_at)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,CURRENT_TIMESTAMP)''',
            (call_id, r.get('flag_index'), r.get('flag_title',''), r.get('flag_rule',''),
             (r.get('resolution_note') or '').strip(), is_mistake,
             user.get('id') if user else None, user.get('full_name') or user.get('username') if user else 'Unknown',
             manager_status))
    conn.commit()
    conn.close()
    pending_count = sum(1 for r in reviews if r.get('marked_ai_mistake'))
    return jsonify({'success': True, 'saved': len(reviews), 'sent_to_manager': pending_count})

@app.route('/api/processing-status', methods=['GET'])
def get_processing_status():
    # Calls that arrived while paused sit at status 'Paused' and are never
    # picked up again — not by unpausing, not by the stuck-call sweep. That is
    # deliberate, but it leaves them invisible, so the count is reported here
    # and shown next to the toggle.
    parked = 0
    parked_since = None
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""SELECT COUNT(*), MIN(created_at) FROM calls
                     WHERE status = 'Paused'""")
        row = c.fetchone()
        conn.close()
        parked = int(row[0] or 0)
        parked_since = row[1].isoformat() if row and row[1] else None
    except Exception as e:
        print('[pause] could not count parked calls: ' + str(e)[:120])
    return jsonify({'paused': is_processing_paused(),
                    'parked': parked, 'parked_since': parked_since,
                    'note': ('%d calls arrived while paused and will NOT be '
                             'processed when you resume — resuming only affects '
                             'new calls.' % parked) if parked else None})

@app.route('/api/processing-status', methods=['POST'])
@require_admin
def set_processing_status():
    data = request.json
    paused = bool(data.get('paused', False))
    conn = get_db()
    c = conn.cursor()
    c.execute('''INSERT INTO app_settings (key, value, updated_at) VALUES ('processing_paused', %s, CURRENT_TIMESTAMP)
                 ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=CURRENT_TIMESTAMP''',
              ('true' if paused else 'false',))
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'paused': paused})

@app.route('/api/network-diagnostic', methods=['GET'])
def network_diagnostic():
    """
    Tests DNS resolution, TCP connection, and HTTP fetch separately against the
    recording server, plus comparison tests against other hosts/ports, so we can
    pinpoint exactly which layer is failing from Azure and whether it's specific
    to this host or a broader outbound restriction.
    """
    import socket
    import time as _time

    target_host = 'main.getremail.com'
    test_url = request.args.get('url', 'http://main.getremail.com/recordings/1781754701.6117618.wav')

    results = {}

    # Test 1: DNS resolution of target host
    try:
        start = _time.time()
        ip = socket.gethostbyname(target_host)
        results['dns_target'] = f'OK \u2014 {target_host} resolves to {ip} in {round(_time.time()-start,2)}s'
    except Exception as e:
        results['dns_target'] = f'FAIL: {type(e).__name__}: {str(e)}'

    # Test 2: Raw TCP connection to target host, port 80
    try:
        start = _time.time()
        sock = socket.create_connection((target_host, 80), timeout=10)
        sock.close()
        results['tcp_target_port80'] = f'OK \u2014 connected in {round(_time.time()-start,2)}s'
    except Exception as e:
        results['tcp_target_port80'] = f'FAIL: {type(e).__name__}: {str(e)}'

    # Test 3: Raw TCP connection to target host, port 443 (does HTTPS work where HTTP doesn't?)
    try:
        start = _time.time()
        sock = socket.create_connection((target_host, 443), timeout=10)
        sock.close()
        results['tcp_target_port443'] = f'OK \u2014 connected in {round(_time.time()-start,2)}s'
    except Exception as e:
        results['tcp_target_port443'] = f'FAIL: {type(e).__name__}: {str(e)}'

    # Test 4: Raw TCP to a totally unrelated, well-known host on port 80 (is ALL outbound port 80 blocked, or just this host?)
    try:
        start = _time.time()
        sock = socket.create_connection(('example.com', 80), timeout=10)
        sock.close()
        results['tcp_unrelated_host_port80'] = f'OK \u2014 connected to example.com:80 in {round(_time.time()-start,2)}s'
    except Exception as e:
        results['tcp_unrelated_host_port80'] = f'FAIL: {type(e).__name__}: {str(e)}'

    # Test 5: Full HTTP GET attempt on the actual recording URL
    try:
        start = _time.time()
        req = urllib.request.Request(test_url, headers={'User-Agent': 'VoiceGuard/1.0'})
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = resp.read(1024)
            status_code = resp.status
        results['http_get_target'] = f'OK \u2014 HTTP {status_code}, got {len(data)} bytes in {round(_time.time()-start,2)}s'
    except urllib.error.HTTPError as e:
        results['http_get_target'] = f'FAIL: HTTP {e.code} \u2014 {e.reason}'
    except Exception as e:
        results['http_get_target'] = f'FAIL: {type(e).__name__}: {str(e)} after {round(_time.time()-start,2)}s'

    # Test 6: Outbound IP this Azure instance is currently using
    try:
        req = urllib.request.Request('https://api.ipify.org?format=json')
        with urllib.request.urlopen(req, timeout=10) as resp:
            results['azure_outbound_ip'] = json.loads(resp.read())
    except Exception as e:
        results['azure_outbound_ip'] = f'Could not determine: {str(e)}'

    return jsonify(results)

@app.route('/api/test-analyze', methods=['GET'])
def test_analyze():
    """Test each component of the AI pipeline individually."""
    results = {}

    # Test 1: Database
    try:
        conn = get_db()
        c = conn.cursor()
        c.execute('SELECT COUNT(*) FROM calls')
        count = c.fetchone()[0]
        conn.close()
        results['database'] = f'OK — {count} calls'
    except Exception as e:
        results['database'] = f'FAIL: {str(e)}'

    # Test 2: Anthropic / Claude
    try:
        import anthropic as anthropic_lib
        client = anthropic_lib.Anthropic(api_key=os.getenv('ANTHROPIC_API_KEY'), timeout=120.0, max_retries=2)
        msg = client.messages.create(
            model='claude-sonnet-4-6',
            max_tokens=20,
            messages=[{'role':'user','content':'Reply with just the word OK'}]
        )
        results['claude'] = f'OK — {msg.content[0].text.strip()}'
    except Exception as e:
        results['claude'] = f'FAIL: {str(e)}'

    # Test 3: Gemini
    try:
        import google.generativeai as genai
        genai.configure(api_key=os.getenv('GEMINI_API_KEY'))
        model = genai.GenerativeModel('gemini-2.5-flash')
        resp = model.generate_content('Reply with just the word OK', request_options={'timeout': 30})
        results['gemini'] = f'OK — {resp.text.strip()}'
    except Exception as e:
        results['gemini'] = f'FAIL: {str(e)}'

    # Test 4: Can we reach the recording server directly?
    direct_test_url = None
    try:
        conn = get_db()
        c = conn.cursor()
        c.execute("SELECT recording_url, call_id FROM calls WHERE recording_url IS NOT NULL AND recording_url != '' ORDER BY created_at DESC LIMIT 1")
        row = c.fetchone()
        conn.close()
        if row:
            direct_test_url = row[0].strip().rstrip(':').rstrip('/')
            import time as _time
            start = _time.time()
            req = urllib.request.Request(direct_test_url, method='HEAD', headers={'User-Agent': 'VoiceGuard/1.0'})
            urllib.request.urlopen(req, timeout=15)
            elapsed = round(_time.time() - start, 1)
            results['audio_url_direct'] = f'OK — reachable in {elapsed}s: ...{direct_test_url[-40:]}'
        else:
            results['audio_url_direct'] = 'No calls with recording URL'
    except urllib.error.HTTPError as e:
        results['audio_url_direct'] = f'FAIL: Server reachable but returned HTTP {e.code} (URL or auth may be wrong)'
    except Exception as e:
        results['audio_url_direct'] = f'FAIL (expected if relay configured): {type(e).__name__}: {str(e)}'

    # Test 5: Can we reach the recording server through the relay (Canada Central)?
    if RELAY_URL and direct_test_url:
        try:
            import time as _time
            start = _time.time()
            relay_fetch_url = f"{RELAY_URL.rstrip('/')}/fetch?url={urllib.parse.quote(direct_test_url, safe='')}"
            req = urllib.request.Request(relay_fetch_url, headers={'X-Relay-Secret': RELAY_SECRET})
            with urllib.request.urlopen(req, timeout=30) as resp:
                data = resp.read(2048)
            elapsed = round(_time.time() - start, 1)
            results['audio_url_via_relay'] = f'OK — relay fetched {len(data)}+ bytes in {elapsed}s'
        except urllib.error.HTTPError as e:
            results['audio_url_via_relay'] = f'FAIL: Relay returned HTTP {e.code}'
        except Exception as e:
            results['audio_url_via_relay'] = f'FAIL: {type(e).__name__}: {str(e)}'
    elif not RELAY_URL:
        results['audio_url_via_relay'] = 'RELAY_URL not configured — set it in App Settings to enable'
    else:
        results['audio_url_via_relay'] = 'Skipped — no recording URL available to test'

    return jsonify(results)

# ============================================================================
#  Skin Block asset mirror
#  The agents' browsers sit behind the Techloq content filter, which blocks the
#  outside AI-model CDNs. So VoiceGuard fetches the detector files server-side
#  (Azure is unfiltered), caches them on disk, and serves them from OUR domain,
#  which the agents can already reach. Same idea as the recording relay.
# ============================================================================
def _sb_cache_dir():
    """Where the detector files live between deploys.

    On Azure App Service /home is real storage that survives a restart or a new
    deploy; anywhere else in the container does not. Keeping the cache there is
    the difference between downloading 60 MB once and downloading it again after
    every push — which is why the agents kept dropping back to the slow path.
    """
    for path in (os.getenv('SB_CACHE_DIR'), '/home/sbassets_cache',
                 os.path.join(os.getenv('HOME', '.'), 'sbassets_cache')):
        if not path:
            continue
        try:
            os.makedirs(path, exist_ok=True)
            probe = os.path.join(path, '.writable')
            with open(probe, 'w') as fh:
                fh.write('x')
            os.remove(probe)
            return path
        except Exception:
            continue
    return os.path.join('.', 'sbassets_cache')


SB_CACHE = _sb_cache_dir()
# Several mirrors each. If one is unreachable from this data centre the next is
# tried, and the one that worked is reported — a single blocked CDN was enough
# to leave the detector unable to start with no explanation.
SB_LIB_BASES = [
    'https://cdn.jsdelivr.net/npm/onnxruntime-web@1.19.2/dist/',
    'https://unpkg.com/onnxruntime-web@1.19.2/dist/',
    'https://fastly.jsdelivr.net/npm/onnxruntime-web@1.19.2/dist/',
    'https://gcore.jsdelivr.net/npm/onnxruntime-web@1.19.2/dist/',
]
SB_HF_BASES = [
    'https://huggingface.co/',
    'https://hf-mirror.com/',
]
SB_LIB_BASE = SB_LIB_BASES[0]
SB_HF_BASE = SB_HF_BASES[0]
SB_HF_ALLOWED = ('Xenova/segformer_b2_clothes/', 'Xenova/segformer_b0_clothes/')

def _sb_looks_like_model(path):
    """A real ONNX model is protobuf and large. Anything that starts like text
    (JavaScript, HTML, an LFS pointer, an error page) is not the model — serving
    it silently is what made the browser fall back to the server."""
    try:
        if os.path.getsize(path) < 1024 * 1024:
            return False, 'file is only %d bytes' % os.path.getsize(path)
        with open(path, 'rb') as f:
            head = f.read(64)
        for bad in (b'/*', b'<!', b'<htm', b'<?xm', b'var ', b'"use', b'{', b'version http'):
            if head.lstrip()[:len(bad)].lower() == bad.lower():
                return False, 'content starts with %r — not a model' % head[:24]
        return True, ''
    except Exception as e:
        return False, str(e)[:120]


def _sb_fetch(cache_key, url, expect_model=False):
    """Download once, then serve from disk (App Service /home persists).

    Library files and model files are cached in SEPARATE folders so a name can
    never collide, and a model is validated before it is kept — a bad download
    is deleted rather than cached and served forever.
    """
    sub = 'model' if expect_model else 'lib'
    folder = os.path.join(SB_CACHE, sub)
    os.makedirs(folder, exist_ok=True)
    safe = re.sub(r'[^A-Za-z0-9._-]', '_', cache_key)
    path = os.path.join(folder, safe)

    if os.path.exists(path) and expect_model:
        ok, why = _sb_looks_like_model(path)
        if not ok:
            print('[skinblock] cached model was bad (%s) — refetching' % why)
            try:
                os.remove(path)
            except Exception:
                pass

    if not os.path.exists(path) or os.path.getsize(path) == 0:
        tmp = path + '.part.' + str(os.getpid())
        urls = url if isinstance(url, list) else [url]
        errors = []
        got = False
        for u in urls:
            try:
                req = urllib.request.Request(u, headers={'User-Agent': 'VoiceGuard-SkinBlock/1.0'})
                with urllib.request.urlopen(req, timeout=300) as resp, open(tmp, 'wb') as f:
                    while True:
                        chunk = resp.read(1024 * 256)
                        if not chunk:
                            break
                        f.write(chunk)
                got = True
                print('[skinblock] mirrored %s from %s' % (safe, u.split('/')[2]))
                break
            except Exception as e:
                errors.append('%s: %s' % (u.split('/')[2], str(e)[:120]))
                continue
        if not got:
            raise RuntimeError('could not download from any source — ' + ' | '.join(errors))
        if expect_model:
            ok, why = _sb_looks_like_model(tmp)
            if not ok:
                try:
                    os.remove(tmp)
                except Exception:
                    pass
                raise RuntimeError('downloaded file is not a model: %s (from %s)' % (why, url))
        os.replace(tmp, path)
    return path

@app.route('/sbassets/warmup', methods=['GET'])
def sb_warmup():
    """Download everything the detector needs, now, and report each file.

    The browser asks for these one at a time and gives up quietly if any of them
    fails. Doing it here means one page tells you exactly which file could not be
    fetched and why — and after a successful run the agents' browsers get
    everything from our own disk.
    """
    wanted = [
        ('lib', 'ort.min.js'),
        ('lib', 'ort-wasm-simd-threaded.jsep.mjs'),
        ('lib', 'ort-wasm-simd-threaded.jsep.wasm'),
        ('lib', 'ort-wasm-simd-threaded.mjs'),
        ('lib', 'ort-wasm-simd-threaded.wasm'),
        ('model', 'Xenova/segformer_b2_clothes/resolve/main/onnx/model_quantized.onnx'),
    ]
    out, ok_count = [], 0
    for kind_, name in wanted:
        entry = {'file': name, 'kind': kind_}
        try:
            if kind_ == 'lib':
                p = _sb_fetch('lib_' + name, [b + name for b in SB_LIB_BASES])
            else:
                p = _sb_fetch('hf_' + name, [b + name for b in SB_HF_BASES], expect_model=True)
            entry['ok'] = True
            entry['bytes'] = os.path.getsize(p)
            entry['size'] = '%.1f MB' % (entry['bytes'] / 1048576.0)
            ok_count += 1
        except Exception as e:
            entry['ok'] = False
            entry['error'] = str(e)[:400]
        out.append(entry)
    essential = [e for e in out if e['file'] in ('ort.min.js',) or e['kind'] == 'model']
    return jsonify({
        'files': out,
        'downloaded': ok_count,
        'ready': all(e.get('ok') for e in essential),
        'meaning': ('Everything needed is on the server — reload the Skin Block page.'
                    if all(e.get('ok') for e in essential)
                    else 'Something could not be downloaded; see the error next to each file.'),
    })


@app.route('/sbassets/status', methods=['GET'])
def sb_assets_status():
    """What the mirror actually has on disk — size and first bytes of each file.
    Open this to see at a glance whether the model cached correctly."""
    out = []
    for sub in ('lib', 'model'):
        folder = os.path.join(SB_CACHE, sub)
        if not os.path.isdir(folder):
            continue
        for name in sorted(os.listdir(folder)):
            p = os.path.join(folder, name)
            try:
                size = os.path.getsize(p)
                with open(p, 'rb') as f:
                    head = f.read(16)
                entry = {'kind': sub, 'file': name, 'bytes': size,
                         'head': head.hex(), 'head_text': head.decode('latin-1', 'replace')}
                if sub == 'model':
                    ok, why = _sb_looks_like_model(p)
                    entry['valid_model'] = ok
                    if not ok:
                        entry['problem'] = why
                out.append(entry)
            except Exception as e:
                out.append({'kind': sub, 'file': name, 'error': str(e)[:120]})
    return jsonify({'cache_dir': SB_CACHE, 'files': out})


@app.route('/sbassets/clear-cache', methods=['POST', 'GET'])
@require_manager
def sb_assets_clear():
    """Drop the mirrored files so the next request downloads them fresh."""
    removed = []
    for sub in ('lib', 'model'):
        folder = os.path.join(SB_CACHE, sub)
        if not os.path.isdir(folder):
            continue
        for name in os.listdir(folder):
            try:
                os.remove(os.path.join(folder, name))
                removed.append(sub + '/' + name)
            except Exception:
                pass
    return jsonify({'removed': removed})


@app.route('/sbassets/lib/<path:fname>')
def sb_lib(fname):
    """Serves the ONNX Runtime Web library and its .wasm workers, from our own
    domain, so the agents' browsers never touch an outside CDN."""
    if not re.fullmatch(r'[A-Za-z0-9._-]+', fname):
        return jsonify({'error': 'bad name'}), 400
    try:
        p = _sb_fetch('lib_' + fname, [b + fname for b in SB_LIB_BASES])
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 502
    mime = ('application/wasm' if fname.endswith('.wasm')
            else 'text/javascript' if fname.endswith(('.js', '.mjs'))
            else 'application/octet-stream')
    r = make_response(send_file(p, mimetype=mime))
    r.headers['Cross-Origin-Resource-Policy'] = 'same-origin'
    r.headers['Cache-Control'] = 'public, max-age=31536000'
    return r

# The PDF reader and writer Skin Block uses for PDFs — mirrored like the rest,
# so the agents' browsers still never reach an outside site. Only these three
# files, nothing else.
SB_PDF_FILES = {
    'pdf.min.mjs': ['https://cdn.jsdelivr.net/npm/pdfjs-dist@4.4.168/build/pdf.min.mjs',
                    'https://unpkg.com/pdfjs-dist@4.4.168/build/pdf.min.mjs'],
    'pdf.worker.min.mjs': ['https://cdn.jsdelivr.net/npm/pdfjs-dist@4.4.168/build/pdf.worker.min.mjs',
                           'https://unpkg.com/pdfjs-dist@4.4.168/build/pdf.worker.min.mjs'],
    'jspdf.umd.min.js': ['https://cdn.jsdelivr.net/npm/jspdf@2.5.1/dist/jspdf.umd.min.js',
                         'https://unpkg.com/jspdf@2.5.1/dist/jspdf.umd.min.js'],
}


@app.route('/sbassets/pdf/<fname>')
def sb_pdf(fname):
    if fname not in SB_PDF_FILES:
        return jsonify({'error': 'not allowed'}), 403
    try:
        p = _sb_fetch('pdf_' + fname, SB_PDF_FILES[fname])
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 502
    r = make_response(send_file(p, mimetype='text/javascript'))
    r.headers['Cross-Origin-Resource-Policy'] = 'same-origin'
    r.headers['Cache-Control'] = 'public, max-age=31536000'
    return r


@app.route('/sbassets/hf/<path:hfpath>')
def sb_hf(hfpath):
    """Serves the detector model files. Locked to the two approved models only —
    this is a mirror for Skin Block, not an open proxy."""
    if '..' in hfpath or not hfpath.startswith(SB_HF_ALLOWED):
        return jsonify({'error': 'not allowed'}), 403
    try:
        p = _sb_fetch('hf_' + hfpath, [b + hfpath for b in SB_HF_BASES], expect_model=True)
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 502
    mime = 'application/json' if hfpath.endswith('.json') else 'application/octet-stream'
    r = make_response(send_file(p, mimetype=mime))
    r.headers['Cross-Origin-Resource-Policy'] = 'same-origin'
    r.headers['Cache-Control'] = 'public, max-age=31536000'
    return r

@app.route('/skinblock3')
@app.route('/skinblock2')
def skinblock_old_addresses():
    """Old Skin Block addresses. There is one Skin Block now (David, Nov 2026);
    anything still pointing here — a bookmark, an open tab — goes to it."""
    from flask import redirect
    q = request.query_string.decode()
    return redirect('/skinblock' + ('?' + q if q else ''), code=302)


@app.route('/models/<path:name>')
def model_file(name):
    """The person-segmentation model, served from the repo. The browser fetches
    it once and caches it for a month."""
    from flask import send_from_directory
    if not name.endswith('.onnx') or '/' in name or name.startswith('.'):
        return jsonify({'error': 'not found'}), 404
    folder = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'models')
    resp = send_from_directory(folder, name, mimetype='application/octet-stream')
    resp.headers['Cache-Control'] = 'public, max-age=2592000'
    return resp


@app.route('/skinblock')
def skinblock_page():
    """The one Skin Block: people outlines (YOLO), a body check, a face finder
    and skin from MediaPipe, all in the browser. Public — no login needed.
    (Before Nov 2026 there were three pages; the fast one won and is this.)"""
    return _serve_page('skinblock.html')

# Hostnames that serve ONLY the CMS side. Anything else on these addresses is
# refused, so this stays a separate system from the QA dashboard even though
# one application serves both.
import time as _time_at_start
_APP_STARTED_AT = _time_at_start.time()
_APP_STARTED = datetime.now().isoformat()

SERVER_BUILD = 'access-1'      # bump when you need to confirm a deploy landed


# ─── Health check and a watchdog for stuck requests ─────────────────────────
# Gunicorn only replaces a worker whose main loop stops; with threads, a worker
# whose request threads are all stuck still looks alive to it, and the site
# just hangs (Nov 17 2026). So each worker keeps a list of the requests it is
# working on. A background check every 15 seconds: when most of a worker's
# threads have been on one request for minutes, the worker asks to be
# replaced (a normal graceful restart — gunicorn starts a fresh one).
# /healthz answers without touching any database, and says 503 when this worker
# is jammed, so Azure's Health check can restart the app on its own.
_INFLIGHT = {}
_INFLIGHT_GUARD = threading.Lock()
_STUCK_AFTER_S = int(os.getenv('STUCK_REQUEST_SECONDS', '180') or 180)
_WORKER_THREADS = int(os.getenv('GUNICORN_THREADS', '8') or 8)
_JAMMED_AT = max(2, _WORKER_THREADS - 2)      # this many stuck requests = jammed
_WATCHDOG = {'started': False, 'restarting': False}


@app.before_request
def _inflight_start():
    with _INFLIGHT_GUARD:
        _INFLIGHT[threading.get_ident()] = (time.time(), request.path)


@app.teardown_request
def _inflight_end(_exc=None):
    with _INFLIGHT_GUARD:
        _INFLIGHT.pop(threading.get_ident(), None)


def _stuck_requests():
    now = time.time()
    with _INFLIGHT_GUARD:
        items = list(_INFLIGHT.values())
    return [(round(now - t), p) for t, p in items if now - t > _STUCK_AFTER_S]


def _start_watchdog():
    if _WATCHDOG['started']:
        return
    _WATCHDOG['started'] = True
    import signal as _signal

    def run():
        while True:
            time.sleep(15)
            try:
                stuck = _stuck_requests()
                if len(stuck) >= _JAMMED_AT and not _WATCHDOG['restarting']:
                    _WATCHDOG['restarting'] = True
                    print('[watchdog] worker %d is jammed: %d requests stuck (%s) — asking for a fresh worker'
                          % (os.getpid(), len(stuck),
                             ', '.join('%s %ss' % (p, a) for a, p in sorted(stuck, reverse=True)[:6])))
                    os.kill(os.getpid(), _signal.SIGTERM)
                elif stuck:
                    print('[watchdog] slow requests in worker %d: %s'
                          % (os.getpid(), ', '.join('%s %ss' % (p, a) for a, p in stuck[:6])))
            except Exception as e:
                print('[watchdog] ' + str(e)[:120])
    threading.Thread(target=run, daemon=True).start()


@app.route('/healthz')
def healthz():
    """Is this worker able to answer? No database, no login, no page."""
    stuck = _stuck_requests()
    jammed = len(stuck) >= _JAMMED_AT
    body = {'ok': not jammed, 'pid': os.getpid(), 'up_s': round(time.time() - _APP_STARTED_AT),
            'busy': len(_INFLIGHT) - 1, 'stuck': len(stuck), 'build': SERVER_BUILD}
    try:
        c0 = _pg_connect(); cc = c0.cursor()
        cc.execute("SELECT value FROM app_settings WHERE key = 'phone_sync_last'")
        r0 = cc.fetchone(); c0.close()
        body['phone_sync'] = json.loads(r0[0]) if r0 else None
        body['phone_reports_this_worker'] = dict(_PHONE_REPORTS)
    except Exception:
        pass
    resp = jsonify(body)
    resp.status_code = 503 if jammed else 200
    resp.headers['Cache-Control'] = 'no-store'
    return resp

PORTAL_HOSTS = [hh.strip().lower() for hh in
                os.getenv('PORTAL_HOSTS',
                          'cms.myhellodesk.com,proclick.myhellodesk.com').split(',')
                if hh.strip()]


def _is_portal_host():
    host = (request.host or '').split(':')[0].lower()
    return host in PORTAL_HOSTS


# What the CMS address is allowed to reach. Everything else there is a 404 —
# the QA dashboard, the Skin Block tool and the QA APIs are simply not part of
# this system.
PORTAL_ALLOWED_PREFIXES = (
    '/healthz', '/api/reviews', '/api/returns', '/api/flag-reviews/', '/api/resolutions/',
    '/api/whoami', '/api/portal/', '/api/live', '/api/customers',
    '/api/agents', '/api/agent-list', '/api/packages', '/api/company-info', '/api/my-scores',
    '/api/recording-link', '/api/recordings/', '/api/payments/', '/api/cms-settings',
    '/api/qa-users', '/api/qa-assignments', '/api/security-alerts', '/api/employees/', '/api/agents',
    '/api/credentials', '/api/credential-access', '/api/work',
    '/api/customers/', '/api/card-fields', '/api/calls/', '/api/my-call', '/api/phone-event',
    '/api/my-call/why',
    '/api/media/', '/media/',
    '/api/phone-event/recent', '/api/phone-event/check',
    '/api/missed-calls', '/api/call-flow', '/api/dnd-check', '/api/why-failing',
    '/api/bank/', '/api/waiting', '/api/queue-kinds', '/api/callbacks', '/api/call-search',
    '/api/work-note-shape', '/api/sms-number-lookup', '/api/sms-numbers',
    '/api/calls/summary', '/api/agent-names', '/api/date-coverage',
    '/api/time-report', '/api/payroll', '/api/clock', '/api/sms/', '/api/personal-info', '/api/speed', '/api/cms-settings', '/api/teams', '/api/team-leaders',
    '/api/review-sample', '/api/calls/',
    # AgentMonitor's poller calls this one. It carries its own key rather than
    # a portal sign-in, so it is safe on this hostname — and being reachable
    # here means the poller uses the same address people do, instead of needing
    # to know about the Azure hostname underneath.
    '/api/agent-calls', '/api/agent-presence',
    # the phone system's low-balance whisper (own key + address list)
    '/api/ext/minutes',
    # BulkVS incoming texts (secret in the address)
    '/api/bulkvs/inbound/',
    # the phone system's call reports (IP-limited)
    '/api/PhoneSystem/',
    # Skin Block is now a portal page for every agent, so its page, its model
    # files and its endpoints have to be reachable on the CMS hostname too
    '/skinblock', '/skinblock2', '/skinblock3', '/models/', '/sbassets', '/api/skinblock', '/api/texts/',
    '/api/cms-db/', '/api/connections', '/static/', '/favicon',
    # "⚠ Report a problem" (every agent) and Blocked Numbers (managers) — each route checks who may use it
    '/api/problem-reports', '/api/blocked-callers', '/api/sms/receipts', '/api/phone-watch',
    # pay & schedules (managers/admins — each route checks)
    '/api/shift-adjustments', '/api/agent-rates', '/api/ot-periods', '/api/recurring-schedules',
    '/api/schedules', '/api/week-schedules', '/api/clocker-upload', '/api/clocker-employees',
)


@app.before_request
def _portal_host_guard():
    """On the CMS address, serve the portal and nothing else."""
    if not _is_portal_host():
        return None
    p = request.path
    if p in ('/', '/portal', '/portal/'):
        return None
    if p.startswith(PORTAL_ALLOWED_PREFIXES):
        return None
    # a QA reviewer signed in here is doing QA work, so the review tools travel
    # with them — everyone else still cannot reach them from this address
    who = _portal_user(request.headers.get('X-Portal-Ticket', ''))
    if who and (who.get('q') or who.get('a')):
        return None
    # not part of this system
    return jsonify({'error': 'Not available on this address'}), 404


_PAGE_CACHE = {}


def _serve_page(path_, transform=None):
    """Serves a page so the browser always has the current version without
    downloading it every time.

    A fingerprint of the file goes out with it. On the next visit the browser
    asks "still this one?" and gets a 200-byte "yes" if nothing changed, or the
    new page if it did. That is the difference between 112 KB on every load and
    112 KB only after a deploy — while still never showing a stale page, which
    is what caused the wrong login to appear.
    """
    import hashlib
    # read and fingerprint the file once per version, not on every visit
    try:
        key = (path_, os.path.getmtime(path_), transform.__code__ if transform else None)
    except Exception:
        key = None
    hit = _PAGE_CACHE.get(key) if key else None
    if hit:
        html, tag = hit
    else:
        try:
            with open(path_, 'r', encoding='utf-8') as fh:
                html = fh.read()
        except Exception:
            return 'Page missing', 500
        if transform:
            html = transform(html)
        tag = '"%s"' % hashlib.md5(html.encode('utf-8')).hexdigest()[:16]
        if key:
            if len(_PAGE_CACHE) > 20:
                _PAGE_CACHE.clear()
            _PAGE_CACHE[key] = (html, tag)
    if request.headers.get('If-None-Match') == tag:
        resp = make_response('', 304)
    else:
        resp = make_response(html)
    resp.headers['ETag'] = tag
    # no-transform: nothing in between (a filter, a proxy) may rewrite the page;
    # nosniff + an explicit type: it is always shown as a page, never offered as
    # a file to save
    resp.headers['Cache-Control'] = 'no-cache, must-revalidate, no-transform'
    if resp.status_code == 200:
        resp.headers['Content-Type'] = 'text/html; charset=utf-8'
        resp.headers['X-Content-Type-Options'] = 'nosniff'
        resp.headers['Content-Disposition'] = 'inline'
    resp.headers['X-Build'] = SERVER_BUILD
    return resp


@app.route('/favicon.ico')
@app.route('/favicon.png')
@app.route('/favicon.svg')
def favicon():
    """The little icon in the browser tab. Chrome asks for this on every page
    and was getting a 404, which is noise in the log and a blank tab."""
    name = request.path.lstrip('/')
    kind = {'favicon.svg': 'image/svg+xml', 'favicon.png': 'image/png',
            'favicon.ico': 'image/x-icon'}.get(name, 'image/png')
    try:
        resp = make_response(send_from_directory('.', name, mimetype=kind))
        resp.headers['Cache-Control'] = 'public, max-age=86400'
        return resp
    except Exception:
        return '', 404


@app.route('/api/skinblock/status')
@portal_or_manager
def skinblock_status():
    """Why Skin Block is slow, in one place.

    The tool runs the detector in the browser when it can, and falls back to
    this server when it cannot — the server path is many times slower. This
    says which of the six files are cached, so "still slow" can be answered
    rather than guessed at.
    """
    import os as _os
    wanted = ['lib_ort.min.js',
              'lib_ort-wasm-simd-threaded.jsep.mjs',
              'lib_ort-wasm-simd-threaded.jsep.wasm',
              'lib_ort-wasm-simd-threaded.mjs',
              'lib_ort-wasm-simd-threaded.wasm',
              'hf_Xenova/segformer_b2_clothes/resolve/main/onnx/model_quantized.onnx']
    files, total = [], 0
    for name in wanted:
        safe = name.replace('/', '_')
        path = _os.path.join(SB_CACHE, safe)
        size = _os.path.getsize(path) if _os.path.exists(path) else 0
        total += size
        files.append({'file': name.split('/')[-1],
                      'cached': size > 0,
                      'mb': round(size / 1048576.0, 1)})
    have = len([f for f in files if f['cached']])
    return jsonify({
        'warm_up_errors': _SB_WARM['errors'][:6],
        'warm_up_last_run': _SB_WARM['last_run'],
        'what_this_means': (
            None if total > 0 else
            'None of the detector files are cached on the server, so every agent '
            'downloads about 45 MB from the internet the first time they use it, '
            'and again whenever their browser clears its cache. If the warm-up '
            'errors below mention 403 or Forbidden, Azure is blocking the CDN and '
            'those domains need adding to the allowed list.'),
        'cache_dir': SB_CACHE,
        'files': files,
        'files_cached': have, 'files_needed': len(wanted),
        'total_mb': round(total / 1048576.0, 1),
        'ready': have == len(wanted),
        'meaning': ('Everything is cached — the browser should run the detector '
                    'itself, which is the fast path.' if have == len(wanted) else
                    'Only %d of %d files are cached, so every photo falls back to '
                    'the slow path on this server. Open /sbassets/warmup to fetch '
                    'the rest.' % (have, len(wanted))),
    })


# ─── PULLING CALLS FROM THE CMS ──────────────────────────────────────────────
# The phone system pushes finished calls to /api/analyze, and sometimes that
# push fails — the call is then never scored and nobody knows. Everything
# needed is already in the CMS database, so this looks for answered calls with
# a recording that VoiceGuard has not seen and picks them up itself.
#
# The push still works and is still first: whichever arrives first wins,
# because call_id is unique and a second insert is simply skipped.
_PULL_STATE = {'last_run': None, 'found': 0, 'queued': 0, 'error': None}


# ─── WAITING FOR THE AGENT'S NOTES ───────────────────────────────────────────
# A call reaches us the moment it hangs up, but the agent writes the real note
# afterwards — the order, links, emails and totals — and the CMS only has it
# once they end the work. Scored straight away, QA saw just the short
# "Description on work" (e.g. ONLINE ASSIST) and marked the notes down for it.
# So scoring now waits until the work is ended (up to half an hour), and a
# background pass brings the full note into calls already in the system.

def _ny_now():
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo('America/New_York')).replace(tzinfo=None)
    except Exception:
        return datetime.utcnow() - timedelta(hours=4)


def _utc_to_ny(dt):
    try:
        from zoneinfo import ZoneInfo
        from datetime import timezone as _tz
        return dt.replace(tzinfo=_tz.utc).astimezone(ZoneInfo('America/New_York')).replace(tzinfo=None)
    except Exception:
        return dt - timedelta(hours=4)


def _cms_id_from(call_id):
    m = re.match(r'^CMS-(\d+)$', str(call_id or ''))
    return int(m.group(1)) if m else None


def _save_notes(call_id, notes, final):
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('UPDATE calls SET call_notes = %s, notes_final = %s WHERE call_id = %s',
                  (notes, bool(final), call_id))
        conn.commit(); conn.close()
    except Exception as e:
        print('[notes] could not save notes for %s: %s' % (call_id, str(e)[:120]))


def _set_status(call_id, status, only_if):
    try:
        conn = get_db(); c = conn.cursor()
        c.execute('UPDATE calls SET status = %s, processing_started_at = NOW() '
                  'WHERE call_id = %s AND status = %s', (status, call_id, only_if))
        conn.commit(); conn.close()
    except Exception as e:
        print('[notes] status not changed for %s: %s' % (call_id, str(e)[:120]))


def _notes_wait_on():
    try:
        import cms_db
        return bool(cms_db.configured())
    except Exception:
        return False


def _match_cms_call(row, cms_calls, by_id):
    """The CMS call this VoiceGuard call is: by its CMS id when it has one,
    otherwise the agent's extension and the caller's number, closest in time."""
    cid = _cms_id_from(row['call_id'])
    if cid:
        return by_id.get(cid)
    ext = str(row.get('agent_extension') or '').strip()
    ph = ''.join(ch for ch in str(row.get('caller_id') or '') if ch.isdigit())[-10:]
    if not ext:
        return None
    when = row.get('created_ny') or (_utc_to_ny(row['created_at']) if row.get('created_at') else _ny_now())
    best, gap = None, None
    for c in cms_calls:
        if c['extension'] != ext or (len(ph) >= 7 and c['phone10'] and c['phone10'] != ph):
            continue
        t = c['ended'] or c['started']
        if not t:
            continue
        g = abs((t - when).total_seconds())
        if g <= 3 * 3600 and (gap is None or g < gap):
            best, gap = c, g
    return best


_NOTES_PASS = {'n': 0, 'last': None, 'last_result': None}


def _notes_pass(refresh_days=None):
    """One shared check for every call that needs its agent's notes:
       * calls waiting to be scored — scored once the agent has ended the work
         (or after 30 minutes, whichever is first);
       * every few runs, recent calls already scored — their notes brought up
         to date for Call Review.
    Two CMS reads per pass, however many calls are waiting."""
    import cms_db
    conn = get_db(); c = conn.cursor(cursor_factory=RealDictCursor)
    got = False
    result = {'waiting': 0, 'scored': 0, 'refreshed': 0}
    try:
        c.execute('SELECT pg_try_advisory_lock(80421) AS ok')
        got = bool(c.fetchone()['ok'])
        if not got:
            return {'skipped': 'another worker is doing it'}
        c.execute("""SELECT call_id, agent_name, agent_extension, caller_id, call_notes,
                            recording_url, call_end_first, account_name, created_at,
                            agent_qos_tx, agent_qos_rx, customer_qos_tx, customer_qos_rx,
                            EXTRACT(EPOCH FROM NOW() - created_at) AS age_s,
                            (created_at AT TIME ZONE current_setting('TimeZone')) AT TIME ZONE 'America/New_York' AS created_ny
                     FROM calls WHERE status = 'Waiting for notes'
                     ORDER BY created_at LIMIT 300""")
        waiting = [dict(r) for r in c.fetchall()]
        if waiting and not _auto_scoring_on():
            # manual scoring: whatever was queued is simply kept, unscored —
            # its notes keep being brought up to date like any other call
            c.execute("""UPDATE calls SET status = 'Not scored', processing_started_at = NULL
                         WHERE status = 'Waiting for notes'""")
            conn.commit()
            waiting = []
        cs = _credit_state()
        if time.time() < cs['until'] or is_processing_paused():
            # nothing can be scored right now, so don't fetch the CMS calls
            # for the waiting pile — while the AI account was out of credit
            # that pile grew all afternoon and this read grew with it,
            # every 90 seconds, slowing everything down
            waiting = []
        _NOTES_PASS['n'] += 1
        do_refresh = refresh_days is not None or _NOTES_PASS['n'] % 7 == 1
        recent = []
        if do_refresh:
            days = int(refresh_days or 3)
            c.execute("""SELECT call_id, agent_extension, caller_id, call_notes, created_at,
                                EXTRACT(EPOCH FROM NOW() - created_at) AS age_s,
                                (created_at AT TIME ZONE current_setting('TimeZone')) AT TIME ZONE 'America/New_York' AS created_ny
                         FROM calls
                         WHERE created_at >= NOW() - (%s || ' days')::interval
                           AND NOT COALESCE(notes_final, FALSE)
                           AND COALESCE(status, '') NOT IN ('Processing', 'Waiting for notes')
                         ORDER BY created_at DESC LIMIT 1500""", (str(days),))
            recent = [dict(r) for r in c.fetchall()]
        if not waiting and not recent:
            return result
        oldest_s = max([float(r.get('age_s') or 0) for r in waiting + recent] or [0])
        hours = int(oldest_s // 3600) + 2
        if not recent:
            # calls waiting longer than this are scored without fresh notes
            # anyway; never read more than half a day of calls for them
            hours = min(hours, 12)
        cms_calls = cms_db.recent_calls_with_notes(hours=hours,
                                                   max_rows=40000 if hours <= 12 else 120000)
        by_id = {x['cms_call_id']: x for x in cms_calls}
        paused = is_processing_paused() or time.time() < cs['until']
        # after an out-of-credit spell, try ONE call first; the rest follow
        # only once it has worked. Before, all 25 recordings were downloaded
        # at once just to be refused, and memory climbed until the app froze.
        batch_max = 1 if cs.get('probing') else 15
        to_score = []
        for r in waiting:
            result['waiting'] += 1
            age = float(r.get('age_s') or 9999)
            info = _match_cms_call(r, cms_calls, by_id)
            notes = (r.get('call_notes') or '').strip()
            if info and len(info['notes']) > len(notes):
                notes = info['notes']
            ready = (age > 1800 or
                     (info is not None and (info['work_ended'] or (not info['has_work'] and age > 300))) or
                     (info is None and age > 600))
            if not ready or paused or len(to_score) >= batch_max:
                if info and notes != (r.get('call_notes') or '').strip():
                    c.execute('UPDATE calls SET call_notes = %s WHERE call_id = %s', (notes, r['call_id']))
                continue
            c.execute("""UPDATE calls SET call_notes = %s, notes_final = %s, status = 'Processing',
                                processing_started_at = NOW()
                         WHERE call_id = %s AND status = 'Waiting for notes'""",
                      (notes, bool(info and info['work_ended']), r['call_id']))
            if c.rowcount:
                to_score.append(dict(r, call_notes=notes))
        for r in recent:
            info = _match_cms_call(r, cms_calls, by_id)
            age_h = float(r.get('age_s') or 360000) / 3600
            have = (r.get('call_notes') or '').strip()
            if info is None:
                if age_h > 2:
                    c.execute('UPDATE calls SET notes_final = TRUE WHERE call_id = %s', (r['call_id'],))
                continue
            new = info['notes'] if len(info['notes']) > len(have) else have
            final = info['work_ended'] or (not info['has_work'] and age_h > 2)
            if new != have or final:
                c.execute('UPDATE calls SET call_notes = %s, notes_final = %s WHERE call_id = %s',
                          (new, bool(final), r['call_id']))
                result['refreshed'] += int(new != have)
        conn.commit()
        for r in to_score:
            _score_in_background(r)
            result['scored'] += 1
        return result
    finally:
        try:
            if got:
                c.execute('SELECT pg_advisory_unlock(80421)'); conn.commit()
        except Exception:
            pass
        conn.close()


_NOTES_LOCK_KEY = 7461002


def _notes_refresher():
    """Runs in every worker, but each pass is done by one worker only: the
    worker that gets the database lock does it, the others skip that round.
    Before, every worker did the same work at the same time."""
    import threading

    def loop():
        time.sleep(60)
        while True:
            lk = None
            try:
                lk = _pg_connect()
                lk.autocommit = True
                lc = lk.cursor()
                lc.execute('SELECT pg_try_advisory_lock(%s)', (_NOTES_LOCK_KEY,))
                mine = bool(lc.fetchone()[0])
            except Exception as e:
                mine = False
                print('[notes] could not check whose turn it is: ' + str(e)[:120])
            if not mine:
                try:
                    if lk is not None:
                        lk.close()
                except Exception:
                    pass
                time.sleep(90)
                continue
            try:
                _notes_round()
            finally:
                try:
                    lc.execute('SELECT pg_advisory_unlock(%s)', (_NOTES_LOCK_KEY,))
                    lk.close()
                except Exception:
                    pass
            time.sleep(90)

    def _notes_round():
        if True:
            try:
                _sync_left_firm_removals()
            except Exception as e:
                print('[schedules] left-firm check failed: ' + str(e)[:120])
            try:
                r = _notes_pass()
                _NOTES_PASS.update(last=datetime.utcnow().isoformat() + 'Z', last_result=r)
                if r.get('scored') or r.get('refreshed'):
                    print('[notes] %s' % r)
            except Exception as e:
                _NOTES_PASS.update(last=datetime.utcnow().isoformat() + 'Z',
                                   last_result={'error': str(e)[:200]})
                print('[notes] pass failed: ' + str(e)[:160])
            try:
                import cms_write
                cms_write.sms_watch()           # itself only runs every ten minutes
                cms_write.sms_sweep_lost()      # waiting texts that never went out
            except Exception as e:
                print('[sms watch] ' + str(e)[:120])
    threading.Thread(target=loop, daemon=True).start()


@app.route('/api/calls/refresh-notes', methods=['POST'])
@require_manager
def refresh_notes_now():
    """Re-check the notes of the last N days of calls against the CMS."""
    try:
        days = min(4, max(1, int((request.json or {}).get('days') or 3)))
    except Exception:
        days = 3
    conn = get_db(); c = conn.cursor()
    c.execute("UPDATE calls SET notes_final = FALSE WHERE created_at >= NOW() - (%s || ' days')::interval",
              (str(days),))
    n = c.rowcount; conn.commit(); conn.close()
    import threading
    threading.Thread(target=lambda: _notes_pass(refresh_days=days), daemon=True).start()
    return jsonify({'ok': True, 'calls_to_check': n,
                    'note': 'Running in the background; the notes update as it goes.'})



_AI_NO_CREDIT = {'until': 0, 'said': 0, 'read_at': 0, 'probing': False}
_SCORE_SLOTS = None


def _put_setting(key, value):
    try:
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO app_settings (key, value, updated_at)
                     VALUES (%s, %s, CURRENT_TIMESTAMP)
                     ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=CURRENT_TIMESTAMP""",
                  (key, str(value)))
        conn.commit(); conn.close()
    except Exception as e:
        print('[Pull] could not save %s: %s' % (key, str(e)[:100]))


def _credit_state():
    """Whether the AI account is known to be out of credit — shared through
    the database so every process (and a restart) knows, not just the one
    that saw the error. Read at most every 30 seconds."""
    if time.time() - _AI_NO_CREDIT['read_at'] > 30:
        _AI_NO_CREDIT['read_at'] = time.time()
        raw = _setting('ai_no_credit_until', '0')
        try:
            until = float(raw or 0)
        except ValueError:
            until = 0
        _AI_NO_CREDIT['until'] = until
        _AI_NO_CREDIT['probing'] = until > 0      # had a problem, not yet proved fixed
    return _AI_NO_CREDIT


def _credit_failed():
    """Out of credit again: wait longer each time — 15, 30, then 60 minutes."""
    if time.time() < _AI_NO_CREDIT.get('until', 0):
        return int(_AI_NO_CREDIT['until'] - time.time())   # already waiting; several calls failed together
    try:
        step = min(3600, max(900, int(float(_setting('ai_no_credit_wait', '0') or 0)) * 2))
    except ValueError:
        step = 900
    until = time.time() + step
    _put_setting('ai_no_credit_wait', step)
    _put_setting('ai_no_credit_until', until)
    _AI_NO_CREDIT.update(until=until, probing=True, read_at=time.time())
    return step


def _credit_ok():
    if _AI_NO_CREDIT.get('probing') or _AI_NO_CREDIT.get('until'):
        _put_setting('ai_no_credit_until', 0)
        _put_setting('ai_no_credit_wait', 0)
        _AI_NO_CREDIT.update(until=0, probing=False, read_at=time.time())
        print('[Pull] AI account has credit again — scoring resumed')


def _safe_err(e):
    """An error message fit for the log: Google puts the API key in the
    address, and the address ends up in the error text."""
    import re as _re
    return _re.sub(r'key=[^&\s]+', 'key=***', str(e))


def _is_out_of_credit(msg):
    m = msg.lower()
    return ('prepayment' in m or 'credits are depleted' in m or 'payment required' in m
            or m.startswith('402') or ' 402 ' in m)


def _requeue_credit_failures():
    """Scoring works again. Calls from the last day that were marked Failed
    while the AI account had no credit go back in the queue — once a day, so a
    recording that is genuinely broken is not retried over and over."""
    import datetime as _dt
    if _AI_NO_CREDIT.get('checked') or not _auto_scoring_on():
        return
    _AI_NO_CREDIT['checked'] = True
    today = _dt.date.today().isoformat()
    try:
        if _setting('requeued_failed_on') == today:
            return
        conn = get_db(); c = conn.cursor()
        c.execute("""INSERT INTO app_settings (key, value, updated_at)
                     VALUES ('requeued_failed_on', %s, CURRENT_TIMESTAMP)
                     ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=CURRENT_TIMESTAMP""",
                  (today,))
        c.execute("""UPDATE calls SET status='Waiting for notes', processing_started_at=NULL
                     WHERE status='Failed' AND created_at >= NOW() - INTERVAL '24 hours'""")
        n = c.rowcount
        conn.commit(); conn.close()
        if n:
            print('[Pull] scoring works again — %d calls that failed in the last day are queued again' % n)
    except Exception as e:
        print('[Pull] could not re-queue failed calls: ' + str(e)[:120])


def _score_in_background(call):
    """Downloads the recording and scores it, then writes the result.

    Deliberately the same steps the push path takes, so a call picked up from
    the database is scored identically to one we were told about — same model,
    same rules, same stored fields. A pulled call that scored differently from
    a pushed one would be a nasty thing to discover later.
    """
    import threading
    global _SCORE_SLOTS
    if _SCORE_SLOTS is None:
        _SCORE_SLOTS = threading.BoundedSemaphore(3)

    def run():
        # at most three recordings downloaded and scored at once
        with _SCORE_SLOTS:
            _run()

    def _run():
        from ai_engine import analyze_call as run_analysis
        call_id = call['call_id']
        if time.time() < _AI_NO_CREDIT.get('until', 0):
            # out of credit was found while this one waited its turn —
            # don't download it, just put it back in the queue
            try:
                conn = get_db(); c = conn.cursor()
                c.execute("""UPDATE calls SET status='Waiting for notes', processing_started_at=NULL
                             WHERE call_id=%s""", (call_id,))
                conn.commit(); conn.close()
            except Exception:
                pass
            return
        url = call['recording_url']
        path_only = url.split('?')[0]
        ext = os.path.splitext(path_only)[1].lower()
        if ext not in ['.mp3', '.wav', '.m4a', '.ogg', '.webm', '.flac']:
            ext = '.wav'
        upload_dir = os.path.join(os.getenv('HOME', '.'), 'uploads')
        os.makedirs(upload_dir, exist_ok=True)
        audio_path = os.path.join(upload_dir, 'pull_%s_%d%s' % (call_id, int(time.time()), ext))
        try:
            download_recording(url, audio_path, timeout=60, retries=2)
            qos = {k: call[k] for k in ('agent_qos_tx', 'agent_qos_rx', 'customer_qos_tx', 'customer_qos_rx')
                   if call.get(k)}
            result = run_analysis(audio_path, call.get('agent_name') or '', call_id,
                                  call_end_first=call.get('call_end_first') or 'customer',
                                  call_notes=call.get('call_notes', ''),
                                  account_name=call.get('account_name') or '', **qos)
            conn = get_db(); c = conn.cursor()
            c.execute("""UPDATE calls SET duration=%s, overall_score=%s, confidence=%s,
                            emotion=%s, status=%s, flags=%s, scorecard=%s, transcript=%s,
                            summary=%s, emotion_delta=%s, requires_human_review=%s,
                            human_review_reason=%s, age_concern=%s, coaching_notes=%s,
                            positive_highlights=%s, call_dropped=%s, notes_score=%s,
                            notes_feedback=%s, flagged_moments=%s
                         WHERE call_id=%s""",
                      (result.get('duration', '--'), result['overall_score'],
                       result.get('confidence', 100), result['emotion'], result['status'],
                       result['flags'], json.dumps(result.get('scorecard', {})),
                       result.get('transcript', ''), result.get('summary', ''),
                       json.dumps(result.get('emotion_delta', {})),
                       result.get('requires_human_review', False),
                       result.get('human_review_reason', ''),
                       json.dumps(result.get('age_concern', {})),
                       result.get('coaching_notes', ''),
                       result.get('positive_highlights', ''),
                       result.get('call_dropped', False),
                       result.get('notes_score', 0),
                       result.get('notes_feedback', ''),
                       json.dumps(result.get('flagged_moments', [])),
                       call_id))
            for rr in result.get('scorecard', {}).get('rules_evaluation', []):
                c.execute("""INSERT INTO rule_results
                             (call_id, rule_description, category, severity,
                              passed, confidence, evidence)
                             VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                          (call_id, rr.get('rule', ''), rr.get('category', ''),
                           rr.get('severity', ''), rr.get('passed', False),
                           rr.get('confidence', 100), rr.get('evidence', '')))
            conn.commit(); conn.close()
            print('[Pull] scored %s: %s%%' % (call_id, result['overall_score']))
            _credit_ok()
            _requeue_credit_failures()
        except Exception as e:
            msg = _safe_err(e)
            if _is_out_of_credit(msg):
                # The AI account has run out of credit. Marking every call
                # "Failed" lost them for good; instead put the call back in the
                # queue and stop trying for 15 minutes — once credit is added
                # the waiting calls are scored on their own.
                wait = _credit_failed()
                if time.time() - _AI_NO_CREDIT['said'] > 900:
                    _AI_NO_CREDIT['said'] = time.time()
                    print('[Pull] AI ACCOUNT OUT OF CREDIT — scoring paused %d min, calls kept waiting: %s'
                          % (wait // 60, msg[:160]))
                try:
                    conn = get_db(); c = conn.cursor()
                    c.execute("""UPDATE calls SET status='Waiting for notes', processing_started_at=NULL
                                 WHERE call_id=%s""", (call_id,))
                    conn.commit(); conn.close()
                except Exception:
                    pass
                return
            print('[Pull] %s failed: %s' % (call_id, msg[:160]))
            try:
                conn = get_db(); c = conn.cursor()
                c.execute("UPDATE calls SET status='Failed' WHERE call_id=%s", (call_id,))
                conn.commit(); conn.close()
            except Exception:
                pass
        finally:
            try:
                os.remove(audio_path)
            except Exception:
                pass

    threading.Thread(target=run, daemon=True).start()


def _pull_calls_from_cms(minutes=180, limit=50, dry_run=False):
    """Finds calls the CMS has and VoiceGuard does not, and scores them."""
    import cms_db
    out = {'checked': 0, 'already_had': 0, 'queued': 0, 'skipped': [], 'queued_ids': []}
    if is_processing_paused():
        out['skipped'].append('processing is paused')
        return out

    found = cms_db.finished_calls_for_qa(minutes=minutes, limit=limit)['calls']
    out['checked'] = len(found)
    if not found:
        return out

    conn = get_db(); c = conn.cursor()
    ids = [f['call_id'] for f in found]
    c.execute('SELECT call_id FROM calls WHERE call_id = ANY(%s)', (ids,))
    have = {r[0] for r in c.fetchall()}
    out['already_had'] = len(have)

    base = RECORDING_BASE_DEFAULT
    try:
        c.execute("SELECT value FROM app_settings WHERE key = 'recording_base_url'")
        r = c.fetchone()
        if r and r[0]:
            base = r[0]
    except Exception:
        pass

    for call in found:
        if call['call_id'] in have:
            continue
        if not call.get('work_ended'):
            try:
                ended = datetime.fromisoformat(str(call.get('ended'))[:19])
                young = (_ny_now() - ended).total_seconds() < 3600
            except Exception:
                young = False
            if young:
                out['skipped'].append('%s: agent still writing the note' % call['call_id'])
                continue
        url = call['recording_url'] or ''
        if not url.lower().startswith(('http://', 'https://')):
            url = base.rstrip('/') + '/' + url.lstrip('/')
        if dry_run:
            out['queued_ids'].append({'call_id': call['call_id'],
                                      'agent': call['agent_name'],
                                      'seconds': call['call_duration_seconds'],
                                      'recording': url})
            out['queued'] += 1
            continue
        try:
            # Insert first. call_id is unique, so if the push arrives at the
            # same moment, or another worker is doing this too, the second one
            # is skipped rather than scoring the same call twice.
            c.execute("""INSERT INTO calls
                         (call_id, agent_name, agent_extension, caller_id,
                          customer_account_id, account_name, recording_url,
                          call_duration_seconds, billed_minutes, call_notes,
                          call_end_first, status, source)
                         VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'cms-pull')
                         ON CONFLICT (call_id) DO NOTHING
                         RETURNING call_id""",
                      (call['call_id'], call['agent_name'], call['agent_extension'],
                       call['caller_id'], call['customer_account_id'],
                       call['account_name'], url, call['call_duration_seconds'],
                       call['billed_minutes'], call['call_notes'],
                       call['call_end_first'],
                       'Processing' if _auto_scoring_on() else 'Not scored'))
            claimed = c.fetchone()
            conn.commit()
            if not claimed:
                continue          # somebody else already had it
            if _auto_scoring_on():
                _score_in_background(dict(call, recording_url=url))
            out['queued'] += 1
            out['queued_ids'].append(call['call_id'])
        except Exception as e:
            conn.rollback()
            out['skipped'].append('%s: %s' % (call['call_id'], str(e)[:120]))
    conn.close()
    return out


@app.route('/api/pull-calls', methods=['POST', 'GET'])
@require_manager
def pull_calls():
    """Look for calls the CMS has that we have not scored.

    GET previews without doing anything; POST actually picks them up.
    """
    try:
        minutes = min(1440, max(5, int(request.args.get('minutes') or 180)))
    except Exception:
        minutes = 180
    dry = (request.method == 'GET')
    try:
        out = _pull_calls_from_cms(minutes=minutes, dry_run=dry)
        out['preview_only'] = dry
        if not dry:
            _PULL_STATE.update({'last_run': datetime.now().isoformat(),
                                'found': out['checked'], 'queued': out['queued'],
                                'error': None})
        return jsonify(out)
    except Exception as e:
        _PULL_STATE['error'] = str(e)[:200]
        return jsonify({'error': str(e)[:200]}), 400


@app.route('/api/speed', methods=['GET'])
@portal_manager_only
def speed_check():
    """What is slow right now: the slowest recent requests on this worker, the
    average per page, and a live timing of each thing the pages depend on."""
    import threading, cms_db
    probes = {}

    def timed(name, fn):
        t = time.time()
        try:
            fn(); probes[name] = {'ms': int((time.time() - t) * 1000)}
        except Exception as e:
            probes[name] = {'ms': int((time.time() - t) * 1000), 'error': str(e)[:160]}

    def pg():
        conn = get_db(); c = conn.cursor(); c.execute('SELECT 1'); conn.close()

    def cms():
        conn = cms_db._connect(); cu = conn.cursor(); cu.execute('SELECT 1'); cu.fetchone(); conn.close()

    timed('voiceguard_database', pg)
    timed('cms_database', cms)
    timed('cms_live_agents', lambda: cms_db.agents_live())
    paths = sorted(({'path': k, 'count': v['count'], 'avg_ms': int(v['total_ms'] / max(1, v['count'])),
                     'max_ms': v['max_ms']} for k, v in _SPEED['paths'].items()),
                   key=lambda x: -x['avg_ms'])[:25]
    return jsonify({'worker': os.getpid(), 'threads': threading.active_count(),
                    'up_seconds': int(time.time() - _APP_STARTED_AT),
                    'probes': probes, 'slowest_pages_on_average': paths, 'slow_questions': cms_db.slow_questions(),
                    'recent_slow_requests': list(_SPEED['slow'])[-30:][::-1],
                    'notes_check': {'last': _NOTES_PASS.get('last'), 'result': _NOTES_PASS.get('last_result')}})


@app.route('/api/ping')
def ping():
    """Is the application alive at all.

    Touches nothing — no database, no CMS, no phone system. If this answers,
    the app is running and any other failure is a slow query or a busy worker.
    If it does not, the app itself is down. Telling those two apart takes
    minutes off every investigation.
    """
    import time as _t
    return jsonify({
        'alive': True,
        'build': SERVER_BUILD,
        'started': _APP_STARTED,
        'up_seconds': int(_t.time() - _APP_STARTED_AT),
        'now': datetime.now().isoformat(),
    })


@app.route('/api/whoami')
def whoami():
    """What address the server thinks it is answering on.

    If the CMS login isn't appearing, this says whether the hostname reached the
    server as expected and whether it is on the recognised list — which
    separates a DNS or deploy problem from a browser cache.
    """
    host = (request.host or '').split(':')[0].lower()
    return jsonify({
        'host_seen_by_server': host,
        'recognised_cms_hosts': PORTAL_HOSTS,
        'is_cms_address': _is_portal_host(),
        'serves': 'the CMS portal' if _is_portal_host() else 'the QA dashboard',
        'version': SERVER_BUILD,
    })


@app.route('/')
def index():
    """The QA dashboard normally; the CMS portal on its own hostname.

    The page is never cached. It changes with every deploy, and a browser
    holding yesterday's copy shows the wrong login entirely — which is exactly
    what happened on the CMS address.
    """
    if _is_portal_host():
        return portal_page()
    return _serve_page('qa-dashboard.html')

_SETUP_LOCK_KEY = 7461001          # any fixed number; shared by every worker


def _init_db_once():
    """Database set-up once per change of the set-up code, not once per worker.

    Workers restart all day. Each used to run the whole set-up — about a hundred
    schema statements — every time, and on Nov 17 two of them got stuck there
    and took the site down. Now:
      * only one worker at a time may run it (a database lock, not a file, so
        it works across processes) — any other worker skips it and starts;
      * it only runs when the set-up code itself changed since the last
        successful run (a fingerprint of init_db is stored in app_settings);
      * every statement inside has short time limits, and statements that are
        already in effect are skipped without touching the table.
    """
    import hashlib, inspect
    try:
        ver = hashlib.sha1(inspect.getsource(init_db).encode('utf-8')).hexdigest()[:16]
    except Exception:
        ver = None
    t0 = time.time()
    lk = _pg_connect()
    try:
        lk.autocommit = True
        cu = lk.cursor()
        cu.execute("SET lock_timeout = '3s'")
        cu.execute('SELECT pg_try_advisory_lock(%s)', (_SETUP_LOCK_KEY,))
        if not cu.fetchone()[0]:
            print('✅ Database set-up is being done by another worker — skipped here')
            return
        try:
            if ver:
                try:
                    cu.execute("SELECT value FROM app_settings WHERE key = 'schema_version'")
                    r = cu.fetchone()
                    if r and r[0] == ver:
                        print('✅ Database ready (set-up %s already done)' % ver)
                        return
                except Exception:
                    pass                       # first run ever: no settings table yet
            init_db()
            if ver:
                cu.execute("""INSERT INTO app_settings (key, value, updated_at)
                              VALUES ('schema_version', %s, CURRENT_TIMESTAMP)
                              ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value,
                                                              updated_at = CURRENT_TIMESTAMP""", (ver,))
            print('✅ Database set-up %s done in %.1fs' % (ver, time.time() - t0))
        finally:
            try:
                cu.execute('SELECT pg_advisory_unlock(%s)', (_SETUP_LOCK_KEY,))
            except Exception:
                pass
    finally:
        try:
            lk.close()
        except Exception:
            pass


try:
    _init_db_once()
except Exception as e:
    print(f'⚠️ DB init warning (the site starts anyway; the next start tries again): {e}')


_SB_WARM = {'errors': [], 'last_run': None, 'fetched': 0}


def _warm_skinblock_assets():
    """Fetch the detector files once at startup if they aren't already here.

    Runs in the background so it never delays the app coming up. If the cache
    survived the deploy this does nothing."""
    import threading

    def run():
        try:
            wanted = [('lib', 'ort.min.js'),
                      ('lib', 'ort-wasm-simd-threaded.jsep.mjs'),
                      ('lib', 'ort-wasm-simd-threaded.jsep.wasm'),
                      ('lib', 'ort-wasm-simd-threaded.mjs'),
                      ('lib', 'ort-wasm-simd-threaded.wasm'),
                      ('model', 'Xenova/segformer_b2_clothes/resolve/main/onnx/model_quantized.onnx')]
            have = 0
            for kind_, name in wanted:
                try:
                    if kind_ == 'lib':
                        _sb_fetch('lib_' + name, [b + name for b in SB_LIB_BASES])
                    else:
                        _sb_fetch('hf_' + name, [b + name for b in SB_HF_BASES], expect_model=True)
                    have += 1
                except Exception as e:
                    print('[skinblock] warm-up could not get %s: %s' % (name, str(e)[:140]))
                    _SB_WARM['errors'].append('%s: %s' % (name, str(e)[:200]))
            print('[skinblock] detector files ready: %d of %d in %s' % (have, len(wanted), SB_CACHE))
            import datetime as _d
            _SB_WARM['last_run'] = _d.datetime.now().isoformat()
            _SB_WARM['fetched'] = have
        except Exception as e:
            print('[skinblock] warm-up failed: ' + str(e)[:160])

    threading.Thread(target=run, daemon=True).start()


# The old Skin Block page downloaded these at every start (a large model, in
# every worker). The current page uses its own small models from /models, so
# the warm-up no longer runs — it only slowed down every restart.

try:
    _start_watchdog()
except Exception as e:
    print('[watchdog] could not start: ' + str(e)[:140])

try:
    _notes_refresher()
except Exception as e:
    print('[notes] could not start the notes refresher: ' + str(e)[:140])

try:
    _vault_sweeper()
    _owner_numbers_loop()
    _phone_watch_loop()
except Exception as e:
    print('[vault] could not start the sweep: ' + str(e)[:140])

# No sending money (bank websites): its own file. If it cannot start, the CMS runs without it.
try:
    import sys as _sys, bank_guard
    bank_guard.setup(_sys.modules[__name__])
except Exception as e:
    print('[bank] not started: ' + str(e)[:200], flush=True)

try:
    _phone_status_syncer()
except Exception as e:
    print('[phone-sync] could not start: ' + str(e)[:140])

try:
    _phone_availability_collector()
except Exception as e:
    print('[phone-avail] could not start: ' + str(e)[:140])

try:
    _live_calls_reader()
except Exception as e:
    print('[live] could not start the call reader: ' + str(e)[:140])

if __name__ == '__main__':
    print('\n✅ VoiceGuard QA Server running!')
    app.run(debug=True, port=5000)
