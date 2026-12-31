"""
CMS database — read Clocker events straight from the source.

Replaces the weekly "export a sheet and upload it" step. VoiceGuard connects to
the CMS database, reads the clock in/out/break events for a date range, and
writes them into its own clocker_events table exactly as the upload does — so
everything downstream (shift reconstruction, overtime, pay, phone deductions)
is unchanged.

Deliberately read-only: only SELECT is ever issued, and the account should be a
read-only one. Nothing here can modify the phone system.

Configure with environment variables on the App Service:
    CMS_DB_TYPE      mysql (default) | postgres
    CMS_DB_HOST      hostname or IP
    CMS_DB_PORT      3306 for MySQL, 5432 for Postgres
    CMS_DB_NAME      database name
    CMS_DB_USER      read-only user
    CMS_DB_PASSWORD  password

The table and column names are NOT hardcoded — they're discovered with the
explorer below and then stored as a mapping in app_settings, because every CMS
names these things differently.
"""
import os
import re
import vault

# 'auto' by default: the port and a trial connection tell us what it is, so you
# don't have to know. Set it explicitly only if the guess is ever wrong.
DB_TYPE = (os.getenv('CMS_DB_TYPE') or 'auto').lower()
HOST = os.getenv('CMS_DB_HOST', '')
PORT = int(os.getenv('CMS_DB_PORT') or (5432 if DB_TYPE.startswith('post') else 3306))
_DETECTED = None            # remembered once we know, so we only probe once
NAME = os.getenv('CMS_DB_NAME', '')
USER = os.getenv('CMS_DB_USER', '')
PASSWORD = os.getenv('CMS_DB_PASSWORD', '')

CONNECT_TIMEOUT = 8


def configured():
    return bool(HOST and NAME and USER)


def _order_to_try():
    """Which database kind to attempt first. The port is a strong hint —
    3306 MySQL/MariaDB, 5432 PostgreSQL, 1433 Microsoft SQL Server. If the type
    was set explicitly we honour it and don't probe at all."""
    if _DETECTED:
        return [_DETECTED]
    t = DB_TYPE
    if t.startswith('post'):
        return ['postgres']
    if t.startswith('my') or t.startswith('maria'):
        return ['mysql']
    if t.startswith('ms') or t.startswith('sql') or t.startswith('mssql'):
        return ['mssql']
    if PORT == 1433:
        return ['mssql', 'mysql', 'postgres']
    if PORT == 5432:
        return ['postgres', 'mysql', 'mssql']
    if PORT == 3306:
        return ['mysql', 'postgres', 'mssql']
    return ['mysql', 'postgres', 'mssql']


def _open(k):
    if k == 'mssql':
        import pymssql
        return pymssql.connect(server=HOST, port=str(PORT), database=NAME,
                               user=USER, password=PASSWORD,
                               login_timeout=CONNECT_TIMEOUT,
                               # a query that cannot finish in 12 seconds is not
                               # going to help anyone — better to fail than to
                               # hold a worker while the page waits
                               timeout=12)
    if k == 'postgres':
        import psycopg2
        return psycopg2.connect(host=HOST, port=PORT, dbname=NAME, user=USER,
                                password=PASSWORD, connect_timeout=CONNECT_TIMEOUT)
    import pymysql
    return pymysql.connect(host=HOST, port=PORT, database=NAME, user=USER,
                           password=PASSWORD, connect_timeout=CONNECT_TIMEOUT,
                           cursorclass=pymysql.cursors.Cursor)


def kind():
    """Which database we're talking to — this drives the dialect differences.

    The type is only known once a connection has succeeded, so if nothing has
    connected yet we make a throwaway connection to find out. Guessing here is
    what made a SQL Server database get asked MySQL questions, which returned
    nothing at all and looked like an empty database.
    """
    global _DETECTED
    if _DETECTED:
        return _DETECTED
    if DB_TYPE.startswith('post'):
        return 'postgres'
    if DB_TYPE.startswith('my') or DB_TYPE.startswith('maria'):
        return 'mysql'
    if DB_TYPE.startswith('ms') or DB_TYPE.startswith('sql'):
        return 'mssql'
    if configured():
        try:
            _connect().close()          # sets _DETECTED as a side effect
        except Exception:
            pass
    if _DETECTED:
        return _DETECTED
    return 'mssql' if PORT == 1433 else ('postgres' if PORT == 5432 else 'mysql')


def _make_read_friendly(conn, kind_):
    """Make our reads harmless to the live phone system.

    The CMS writes to PhoneCallsLog and AccountWork constantly. A normal read
    takes shared locks on those rows, which collides with those writes — SQL
    Server then kills one side, and it killed us (error 1205, deadlock victim).

    Reading uncommitted means we take no locks at all: we never block the phone
    system and it can never block us. The trade is that a row being written at
    that exact moment may be read mid-change. For a dashboard refreshing every
    fifteen seconds that is the right trade; for anything we ever WRITE, the
    write path sets a proper isolation level of its own.

    A lock timeout is set as well, so a query gives up in seconds rather than
    hanging the page.
    """
    if kind_ != 'mssql':
        return
    try:
        cu = conn.cursor()
        # if there is a fight, we lose it, not the CMS
        cu.execute(_READ_SETUP)
    except Exception as e:
        print('[cms] could not set read options: ' + str(e)[:120])


def _retrying(fn, attempts=3):
    """Runs a read again if SQL Server killed it as a deadlock victim.

    Deadlocks are transient by nature — the same query usually succeeds a moment
    later. Retrying quietly is better than showing the person a database error
    they can do nothing about.
    """
    import time
    last = None
    for i in range(attempts):
        try:
            return fn()
        except Exception as e:
            msg = str(e)
            last = e
            if '1205' in msg or 'deadlock' in msg.lower():
                time.sleep(0.4 * (i + 1))
                continue
            raise
    raise last


# ─── Reusing CMS connections ────────────────────────────────────────────────
# Opening a SQL Server connection is a login: several round trips to the CMS
# server before the first question can even be asked, and a busy page used to
# do that several times over. A closed connection now goes back on a shelf and
# the next read takes it. Before it is shelved anything unfinished is rolled
# back (which also releases any lock), and before it is handed out again it is
# set back to the harmless read settings below — that same step proves it is
# still alive, and a dead one is thrown away. Writes set their own isolation
# level as before. CMS_REUSE=0 in the app settings turns this off.
import os as _os
import queue as _queue
import re as _re
import threading as _threading
import time as _time
_re_times = _re.compile(r"\d+(?:\s*,\s*\d+)*|N?'[^']*'")
_MS_IDLE = []
_TIDY = _queue.SimpleQueue()     # safe even when a forgotten connection is closed by the garbage collector
_TIDY_PID = 0
_MS_GUARD = _threading.RLock()
_MS_KEEP = 10
_READ_SETUP = ('SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED; '
               'SET LOCK_TIMEOUT 15000; SET DEADLOCK_PRIORITY LOW')


# How long each kind of question takes, for the speed check. Only the question's
# own wording is kept (numbers taken out), never the values that go with it.
_SQL_TIMES = {}


def _note_time(what, seconds):
    try:
        k = _re_times.sub('#', ' '.join(str(what).split()))[:170]
        t = _SQL_TIMES.get(k)
        if t is None:
            if len(_SQL_TIMES) >= 500:
                return
            t = _SQL_TIMES[k] = [0, 0, 0]
        ms = int(seconds * 1000)
        t[0] += 1; t[1] += ms; t[2] = max(t[2], ms)
    except Exception:
        pass


def slow_questions(n=40):
    rows = [{'question': k, 'count': v[0], 'avg_ms': v[1] // max(1, v[0]), 'max_ms': v[2],
             'total_seconds': v[1] // 1000} for k, v in list(_SQL_TIMES.items())]
    return sorted(rows, key=lambda x: -x['total_seconds'])[:n]


class _TimedCursor(object):
    __slots__ = ('_u',)

    def __init__(self, u):
        object.__setattr__(self, '_u', u)

    def __getattr__(self, name):
        return getattr(self._u, name)

    def __setattr__(self, name, value):
        setattr(self._u, name, value)

    def __iter__(self):
        return iter(self._u)

    def __next__(self):
        return next(self._u)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self._u.close()

    def execute(self, sql, *a, **k):
        t = _time.time()
        try:
            return self._u.execute(sql, *a, **k)
        finally:
            _note_time(sql, _time.time() - t)


class _PooledMs(object):
    __slots__ = ('_c', '_done')

    def __init__(self, c):
        object.__setattr__(self, '_c', c)
        object.__setattr__(self, '_done', False)

    def __getattr__(self, name):
        return getattr(self._c, name)

    def cursor(self, *a, **k):
        return _TimedCursor(self._c.cursor(*a, **k))

    def __setattr__(self, name, value):
        setattr(self._c, name, value)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()

    def close(self):
        if self._done:
            return
        object.__setattr__(self, '_done', True)
        # Tidying up is three trips to the CMS server; nobody has to wait for
        # them, so a helper does it right after. If the helpers fall behind (or
        # are not running) it is done here, as before.
        if _TIDY_PID == _os.getpid() and _TIDY.qsize() < 8:
            _TIDY.put(self._c)
        else:
            _tidy(self._c)

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


def _tidy(c):
    """Unfinished work rolled back, harmless read settings back on, onto the shelf."""
    try:
        inner = getattr(c, '_conn', None)
        if inner is not None and hasattr(inner, 'cancel'):
            inner.cancel()            # drop any results nobody read
        c.rollback()
        c.cursor().execute(_READ_SETUP)
        with _MS_GUARD:
            if len(_MS_IDLE) < _MS_KEEP:
                _MS_IDLE.append((c, _time.time()))
                return
    except Exception:
        pass
    try:
        c.close()
    except Exception:
        pass


def _tidy_loop():
    while True:
        try:
            _tidy(_TIDY.get())
        except Exception as e:
            print('[cms] tidy: ' + str(e)[:120])


def _start_tidy():
    global _TIDY_PID
    if _TIDY_PID == _os.getpid():
        return
    with _MS_GUARD:
        if _TIDY_PID == _os.getpid():
            return
        for i in range(4):
            _threading.Thread(target=_tidy_loop, daemon=True, name='cms-tidy-%d' % i).start()
        _TIDY_PID = _os.getpid()


def _from_shelf(sure=False):
    _start_tidy()
    while True:
        with _MS_GUARD:
            item = _MS_IDLE.pop() if _MS_IDLE else None
        if item is None:
            # very busy: tidy a waiting one here, which is quicker than a new login
            try:
                _tidy(_TIDY.get_nowait())
            except _queue.Empty:
                return None
            continue
        c, since = item
        if _time.time() - since > 300:    # long unused: just start fresh
            try:
                c.close()
            except Exception:
                pass
            continue
        # tidied and proven alive seconds ago; whatever SAVES something (sure) still checks first
        if not sure and _time.time() - since < 20:
            return _PooledMs(c)
        try:
            cu = c.cursor()
            cu.execute(_READ_SETUP)
            return _PooledMs(c)
        except Exception:
            try:
                c.close()
            except Exception:
                pass


def _connect(sure=False):
    """Opens a read-only-intent connection, working out the database kind if it
    was not specified. Once one works, that answer is reused."""
    global _DETECTED
    if not configured():
        raise RuntimeError('CMS database settings are missing (CMS_DB_HOST / NAME / USER)')
    reuse = _DETECTED == 'mssql' and _os_env('CMS_REUSE', '1') != '0'
    if reuse:
        got = _from_shelf(sure)
        if got is not None:
            return got
    errors = []
    for k in _order_to_try():
        try:
            conn = _open(k)
            _DETECTED = k
            _make_read_friendly(conn, k)
            if k == 'mssql' and _os_env('CMS_REUSE', '1') != '0':
                return _PooledMs(conn)
            return conn
        except Exception as e:
            msg = str(e)
            errors.append('%s: %s' % (k, msg[:150]))
            low = msg.lower()
            # A rejected password or a missing database means we already found
            # the right KIND of server — trying the other driver would only
            # produce a confusing second error.
            if any(t in low for t in ('access denied', 'password', 'authentication',
                                      'unknown database', 'does not exist', 'role ')):
                _DETECTED = k
                raise
    raise RuntimeError(' | '.join(errors))


def reachable(timeout=6):
    """Is the port even open to us? A plain TCP check, so a blocked firewall
    answers in seconds instead of a database driver hanging on a handshake that
    will never complete. Only the first couple of IPv4 addresses are tried, so
    the answer arrives inside the timeout rather than multiplying by however
    many addresses the name resolves to."""
    import socket, time
    t0 = time.time()
    last = 'no address'
    try:
        infos = socket.getaddrinfo(HOST, PORT, socket.AF_INET, socket.SOCK_STREAM)[:2]
    except Exception as e:
        return False, int((time.time() - t0) * 1000), 'name lookup failed: %s' % str(e)[:80]
    for family, stype, proto, _, addr in infos:
        s = socket.socket(family, stype, proto)
        s.settimeout(timeout)
        try:
            s.connect(addr)
            s.close()
            return True, int((time.time() - t0) * 1000), ''
        except socket.timeout:
            last = 'timed out'
        except Exception as e:
            last = str(e)[:120]
        finally:
            try:
                s.close()
            except Exception:
                pass
    return False, int((time.time() - t0) * 1000), last


def test():
    """Can we reach it, and what is it?"""
    out = {'configured': configured(), 'type': DB_TYPE, 'host': HOST, 'port': PORT, 'database': NAME}
    if not configured():
        out['ok'] = False
        out['meaning'] = 'Set CMS_DB_HOST, CMS_DB_NAME, CMS_DB_USER and CMS_DB_PASSWORD first.'
        return out

    # step 1: can we even open the port
    ok, ms, why = reachable()
    out['port_open'] = ok
    out['connect_ms'] = ms
    if not ok:
        out['ok'] = False
        out['error'] = why
        out['meaning'] = ("Could not open %s:%s from this server (%s). Almost always the CMS "
                          "firewall not allowing our address — send them the outbound IPs from "
                          "the Server connections panel. It can also mean a wrong host or port."
                          % (HOST, PORT, why))
        return out

    # step 2: log in
    try:
        conn = _connect()
        c = conn.cursor()
        c.execute({'postgres': 'SELECT version()',
                   'mssql': 'SELECT @@VERSION'}.get(kind(), 'SELECT VERSION()'))
        out['version'] = str(c.fetchone()[0])[:80]
        out['ok'] = True
        out['detected_type'] = kind()
        out['meaning'] = ('Connected — it is %s. Next: find the table holding the clock in/out events.'
                          % {'postgres': 'PostgreSQL', 'mssql': 'Microsoft SQL Server'}
                            .get(kind(), 'MySQL/MariaDB'))
        conn.close()
    except Exception as e:
        out['ok'] = False
        out['error'] = str(e)[:240]
        low = out['error'].lower()
        if 'no module named' in low:
            out['meaning'] = ('The database driver is not installed on the server yet — check that '
                              'requirements.txt was deployed and the app restarted.')
        elif 'access denied' in low or 'authentication' in low or 'password' in low:
            out['meaning'] = 'The port is open, but the username or password was rejected.'
        elif 'unknown database' in low or 'does not exist' in low:
            out['meaning'] = 'Logged in, but that database name does not exist on the server.'
        else:
            out['meaning'] = 'The port is open but the login failed — see the error text.'
    return out


def tables():
    """Every table, with a row estimate — for finding where the clock events live."""
    conn = _connect(); c = conn.cursor()
    if kind() == 'mysql':
        c.execute('SHOW TABLES')
    else:
        c.execute("""SELECT table_name FROM information_schema.tables
                     WHERE table_schema NOT IN ('pg_catalog','information_schema')
                     ORDER BY table_name""")
    names = [r[0] for r in c.fetchall()]
    conn.close()
    # surface the likely candidates first rather than making someone read 200 names
    hints = ('clock', 'attend', 'shift', 'agent', 'employee', 'login', 'session',
             'timesheet', 'status', 'break', 'staff', 'user')
    likely = [n for n in names if any(h in n.lower() for h in hints)]
    return {'tables': names, 'likely': likely, 'count': len(names)}


def diagnose():
    """Ask SQL Server directly what this login actually is and can see.

    'No columns returned' with no error is the classic signature of two very
    different problems: either the connection is not in the database you think,
    or the login has no permission on any object (SQL Server silently hides
    objects you lack rights to rather than refusing). These questions separate
    them.
    """
    out = {'configured_database': NAME, 'kind': kind()}
    conn = _connect(); cur = conn.cursor()
    k = kind()

    def one(label, sql):
        try:
            cur.execute(sql)
            r = cur.fetchone()
            out[label] = _plain(r[0]) if r else None
        except Exception as e:
            out[label] = 'error: ' + str(e)[:120]

    if k == 'mssql':
        one('connected_to_database', 'SELECT DB_NAME()')
        one('login_name', 'SELECT SUSER_SNAME()')
        one('user_in_database', 'SELECT USER_NAME()')
        one('is_sysadmin', "SELECT IS_SRVROLEMEMBER('sysadmin')")
        one('can_view_definitions', "SELECT HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW ANY DEFINITION')")
        one('tables_visible_sys', 'SELECT COUNT(*) FROM sys.tables')
        one('tables_visible_info', 'SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES')
        one('objects_visible', 'SELECT COUNT(*) FROM sys.all_objects')
        one('roles', "SELECT STRING_AGG(r.name, ', ') FROM sys.database_role_members m "
                     "JOIN sys.database_principals r ON r.principal_id = m.role_principal_id "
                     "JOIN sys.database_principals u ON u.principal_id = m.member_principal_id "
                     "WHERE u.name = USER_NAME()")
        # can we switch database at all?
        try:
            cur.execute('USE [%s]' % _safe(NAME))
            cur.execute('SELECT DB_NAME()')
            r = cur.fetchone()
            out['after_use_database'] = _plain(r[0]) if r else None
            cur.execute('SELECT COUNT(*) FROM sys.tables')
            r2 = cur.fetchone()
            out['tables_after_use'] = int(r2[0] or 0) if r2 else 0
        except Exception as e:
            out['after_use_database'] = 'error: ' + str(e)[:140]
            out['tables_after_use'] = None
    else:
        one('connected_to_database', 'SELECT DATABASE()' if k == 'mysql' else 'SELECT current_database()')
        one('login_name', 'SELECT USER()' if k == 'mysql' else 'SELECT current_user')
        one('tables_visible_info', 'SELECT COUNT(*) FROM information_schema.tables')
    conn.close()

    # a plain reading of the result
    if isinstance(out.get('tables_after_use'), int) and out['tables_after_use'] > 0:
        out['meaning'] = ('The login CAN see %d tables once we switch into %s explicitly — '
                          'the connection simply was not in that database. Fixed by switching first.'
                          % (out['tables_after_use'], NAME))
    elif out.get('tables_visible_sys') in (0, '0'):
        out['meaning'] = ('Connected as %s, but SQL Server shows zero tables. That means this login '
                          'has no permission on any object in %s. Ask for db_datareader on the '
                          'database you need to read.'
                          % (out.get('login_name'), out.get('connected_to_database')))
    else:
        out['meaning'] = 'See the values above.'
    return out


def databases():
    """Every database on this server. A CMS often keeps different things in
    different databases, so being able to look around beats guessing."""
    conn = _connect(); cur = conn.cursor()
    k = kind()
    if k == 'mssql':
        cur.execute("SELECT name FROM sys.databases WHERE state = 0 ORDER BY name")
    elif k == 'postgres':
        cur.execute("SELECT datname FROM pg_database WHERE datistemplate = false ORDER BY datname")
    else:
        cur.execute('SHOW DATABASES')
    names = [r[0] for r in cur.fetchall()]
    conn.close()
    return {'databases': names, 'current': NAME}


def _qualified(table, database=None):
    """A table name, optionally in another database on the same server."""
    _safe(table)
    k = kind()
    if not database or database == NAME:
        return {'mssql': '[%s]', 'postgres': '"%s"'}.get(k, '`%s`') % table
    _safe(database)
    if k == 'mssql':
        return '[%s]..[%s]' % (database, table)
    if k == 'mysql':
        return '`%s`.`%s`' % (database, table)
    raise RuntimeError('PostgreSQL cannot read another database on the same connection')


def tables_in(database=None):
    """Tables with an approximate row count, biggest first — the big ones are
    usually where the interesting data lives."""
    conn = _connect(); cur = conn.cursor()
    k = kind()
    rows = []
    try:
        if k == 'mssql':
            db = ('[%s].' % _safe(database)) if database and database != NAME else ''
            cur.execute("""SELECT t.name, SUM(p.rows) FROM %ssys.tables t
                           JOIN %ssys.partitions p ON p.object_id = t.object_id AND p.index_id IN (0,1)
                           GROUP BY t.name ORDER BY SUM(p.rows) DESC""" % (db, db))
            rows = [(r[0], int(r[1] or 0)) for r in cur.fetchall()]
        elif k == 'mysql':
            cur.execute("""SELECT table_name, table_rows FROM information_schema.tables
                           WHERE table_schema = %s ORDER BY table_rows DESC""",
                        (database or NAME,))
            rows = [(r[0], int(r[1] or 0)) for r in cur.fetchall()]
        else:
            cur.execute("""SELECT relname, n_live_tup FROM pg_stat_user_tables
                           ORDER BY n_live_tup DESC""")
            rows = [(r[0], int(r[1] or 0)) for r in cur.fetchall()]
    except Exception as e:
        conn.close()
        raise RuntimeError('could not list tables: %s' % str(e)[:160])
    conn.close()
    return {'database': database or NAME, 'count': len(rows),
            'tables': [{'name': n, 'rows': c_} for n, c_ in rows]}


def search(term, database=None):
    """Find any table or column whose name contains the term — the quickest way
    to answer 'where is X kept?' without opening tables one by one."""
    term = str(term or '').strip()
    if len(term) < 2:
        raise RuntimeError('search for at least two characters')
    if not all(ch.isalnum() or ch in '_ -' for ch in term):
        raise RuntimeError('letters, numbers, spaces, - and _ only')
    like = '%' + term + '%'
    conn = _connect(); cur = conn.cursor()
    k = kind()
    db = database or NAME
    if k == 'mssql':
        pre = ('[%s].' % _safe(db)) if db and db != NAME else ''
        cur.execute("""SELECT t.name, c.name FROM %ssys.tables t
                       JOIN %ssys.columns c ON c.object_id = t.object_id
                       WHERE t.name LIKE %%s OR c.name LIKE %%s
                       ORDER BY t.name, c.name""" % (pre, pre), (like, like))
    else:
        cur.execute("""SELECT table_name, column_name FROM information_schema.columns
                       WHERE (table_name LIKE %s OR column_name LIKE %s)
                       ORDER BY table_name, column_name""", (like, like))
    hits = {}
    for t, col in cur.fetchall():
        hits.setdefault(t, []).append(col)
    conn.close()
    return {'term': term, 'database': db, 'matches': len(hits),
            'tables': [{'table': t, 'columns': cols[:40]} for t, cols in sorted(hits.items())]}


AGG_FUNCS = {'count': 'COUNT(*)', 'sum': 'SUM', 'avg': 'AVG', 'min': 'MIN', 'max': 'MAX'}
PERIODS = ('day', 'week', 'month', 'quarter', 'year')


def aggregate(table, date_col=None, date_from=None, date_to=None,
              group_col=None, period=None, value_col=None, metric='count',
              database=None, limit=500):
    """Group and total any table — the engine behind 'analyse the orders'.

    Everything is a validated identifier and the dates are parameters, so this
    can answer new questions without anyone writing SQL. Read-only, like the
    rest of this module.

        metric  count | sum | avg | min | max      (sum/avg/min/max need value_col)
        period  day | week | month | quarter | year — bucket the date column
        group_col  any column, e.g. agent, company, status
    """
    metric = (metric or 'count').lower()
    if metric not in AGG_FUNCS:
        raise RuntimeError('metric must be one of: ' + ', '.join(AGG_FUNCS))
    if metric != 'count' and not value_col:
        raise RuntimeError('%s needs a column to work on' % metric)
    if period and period not in PERIODS:
        raise RuntimeError('period must be one of: ' + ', '.join(PERIODS))
    if period and not date_col:
        raise RuntimeError('grouping by %s needs a date column' % period)

    k = kind()
    target = _qualified(table, database)
    q_ = '[%s]' if k == 'mssql' else ('"%s"' if k == 'postgres' else '`%s`')
    for name in (date_col, group_col, value_col):
        if name:
            _safe(name)

    # the time bucket, per dialect
    bucket = None
    if period:
        d = q_ % date_col
        if k == 'mssql':
            bucket = {
                'day':     "CONVERT(varchar(10), %s, 120)" % d,
                'week':    "CONVERT(varchar(4), YEAR(%s)) + '-W' + RIGHT('0' + CONVERT(varchar(2), DATEPART(ISO_WEEK, %s)), 2)" % (d, d),
                'month':   "CONVERT(varchar(7), %s, 120)" % d,
                'quarter': "CONVERT(varchar(4), YEAR(%s)) + '-Q' + CONVERT(varchar(1), DATEPART(QUARTER, %s))" % (d, d),
                'year':    "CONVERT(varchar(4), YEAR(%s))" % d,
            }[period]
        elif k == 'postgres':
            bucket = "to_char(date_trunc('%s', %s), 'YYYY-MM-DD')" % (period, d)
        else:
            bucket = {
                'day':     "DATE_FORMAT(%s, '%%%%Y-%%%%m-%%%%d')" % d,
                'week':    "DATE_FORMAT(%s, '%%%%x-W%%%%v')" % d,
                'month':   "DATE_FORMAT(%s, '%%%%Y-%%%%m')" % d,
                'quarter': "CONCAT(YEAR(%s), '-Q', QUARTER(%s))" % (d, d),
                'year':    "DATE_FORMAT(%s, '%%%%Y')" % d,
            }[period]

    selects, groups, headers = [], [], []
    if bucket:
        selects.append(bucket + ' AS period')
        groups.append(bucket)
        headers.append('period')
    if group_col:
        selects.append((q_ % group_col) + ' AS grp')
        groups.append(q_ % group_col)
        headers.append(group_col)

    agg = 'COUNT(*)' if metric == 'count' else '%s(%s)' % (AGG_FUNCS[metric], q_ % value_col)
    selects.append(agg + ' AS metric')
    headers.append(metric if metric == 'count' else '%s of %s' % (metric, value_col))
    if metric != 'count':
        selects.append('COUNT(*) AS n')
        headers.append('rows')

    where, params = [], []
    if date_col and date_from:
        where.append('%s >= %%s' % (q_ % date_col)); params.append(date_from + ' 00:00:00')
    if date_col and date_to:
        where.append('%s < %%s' % (q_ % date_col)); params.append(date_to + ' 23:59:59')

    sql = 'SELECT %s%s FROM %s' % ('TOP %d ' % int(limit) if k == 'mssql' else '',
                                   ', '.join(selects), target)
    if where:
        sql += ' WHERE ' + ' AND '.join(where)
    if groups:
        sql += ' GROUP BY ' + ', '.join(groups)
        sql += ' ORDER BY ' + (groups[0] if bucket else 'COUNT(*) DESC')
    if k != 'mssql':
        sql += ' LIMIT %d' % int(limit)

    conn = _connect(); cur = conn.cursor()
    cur.execute(sql, tuple(params))
    rows = [[_plain(v) for v in r] for r in cur.fetchall()]
    conn.close()
    total = 0
    try:
        idx = len(headers) - (2 if metric != 'count' else 1)
        total = sum(float(r[idx] or 0) for r in rows)
    except Exception:
        pass
    return {'headers': headers, 'rows': rows, 'total': round(total, 2),
            'sql_shape': sql.replace('%s', '?'), 'table': table,
            'database': database or NAME}


def _searchable_columns(conn, k, db, is_current):
    """Every column we could search in one database, with its type.

    Takes the connection rather than a cursor on purpose: on SQL Server we
    switch database with USE on one cursor and then run the listing on a fresh
    one. Reusing a cursor across a statement that returns no result set is
    exactly the sort of thing that makes a full database look empty, and a new
    cursor costs nothing.

    Returns (rows, note) where note explains an empty result.
    """
    tried = []
    if k == 'mssql':
        try:
            cu = conn.cursor()
            cu.execute('USE [%s]' % _safe(db))
            is_current = True
        except Exception as e:
            tried.append('USE failed: ' + str(e)[:100])

    if k == 'mssql':
        pre = ('[%s].' % _safe(db)) if not is_current else ''
        attempts = [
            ('sys.columns',
             """SELECT t.name, c.name, ty.name FROM %ssys.tables t
                JOIN %ssys.columns c ON c.object_id = t.object_id
                JOIN %ssys.types ty ON ty.user_type_id = c.user_type_id
                ORDER BY t.name""" % (pre, pre, pre), None),
            ('INFORMATION_SCHEMA',
             """SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE
                FROM %sINFORMATION_SCHEMA.COLUMNS ORDER BY TABLE_NAME""" % pre, None),
            ('sys.all_columns',
             """SELECT o.name, c.name, 'unknown' FROM %ssys.all_columns c
                JOIN %ssys.objects o ON o.object_id = c.object_id
                WHERE o.type = 'U' ORDER BY o.name""" % (pre, pre), None),
        ]
    else:
        attempts = [('information_schema',
                     """SELECT table_name, column_name, data_type
                        FROM information_schema.columns
                        WHERE table_schema = %s ORDER BY table_name""", (db,))]

    for label, sql, prm in attempts:
        try:
            cu = conn.cursor()                     # fresh cursor every attempt
            cu.execute(sql, prm) if prm else cu.execute(sql)
            got = []
            while True:                            # row by row: some drivers
                r = cu.fetchone()                  # dislike fetchall here
                if not r:
                    break
                got.append((r[0], r[1], r[2]))
            if got:
                return got, ''
            tried.append('%s returned 0 rows' % label)
        except Exception as e:
            tried.append('%s: %s' % (label, str(e)[:110]))
    return [], '; '.join(tried) or 'no columns returned'


TOPIC_WORDS = {
    'payments':   ['payment', 'paid', 'amount', 'total', 'price', 'charge', 'card',
                   'transaction', 'balance', 'due', 'refund', 'currency', 'cost', 'fee'],
    'orders':     ['order', 'cart', 'checkout', 'purchase', 'item', 'qty', 'quantity',
                   'sku', 'product', 'shipment', 'delivery'],
    'customers':  ['customer', 'client', 'account', 'contact', 'address', 'email',
                   'phone', 'company', 'billing', 'shipping'],
    'employees':  ['employee', 'agent', 'staff', 'user', 'clock', 'shift', 'payroll',
                   'wage', 'hour', 'extension'],
    'calls':      ['call', 'caller', 'duration', 'recording', 'queue', 'extension',
                   'disposition', 'note'],
    'invoices':   ['invoice', 'bill', 'statement', 'tax', 'subtotal', 'discount',
                   'credit', 'terms'],
    'dates':      ['date', 'created', 'modified', 'updated', 'timestamp', 'time'],
}


SECRET_HINTS = ('key', 'secret', 'token', 'password', 'pwd', 'apikey', 'api_key',
                'privatekey', 'sk_live', 'sk_test', 'auth')


def _mask(name, value):
    """Never hand a live credential to a browser.

    AdminSettings holds the Stripe secret key among ordinary settings. Anyone
    who can read it can take payments, so the value is replaced with its shape:
    enough to tell test from live and to confirm something is set, and useless
    to anyone who copies it.
    """
    v = '' if value is None else str(value)
    looks_secret = any(hw in (name or '').lower() for hw in SECRET_HINTS)
    if looks_secret or v.startswith(('sk_live', 'sk_test', 'rk_live', 'whsec_')):
        if not v:
            return {'value': '', 'masked': True, 'empty': True}
        head = v[:7] if len(v) > 12 else v[:3]
        return {'value': head + '•' * 12, 'masked': True,
                'length': len(v),
                'mode': ('live' if 'live' in v[:8] else 'test' if 'test' in v[:8] else None)}
    return {'value': v, 'masked': False}


def find_recording_base(sample_limit=5):
    """Work out the address recordings are served from.

    The call log only stores a relative path, so the beginning of the address
    has to come from somewhere. Three places are checked, in order of how
    trustworthy they are: a setting in the CMS, any full URL stored elsewhere in
    the database, and finally the addresses the phone system is known to use.
    A real recording path is then tried against each candidate, so the answer is
    proved rather than guessed.
    """
    conn = _connect()
    def rows(sql, prm=()):
        cu = conn.cursor()
        cu.execute(sql, prm) if prm else cu.execute(sql)
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append(r)
        return out

    found_in_db, notes = [], []

    # 1 — a setting that looks like an address
    try:
        for name, val in rows("""SELECT Name, SettingValue FROM AdminSettings
                                 WHERE SettingValue LIKE 'http%' OR Name LIKE '%url%'
                                    OR Name LIKE '%record%' OR Name LIKE '%path%'"""):
            found_in_db.append({'where': 'AdminSettings.' + str(name), 'value': str(val)})
    except Exception as e:
        notes.append('AdminSettings: ' + str(e)[:100])

    # 2 — a full URL stored anywhere in the recording columns
    for tbl, col in (('PhoneCallsLog', 'RecordingFileUrl'),
                     ('PhoneCallsLog', 'RecordingScreenURL'),
                     ('PhoneCallsLog', 'RecordingCamURL'),
                     ('EmployeeRecordings', 'FileUrl'),
                     ('EmployeeRecordings', 'RecordingUrl')):
        try:
            for (v,) in rows("""SELECT TOP 3 %s FROM %s
                                WHERE %s LIKE 'http%%' ORDER BY 1 DESC""" % (col, tbl, col)):
                found_in_db.append({'where': '%s.%s' % (tbl, col), 'value': str(v)})
        except Exception:
            continue

    # a real path to test with
    samples = []
    try:
        for (v,) in rows("""SELECT TOP %d RecordingFileUrl FROM PhoneCallsLog
                            WHERE RecordingFileUrl IS NOT NULL AND RecordingFileUrl <> ''
                            ORDER BY Started DESC""" % int(sample_limit)):
            samples.append(str(v))
    except Exception as e:
        notes.append('sample paths: ' + str(e)[:100])
    conn.close()

    # 3 — addresses the phone system already answers on
    candidates = []
    for f in found_in_db:
        v = f['value']
        if v.lower().startswith('http'):
            base = v.split('/recordings/')[0] if '/recordings/' in v else '/'.join(v.split('/')[:3])
            if base not in candidates:
                candidates.append(base)
    for guess in ('https://panel.myhellodesk.com',
                  'https://cms.myhellodesk.com',
                  'https://myhellodesk.com',
                  'https://panel.myhellodesk.com/media',
                  'https://panel.myhellodesk.com/files'):
        if guess not in candidates:
            candidates.append(guess)

    return {'found_in_database': found_in_db, 'sample_paths': samples,
            'candidates': candidates, 'notes': notes}


def portal_user_by_id(user_id):
    """Rebuilds a signed-in user from their id, without a password.

    Used after an emailed code is confirmed: the password was already checked
    a moment ago, and asking for it twice would be theatre.
    """
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT Id, UserName, Email FROM AspNetUsers WHERE Id = %s""",
               (str(user_id),))
    r = cu.fetchone()
    if not r:
        conn.close()
        return None
    uid, uname, email = str(r[0]), r[1], r[2]

    cu.execute("""SELECT TOP 1 Id, FirstName, LastName, Extension, ISNULL(LeftFirm,0), QA
                  FROM Employee WHERE AspNetUserId = %s""", (uid,))
    emp = cu.fetchone()

    roles = []
    try:
        cu.execute("""SELECT r.Name FROM AspNetUserRoles ur
                      JOIN AspNetRoles r ON r.Id = ur.RoleId
                      WHERE ur.UserId = %s""", (uid,))
        while True:
            rr = cu.fetchone()
            if not rr:
                break
            roles.append(rr[0])
    except Exception:
        pass
    conn.close()

    joined = ' '.join(roles).lower()
    is_admin = 'admin' in joined or 'owner' in joined
    is_manager = is_admin or 'manager' in joined or 'supervisor' in joined
    return {
        'user_id': uid, 'username': uname, 'email': email,
        'employee_id': int(emp[0]) if emp else None,
        'name': (('%s %s' % (emp[1] or '', emp[2] or '')).strip() if emp else (uname or email)),
        'extension': (emp[3] if emp else None),
        'roles': roles, 'is_manager': is_manager, 'is_admin': is_admin,
        'is_qa': bool(emp[5]) if (emp and len(emp) > 5 and emp[5] is not None)
                 else ('qa' in joined or 'review' in joined),
    }


def login_for_reset(identifier):
    """Finds the sign-in behind a user name or email, for "Forgot password".

    Returns None when there is no such login. 'active' is False for anyone who
    has left (LeftFirm) or whose sign-in is locked for good — a reset must
    never let a former employee back in.
    """
    u = (identifier or '').strip()
    if not u:
        return None
    conn = _connect(); cu = conn.cursor()
    try:
        cu.execute("""SELECT TOP 1 Id, UserName, Email, LockoutEndDateUtc
                      FROM AspNetUsers WHERE UserName = %s OR Email = %s""", (u, u))
        r = cu.fetchone()
        if not r:
            return None
        uid, uname, email, lock_until = str(r[0]), r[1], r[2], r[3]
        cu.execute("""SELECT TOP 1 Id, FirstName, LastName, ISNULL(LeftFirm, 0)
                      FROM Employee WHERE AspNetUserId = %s""", (uid,))
        emp = cu.fetchone()
    finally:
        conn.close()
    locked_for_good = bool(lock_until and str(lock_until).startswith('9999'))
    left = bool(emp and emp[3])
    return {'user_id': uid, 'username': uname, 'email': (email or '').strip(),
            'employee_id': int(emp[0]) if emp else None,
            'name': (('%s %s' % (emp[1] or '', emp[2] or '')).strip() if emp else (uname or email)),
            'active': not left and not locked_for_good}


def portal_login(username, password):
    """Sign in with a CMS account.

    Looks the person up by user name or email in AspNetUsers, checks the
    password against the stored ASP.NET Identity hash, then finds their Employee
    row and their roles. Read-only: nothing about the account is changed, and
    the password is never stored anywhere.
    """
    import aspnet_auth
    u = (username or '').strip()
    if not u or not password:
        raise RuntimeError('Enter a user name and password')

    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT TOP 1 Id, UserName, Email, PasswordHash, LockoutEnabled, LockoutEndDateUtc
                  FROM AspNetUsers WHERE UserName = %s OR Email = %s""", (u, u))
    row = cu.fetchone()
    if not row:
        conn.close()
        raise RuntimeError('No account with that user name')
    user_id, uname, email, phash, lockout_on, lockout_until = row

    if not aspnet_auth.verify_password(password, phash or ''):
        conn.close()
        raise RuntimeError('That password is not right')

    # Logins made by the new CMS before this fix were stored in a format the
    # old CMS cannot read, so the person could get in here but not there. The
    # password has just been proved, so store it again in the format both read.
    try:
        import base64 as _b64
        if phash and _b64.b64decode(phash)[:1] == b'\x01':
            new_hash = aspnet_auth.make_hash_v2(password)
            if aspnet_auth.verify_password(password, new_hash):
                fx = conn.cursor()
                fx.execute('UPDATE AspNetUsers SET PasswordHash = %s WHERE Id = %s AND PasswordHash = %s',
                           (new_hash, user_id, phash))
                conn.commit()
    except Exception as e:
        print('[portal] could not convert the password for the old CMS: ' + str(e)[:120])

    import datetime as _dt
    if lockout_on and lockout_until and lockout_until > _dt.datetime.utcnow():
        conn.close()
        # Two very different locks share this column: a login switched off in
        # Employees (locked until the year 9999), and the old CMS's automatic
        # lock after several wrong passwords, which lifts by itself after a few
        # minutes. Say which, so nobody switches logins off and on to fix it.
        if lockout_until.year >= 9000:
            raise RuntimeError('This login is switched off in the CMS. A manager can turn it back on in Employees.')
        mins = int((lockout_until - _dt.datetime.utcnow()).total_seconds() // 60) + 1
        raise RuntimeError('Locked for %d more minute%s after too many wrong passwords (usually in the old CMS). '
                           'Wait, then try again.' % (mins, '' if mins == 1 else 's'))

    # who they are on the floor, and whether they do QA
    cu.execute("""SELECT TOP 1 Id, FirstName, LastName, Extension, LeftFirm, QA
                  FROM Employee WHERE AspNetUserId = %s""", (user_id,))
    emp = cu.fetchone()

    # what they are allowed to do, from the CMS's own roles
    roles = []
    try:
        cu.execute("""SELECT r.Name FROM AspNetUserRoles ur
                      JOIN AspNetRoles r ON r.Id = ur.RoleId
                      WHERE ur.UserId = %s""", (user_id,))
        while True:
            r = cu.fetchone()
            if not r:
                break
            roles.append(str(r[0]))
    except Exception:
        pass
    conn.close()

    if emp and emp[4]:
        raise RuntimeError('That person has left the firm')

    # The CMS has exactly three roles: Admin, Manager and Business Account.
    # Admin sits above Manager, and the money pages are reserved for Admin.
    low = [r.lower() for r in roles]
    joined = ' '.join(low)
    is_admin = any(k in joined for k in ('admin', 'owner'))
    is_manager = is_admin or any(k in joined for k in ('manager', 'supervisor'))
    return {
        'user_id': str(user_id),
        'username': uname, 'email': email,
        'employee_id': int(emp[0]) if emp else None,
        'name': (('%s %s' % (emp[1] or '', emp[2] or '')).strip() if emp else (uname or email)),
        'extension': (emp[3] if emp else None),
        'roles': roles,
        'is_manager': is_manager,
        'is_admin': is_admin,
        # the QA flag on the employee record, or a role that says so
        'is_qa': bool(emp[5]) if (emp and len(emp) > 5 and emp[5] is not None) else
                 any('qa' in r.lower() or 'review' in r.lower() for r in roles),
    }


def write_readiness():
    """What this login is allowed to do, and whether a test copy is possible.

    Answers three questions before any write is attempted: can we change data at
    all, can we create a database to practise in, and does a practice copy
    already exist.
    """
    conn = _connect(); cu = conn.cursor()
    out = {'database': NAME}

    def one(label, sql, default=None):
        try:
            cu.execute(sql)
            r = cu.fetchone()
            out[label] = _plain(r[0]) if r else default
        except Exception as e:
            out[label] = 'error: ' + str(e)[:120]

    one('login', 'SELECT SUSER_SNAME()')
    one('is_sysadmin', "SELECT IS_SRVROLEMEMBER('sysadmin')")
    one('can_create_databases', "SELECT IS_SRVROLEMEMBER('dbcreator')")
    one('is_db_owner', "SELECT IS_ROLEMEMBER('db_owner')")
    one('can_insert', "SELECT HAS_PERMS_BY_NAME(NULL, NULL, 'INSERT')")
    one('can_update', "SELECT HAS_PERMS_BY_NAME(NULL, NULL, 'UPDATE')")
    one('can_delete', "SELECT HAS_PERMS_BY_NAME(NULL, NULL, 'DELETE')")

    # is there already a copy to practise on?
    try:
        cu.execute("""SELECT name FROM sys.databases
                      WHERE name LIKE %s OR name LIKE %s ORDER BY name""",
                   (NAME + '_test%', NAME + '_copy%'))
        found = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            found.append(r[0])
        out['existing_copies'] = found
    except Exception as e:
        out['existing_copies'] = []

    conn.close()
    can_write = str(out.get('is_db_owner')) == '1' or str(out.get('can_insert')) == '1'
    out['can_write'] = can_write
    out['meaning'] = (
        ('This login can change data. ' if can_write else 'This login cannot change data. ') +
        ('It can also create databases, so a practice copy can be made from here. '
         if str(out.get('can_create_databases')) == '1'
         else 'It cannot create databases, so the practice copy has to come from the hosting panel. ') +
        ('A copy already exists: ' + ', '.join(out['existing_copies'])
         if out.get('existing_copies') else 'No practice copy exists yet.'))
    return out


def try_write(sql, params=(), commit=False):
    """Run a write and, unless told otherwise, undo it.

    This is the safety net while there is no practice database. The statement
    runs for real inside a transaction — so constraints, triggers and types all
    apply exactly as they would — and is then rolled back. You see how many rows
    it would have touched and any error it would have raised, and the database
    is left untouched.
    """
    conn = _connect()
    out = {'committed': False, 'rows_affected': None, 'dry_run': not commit}
    try:
        cu = conn.cursor()
        # a write needs proper isolation, whatever the read default is
        cu.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        cu.execute('SET DEADLOCK_PRIORITY NORMAL')
        cu.execute('BEGIN TRANSACTION')
        cu.execute(sql, tuple(params)) if params else cu.execute(sql)
        try:
            out['rows_affected'] = cu.rowcount
        except Exception:
            pass
        if commit:
            cu.execute('COMMIT TRANSACTION')
            out['committed'] = True
        else:
            cu.execute('ROLLBACK TRANSACTION')
        out['ok'] = True
    except Exception as e:
        out['ok'] = False
        out['error'] = str(e)[:300]
        try:
            conn.cursor().execute('ROLLBACK TRANSACTION')
        except Exception:
            pass
    finally:
        conn.close()
    return out


def settings_all():
    """Every configuration table in the CMS, read only.

    These are the tables that decide how the system behaves — as opposed to the
    ones that record what happened. Each is returned with its rows so it can be
    shown as-is; nothing here is written.
    """
    conn = _connect()
    def rows(sql):
        cu = conn.cursor(); cu.execute(sql)
        cols = [d[0] for d in cu.description] if cu.description else []
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append([_plain(v) for v in r])
        return cols, out

    groups = []

    def add(title, note, sql, transform=None):
        try:
            cols, data = rows(sql)
            if transform:
                cols, data = transform(cols, data)
            groups.append({'title': title, 'note': note, 'columns': cols,
                           'rows': data, 'count': len(data)})
        except Exception as e:
            groups.append({'title': title, 'note': note, 'columns': [], 'rows': [],
                           'count': 0, 'error': str(e)[:160]})

    def mask_admin(cols, data):
        # AdminSettings is Name / SettingValue — mask by the name
        out = []
        for r in data:
            name = r[1] if len(r) > 1 else ''
            m = _mask(name, r[2] if len(r) > 2 else '')
            row = list(r)
            row[2] = m['value'] + ('' if not m['masked'] else
                                   ('   (hidden%s%s)' % (
                                       ', ' + m['mode'] if m.get('mode') else '',
                                       ', %d characters' % m['length'] if m.get('length') else '')))
            out.append(row)
        return cols, out

    add('Admin settings', 'How the system is configured. Secret keys are hidden on purpose.',
        'SELECT Id, Name, SettingValue FROM AdminSettings ORDER BY Name', mask_admin)
    add('Packages sold', 'What customers can buy. Price is in cents.',
        'SELECT Id, Name, Minutes, Price, Currency, Commission, PhoneSystemOption FROM Packages ORDER BY Price')
    add('Payment types', 'How agents are paid.',
        'SELECT Id, Type FROM PaymentType ORDER BY Id')
    add('Call status choices', 'What an agent can mark a call as.',
        'SELECT Id, SelectionText FROM CallStatusSelection ORDER BY Id')
    add('Feedback questions', 'What customers are asked after a call.',
        'SELECT Id, PromptOrder, Description, MaxInput, FileName FROM FeedbackConfig ORDER BY PromptOrder')
    add('Questions', 'Questions attached to calls.',
        'SELECT id, questionDesc, isYesNo, istext, created FROM Question ORDER BY id')
    add('Opening hours', 'The usual week. Day 0 is Sunday.',
        """SELECT s.Id, s.CompanyId, s.DayOfWeek, s.IsOpen, s.OpenTime, s.CloseTime
           FROM CompanyUsualSchedule s ORDER BY s.CompanyId, s.DayOfWeek""")
    add('Special dates', 'Days that differ from the usual week — holidays and closures.',
        'SELECT TOP 100 * FROM CompanySpecialSchedule ORDER BY 1 DESC')
    add('Companies', 'The businesses this system runs for.',
        'SELECT TOP 100 * FROM TableCompanies ORDER BY 1')

    conn.close()
    return {'groups': [g for g in groups if g['count'] or g.get('error')],
            'database': NAME}


MISSED_STATUSES = ('NOANSWER', 'NO ANSWER', 'BUSY', 'CANCEL', 'CONGESTION',
                   'CHANUNAVAIL', 'AFTER HOURS', 'FAILED', 'ABANDON')


def is_missed_status(dial_status):
    """Whether this dial status means the caller did not reach anyone.

    The CMS decides the same way, from the status Asterisk reports when the
    call ends. Outbound calls are never counted as missed.
    """
    s = str(dial_status or '').strip().upper()
    if not s or s.startswith('OUTBOUND'):
        return False
    if s in ('ANSWER', 'ANSWERED'):
        return False
    return any(m in s for m in MISSED_STATUSES)


def work_pause_state(work_id):
    """Whether this work is paused, and how long has been paused in total."""
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT SUM(DATEDIFF(second, StartTime, ISNULL(EndTime, GETDATE()))),
                         SUM(CASE WHEN EndTime IS NULL THEN 1 ELSE 0 END),
                         MAX(CASE WHEN EndTime IS NULL THEN StartTime END)
                  FROM WorkPauses WHERE AccountWorkId = %s""", (int(work_id),))
    r = cu.fetchone() or (0, 0, None)
    conn.close()
    return {'paused_seconds': int(r[0] or 0),
            'paused_now': bool(int(r[1] or 0)),
            'paused_since': _plain(r[2])}


_EXT_NAMES = {'map': {}, 'at': 0}


def _extension_names(cu, max_age=600):
    """Extension to person, cached — the list barely changes and this is read
    on every refresh of a live page."""
    import time as _t
    if _EXT_NAMES['map'] and (_t.time() - _EXT_NAMES['at']) < max_age:
        return _EXT_NAMES['map']
    try:
        cu.execute("""SELECT Extension, FirstName, LastName FROM Employee
                      WHERE Extension IS NOT NULL AND Extension <> ''""")
        out = {}
        while True:
            e = cu.fetchone()
            if not e:
                break
            out[(e[0] or '').strip()] = ('%s %s' % (e[1] or '', e[2] or '')).strip()
        _EXT_NAMES['map'] = out
        _EXT_NAMES['at'] = _t.time()
    except Exception:
        pass
    return _EXT_NAMES['map']


def _longer_note(*values):
    """Whichever of these holds the actual writing."""
    best = ''
    for v in values:
        text = (v or '').strip()
        if len(text) > len(best):
            best = text
    return best


def _shorter_note(*values):
    """The other one, when there is one."""
    texts = sorted([(v or '').strip() for v in values if (v or '').strip()], key=len)
    return texts[0] if len(texts) > 1 else ''


def full_work_note(*values):
    """Everything the agent wrote for a call, in one piece.

    The CMS keeps two writings per call: the long note (the order, links,
    emails, totals) and a short "Description on work" such as ONLINE ASSIST,
    and which column holds which varies. QA must see the whole note, so the
    longest text comes first and anything shorter that it does not already
    contain is added after it, labelled."""
    texts = []
    for v in values:
        t = (v or '').strip()
        if t and t not in texts:
            texts.append(t)
    if not texts:
        return ''
    texts.sort(key=len, reverse=True)
    out = texts[0]
    for t in texts[1:]:
        if t.lower() not in out.lower():
            out += '\n\nDescription on work: ' + t
    return out


def recent_calls_with_notes(hours=6, max_rows=40000):
    """Every answered call of the last few hours with its agent's notes, in two
    reads — instead of one search per call. Both reads are bounded by the
    newest Ids (the tables' own primary key), so they never scan the millions
    of older rows, whatever indexes the CMS has or lacks."""
    hours = max(1, min(int(hours), 96))
    conn = _connect(); cu = conn.cursor()
    try:
        cu.execute('SELECT MAX(Id) FROM PhoneCallsLog')
        ctop = int((cu.fetchone() or [0])[0] or 0)
        cu.execute("""SELECT c.Id, LTRIM(RTRIM(c.PickedUpBy)), c.Phone, c.Started, c.Ended, c.Note, c.AccountWorkId
                      FROM PhoneCallsLog c
                      WHERE c.Id > %s AND c.Started >= DATEADD(hour, -%d, GETDATE())
                        AND ISNULL(c.PickedUpBy, '') <> ''""" % (ctop - int(max_rows), hours))
        calls = cu.fetchall()
        cu.execute('SELECT MAX(Id) FROM AccountWork')
        wtop = int((cu.fetchone() or [0])[0] or 0)
        cu.execute("""SELECT Id, PhoneCallId, Note, TaskDescription, EndTime, EmployeeId, StartTime FROM AccountWork
                      WHERE Id > %s AND StartTime >= DATEADD(hour, -%d, GETDATE())""" % (wtop - int(max_rows), hours + 2))
        works = cu.fetchall()
        cu.execute("""SELECT Id, LTRIM(RTRIM(Extension)) FROM Employee
                      WHERE ISNULL(Extension, '') <> '' AND ISNULL(LeftFirm, 0) = 0""")
        emp_by_ext = {}
        for eid, x in cu.fetchall():
            emp_by_ext.setdefault(str(x or '').strip(), int(eid))
    finally:
        conn.close()
    by_id, by_call, loose = {}, {}, {}
    tied = set()
    for cid, ext, phone, started, ended, cnote, wid in calls:
        if wid:
            tied.add(int(wid))
    for w in works:
        by_id[int(w[0])] = w
        if w[1]:
            by_call.setdefault(int(w[1]), w)
        elif int(w[0]) not in tied and w[5]:
            # work started from the customer page without the call attached —
            # the CMS stores those with PhoneCallId 0, so nothing points from
            # the call to the note the agent wrote on it
            loose.setdefault(int(w[5]), []).append(w)
    used = set()

    def untied_work(ext, started, ended):
        # the same agent's untied work that began around this call
        from datetime import timedelta
        eid = emp_by_ext.get(str(ext or '').strip())
        if not eid or not started:
            return None
        lo, hi = started - timedelta(minutes=5), (ended or started) + timedelta(minutes=20)
        best, gap = None, None
        for w in loose.get(eid, []):
            if int(w[0]) in used or not w[6] or not (lo <= w[6] <= hi):
                continue
            g = abs((w[6] - started).total_seconds())
            if gap is None or g < gap:
                best, gap = w, g
        if best is not None:
            used.add(int(best[0]))
        return best

    out = []
    for cid, ext, phone, started, ended, cnote, wid in sorted(
            calls, key=lambda r: r[3] or __import__('datetime').datetime.min):
        w = by_id.get(int(wid)) if wid else None
        w = w or by_call.get(int(cid)) or untied_work(ext, started, ended)
        digits = ''.join(ch for ch in str(phone or '') if ch.isdigit())[-10:]
        out.append({'cms_call_id': int(cid), 'extension': (ext or '').strip(), 'phone10': digits,
                    'started': started, 'ended': ended,
                    'notes': full_work_note(w[2] if w else None, w[3] if w else None, cnote),
                    'has_work': w is not None, 'work_ended': bool(w and w[4] is not None)})
    return out


def call_work_notes(cms_id=None, extension=None, phone=None, around=None):
    """The notes for one call as they stand in the CMS now, and whether the
    agent has finished the work (so the notes are final).

    Finds the call by its CMS id when we have it; otherwise by the agent's
    extension and the caller's number close to the time it ended ('around' is
    New York time, as the CMS stores it). Returns None if no such call."""
    from datetime import timedelta
    conn = _connect(); cu = conn.cursor()
    try:
        row = None
        if cms_id:
            cu.execute("""SELECT c.Id, c.Note, c.AccountWorkId, c.Ended FROM PhoneCallsLog c
                          WHERE c.Id = %s""", (int(cms_id),))
            row = cu.fetchone()
        if row is None and extension and around is not None:
            digits = ''.join(ch for ch in str(phone or '') if ch.isdigit())[-10:]
            q = """SELECT TOP 1 c.Id, c.Note, c.AccountWorkId, c.Ended FROM PhoneCallsLog c
                   WHERE c.Started >= %s AND c.Started <= %s
                     AND LTRIM(RTRIM(c.PickedUpBy)) = %s"""
            args = [around - timedelta(hours=3), around + timedelta(minutes=15), str(extension).strip()]
            if len(digits) >= 7:
                q += " AND c.Phone LIKE %s"
                args.append('%' + digits)
            q += " ORDER BY ABS(DATEDIFF(second, ISNULL(c.Ended, c.Started), %s))"
            args.append(around)
            cu.execute(q, tuple(args))
            row = cu.fetchone()
        if row is None:
            return None
        call_id, call_note, work_id, ended = row
        w = None
        if work_id:
            cu.execute('SELECT Id, Note, TaskDescription, EndTime FROM AccountWork WHERE Id = %s', (int(work_id),))
            w = cu.fetchone()
        if w is None:
            cu.execute('SELECT TOP 1 Id, Note, TaskDescription, EndTime FROM AccountWork '
                       'WHERE PhoneCallId = %s ORDER BY Id DESC', (int(call_id),))
            w = cu.fetchone()
        if w is None:
            # work started without the call attached (PhoneCallId 0): the same
            # agent's untied work that began around this call
            cu.execute("""SELECT TOP 1 w.Id, w.Note, w.TaskDescription, w.EndTime
                          FROM PhoneCallsLog c
                          JOIN Employee e ON LTRIM(RTRIM(e.Extension)) = LTRIM(RTRIM(c.PickedUpBy))
                          JOIN AccountWork w ON w.EmployeeId = e.Id AND ISNULL(w.PhoneCallId, 0) = 0
                           AND w.StartTime >= DATEADD(minute, -5, c.Started)
                           AND w.StartTime <= DATEADD(minute, 20, ISNULL(c.Ended, c.Started))
                          WHERE c.Id = %s
                          ORDER BY ABS(DATEDIFF(second, w.StartTime, c.Started))""", (int(call_id),))
            w = cu.fetchone()
        return {'cms_call_id': int(call_id),
                'notes': full_work_note(w[1] if w else None, w[2] if w else None, call_note),
                'has_work': w is not None,
                'work_ended': bool(w and w[3] is not None),
                'call_ended': _plain(ended)}
    finally:
        conn.close()


def finished_calls_for_qa(minutes=180, limit=100, min_seconds=20):
    """Answered calls with a recording, ready to be scored.

    Everything VoiceGuard needs is already here — the recording, who took it,
    the caller, the length, and the note the agent wrote — so there is no
    reason to wait to be told about a call we can already see. A push that
    sometimes fails is a worse source than a table that cannot.

    Skips very short calls: a nine-second call has nothing to score and would
    cost money to find that out.
    """
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT TOP %d
                    c.Id, c.Phone, c.Started, c.Ended, c.PickedUpTime, c.PickedUpBy,
                    c.RecordingFileUrl, c.DialStatus, c.IsOutbound, c.CalledExtension,
                    c.AccountWorkId, c.Note,
                    e.FirstName, e.LastName,
                    w.AccountId, w.Note, w.MinutesBilled,
                    a.FirstName, a.LastName,
                    DATEDIFF(second, c.Started, c.Ended), w.TaskDescription, w.EndTime
                  FROM PhoneCallsLog c
                  LEFT JOIN Employee e ON e.Extension = c.PickedUpBy
                  LEFT JOIN AccountWork w ON w.Id = c.AccountWorkId
                  LEFT JOIN Account a ON a.Id = w.AccountId
                  WHERE c.Ended IS NOT NULL
                    AND c.RecordingFileUrl IS NOT NULL AND c.RecordingFileUrl <> ''
                    AND c.PickedUpBy IS NOT NULL AND c.PickedUpBy <> ''
                    AND c.Started >= DATEADD(minute, -%d, GETDATE())
                    AND DATEDIFF(second, c.Started, c.Ended) >= %d
                  ORDER BY c.Ended DESC"""
               % (int(limit), int(minutes), int(min_seconds)))
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        seconds = int(r[19] or 0)
        agent = ('%s %s' % (r[12] or '', r[13] or '')).strip()
        status = (r[7] or '').strip().upper()
        out.append({
            'call_id': 'CMS-%d' % int(r[0]),
            'cms_call_id': int(r[0]),
            'agent_name': agent or ('ext ' + str(r[5])),
            'agent_extension': (r[5] or '').strip(),
            'caller_id': r[1],
            'customer_account_id': (str(int(r[14])) if r[14] else None),
            'account_name': ('%s %s' % (r[17] or '', r[18] or '')).strip() or None,
            'recording_url': r[6],
            'call_duration_seconds': seconds,
            'billed_minutes': int(r[16] or 0),
            # The long note and the short title live in two columns whose
            # names do not say which is which, and the CMS fills them
            # inconsistently. Rather than pick one and be wrong half the time,
            # take whichever actually holds the writing — that is what an agent
            # means by "the note" — and keep the other as the title.
            'call_notes': full_work_note(r[15], r[20], r[11]),
            'call_title': _shorter_note(r[15], r[20], r[11]),
            'work_ended': (r[14] is None) or (r[21] is not None),
            'outbound': bool(r[8]),
            'called': r[9],
            'ended': _plain(r[3]),
            # the phone system reports how the call ended; anything that is not
            # a normal answer is treated as a drop, which the scoring prompt
            # weighs differently
            'call_end_first': ('drop' if status not in ('ANSWER', 'ANSWERED') else 'customer'),
        })
    conn.close()
    return {'calls': out, 'minutes': minutes}


def _erlang_c_agents(calls_per_hour, avg_handle_seconds,
                     target_seconds=20, target_answered=0.80, max_agents=120):
    """How many agents a period needs.

    This is Erlang C, the standard call-centre staffing calculation. It exists
    because the obvious arithmetic is wrong: 30 calls an hour averaging 5
    minutes is 2.5 hours of talking, but 3 agents will NOT cover it. Calls do
    not arrive evenly — they bunch — so some callers wait while everyone is
    busy. Erlang C works out how many are needed for a given share of callers
    to be answered quickly.

    target_answered=0.80 with target_seconds=20 means "80% of callers answered
    within 20 seconds", the usual yardstick.
    """
    import math
    if calls_per_hour <= 0 or avg_handle_seconds <= 0:
        return 0
    # traffic intensity in erlangs: how many hours of talking arrive per hour
    intensity = (calls_per_hour * avg_handle_seconds) / 3600.0
    agents = max(1, int(math.floor(intensity)) + 1)
    while agents < max_agents:
        rho = intensity / agents
        if rho < 1:
            # the chance a caller finds every agent busy
            top = (intensity ** agents) / math.factorial(agents) * (1 / (1 - rho))
            bottom = sum((intensity ** k) / math.factorial(k) for k in range(agents))
            wait_probability = top / (bottom + top)
            # of those who wait, how many are still waiting after target_seconds
            still_waiting = math.exp(-(agents - intensity) * target_seconds / avg_handle_seconds)
            answered_in_time = 1 - (wait_probability * still_waiting)
            if answered_in_time >= target_answered:
                return agents
        agents += 1
    return agents


def clocker_check(weeks=4):
    """What is actually in EmployeeClocker.

    Rather than guessing at column names and shapes a third time, this reports
    the facts: how many rows are there, what the InOut values look like, and a
    few real examples.
    """
    conn = _connect(); cu = conn.cursor()
    out = {}
    try:
        cu.execute("""SELECT COUNT(*), MIN(Created), MAX(Created)
                      FROM EmployeeClocker""")
        r = cu.fetchone()
        out['total_rows'] = int(r[0] or 0)
        out['oldest'] = _plain(r[1])
        out['newest'] = _plain(r[2])
    except Exception as e:
        out['error_counting'] = str(e)[:200]

    try:
        cu.execute("""SELECT COUNT(*) FROM EmployeeClocker
                      WHERE Created >= DATEADD(week, -%d, GETDATE())""" % int(weeks))
        out['rows_in_window'] = int((cu.fetchone() or [0])[0] or 0)
    except Exception as e:
        out['error_window'] = str(e)[:200]

    try:
        cu.execute("""SELECT TOP 10 InOut, COUNT(*) FROM EmployeeClocker
                      GROUP BY InOut ORDER BY COUNT(*) DESC""")
        values = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            values.append({'value': repr(r[0]), 'rows': int(r[1] or 0)})
        out['inout_values'] = values
    except Exception as e:
        out['error_values'] = str(e)[:200]

    # InOut turned out to be almost entirely NULL, so it is not the marker.
    # Rather than guess at another column name, list every column and show
    # whole rows.
    columns = []
    try:
        cu.execute("""SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS
                      WHERE TABLE_NAME = 'EmployeeClocker'
                      ORDER BY ORDINAL_POSITION""")
        while True:
            r = cu.fetchone()
            if not r:
                break
            columns.append({'name': r[0], 'type': r[1]})
        out['columns'] = columns
    except Exception as e:
        out['error_columns'] = str(e)[:200]

    try:
        names = [c['name'] for c in columns] or ['EmployeeId', 'Created', 'InOut']
        cu.execute('SELECT TOP 8 %s FROM EmployeeClocker ORDER BY Created DESC'
                   % ', '.join('[%s]' % n for n in names))
        rows = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            rows.append({names[i]: (_plain(v) if hasattr(v, 'isoformat') else
                                    (repr(v) if v is not None else None))
                         for i, v in enumerate(r)})
        out['recent_full'] = rows
    except Exception as e:
        out['error_recent'] = str(e)[:200]

    # whichever column carries the status, show what values it holds
    for candidate in ('Status', 'ClockerStatus', 'EmployeeClockerStatus', 'Type', 'Action'):
        if not any(c['name'].lower() == candidate.lower() for c in columns):
            continue
        try:
            cu.execute('SELECT TOP 8 [%s], COUNT(*) FROM EmployeeClocker '
                       'GROUP BY [%s] ORDER BY COUNT(*) DESC' % (candidate, candidate))
            vals = []
            while True:
                r = cu.fetchone()
                if not r:
                    break
                vals.append({'value': repr(r[0]), 'rows': int(r[1] or 0)})
            out['values_' + candidate] = vals
        except Exception as e:
            out['error_' + candidate] = str(e)[:160]

    conn.close()
    return out


def staffing_picture(weeks=4, slot_minutes=30, target_seconds=20, target_answered=0.80):
    """Where you are short of agents and where you have too many.

    Demand comes from the calls themselves, supply from who was actually
    clocked in — not from who was scheduled, because the two differ and only
    one of them answered the phone.

    Averaged over several weeks so one unusual day does not drive a decision.
    """
    conn = _connect(); cu = conn.cursor()
    per = int(slot_minutes)

    # ── demand: how many calls arrived, and how long they took ──────────────
    cu.execute("""SELECT DATEPART(weekday, Started) AS dow,
                         DATEPART(hour, Started) * 60
                           + (DATEPART(minute, Started) / %d) * %d AS slot,
                         COUNT(*) AS calls,
                         AVG(CAST(DATEDIFF(second, Started, ISNULL(Ended, Started)) AS float)),
                         SUM(CASE WHEN ISNULL(IsMissed,0) = 1 THEN 1 ELSE 0 END),
                         COUNT(DISTINCT CAST(Started AS date))
                  FROM PhoneCallsLog
                  WHERE Started >= DATEADD(week, -%d, GETDATE())
                    AND ISNULL(IsOutbound, 0) = 0
                  GROUP BY DATEPART(weekday, Started),
                           DATEPART(hour, Started) * 60
                             + (DATEPART(minute, Started) / %d) * %d"""
               % (per, per, int(weeks), per, per))
    demand = {}
    while True:
        r = cu.fetchone()
        if not r:
            break
        dow, slot = int(r[0]), int(r[1])
        days = max(1, int(r[5] or 1))
        demand[(dow, slot)] = {
            'calls_per_day': (r[2] or 0) / float(days),
            'handle_seconds': float(r[3] or 0),
            'missed_per_day': (r[4] or 0) / float(days),
            'days_seen': days,
        }

    # ── supply: who was actually clocked in ─────────────────────────────────
    # A clocker row is an event, so an agent covers every slot between clocking
    # in and clocking out. Counting only the slot they clocked in would make it
    # look as if nobody was there.
    # EmployeeClocker stores EVENTS, not shifts: one row per clock-in and one
    # per clock-out, in Created with InOut saying which. My first attempt read
    # columns called InTime/OutTime, which do not exist — the query failed
    # silently and every hour looked completely unstaffed, which is why it
    # claimed 31 agents were needed at midnight.
    # ── supply: who was actually on the floor ───────────────────────────────
    # EmployeeClocker is a log of events. The column that matters is Status,
    # matching the enum in the CMS source: 1 = clocked in, 2 = on a break,
    # 0 = clocked out. (InOut looks like the obvious one but is NULL on
    # 318,000 of 376,000 rows — it is a dead column.)
    #
    # A break is not availability: someone with a five-minute break started is
    # not answering calls, so those minutes are taken back off.
    staffed = {}
    coverage_source = 'clocker'
    coverage_error = None
    clocker_rows = 0
    try:
        cu.execute("""SELECT EmployeeId, Created, Status, ISNULL(BreakMinutes, 0)
                      FROM EmployeeClocker
                      WHERE Created >= DATEADD(week, -%d, GETDATE())
                        AND Status IS NOT NULL
                      ORDER BY EmployeeId, Created""" % int(weeks))
        events = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            clocker_rows += 1
            events.append((int(r[0] or 0), r[1], int(r[2]), int(r[3] or 0)))

        shifts, breaks = [], []
        open_at, last_status = {}, {}
        for emp, when, status, break_mins in events:
            if not when:
                continue
            was = last_status.get(emp); last_status[emp] = status
            if status == 1:
                # already in? then this is coming back from a break or a
                # repeated press, not a second shift
                if emp not in open_at:
                    open_at[emp] = when
            elif status == 0:
                start_at = open_at.pop(emp, None)
                if start_at and when > start_at and (when - start_at).total_seconds() <= 20 * 3600:
                    shifts.append((start_at, when))
            elif status == 2 and break_mins > 0 and was != 2:
                # "break" pressed twice in a row is one break, not two
                breaks.append((when, break_mins))

        # anyone still clocked in right now is on the floor until now
        import datetime as _dt
        from datetime import timedelta as _timedelta
        now = _dt.datetime.now()
        for emp, start_at in open_at.items():
            if (now - start_at).total_seconds() <= 20 * 3600:
                shifts.append((start_at, now))

        seen_days = {}
        for start_at, end_at in shifts:
            dow = start_at.isoweekday() % 7 + 1        # match SQL Server's weekday
            seen_days.setdefault(dow, set()).add(start_at.date())
            a = (start_at.hour * 60 + start_at.minute) // per * per
            b = (end_at.hour * 60 + end_at.minute) // per * per
            if end_at.date() > start_at.date():
                b += 24 * 60                            # a shift running past midnight
            for slot in range(a, b + 1, per):
                # a shift running past midnight covers the NEXT day's early
                # hours, not this one's — putting 02:00 of a Tuesday onto
                # Monday made the night look unstaffed on both days
                day = dow if slot < 24 * 60 else (dow % 7) + 1
                key = (day, slot % (24 * 60))
                staffed[key] = staffed.get(key, 0) + 1
                if slot >= 24 * 60:
                    seen_days.setdefault(day, set()).add(
                        start_at.date() + _timedelta(days=1))

        # take the breaks back off
        for when, mins in breaks:
            dow = when.isoweekday() % 7 + 1
            a = (when.hour * 60 + when.minute) // per * per
            for slot in range(a, a + max(per, mins), per):
                key = (dow, slot % (24 * 60))
                if key in staffed:
                    staffed[key] = max(0, staffed[key] - 1)

        for key in list(staffed):
            days = max(1, len(seen_days.get(key[0], set())))
            staffed[key] = round(staffed[key] / float(days), 1)
        if not staffed:
            coverage_source = 'none'
            coverage_error = ('read %d clocker rows and built %d shifts from them'
                              % (clocker_rows, len(shifts)))
    except Exception as e:
        coverage_source = 'failed'
        coverage_error = str(e)[:300]
        print('[cms] clocker coverage: ' + str(e)[:200])

    conn.close()

    # ── put them together ───────────────────────────────────────────────────
    slots = []
    for dow in range(1, 8):
        for slot in range(0, 24 * 60, per):
            d = demand.get((dow, slot))
            have = round(staffed.get((dow, slot), 0), 1)
            if not d and have <= 0:
                continue
            calls_day = (d or {}).get('calls_per_day', 0)
            handle = (d or {}).get('handle_seconds', 0) or 240
            per_hour = calls_day * (60.0 / per)
            need = _erlang_c_agents(per_hour, handle, target_seconds, target_answered)
            slots.append({
                'day': dow, 'minute': slot,
                'time': '%02d:%02d' % (slot // 60, slot % 60),
                'calls_per_day': round(calls_day, 1),
                'handle_seconds': round(handle),
                'missed_per_day': round((d or {}).get('missed_per_day', 0), 1),
                'needed': need, 'staffed': have,
                'gap': round(have - need, 1),
            })
    return {'slots': slots, 'weeks': weeks, 'slot_minutes': per,
            'coverage_source': coverage_source,
            'coverage_error': coverage_error,
            'clocker_rows': clocker_rows,
            'coverage_warning': (None if coverage_source == 'clocker' else
                                 'No clock-in records could be read, so every hour looks '
                                 'unstaffed and the numbers below are meaningless.'),
            'target': '%d%% answered within %ds' % (target_answered * 100, target_seconds)}


_POOL_COL = {}


def pool_col():
    """The spare-pool table's number column. The CMS schema says SMSNumber;
    an earlier note said Number. Asked once, so a wrong guess cannot hide the
    whole pool again."""
    if 'c' in _POOL_COL:
        return _POOL_COL['c']
    col = 'SMSNumber'
    try:
        conn = _connect(); cu = conn.cursor()
        cu.execute("""SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
                      WHERE TABLE_NAME = 'SMSNumberTable'""")
        names = [r[0] for r in cu.fetchall()]
        conn.close()
        if 'SMSNumber' not in names and 'Number' in names:
            col = 'Number'
        _POOL_COL['c'] = col
    except Exception:
        pass
    return col


def sms_numbers_all(limit=400):
    """Every SMS number we hold, whether spare or given to a customer.

    A number lives in exactly one of two places — the spare pool, or on an
    account — so both are read and merged. Anything appearing in neither is not
    ours; anything in both is a fault worth seeing.
    """
    conn = _connect(); cu = conn.cursor()
    out = {'numbers': []}
    found = {}
    try:
        cu.execute("""SELECT TOP %d [%s], Created FROM SMSNumberTable
                      ORDER BY Created DESC""" % (int(limit), pool_col()))
        while True:
            r = cu.fetchone()
            if not r:
                break
            n = (r[0] or '').strip()
            found[n[-10:]] = {'number': n, 'where': 'spare pool',
                              'added': _plain(r[1]), 'account_id': None,
                              'customer': None, 'active': None, 'ends': None,
                              'messages_30d': 0}
    except Exception as e:
        out['pool_error'] = str(e)[:180]

    try:
        cu.execute("""SELECT TOP %d a.Id, a.FirstName, a.LastName, a.smsNumber,
                             ISNULL(a.smsActivate, 0), a.SMSDateEnd
                      FROM Account a
                      WHERE a.smsNumber IS NOT NULL AND a.smsNumber <> ''
                      ORDER BY a.Id DESC""" % int(limit))
        while True:
            r = cu.fetchone()
            if not r:
                break
            n = (r[3] or '').strip()
            key = n[-10:]
            entry = {'number': n,
                     'where': 'on an account',
                     'added': None,
                     'account_id': int(r[0]),
                     'customer': ('%s %s' % (r[1] or '', r[2] or '')).strip() or None,
                     'active': bool(r[4]),
                     'ends': str(r[5])[:10] if r[5] else None,
                     'messages_30d': 0}
            if key in found:
                # in the pool AND on an account — should never happen
                entry['where'] = 'BOTH — in the pool and on an account'
                entry['added'] = found[key]['added']
            found[key] = entry
    except Exception as e:
        out['account_error'] = str(e)[:180]

    # how busy each one has been, so a dead number is obvious
    try:
        keys = list(found.keys())
        if keys:
            marks = ', '.join(['%s'] * len(keys))
            cu.execute("""SELECT RIGHT(AccountSMSNumber, 10), COUNT(*)
                          FROM SMSLog
                          WHERE smsDate >= DATEADD(day, -30, GETDATE())
                            AND RIGHT(AccountSMSNumber, 10) IN (%s)
                          GROUP BY RIGHT(AccountSMSNumber, 10)""" % marks, tuple(keys))
            while True:
                r = cu.fetchone()
                if not r:
                    break
                if r[0] in found:
                    found[r[0]]['messages_30d'] = int(r[1] or 0)
    except Exception as e:
        out['message_count_error'] = str(e)[:180]

    conn.close()
    out['numbers'] = sorted(found.values(),
                            key=lambda x: (x['where'] != 'BOTH — in the pool and on an account',
                                           -(x['messages_30d'] or 0)))
    out['count'] = len(out['numbers'])
    out['spare'] = len([n for n in out['numbers'] if n['where'] == 'spare pool'])
    return out


def our_sms_numbers():
    """Numbers we can text from.

    Two kinds: spares sitting in the pool (SMSNumberTable), which belong to
    nobody, and numbers already assigned to a customer. An alert should go out
    from a SPARE — sending from a customer's number means their replies land in
    that customer's conversation, and the customer may recognise it.
    """
    conn = _connect(); cu = conn.cursor()
    out = {'spare': [], 'in_use_count': 0, 'in_use_sample': []}
    try:
        cu.execute("""SELECT TOP 25 [""" + pool_col() + """], Created FROM SMSNumberTable
                      ORDER BY Created DESC""")
        while True:
            r = cu.fetchone()
            if not r:
                break
            out['spare'].append({'number': (r[0] or '').strip(),
                                 'added': _plain(r[1])})
    except Exception as e:
        out['spare_error'] = str(e)[:180]

    try:
        cu.execute("""SELECT COUNT(DISTINCT smsNumber) FROM Account
                      WHERE smsNumber IS NOT NULL AND smsNumber <> ''
                        AND ISNULL(smsActivate, 0) = 1""")
        out['in_use_count'] = int((cu.fetchone() or [0])[0] or 0)
        cu.execute("""SELECT TOP 5 a.smsNumber, a.FirstName, a.LastName
                      FROM Account a
                      WHERE a.smsNumber IS NOT NULL AND a.smsNumber <> ''
                        AND ISNULL(a.smsActivate, 0) = 1
                      ORDER BY a.Id DESC""")
        while True:
            r = cu.fetchone()
            if not r:
                break
            out['in_use_sample'].append({
                'number': (r[0] or '').strip(),
                'customer': ('%s %s' % (r[1] or '', r[2] or '')).strip()})
    except Exception as e:
        out['in_use_error'] = str(e)[:180]
    conn.close()
    return out


def callback_compare(hours=48):
    """Counts the missed-call list under several readings of the same data.

    My list did not match the old CMS's, and rather than guess again this
    reports what each rule actually returns. The one that matches the old
    screen is the rule to keep.

    In particular MissedResolvedId: I read it as "the later call where they got
    through", so NULL means still owed a call. The CMS's own job filters the
    other way round, which would mean it holds something else entirely.
    """
    conn = _connect(); cu = conn.cursor()
    out = {'hours': hours}
    tests = {
        'my_rule': """(ISNULL(IsMissed,0)=1 OR ISNULL(RequestedCallBack,0)=1)
                      AND ISNULL(Resolved,0)=0 AND MissedResolvedId IS NULL""",
        'missed_only': "ISNULL(IsMissed,0)=1",
        'missed_unresolved_flag_only': "ISNULL(IsMissed,0)=1 AND ISNULL(Resolved,0)=0",
        'missed_with_resolved_id': "ISNULL(IsMissed,0)=1 AND MissedResolvedId IS NOT NULL",
        'missed_without_resolved_id': "ISNULL(IsMissed,0)=1 AND MissedResolvedId IS NULL",
        'requested_callback_only': "ISNULL(RequestedCallBack,0)=1",
        'cms_job_rule': """(ISNULL(IsMissed,0)=1 OR ISNULL(RequestedCallBack,0)=1)
                           AND MissedResolvedId IS NOT NULL""",
    }
    for name, condition in tests.items():
        try:
            cu.execute("""SELECT COUNT(*), COUNT(DISTINCT RIGHT(Phone, 10))
                          FROM PhoneCallsLog
                          WHERE %s AND ISNULL(IsOutbound,0)=0
                            AND Started >= DATEADD(hour, -%d, GETDATE())"""
                       % (condition, int(hours)))
            r = cu.fetchone()
            out[name] = {'calls': int(r[0] or 0), 'distinct_callers': int(r[1] or 0)}
        except Exception as e:
            out[name] = {'error': str(e)[:140]}

    # what MissedResolvedId actually holds, which decides everything above
    try:
        cu.execute("""SELECT TOP 6 Id, Phone, Started, MissedResolvedId,
                             ISNULL(IsMissed,0), ISNULL(Resolved,0),
                             ISNULL(RequestedCallBack,0)
                      FROM PhoneCallsLog
                      WHERE MissedResolvedId IS NOT NULL
                      ORDER BY Started DESC""")
        rows = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            rows.append({'call_id': int(r[0]), 'phone': r[1], 'started': _plain(r[2]),
                         'missed_resolved_id': r[3], 'is_missed': bool(r[4]),
                         'resolved': bool(r[5]), 'requested_callback': bool(r[6])})
        out['examples_with_a_resolved_id'] = rows
    except Exception as e:
        out['examples_error'] = str(e)[:160]
    conn.close()
    return out


def work_note_shape(limit=400):
    """Which of Note and TaskDescription actually holds the long text.

    Both columns exist and the CMS assigns them the same way we do, so the
    names alone do not settle it. What settles it is the data the old system
    has been writing for years: whichever column is typically long is the one
    users think of as "the note", and the short one is the title.
    """
    conn = _connect(); cu = conn.cursor()
    out = {}
    try:
        cu.execute("""SELECT
                        AVG(CAST(LEN(ISNULL(Note,'')) AS float)),
                        AVG(CAST(LEN(ISNULL(TaskDescription,'')) AS float)),
                        MAX(LEN(ISNULL(Note,''))),
                        MAX(LEN(ISNULL(TaskDescription,''))),
                        SUM(CASE WHEN LEN(ISNULL(Note,'')) > 0 THEN 1 ELSE 0 END),
                        SUM(CASE WHEN LEN(ISNULL(TaskDescription,'')) > 0 THEN 1 ELSE 0 END),
                        COUNT(*)
                      FROM (SELECT TOP %d Note, TaskDescription
                            FROM AccountWork
                            WHERE EndTime IS NOT NULL
                            ORDER BY Id DESC) t""" % int(limit))
        r = cu.fetchone()
        out = {'note_avg_length': round(float(r[0] or 0), 1),
               'task_avg_length': round(float(r[1] or 0), 1),
               'note_longest': int(r[2] or 0), 'task_longest': int(r[3] or 0),
               'rows_with_a_note': int(r[4] or 0),
               'rows_with_a_task': int(r[5] or 0),
               'rows_looked_at': int(r[6] or 0)}
        out['long_text_lives_in'] = ('Note' if out['note_avg_length'] >= out['task_avg_length']
                                     else 'TaskDescription')
    except Exception as e:
        out['error'] = str(e)[:200]

    try:
        cu.execute("""SELECT TOP 6 Id, Note, TaskDescription FROM AccountWork
                      WHERE EndTime IS NOT NULL
                        AND (LEN(ISNULL(Note,'')) > 0 OR LEN(ISNULL(TaskDescription,'')) > 0)
                      ORDER BY Id DESC""")
        rows = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            rows.append({'work_id': int(r[0]),
                         'Note': (r[1] or '')[:110],
                         'TaskDescription': (r[2] or '')[:110]})
        out['examples'] = rows
    except Exception as e:
        out['examples_error'] = str(e)[:160]
    conn.close()
    return out


_COMPANIES = {'at': 0, 'rows': None, 'map': None}


def companies_full():
    """Every business the phone system answers for (TableCompanies), with the
    numbers callers dial for each. Read every five minutes."""
    import time as _t
    if _COMPANIES['rows'] is not None and _t.time() - _COMPANIES['at'] < 300:
        return _COMPANIES['rows'], _COMPANIES['map']
    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute("""SELECT Id, Name, PhoneNumbers, CallerIdName,
                             ISNULL(isDisabled, 0), ISNULL(isBusiness, 0)
                      FROM TableCompanies ORDER BY Name""")
        rows, m = [], {}
        for cid, name, nums, cid_name, disabled, business in cu.fetchall():
            numbers = []
            # Numbers are typed in by hand: commas, semicolons, slashes, new
            # lines, "(929) 853-1558", "+1 929.853.1558"... Take each phone
            # number as a whole, so separators and formatting never glue two
            # numbers together or split one in half.
            text = str(nums or '')
            found = re.findall(r'(?:\+?1[\s\-.]?)?\(?\d{3}\)?[\s\-.]?\d{3}[\s\-.]?\d{4}', text)
            rest = re.sub(r'(?:\+?1[\s\-.]?)?\(?\d{3}\)?[\s\-.]?\d{3}[\s\-.]?\d{4}', ' ', text)
            found += re.findall(r'\d{7,}', rest)          # anything else long enough to be a number
            for tok in found:
                d = ''.join(ch for ch in tok if ch.isdigit())
                if len(d) >= 7:
                    numbers.append(d)
                    m.setdefault(d, int(cid))
                    if len(d) > 10:
                        m.setdefault(d[-10:], int(cid))
            rows.append({'id': int(cid), 'name': (name or '').strip(),
                         'caller_id_name': (cid_name or '').strip(),
                         'numbers': numbers, 'disabled': bool(disabled),
                         'business': bool(business)})
    finally:
        conn.close()
    _COMPANIES.update(at=_t.time(), rows=rows, map=m)
    return rows, m


def company_id_for(called, m):
    d = ''.join(ch for ch in str(called or '') if ch.isdigit())
    if not d:
        return None
    return m.get(d) or m.get(d[-10:]) or None


def is_manager_line(company):
    return 'manager' in (company.get('name') or '').lower()


def default_our_lines(rows):
    """Until someone chooses, ProClick's own lines: any business named
    ProClick or that shows "ProClick" as its caller ID."""
    def pc(x):
        x = (x or '').strip().lower().replace(' ', '')
        return x.startswith('proclick')
    return {r['id'] for r in rows if (pc(r['name']) or pc(r['caller_id_name'])) and not is_manager_line(r)}


_ENROLLED = {}


def employee_company_names(employee_id):
    """The businesses this person is enrolled to answer for in the CMS
    (EmployeeCompanyRelations) — how the old CMS knew whose lines were whose."""
    import time as _t
    hit = _ENROLLED.get(employee_id)
    if hit and _t.time() - hit[0] < 300:
        return hit[1]
    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute("""SELECT c.Name FROM EmployeeCompanyRelations r
                      JOIN TableCompanies c ON c.Id = r.CompanyId
                      WHERE r.EmployeeId = %s AND ISNULL(r.Enroled, 0) = 1""", (int(employee_id),))
        names = [str(x[0] or '').strip() for x in cu.fetchall()]
    finally:
        conn.close()
    _ENROLLED[employee_id] = (_t.time(), names)
    return names


def callback_list(hours=48, limit=100, scope='proclick', ours=None):
    """Who still needs calling back — only the business lines chosen as ours
    (ProClick's by default; a manager can tick others). The Manager line's
    missed calls go to managers only (scope 'manager' adds 'manager_calls').
    Every business line, with how many callers are waiting on it, comes back
    in 'lines' so a manager can see exactly what is and is not counted."""
    full = _callback_list_all(hours, max(limit * 4, 400), dedupe=False)
    if full.get('error'):
        return full
    try:
        rows, m = companies_full()
    except Exception as e:
        return {'calls': [], 'count': 0, 'error': 'Could not read the business list: ' + str(e)[:120]}
    by_id = {r['id']: r for r in rows}
    ours = set(ours) if ours is not None else default_our_lines(rows)
    mine, mgr = [], []
    seen = {'ours': set(), 'manager': set()}
    waiting = {}            # company id -> set of callers
    unknown = set()
    for c in full['calls']:
        cid = company_id_for(c.get('called'), m)
        comp = by_id.get(cid)
        c['company'] = comp['name'] if comp else None
        key = (c.get('phone') or '')[-10:]
        if comp is None:
            unknown.add(key)
            continue
        waiting.setdefault(cid, set()).add(key)
        g = 'manager' if is_manager_line(comp) else ('ours' if cid in ours else None)
        if g is None or key in seen[g]:
            continue
        seen[g].add(key)
        (mgr if g == 'manager' else mine).append(c)
    out = {'calls': mine[:limit], 'count': len(mine[:limit]), 'unknown_line': len(unknown)}
    if scope == 'manager':
        out['manager_calls'] = mgr[:limit]
        out['manager_count'] = len(mgr[:limit])
        out['lines'] = [{'id': r['id'], 'name': r['name'], 'caller_id_name': r['caller_id_name'],
                         'numbers': r['numbers'], 'disabled': r['disabled'],
                         'manager_line': is_manager_line(r), 'counted': r['id'] in ours,
                         'waiting': len(waiting.get(r['id'], ()))} for r in rows]
    return out


def _callback_list_all(hours=48, limit=100, dedupe=True):
    """Missed callers who still need calling back.

    Two ways a name leaves this list, matching the old CMS: the caller rings
    again and gets through, or somebody marks it done.

    Done in TWO steps. The obvious version joins Account to PhoneCallsLog on
    RIGHT(REPLACE(REPLACE(...))) of the phone number, which computes a string
    function on every account for every call — no index can serve that, and it
    took four seconds on the Live page. Now the calls are fetched first, then
    the accounts for those few numbers are looked up in one query.
    """
    conn = _connect(); cu = conn.cursor()
    out = {'calls': [], 'count': 0}
    try:
        cu.execute("""SELECT TOP %d c.Id, c.Phone, c.Started, c.DialStatus,
                             c.CalledExtension, c.CallersName, c.Note,
                             ISNULL(c.RequestedCallBack, 0),
                             DATEDIFF(minute, c.Started, GETDATE())
                      FROM PhoneCallsLog c
                      WHERE (ISNULL(c.IsMissed, 0) = 1
                             OR ISNULL(c.RequestedCallBack, 0) = 1)
                        AND ISNULL(c.Resolved, 0) = 0
                        AND c.MissedResolvedId IS NULL
                        AND ISNULL(c.IsOutbound, 0) = 0
                        AND c.Started >= DATEADD(hour, -%d, GETDATE())
                      ORDER BY c.Started DESC""" % (int(limit), int(hours)))
        seen = set()
        while True:
            r = cu.fetchone()
            if not r:
                break
            phone = (r[1] or '').strip()
            # one entry per caller — five missed calls from one number is one
            # person to ring back, not five
            key = phone[-10:] if len(phone) >= 10 else phone
            if dedupe and key in seen:
                continue
            seen.add(key)
            out['calls'].append({
                'call_id': int(r[0]), 'phone': phone, 'when': _plain(r[2]),
                'why': (r[3] or '').strip(), 'called': r[4],
                'caller_name': r[5], 'note': r[6],
                'requested_callback': bool(r[7]),
                'minutes_ago': int(r[8] or 0),
                'account_id': None, 'account_name': None, 'minutes_left': None,
            })
        out['count'] = len(out['calls'])

        # now the accounts, for just these numbers
        tails = [c_['phone'][-10:] for c_ in out['calls'] if len(c_['phone']) >= 10]
        if tails:
            marks = ', '.join(['%s'] * len(tails))
            cu.execute("""SELECT Id, FirstName, LastName, MinutesLeft,
                                 RIGHT(REPLACE(REPLACE(REPLACE(ISNULL(Phone,''),'-',''),' ',''),'(',''), 10) AS tail
                          FROM Account
                          WHERE RIGHT(REPLACE(REPLACE(REPLACE(ISNULL(Phone,''),'-',''),' ',''),'(',''), 10)
                                IN (%s)""" % marks, tuple(tails))
            by_tail = {}
            while True:
                r = cu.fetchone()
                if not r:
                    break
                by_tail[(r[4] or '').strip()] = {
                    'account_id': int(r[0]),
                    'account_name': ('%s %s' % (r[1] or '', r[2] or '')).strip() or None,
                    'minutes_left': (int(r[3]) if r[3] is not None else None)}
            missing = [t for t in tails if t not in by_tail]
            try:
                for t, a in _accounts_by_any_number(cu, missing).items():
                    by_tail[t] = {'account_id': a[0],
                                  'account_name': ('%s %s' % (a[1] or '', a[2] or '')).strip() or None,
                                  'minutes_left': a[3]}
            except Exception as e:
                print('[cms] second account lookup: ' + str(e)[:120])
            for call in out['calls']:
                found = by_tail.get(call['phone'][-10:])
                if found:
                    call.update(found)
    except Exception as e:
        out['error'] = str(e)[:200]
    conn.close()
    return out



def calls_since(since, limit=500):
    """Every call across every extension that changed since a moment in time.

    Built for AgentMonitor's poller. The condition is deliberately "started OR
    ended since X", not just "started since X": a call that began before the
    cursor and finished after it is the normal case at any cycle boundary, and
    matching only on Started would silently drop it — the caller would see the
    call appear and never see it end.

    Calls still in progress come back with ended = null, so a timeline can show
    them live and fill in the end on a later pass.
    """
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT TOP %d
                    c.Id, c.Phone, c.Started, c.PickedUpTime, c.Ended,
                    c.PickedUpBy, c.Agent, c.DialStatus, ISNULL(c.IsMissed, 0),
                    ISNULL(c.IsOutbound, 0), c.CalledExtension, c.RecordingFileUrl,
                    c.AstriskUniqId, c.Note,
                    e.FirstName, e.LastName, e.Id,
                    DATEDIFF(second, c.Started, c.Ended),
                    DATEDIFF(second, c.PickedUpTime, c.Ended)
                  FROM PhoneCallsLog c
                  LEFT JOIN Employee e ON e.Extension = c.PickedUpBy
                  WHERE c.Started >= %%s OR c.Ended >= %%s
                  ORDER BY COALESCE(c.Ended, c.Started), c.Id""" % int(limit),
               (since, since))
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        ext = (r[5] or '').strip() or None
        out.append({
            'call_id': int(r[0]), 'phone': r[1],
            'started': _plain(r[2]), 'answered': _plain(r[3]), 'ended': _plain(r[4]),
            'extension': ext,
            'agent_extension': ext or ((r[6] or '').strip() or None),
            'agent_name': ('%s %s' % (r[14] or '', r[15] or '')).strip() or None,
            'employee_id': (int(r[16]) if r[16] else None),
            'dial_status': (r[7] or '').strip() or None,
            'is_missed': bool(r[8]), 'is_outbound': bool(r[9]),
            'called_number': r[10], 'recording_file_url': r[11],
            'asterisk_uniq_id': r[12], 'note': r[13],
            'total_seconds': (int(r[17]) if r[17] is not None else None),
            'talk_seconds': (int(r[18]) if r[18] is not None else None),
            'in_progress': r[4] is None,
        })
    conn.close()
    return out


def presence_between(frm, to):
    """Who was logged in to the CMS, for AgentMonitor's Coverage page.

    Returns the raw events between frm and to from EmployeeClocker (Status
    0 out / 1 in / 2 on break) and NotDistrubStatus (DND start/end), plus each
    person's LAST event before frm, so someone who clocked in yesterday and is
    still on counts from the first minute. The lookback is two days: an In with
    nothing after it for longer than that is a forgotten session, not a shift.
    Times are the database's own clock; db_now and db_utc_now are returned so the
    caller can line them up with UTC.
    """
    conn = _connect(); cu = conn.cursor()
    out = {'employees': [], 'clocker': [], 'dnd': []}
    try:
        cu.execute("SELECT GETDATE(), GETUTCDATE()")
        r = cu.fetchone()
        out['db_now'] = _plain(r[0]); out['db_utc_now'] = _plain(r[1])

        cu.execute("""SELECT Id, Extension, FirstName, LastName, ISNULL(LeftFirm, 0)
                      FROM Employee WHERE Extension IS NOT NULL AND Extension <> ''""")
        for r in cu.fetchall():
            out['employees'].append({'employee_id': int(r[0]), 'extension': str(r[1]).strip(),
                                     'name': ('%s %s' % (r[2] or '', r[3] or '')).strip() or None,
                                     'left_firm': bool(r[4])})

        cu.execute("""SELECT c.EmployeeId, c.Created, c.Status
                      FROM EmployeeClocker c
                      JOIN (SELECT EmployeeId, MAX(Id) AS Id FROM EmployeeClocker
                            WHERE Created < %s AND Created >= DATEADD(day, -2, %s)
                            GROUP BY EmployeeId) l ON l.Id = c.Id""", (frm, frm))
        rows = cu.fetchall()
        cu.execute("""SELECT EmployeeId, Created, Status FROM EmployeeClocker
                      WHERE Created >= %s AND Created < %s ORDER BY Created, Id""", (frm, to))
        rows += cu.fetchall()
        for r in rows:
            if r[0] is None or r[1] is None:
                continue
            out['clocker'].append({'employee_id': int(r[0]), 'at': _plain(r[1]),
                                   'status': int(r[2]) if r[2] is not None else None})

        cu.execute("""SELECT n.EmployeeID, n.Created, n.Status
                      FROM NotDistrubStatus n
                      JOIN (SELECT EmployeeID, MAX(Id) AS Id FROM NotDistrubStatus
                            WHERE Created < %s AND Created >= DATEADD(day, -2, %s)
                            GROUP BY EmployeeID) l ON l.Id = n.Id""", (frm, frm))
        rows = cu.fetchall()
        cu.execute("""SELECT EmployeeID, Created, Status FROM NotDistrubStatus
                      WHERE Created >= %s AND Created < %s ORDER BY Created, Id""", (frm, to))
        rows += cu.fetchall()
        for r in rows:
            if r[0] is None or r[1] is None:
                continue
            st = str(r[2] or '').upper().strip()
            # same rule as _dnd_now: anything that is not an explicit end is on
            out['dnd'].append({'employee_id': int(r[0]), 'at': _plain(r[1]),
                               'on': bool(st) and not st.startswith('END')})
    finally:
        conn.close()
    return out


def call_search(phone=None, extension=None, days=90, limit=60):
    """Find old calls by the number that rang, or by who took them.

    Reads PhoneCallsLog rather than VoiceGuard's own table: that one holds only
    calls we scored, and somebody looking for "the call from that number last
    Tuesday" wants every call, scored or not.
    """
    conn = _connect(); cu = conn.cursor()
    where, params = [], []
    if phone:
        digits = ''.join(ch for ch in str(phone) if ch.isdigit())
        if len(digits) >= 6:
            where.append('RIGHT(c.Phone, %d) = %%s' % min(10, len(digits)))
            params.append(digits[-10:] if len(digits) >= 10 else digits)
        else:
            conn.close()
            return {'calls': [], 'note': 'Type at least six digits of the number.'}
    if extension:
        where.append('(c.PickedUpBy = %s OR c.Agent = %s)')
        params += [str(extension), str(extension)]
    if not where:
        conn.close()
        return {'calls': [], 'note': 'Give a number or an extension to search for.'}

    cu.execute("""SELECT TOP %d c.Id, c.Phone, c.Started, c.Ended, c.PickedUpBy,
                         c.DialStatus, c.RecordingFileUrl, c.IsOutbound,
                         c.CalledExtension, ISNULL(c.IsMissed, 0), c.Note,
                         e.FirstName, e.LastName,
                         DATEDIFF(second, c.Started, c.Ended),
                         w.AccountId, a.FirstName, a.LastName
                  FROM PhoneCallsLog c
                  LEFT JOIN Employee e ON e.Extension = c.PickedUpBy
                  LEFT JOIN AccountWork w ON w.Id = c.AccountWorkId
                  LEFT JOIN Account a ON a.Id = w.AccountId
                  WHERE %s AND c.Started >= DATEADD(day, -%d, GETDATE())
                  ORDER BY c.Started DESC"""
               % (int(limit), ' AND '.join(where), int(days)), tuple(params))
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        out.append({
            'call_id': int(r[0]), 'phone': r[1],
            'started': _plain(r[2]), 'ended': _plain(r[3]),
            'answered_by': (r[4] or '').strip() or None,
            'answered_by_name': ('%s %s' % (r[11] or '', r[12] or '')).strip() or None,
            'status': (r[5] or '').strip(), 'recording': r[6],
            'outbound': bool(r[7]), 'called': r[8], 'missed': bool(r[9]),
            'note': r[10], 'seconds': int(r[13] or 0),
            'account_id': (int(r[14]) if r[14] else None),
            'account_name': ('%s %s' % (r[15] or '', r[16] or '')).strip() or None,
        })
    conn.close()
    return {'calls': out, 'count': len(out), 'days': days}


def waiting_now():
    """Callers waiting for an agent right now.

    Only from the moment the phone system starts offering the caller to agents
    (its first queue report, a QueueInfo row) until someone picks up or the
    call ends — moving from one agent to the next still counts as waiting.
    The menu before that (greeting, choosing the account, etc.) is NOT counted
    (David, Nov 30: "not before"). The waiting time is measured from the first
    queue report, not from when the caller dialled.

    Safety net: a call open 4+ minutes with no queue report at all is counted
    anyway (flagged no_queue_word), so a missing report can never hide a caller.
    """
    conn = _connect(); cu = conn.cursor()
    out = {'waiting': [], 'count': 0, 'longest_seconds': 0, 'in_menu': 0}
    try:
        link = _queue_link_column(cu) or 'CallLogId'
        cu.execute("""SELECT c.Id, c.Phone, c.Started, c.CalledExtension, c.CallersName,
                             DATEDIFF(second, c.Started, GETDATE()), c.AstriskUniqId, c.DialStatus,
                             q.FirstQueued, DATEDIFF(second, q.FirstQueued, GETDATE())
                      FROM PhoneCallsLog c
                      OUTER APPLY (SELECT MIN(qi.Created) AS FirstQueued FROM QueueInfo qi
                                   WHERE qi.[%s] = c.Id) q
                      WHERE c.Ended IS NULL
                        AND c.PickedUpTime IS NULL
                        AND ISNULL(c.IsOutbound, 0) = 0
                        AND c.Started >= DATEADD(minute, -30, GETDATE())
                      ORDER BY c.Started""" % link)
        while True:
            r = cu.fetchone()
            if not r:
                break
            total = int(r[5] or 0)
            # a call still open after half an hour is almost certainly a row
            # nobody closed, not somebody genuinely holding
            if total > 1800:
                continue
            queued = r[8] is not None or (r[7] or '').strip().upper() == 'QUEUE'
            if not queued and total < 240:
                out['in_menu'] += 1
                continue
            secs = max(0, int(r[9])) if r[8] is not None else total
            out['waiting'].append({
                'call_id': int(r[0]), 'phone': r[1], 'started': _plain(r[2]),
                'queued_at': _plain(r[8]) if r[8] is not None else None,
                'called': r[3], 'caller_name': r[4], 'seconds': secs,
                'total_seconds': total, 'no_queue_word': not queued,
                'uniq': (str(r[6]).strip() if r[6] else None),
                'status': ((r[7] or '').strip() or None)})
        out['count'] = len(out['waiting'])
        out['longest_seconds'] = max([w['seconds'] for w in out['waiting']] or [0])
    except Exception as e:
        out['error'] = str(e)[:180]
    conn.close()
    return out


def queue_kinds(hours=24):
    """What the queue log actually records, so "express" can be identified
    rather than guessed at.

    The CMS source has no notion of an express queue, so if one exists it is
    either an Asterisk dialplan thing or something written into QueueInfo.Info.
    This reports the real values.
    """
    conn = _connect(); cu = conn.cursor()
    out = {}
    try:
        cu.execute("""SELECT TOP 25 Info, COUNT(*) FROM QueueInfo
                      WHERE Created >= DATEADD(hour, -%d, GETDATE())
                      GROUP BY Info ORDER BY COUNT(*) DESC""" % int(hours))
        rows = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            rows.append({'info': (r[0] or '')[:70], 'rows': int(r[1] or 0)})
        out['info_values'] = rows
    except Exception as e:
        out['info_error'] = str(e)[:180]

    try:
        cu.execute("""SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS
                      WHERE TABLE_NAME = 'QueueInfo' ORDER BY ORDINAL_POSITION""")
        cols = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            cols.append({'name': r[0], 'type': r[1]})
        out['columns'] = cols
    except Exception as e:
        out['columns_error'] = str(e)[:180]

    # the numbers customers dial — an express line would be one of these
    try:
        cu.execute("""SELECT TOP 15 CalledExtension, COUNT(*) FROM PhoneCallsLog
                      WHERE Started >= DATEADD(hour, -%d, GETDATE())
                        AND ISNULL(IsOutbound, 0) = 0
                      GROUP BY CalledExtension ORDER BY COUNT(*) DESC""" % int(hours))
        dialled = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            dialled.append({'number': r[0], 'calls': int(r[1] or 0)})
        out['numbers_dialled'] = dialled
    except Exception as e:
        out['dialled_error'] = str(e)[:180]
    conn.close()
    return out


def employee_context(employee_id, account_id=None):
    """What this person is doing right now — are they on shift, and are they
    working on that account?

    Both questions matter for judging whether looking at a customer's stored
    login is normal. Someone on a call with that customer needs their login;
    someone at home on a Sunday does not.
    """
    out = {'on_shift': False, 'clocker_status': None, 'on_break': False,
           'working_on_account': False, 'open_work_account_id': None,
           'exclude_security': False}
    if not employee_id:
        return out
    conn = _connect(); cu = conn.cursor()

    # The CMS has an ExcludeSecurity flag on Employee and honours it before
    # raising any of these alerts. Ignoring it would lock out the very people
    # who legitimately look at accounts they are not working on — a manager
    # helping with a problem — and the first thing that happens then is that
    # somebody turns the whole feature off.
    try:
        cu.execute('SELECT ISNULL(ExcludeSecurity, 0) FROM Employee WHERE Id = %s',
                   (int(employee_id),))
        r = cu.fetchone()
        out['exclude_security'] = bool(r[0]) if r else False
    except Exception as e:
        print('[cms] exclude-security check: ' + str(e)[:120])
    try:
        # the newest clock event decides: 1 in, 2 on break, 0 out
        cu.execute("""SELECT TOP 1 Status, Created FROM EmployeeClocker
                      WHERE EmployeeId = %s AND Status IS NOT NULL
                        AND Created >= DATEADD(hour, -20, GETDATE())
                      ORDER BY Created DESC""", (int(employee_id),))
        r = cu.fetchone()
        if r:
            status = int(r[0])
            out['clocker_status'] = status
            out['on_shift'] = status in (1, 2)
            out['on_break'] = status == 2
            out['clocked_since'] = _plain(r[1])
    except Exception as e:
        print('[cms] shift check: ' + str(e)[:120])

    try:
        cu.execute("""SELECT TOP 1 Id, AccountId FROM AccountWork
                      WHERE EmployeeId = %s AND EndTime IS NULL
                      ORDER BY StartTime DESC""", (int(employee_id),))
        w = cu.fetchone()
        if w:
            out['open_work_account_id'] = int(w[1] or 0)
            if account_id is not None:
                out['working_on_account'] = int(w[1] or 0) == int(account_id)
    except Exception as e:
        print('[cms] open work check: ' + str(e)[:120])
    conn.close()
    return out


_QUEUE_LINK = {'name': None, 'checked': False}


def _queue_link_column(cu):
    """Which column in QueueInfo points at a call.

    Looked up from the schema rather than assumed. Checked once per process —
    a wrong guess here was writing an error line to the log on every poll,
    several times a second, which buries everything worth reading.
    """
    if _QUEUE_LINK['checked']:
        return _QUEUE_LINK['name']
    _QUEUE_LINK['checked'] = True
    try:
        cu.execute("""SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
                      WHERE TABLE_NAME = 'QueueInfo'""")
        names = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            names.append(r[0])
        for wanted in ('CallLogId', 'PhoneCallLogId', 'PhoneCallsLogId', 'CallId', 'CallID',
                       'PhoneCallId', 'LogId'):
            for actual in names:
                if actual.lower() == wanted.lower():
                    _QUEUE_LINK['name'] = actual
                    print('[cms] QueueInfo links to calls through %s' % actual)
                    return actual
        print('[cms] QueueInfo has no column linking to a call; columns are: %s'
              % ', '.join(names[:12]))
    except Exception as e:
        print('[cms] could not read QueueInfo columns: ' + str(e)[:140])
    return None


def call_flow(minutes=180, limit=40, phone=None, ext=None, kind=None, name=None):
    """Calls as they happen — who called, where it rang, who took it.

    The card-per-call view: a call arrives, walks the floor trying one
    extension then the next, and someone answers or nobody does. The queue log
    is what makes the walk visible, and it is the part the old CMS could not
    show.
    """
    conn = _connect(); cu = conn.cursor()
    # Searching, like the old CMS's filter box: one agent's calls, one phone
    # number, answered / missed / outbound only, or a caller or agent by name.
    # The date limit stays on every search so the database can use its index.
    where = ['c.Started >= DATEADD(minute, -%d, GETDATE())' % int(minutes)]
    args = []
    digs = ''.join(ch for ch in str(phone or '') if ch.isdigit())
    if len(digs) >= 4:
        where.append('c.Phone LIKE %s'); args.append('%' + digs[-10:] + '%')
    ext = ''.join(ch for ch in str(ext or '') if ch.isdigit())[:6]
    if ext:
        where.append('(c.PickedUpBy = %s OR c.Agent = %s OR c.SpecificExten = %s)'); args += [ext, ext, ext]
    if kind == 'answered':
        where.append("ISNULL(c.IsOutbound, 0) = 0 AND ISNULL(c.PickedUpBy, '') <> ''")
    elif kind == 'missed':
        where.append('ISNULL(c.IsMissed, 0) = 1')
    elif kind == 'outbound':
        where.append('ISNULL(c.IsOutbound, 0) = 1')
    name = (name or '').strip()
    if name:
        names_now = _extension_names(cu)
        low = name.lower()
        exts = [e for e, n in names_now.items() if e and low in (n or '').lower()][:40]
        cond = ['c.CallersName LIKE %s']; args.append('%' + name[:40] + '%')
        if exts:
            marks = ', '.join(['%s'] * len(exts))
            cond.append('c.PickedUpBy IN (%s)' % marks); args += exts
            cond.append('c.Agent IN (%s)' % marks); args += exts
        where.append('(' + ' OR '.join(cond) + ')')
    cu.execute("""SELECT TOP %d c.Id, c.Phone, c.CallersName, c.Started, c.Ended,
                         c.PickedUpTime, c.PickedUpBy, c.Agent, c.DialStatus,
                         c.IsOutbound, c.CalledExtension, c.RecordingFileUrl,
                         ISNULL(c.IsMissed, 0), c.AstriskUniqId, c.Note, c.MissedResolvedId
                  FROM PhoneCallsLog c
                  WHERE """ % int(limit) + ' AND '.join(where) + """
                  ORDER BY c.Started DESC""", tuple(args) if args else None)
    calls, ids = [], []
    while True:
        r = cu.fetchone()
        if not r:
            break
        cid = int(r[0])
        ids.append(cid)
        started, ended, picked = r[3], r[4], r[5]
        secs = None
        if started and ended:
            try:
                secs = int((ended - started).total_seconds())
            except Exception:
                pass
        calls.append({
            'call_id': cid, 'phone': r[1], 'caller_name': r[2],
            'started': _plain(started), 'ended': _plain(ended),
            'picked_up': _plain(picked), 'answered_by': (r[6] or '').strip() or None,
            'agent': (r[7] or '').strip() or None,
            'status': (r[8] or '').strip(), 'outbound': bool(r[9]),
            'called': r[10], 'recording': r[11], 'missed': bool(r[12]),
            'uniq': r[13], 'note': r[14], 'resolved_id': int(r[15] or 0) or None,
            'seconds': secs, 'live': ended is None,
            'tried': [],
        })

    # Who it rang on the way. I guessed the column name as PhoneCallLogId and
    # it does not exist — that error was logged on every single poll. The name
    # is now looked up once from the schema, and if there is no such column the
    # trail is simply left empty rather than failing loudly for ever.
    link = _queue_link_column(cu)
    if ids and link:
        try:
            marks = ', '.join(['%s'] * len(ids[:100]))
            cu.execute("""SELECT [%s], Info, Created
                          FROM QueueInfo
                          WHERE [%s] IN (%s)
                          ORDER BY Id""" % (link, link, marks), tuple(ids[:100]))
            by_call = {}
            while True:
                q = cu.fetchone()
                if not q:
                    break
                by_call.setdefault(int(q[0]), []).append(
                    {'info': (q[1] or '').strip(), 'when': _plain(q[2])})
            for call in calls:
                for line in by_call.get(call['call_id'], []):
                    text = line['info']
                    low = text.lower()
                    ext = ''.join(ch for ch in text if ch.isdigit())[:6]
                    if low.startswith('calling'):
                        call['tried'].append({'extension': ext, 'result': 'rang',
                                              'when': line['when']})
                    elif 'did not answer' in low or 'noanswer' in low:
                        for t in call['tried']:
                            if t['extension'] == ext and t['result'] == 'rang':
                                t['result'] = 'no answer'
                    elif low.startswith('start queue') or low.startswith('reload'):
                        call['queue_note'] = text[:120]
        except Exception as e:
            print('[cms] queue history: ' + str(e)[:120])

    # Missed calls: was the caller reached afterwards, and by whom? Like the
    # old CMS's "picked by 141 at 1:00pm" (Rowena, Nov 22). First the call the
    # CMS itself linked (MissedResolvedId); failing that, a later call with the
    # same number that someone answered or that an agent made and the customer
    # picked up.
    missed = [c for c in calls if c['missed'] and not c['live']]
    if missed:
        try:
            linked = sorted({c['resolved_id'] for c in missed if c['resolved_id']})[:100]
            later = {}
            if linked:
                marks = ', '.join(['%s'] * len(linked))
                cu.execute("""SELECT Id, Started, PickedUpTime, PickedUpBy, Agent, ISNULL(IsOutbound, 0)
                              FROM PhoneCallsLog WHERE Id IN (%s)""" % marks, tuple(linked))
                for rid, st, pt, pb, ag, ob in cu.fetchall():
                    later[int(rid)] = (st, pt, (pb or '').strip(), (ag or '').strip(), bool(ob))
            phones = {}
            for c in missed:
                d = ''.join(ch for ch in str(c['phone'] or '') if ch.isdigit())[-10:]
                if len(d) == 10 and not (c['resolved_id'] and c['resolved_id'] in later):
                    phones.setdefault(d, []).append(c)
            follow = {}
            if phones:
                keys = list(phones)[:150]
                marks = ', '.join(['%s'] * len(keys))
                cu.execute("""SELECT RIGHT(Phone, 10), Id, Started, PickedUpTime, PickedUpBy, Agent,
                                     ISNULL(IsOutbound, 0)
                              FROM PhoneCallsLog
                              WHERE Started >= DATEADD(minute, -%d, GETDATE())
                                AND RIGHT(Phone, 10) IN (%s)
                                AND (ISNULL(PickedUpBy, '') <> ''
                                     OR (ISNULL(IsOutbound, 0) = 1 AND DialStatus LIKE %%s))
                              ORDER BY Started""" % (int(minutes) + 2880, marks), tuple(keys) + ('ANSWER%',))
                for d, rid, st, pt, pb, ag, ob in cu.fetchall():
                    follow.setdefault(str(d), []).append((st, pt, (pb or '').strip(), (ag or '').strip(), bool(ob)))
            for c in missed:
                hit = later.get(c['resolved_id']) if c['resolved_id'] else None
                if not hit:
                    d = ''.join(ch for ch in str(c['phone'] or '') if ch.isdigit())[-10:]
                    try:
                        import datetime as _dt
                        mine = _dt.datetime.fromisoformat(str(c["started"])[:19])
                    except Exception:
                        mine = None
                    for f in follow.get(d, []):
                        if mine and f[0] and f[0] > mine:
                            hit = f
                            break
                if hit:
                    st, pt, pb, ag, ob = hit
                    who = pb or ag
                    c['reached'] = {'by': who or None, 'at': _plain(pt or st), 'outbound': ob}
        except Exception as e:
            print('[cms] missed-call follow-up: ' + str(e)[:120])

    # Extension to name. Read once and kept for ten minutes: this refreshes
    # every couple of seconds for every person watching, and 260 employees do
    # not change between one refresh and the next.
    names = _extension_names(cu)

    for call in calls:
        call['answered_by_name'] = names.get(call['answered_by'] or '')
        call['agent_name'] = names.get(call['agent'] or '')
        if call.get('reached') and call['reached'].get('by'):
            call['reached']['name'] = names.get(call['reached']['by'])
        for t in call['tried']:
            t['name'] = names.get(t['extension'])

    conn.close()
    return {'calls': calls, 'minutes': minutes}


def missed_calls(hours=48, include_resolved=False, limit=200):
    """Calls nobody answered, newest first.

    A missed call is 'resolved' once the same person gets through afterwards.
    What matters operationally is the unresolved ones: somebody rang, nobody
    picked up, and nobody has spoken to them since.

    Written in two steps on purpose. Joining accounts to calls on the phone
    number means comparing RIGHT(REPLACE(...)) on both sides, which no index
    can help with — on two million calls that is a full scan, and it was slow
    enough to hold a worker until it timed out. So: take the calls first, which
    the date index makes fast, then look up the handful of numbers that came
    back.
    """
    conn = _connect()
    cu = conn.cursor()
    where = """(ISNULL(c.IsMissed,0) = 1 OR c.DialStatus = 'AFTER HOURS')
               AND c.Started >= DATEADD(hour, -%d, GETDATE())""" % int(hours)
    if not include_resolved:
        where += ' AND ISNULL(c.MissedResolvedId, 0) = 0'

    cu.execute("""SELECT TOP %d c.Id, c.Phone, c.CallersName, c.Started, c.DialStatus,
                         c.CalledExtension, c.MissedResolvedId, c.RequestedCallBack,
                         c.SpecificExten, c.AstriskUniqId
                  FROM PhoneCallsLog c WHERE %s
                  ORDER BY c.Started DESC""" % (int(limit), where))
    n = lambda v: int(v or 0)
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        out.append({'call_id': n(r[0]), 'phone': r[1], 'caller_name': r[2],
                    'when': _plain(r[3]), 'status': r[4], 'called': r[5],
                    'resolved_by': n(r[6]) or None,
                    'requested_callback': bool(r[7]), 'asked_for': r[8],
                    'uniq': str(r[9] or ''),
                    'account_id': None, 'account': None, 'minutes_left': 0})

    last10 = {}
    for row in out:
        d = ''.join(ch for ch in str(row['phone'] or '') if ch.isdigit())
        if len(d) >= 10:
            last10.setdefault(d[-10:], []).append(row)
    if last10:
        keys = list(last10.keys())[:200]
        marks = ', '.join(['%s'] * len(keys))
        try:
            cu.execute("""SELECT Id, FirstName, LastName, ISNULL(MinutesLeft,0),
                                 RIGHT(REPLACE(REPLACE(ISNULL(Phone,''),'-',''),' ',''), 10)
                          FROM Account
                          WHERE ISNULL(Deleted,0) = 0
                            AND RIGHT(REPLACE(REPLACE(ISNULL(Phone,''),'-',''),' ',''), 10)
                                IN (%s)""" % marks, tuple(keys))
            while True:
                a = cu.fetchone()
                if not a:
                    break
                for row in last10.get(a[4], []):
                    row['account_id'] = int(a[0])
                    row['account'] = ('%s %s' % (a[1] or '', a[2] or '')).strip()
                    row['minutes_left'] = int(a[3] or 0)
            missing = [k for k in keys if all(r_['account_id'] is None for r_ in last10[k])]
            for t, a in _accounts_by_any_number(cu, missing).items():
                for row in last10.get(t, []):
                    row['account_id'] = a[0]
                    row['account'] = ('%s %s' % (a[1] or '', a[2] or '')).strip()
                    row['minutes_left'] = a[3]
        except Exception as e:
            print('[cms] missed-call account lookup: ' + str(e)[:120])

    cu.execute("""SELECT COUNT(*),
                         SUM(CASE WHEN ISNULL(IsMissed,0) = 1 THEN 1 ELSE 0 END),
                         SUM(CASE WHEN ISNULL(IsMissed,0) = 1
                                   AND ISNULL(MissedResolvedId,0) = 0 THEN 1 ELSE 0 END)
                  FROM PhoneCallsLog
                  WHERE Started >= DATEADD(hour, -%d, GETDATE())
                    AND ISNULL(IsOutbound, 0) = 0""" % int(hours))
    t = cu.fetchone() or (0, 0, 0)
    conn.close()
    total, missed, unresolved = n(t[0]), n(t[1]), n(t[2])
    return {'calls': out, 'hours': hours,
            'total_inbound': total, 'missed': missed, 'unresolved': unresolved,
            'missed_rate': (round(missed / total * 100, 1) if total else 0)}


def missed_by_hour(days=7):
    """Which hours of the day calls go unanswered — the pattern says why."""
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT DATEPART(hour, Started), COUNT(*),
                         SUM(CASE WHEN ISNULL(IsMissed,0) = 1 THEN 1 ELSE 0 END)
                  FROM PhoneCallsLog
                  WHERE Started >= DATEADD(day, -%d, GETDATE())
                    AND ISNULL(IsOutbound,0) = 0
                  GROUP BY DATEPART(hour, Started)
                  ORDER BY DATEPART(hour, Started)""" % int(days))
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        total, missed = int(r[1] or 0), int(r[2] or 0)
        out.append({'hour': int(r[0] or 0), 'calls': total, 'missed': missed,
                    'rate': round(missed / total * 100, 1) if total else 0})
    conn.close()
    return {'by_hour': out, 'days': days}


def recent_texts(minutes=180, limit=30):
    """The last messages in and out across every account.

    For checking that incoming texts are arriving at all. Deliberately
    unfiltered — it shows the layout files and messages with no account
    attached too, because those are exactly the cases that look like a message
    never arriving when in fact it landed somewhere unexpected.
    """
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT TOP %d s.Id, s.AccountId, s.AccountSMSNumber, s.ContactNumber,
                         s.smsDate, s.InOut, s.message, s.MediaURL,
                         ISNULL(s.smsNotRead, 0),
                         a.FirstName, a.LastName
                  FROM SMSLog s LEFT JOIN Account a ON a.Id = s.AccountId
                  WHERE s.smsDate >= DATEADD(minute, -%d, GETDATE())
                  ORDER BY s.smsDate DESC""" % (int(limit), int(minutes)))
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        media = r[7]
        out.append({'id': int(r[0]), 'account_id': (int(r[1]) if r[1] else None),
                    'our_number': r[2], 'their_number': r[3],
                    'when': _plain(r[4]), 'direction': r[5],
                    'message': (r[6] or '')[:120], 'media': media,
                    'unread': bool(r[8]),
                    'account': (('%s %s' % (r[9] or '', r[10] or '')).strip() or None),
                    'is_layout_file': bool(media and str(media).lower().split('?')[0]
                                           .endswith(('.smil', '.xml')))})
    conn.close()
    return {'messages': out, 'minutes': minutes,
            'incoming': len([m for m in out if m['direction'] == 'In']),
            'unattached': len([m for m in out if not m['account_id']])}


def unread_texts(hours=72, limit=60):
    """Customers who texted and have not been answered.

    One query rather than one per conversation. The earlier version ran two
    extra lookups for each of forty conversations — eighty round trips for a
    single page, which is what made it slow enough to time out.
    """
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT TOP %d s.AccountId, MAX(s.smsDate), COUNT(*),
                         MAX(a.FirstName), MAX(a.LastName), MAX(a.Phone),
                         MAX(a.smsNumber),
                         (SELECT MAX(o.smsDate) FROM SMSLog o
                          WHERE o.AccountId = s.AccountId AND o.InOut <> 'In')
                  FROM SMSLog s
                  LEFT JOIN Account a ON a.Id = s.AccountId
                  WHERE s.InOut = 'In' AND ISNULL(s.smsNotRead, 0) = 1
                    AND s.smsDate >= DATEADD(hour, -%d, GETDATE())
                  GROUP BY s.AccountId
                  ORDER BY MAX(s.smsDate) DESC""" % (int(limit), int(hours)))
    rows = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        newest = r[1]
        replied = r[7]
        rows.append({'account_id': int(r[0] or 0), 'newest': _plain(newest),
                     'unread': int(r[2] or 0),
                     'account': ('%s %s' % (r[3] or '', r[4] or '')).strip() or '(unknown)',
                     'phone': r[5], 'our_number': r[6],
                     'last_reply': _plain(replied),
                     'answered_since': bool(replied and newest and replied > newest)})
    conn.close()
    waiting = [r for r in rows if not r['answered_since']]
    return {'conversations': waiting, 'all': rows,
            'unread_messages': sum(r['unread'] for r in rows),
            'waiting': len(waiting), 'hours': hours}


def find_account_by_phone(phone):
    """Who is calling — kept in the CMS's three groups, not flattened into one.

    Primary is an account whose main number this is: a confident match. Others
    matched on a mobile, home or other number. Associated are accounts this
    number has been linked to before. The CMS shows them separately so the
    agent can judge, and collapsing them would present a weak match as a
    certain one.
    """
    digits = ''.join(ch for ch in str(phone or '') if ch.isdigit())
    if len(digits) < 7:
        return {'phone': phone, 'primary': None, 'others': [], 'associated': []}
    last10 = digits[-10:]
    conn = _connect()

    def rows(sql, prm):
        cu = conn.cursor()
        cu.execute(sql, prm)
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append({'id': int(r[0]),
                        'name': ('%s %s' % (r[1] or '', r[2] or '')).strip() or '(no name)',
                        'phone': r[3], 'minutes_left': int(r[4] or 0),
                        'business': bool(r[5]) if len(r) > 5 else False})
        return out

    CLEAN = "REPLACE(REPLACE(REPLACE(REPLACE(ISNULL(%s,''),'-',''),' ',''),'(',''),')','')"
    base = """SELECT TOP 10 a.Id, a.FirstName, a.LastName, a.Phone,
                     ISNULL(a.MinutesLeft,0), a.isBusiness
              FROM Account a WHERE ISNULL(a.Deleted,0) = 0 AND """

    # each number in a field is matched on its own — a field can hold two
    # numbers ("7188510041 | 3475781941") and the caller may be on the first
    pat = '%' + last10 + '[^0-9]%'
    primary = rows(base + "%s + '|' LIKE %%s" % (CLEAN % 'a.Phone'), (pat,))
    others = rows(base + "(%s + '|' LIKE %%s OR %s + '|' LIKE %%s OR %s + '|' LIKE %%s)"
                  % (CLEAN % 'a.Mobile', CLEAN % 'a.HomePhone', CLEAN % 'a.OtherPhone'),
                  (pat, pat, pat))
    associated = []
    try:
        associated = rows("""SELECT TOP 10 a.Id, a.FirstName, a.LastName, a.Phone,
                                    ISNULL(a.MinutesLeft,0), a.isBusiness
                             FROM AccountAssociatedPhoneNumber p
                             JOIN Account a ON a.Id = p.AccountId
                             WHERE %s + '|' LIKE %%s""" % (CLEAN % 'p.Phone'),
                          (pat,))
    except Exception:
        pass

    seen = {a['id'] for a in primary}
    others = [a for a in others if a['id'] not in seen]
    seen |= {a['id'] for a in others}
    associated = [a for a in associated if a['id'] not in seen]

    conn.close()
    return {'phone': phone, 'last10': last10,
            'primary': (primary[0] if primary else None),
            'others': others, 'associated': associated,
            'any': bool(primary or others or associated)}


def minutes_left(account_ids):
    """The minutes on these accounts right now: {account id: minutes}. By key, so it is quick."""
    ids = sorted({int(i) for i in account_ids})[:40]
    if not ids:
        return {}
    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute('SELECT Id, ISNULL(MinutesLeft,0) FROM Account WHERE Id IN (%s)' % ','.join(str(i) for i in ids))
        return {int(r[0]): int(r[1] or 0) for r in cu.fetchall()}
    finally:
        conn.close()


def active_call_for_extension(extension):
    """The call this agent is on right now, if any.

    Matches their extension as the ringing agent, the person who picked up, or
    a transfer target — the same three ways the CMS looks.
    """
    ext = str(extension or '').strip()
    if not ext:
        return None
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT TOP 1 c.Id, c.Phone, c.Started, c.PickedUpTime, c.Ended,
                         c.IsOutbound, c.DialStatus, c.CalledExtension
                  FROM PhoneCallsLog c
                  WHERE (c.Agent = %s OR c.PickedUpBy = %s)
                    AND c.Started >= DATEADD(hour, -4, GETDATE())
                  ORDER BY c.Id DESC""", (ext, ext))
    r = cu.fetchone()
    conn.close()
    if not r:
        return None
    return {'call_id': int(r[0]), 'phone': r[1], 'started': _plain(r[2]),
            'picked_up': _plain(r[3]), 'ended': _plain(r[4]),
            'outbound': bool(r[5]), 'status': r[6], 'called': r[7],
            'live': r[4] is None}


def associate_number(account_id, phone):
    """Remember that this number belongs to this account.

    The CMS does this when an agent opens an account while on a call from a
    number that matched nothing — which is how a caller from a second phone is
    recognised next time. Without it, the same call is a mystery every time.
    """
    digits = ''.join(ch for ch in str(phone or '') if ch.isdigit())
    if len(digits) < 7:
        return False
    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        cu.execute("""SELECT COUNT(*) FROM AccountAssociatedPhoneNumber
                      WHERE AccountId = %s AND RIGHT(REPLACE(REPLACE(ISNULL(Phone,''),'-',''),' ',''), 10) = %s""",
                   (int(account_id), digits[-10:]))
        if int((cu.fetchone() or [0])[0] or 0) > 0:
            conn.close()
            return False
        cu.execute("""INSERT INTO AccountAssociatedPhoneNumber (AccountId, Phone, Created)
                      VALUES (%s, %s, GETDATE())""", (int(account_id), digits[-10:]))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        try:
            conn.rollback(); conn.close()
        except Exception:
            pass
        print('[cms] could not link the number: ' + str(e)[:140])
        return False


def owner_number(main, phone, add):
    """The owner of an account added (or took off) a phone number himself, by calling from the main number and pressing 7.
    Links it like associate_number does, so the caller is recognized, or takes that link off again.
    Returns the ids of the accounts with this MAIN number (normally one). Raises when the database did not take it."""
    main, phone = [''.join(ch for ch in str(x or '') if ch.isdigit())[-10:] for x in (main, phone)]
    if len(main) != 10 or len(phone) != 10:
        raise ValueError('not a phone number')
    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        clean = "REPLACE(REPLACE(REPLACE(REPLACE(ISNULL(%s,''),'-',''),' ',''),'(',''),')','')"
        cu.execute("SELECT TOP 10 a.Id FROM Account a WHERE ISNULL(a.Deleted,0) = 0 AND " + clean % 'a.Phone' + " + '|' LIKE %s",
                   ('%' + main + '[^0-9]%',))
        ids = [int(r[0]) for r in cu.fetchall()]
        for aid in ids:
            where = "AccountId = %s AND RIGHT(REPLACE(REPLACE(ISNULL(Phone,''),'-',''),' ',''), 10) = %s"
            if add:
                cu.execute('SELECT COUNT(*) FROM AccountAssociatedPhoneNumber WHERE ' + where, (aid, phone))
                if not int((cu.fetchone() or [0])[0] or 0):
                    cu.execute('INSERT INTO AccountAssociatedPhoneNumber (AccountId, Phone, Created) VALUES (%s, %s, GETDATE())', (aid, phone))
            else:
                cu.execute('DELETE FROM AccountAssociatedPhoneNumber WHERE ' + where, (aid, phone))
        conn.commit()
        return ids
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()


def account_main(account_id):
    """What the account's main phone box says."""
    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute('SELECT Phone FROM Account WHERE Id = %s', (int(account_id),))
        return str((cu.fetchone() or [''])[0] or '')
    finally:
        conn.close()


def account_phone_tails(account_id):
    """Every phone number on an account (its four phone fields + the numbers linked to it), as last-10 digits.
    The phone server uses it to make sure an OUTGOING call is really to this customer before moving it."""
    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute('SELECT Phone, HomePhone, OtherPhone, Mobile FROM Account WHERE Id = %s', (int(account_id),))
        r = cu.fetchone() or ()
        texts = [str(x or '') for x in r]
        try:
            cu.execute('SELECT Phone FROM AccountAssociatedPhoneNumber WHERE AccountId = %s', (int(account_id),))
            texts += [str(x[0] or '') for x in cu.fetchall()]
        except Exception:
            pass
    finally:
        conn.close()
    out = []
    for t in texts:
        for d in ''.join(ch if ch.isdigit() else ' ' for ch in t).split():
            if len(d) >= 10 and d[-10:] not in out:
                out.append(d[-10:])
    return out[:20]


# A phone field with its usual decorations taken out, so numbers compare as digits.
_PHONE_CLEAN = "REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(ISNULL(%s,''),'-',''),' ',''),'(',''),')',''),'.','')"


def _accounts_by_any_number(cu, tails):
    """{last-10-digits: (id, first, last, minutes)} for numbers that are not the
    LAST number in an account's phone field — "7188510041 | 3475781941" holds
    two, and the quick lookups only see the second. Used as a second pass for
    the numbers the quick lookup did not find; at most 40 at a time."""
    tails = [t for t in dict.fromkeys(tails) if len(t) == 10][:40]
    if not tails:
        return {}
    col = _PHONE_CLEAN % 'Phone'
    cond = ' OR '.join(["%s + '|' LIKE %%s" % col] * len(tails))
    cu.execute("""SELECT Id, FirstName, LastName, ISNULL(MinutesLeft,0), %s
                  FROM Account WHERE ISNULL(Deleted,0) = 0 AND (%s)""" % (col, cond),
               tuple('%' + t + '[^0-9]%' for t in tails))
    found = {}
    while True:
        r = cu.fetchone()
        if not r:
            break
        digits_in = ''.join(ch if ch.isdigit() else ' ' for ch in str(r[4] or '')).split()
        for t in tails:
            if any(d.endswith(t) for d in digits_in):
                found.setdefault(t, (int(r[0]), r[1], r[2], int(r[3] or 0)))
    return found


def customer_search(q, limit=40):
    """Find an account by name, phone or email.

    Done in TWO steps on purpose. The obvious single query carried two
    correlated subqueries against AccountWork — 1.19 million rows — evaluated
    once per matching account, which is what made searching slow. Now the
    accounts are found first (cheap), then one grouped query fetches the work
    counts for just those forty ids.
    """
    q = (q or '').strip()
    if len(q) < 2:
        return []
    conn = _connect(); cu = conn.cursor()

    digits = ''.join(ch for ch in q if ch.isdigit())
    like = '%' + q + '%'

    # Four digits is enough — reading the last four off a screen is how people
    # actually search for a customer. Matched as a suffix, so "5989" finds
    # numbers ENDING 5989 rather than every number containing it anywhere.
    if len(digits) >= 4 and len(digits) >= len(q) - 4:
        # A phone number is matched on its LAST digits exactly, not with a
        # wildcard on both sides. "ends with 5989" is what somebody reading a
        # number off a screen actually means, and a leading wildcard also
        # matches 5989 in the middle of unrelated numbers — more results,
        # slower, and less useful.
        n = min(10, len(digits))
        tail = digits[-n:]
        # One phone field can hold SEVERAL numbers ("7188510041 | 3475781941").
        # Looking only at the end of the field found the last number and never
        # the first. Each number in the field is matched on its own now: the
        # digits must end a number — followed by a separator or the end of the
        # field — so "5989" still means "a number ending 5989". Every phone
        # field on the account and its extra numbers are searched.
        pat = '%' + tail + '[^0-9]%'
        cols = [_PHONE_CLEAN % c for c in ('a.Phone', 'a.HomePhone', 'a.Mobile', 'a.OtherPhone')]
        where = ' OR '.join("%s + '|' LIKE %%s" % c for c in cols)
        sql = """SELECT TOP %d a.Id, a.FirstName, a.LastName, a.Phone, a.Email,
                        a.MinutesLeft, a.isBusiness, a.Deleted
                 FROM Account a
                 WHERE %s%s
                 ORDER BY a.LastName, a.FirstName"""
        extra = (" OR EXISTS (SELECT 1 FROM AccountAssociatedPhoneNumber p WHERE p.AccountId = a.Id"
                 " AND %s + '|' LIKE %%s)" % (_PHONE_CLEAN % 'p.Phone'))
        try:
            cu.execute(sql % (int(limit), where, extra), (pat,) * (len(cols) + 1))
        except Exception:
            # no extra-numbers table on this database: the account's own fields
            conn.close(); conn = _connect(); cu = conn.cursor()
            cu.execute(sql % (int(limit), where, ''), (pat,) * len(cols))
    else:
        cu.execute("""SELECT TOP %d a.Id, a.FirstName, a.LastName, a.Phone, a.Email,
                             a.MinutesLeft, a.isBusiness, a.Deleted
                      FROM Account a
                      WHERE a.LastName LIKE %%s OR a.FirstName LIKE %%s
                         OR a.Email LIKE %%s
                      ORDER BY a.LastName, a.FirstName""" % int(limit),
                   (like, like, like))

    out, ids = [], []
    while True:
        r = cu.fetchone()
        if not r:
            break
        ids.append(int(r[0]))
        out.append({'id': int(r[0]),
                    'name': ('%s %s' % (r[1] or '', r[2] or '')).strip() or '(no name)',
                    'phone': r[3], 'email': r[4], 'minutes_left': int(r[5] or 0),
                    'business': bool(r[6]), 'deleted': bool(r[7]),
                    'work_count': 0, 'last_worked': None})

    # the work history for only the accounts actually being shown
    if ids:
        try:
            marks = ', '.join(['%s'] * len(ids))
            cu.execute("""SELECT AccountId, COUNT(*), MAX(StartTime)
                          FROM AccountWork WHERE AccountId IN (%s)
                          GROUP BY AccountId""" % marks, tuple(ids))
            work = {}
            while True:
                r = cu.fetchone()
                if not r:
                    break
                work[int(r[0])] = (int(r[1] or 0), _plain(r[2]))
            for row in out:
                if row['id'] in work:
                    row['work_count'], row['last_worked'] = work[row['id']]
        except Exception as e:
            print('[cms] work counts: ' + str(e)[:120])

    conn.close()
    return out


def credential_fields(credential_id):
    """The username and password stored against one customer login.

    Reading this is a privileged act, so the caller records who looked before
    the value is returned — see the route. Nothing is cached here.
    """
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT d.Id, d.Name, d.DataType, d.Value, d.Updated,
                         c.Title, c.Website, c.AccountId
                  FROM CustomerCredentialData d
                  JOIN CustomerCredentials c ON c.Id = d.CredentialsId
                  WHERE d.CredentialsId = %s
                  ORDER BY d.Id""", (int(credential_id),))
    fields, meta = [], {}
    while True:
        r = cu.fetchone()
        if not r:
            break
        meta = {'title': r[5], 'website': r[6], 'account_id': int(r[7] or 0)}
        fields.append({'id': int(r[0]), 'name': r[1], 'type': r[2],
                       'value': vault.decrypt(r[3]), 'updated': _plain(r[4]),
                       'secret': str(r[2] or r[1] or '').lower().find('pass') >= 0})
    conn.close()
    if not fields:
        raise RuntimeError('That login has nothing stored against it.')
    return {'credential_id': int(credential_id), 'fields': fields, **meta}


def company_info():
    """The shared reference list — logins, numbers and other things staff look up.

    Values are returned as they are because using them is the whole point, but
    anything that looks like a password is flagged so the page can keep it
    covered until someone asks to see it. That stops a screen share or a
    passer-by picking up a company password.
    """
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT Id, InfoKey, InfoValue, Created, Updated
                  FROM CompanyInfo ORDER BY InfoKey""")
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        key = (r[1] or '').strip()
        enc = vault.is_encrypted((r[2] or '').strip())
        val = (vault.decrypt((r[2] or '').strip()) or '').strip()
        sensitive = enc or _looks_secret(key, val)
        out.append({'id': int(r[0]), 'key': key, 'value': val, 'encrypted': enc,
                    'sensitive': sensitive, 'auto_sensitive': sensitive,
                    'created': _plain(r[3]), 'updated': _plain(r[4])})
    conn.close()
    return {'items': out}


def _looks_secret(key, val):
    """Should this entry stay covered until someone taps Show?

    By the title (login, password...) — and, since Nov 18 2026, by the value
    too: "Chat GPT" and "DIDWW" held an email and a password but had no such
    word in the title, so they showed in plain sight. A password-looking word
    in the value is a mix of letters, digits and symbols, 6 or more long, and
    not an email address, a web address or a phone number."""
    k = (key or '').lower()
    if any(w in k for w in ('login', 'password', 'pass', 'pin', 'code', 'key', 'account')):
        return True
    v = val or ''
    if re.search(r'\b(password|passwd|pwd|pass|pw)\b', v, re.I):
        return True
    for tok in re.split(r'[\s,;|]+', v):
        tok = tok.strip('()[]"\'.:')
        if len(tok) < 6 or '@' in tok or tok.lower().startswith(('http', 'www.')):
            continue
        if re.fullmatch(r'[\d+\-().]+', tok):           # a phone or fax number
            continue
        letters, digits = re.search(r'[A-Za-z]', tok), re.search(r'\d', tok)
        special = re.search(r'[!#$%^&*?_~]', tok)
        mixed_case = re.search(r'[a-z]', tok) and re.search(r'[A-Z]', tok)
        if letters and ((special and (digits or mixed_case)) or (digits and mixed_case and len(tok) >= 8)):
            return True
    return False


_SYMBOL_CODES = {'$': 'USD', '£': 'GBP', '€': 'EUR', '₪': 'ILS'}


def packages():
    """What a customer can buy, with the price per minute worked out."""
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT Id, Name, Minutes, Price, Currency, Commission, PhoneSystemOption
                  FROM Packages ORDER BY ISNULL(Currency, ''), Price""")
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        mins = int(r[2] or 0)
        cents = int(r[3] or 0)
        # several packages have no name in the CMS; it lists those by their
        # size instead, so '(unnamed)' is wrong — '35 minutes' is what an agent
        # is actually looking for
        out.append({'id': int(r[0]),
                    'name': ((r[1] or '').strip()
                             or ('%d minutes' % mins if mins else 'Package %d' % int(r[0]))),
                    'minutes': mins, 'price_cents': cents,
                    # kept as it is stored: a package with no currency set is
                    # not the same as one priced in dollars, and the CMS lists
                    # those separately
                    # some packages store the symbol ("$") rather than the
                    # code — shown with the right sign all the same
                    'currency': _SYMBOL_CODES.get((r[4] or '').strip(), (r[4] or '').strip().upper()),
                    'currency_raw': (r[4] or '').strip(),
                    'per_minute_cents': round(cents / mins, 2) if mins else None,
                    'commission': int(r[5] or 0), 'phone_option': r[6]})
    conn.close()

    # Grouped by currency, the way the CMS lists them. A package with no
    # currency set is its own group rather than being quietly called dollars —
    # the Bobov ones are priced without a currency and guessing would be wrong.
    names = {'USD': 'US Dollar', 'ILS': 'Israeli New Sheqel', 'EUR': 'Euro',
             'GBP': 'British Pound Sterling', 'CAD': 'Canadian Dollar',
             'MXN': 'Mexican Peso'}
    groups = {}
    # grouped by what is STORED, so the Bobov packages (stored as "$") stay a
    # group of their own while still showing as dollars
    for p in out:
        code = (p.get('currency_raw') or '').strip().upper()
        groups.setdefault(code, []).append(p)
    ordered = []
    for code in ['USD', 'ILS', 'EUR', 'GBP', 'CAD', 'MXN']:
        if code in groups:
            ordered.append({'currency': code, 'title': names[code] + ' - packages',
                            'packages': groups.pop(code)})
    for code, items in groups.items():
        real = _SYMBOL_CODES.get(code, code)
        ordered.append({'currency': real,
                        'title': ((names.get(real, real) + ' (' + code + ')' if code in _SYMBOL_CODES
                                   else names.get(code, code)) + ' - packages') if code
                                 else 'No currency set - packages',
                        'packages': items})
    return {'packages': out, 'groups': ordered}


def agent_list(include_left=False):
    """Everyone and their extension — the thing people look up most often."""
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT e.Id, e.FirstName, e.LastName, e.Extension, e.PhoneName,
                         e.LeftFirm, e.Created, e.QA, e.WithCamera, e.Gender,
                         e.ExperienceLevel, e.notLogIn, e.ScheduleId,
                         CASE WHEN u.LockoutEndDateUtc > GETUTCDATE() THEN 1 ELSE 0 END,
                         STUFF((SELECT ', ' + r.Name
                                FROM AspNetUserRoles ur
                                JOIN AspNetRoles r ON r.Id = ur.RoleId
                                WHERE ur.UserId = e.AspNetUserId
                                FOR XML PATH('')), 1, 2, '') AS Roles
                  FROM Employee e
                  LEFT JOIN AspNetUsers u ON u.Id = e.AspNetUserId
                  WHERE %s ORDER BY e.LeftFirm, e.FirstName, e.LastName"""
               % ('1=1' if include_left else 'ISNULL(e.LeftFirm,0) = 0'))
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        out.append({'id': int(r[0]),
                    'name': ('%s %s' % (r[1] or '', r[2] or '')).strip() or '(no name)',
                    'first': r[1], 'last': r[2],
                    'extension': (r[3] or '').strip(),
                    'phone_name': r[4], 'left_firm': bool(r[5]),
                    'since': _plain(r[6]), 'qa': bool(r[7]), 'camera': bool(r[8]),
                    'experience': (int(r[10]) if r[10] is not None else None),
                    'cannot_log_in': bool(r[11]), 'schedule_id': r[12],
                    'locked': bool(r[13]),
                    'roles': [x.strip() for x in str(r[14] or '').split(',') if x.strip()]})
    conn.close()
    return {'agents': out, 'includes_former': include_left}


def recent_accounts(limit=25):
    """Accounts worth seeing without searching: the ones just worked on, and
    the ones just created."""
    conn = _connect()
    def rows(sql):
        cu = conn.cursor(); cu.execute(sql)
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append(r)
        return out
    n = lambda v: int(v or 0)

    worked = [{'id': n(i), 'name': ('%s %s' % (fn or '', ln or '')).strip() or '(no name)',
               'phone': ph, 'minutes_left': n(ml), 'when': _plain(w),
               'agent': ('%s %s' % (efn or '', eln or '')).strip(), 'note': note}
              for i, fn, ln, ph, ml, w, efn, eln, note in rows("""
        SELECT TOP %d a.Id, a.FirstName, a.LastName, a.Phone, a.MinutesLeft,
               w.StartTime, e.FirstName, e.LastName, w.Note
        FROM AccountWork w
        JOIN Account a ON a.Id = w.AccountId
        LEFT JOIN Employee e ON e.Id = w.EmployeeId
        WHERE w.StartTime >= DATEADD(day, -3, GETDATE())
        ORDER BY w.StartTime DESC""" % (int(limit) * 3))]
    # one row per account, keeping the most recent
    seen, worked_unique = set(), []
    for a in worked:
        if a['id'] in seen:
            continue
        seen.add(a['id'])
        worked_unique.append(a)
        if len(worked_unique) >= limit:
            break

    created = [{'id': n(i), 'name': ('%s %s' % (fn or '', ln or '')).strip() or '(no name)',
                'phone': ph, 'email': em, 'when': _plain(cr), 'minutes_left': n(ml),
                'business': bool(b)}
               for i, fn, ln, ph, em, cr, ml, b in rows("""
        SELECT TOP %d Id, FirstName, LastName, Phone, Email, CreatedTime, MinutesLeft, isBusiness
        FROM Account WHERE ISNULL(Deleted,0) = 0
        ORDER BY CreatedTime DESC""" % int(limit))]

    conn.close()
    return {'recently_worked': worked_unique, 'recently_created': created}


def customer_profile(account_id, limit=120):
    """Everything held about one account, in one read.

    Pulls from every table that references Account: the calls worked, the notes
    written at the time, payments, balance movements, texts, tickets, saved
    cards and stored credentials. A recording link is included wherever the
    call log has one.
    """
    aid = int(account_id)
    conn = _connect()

    def rows(sql, prm=()):
        cu = conn.cursor()
        cu.execute(sql, prm) if prm else cu.execute(sql)
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append(r)
        return out

    a = rows("""SELECT Id, FirstName, LastName, Email, Phone, HomePhone, OtherPhone, Mobile,
                       CreatedTime, MinutesLeft, ReviewStatus, Category, Modified, IsFree,
                       Deleted, smsActivate, smsNumber, SMSDateEnd, isBusiness, lastAgent, ContactID
                FROM Account WHERE Id = %s""", (aid,))
    if not a:
        conn.close()
        raise RuntimeError('No account with id %d' % aid)
    r = a[0]
    account = {
        'id': int(r[0]), 'name': ('%s %s' % (r[1] or '', r[2] or '')).strip(),
        'email': r[3], 'phone': r[4], 'home_phone': r[5], 'other_phone': r[6], 'mobile': r[7],
        'created': _plain(r[8]), 'minutes_left': int(r[9] or 0), 'review_status': r[10],
        'category': r[11], 'modified': _plain(r[12]), 'is_free': bool(r[13]),
        'deleted': bool(r[14]), 'sms_active': int(r[15] or 0), 'sms_number': r[16],
        'sms_ends': _plain(r[17]), 'business': bool(r[18]), 'last_agent': r[19],
        'crm_id': r[20],
    }

    # what the account is worth and how much we've worked on it
    t = rows("""SELECT
        (SELECT COUNT(*) FROM AccountWork WHERE AccountId = %s),
        (SELECT ISNULL(SUM(MinutesBilled),0) FROM AccountWork WHERE AccountId = %s),
        (SELECT ISNULL(SUM(AmountPaid),0) FROM PackageSold WHERE AccountId = %s),
        (SELECT ISNULL(SUM(CASE WHEN ISNULL(Refunded,0)=1 THEN ISNULL(RefundAmount, AmountPaid) ELSE 0 END),0)
           FROM PackageSold WHERE AccountId = %s),
        (SELECT COUNT(*) FROM PackageSold WHERE AccountId = %s AND ISNULL(AmountPaid,0) > 0),
        (SELECT ISNULL(SUM(CASE WHEN ISNULL(AmountPaid,0)=0 THEN ISNULL(PackageMinutes,0) ELSE 0 END),0)
           FROM PackageSold WHERE AccountId = %s),
        (SELECT MIN(StartTime) FROM AccountWork WHERE AccountId = %s),
        (SELECT MAX(StartTime) FROM AccountWork WHERE AccountId = %s),
        (SELECT COUNT(*) FROM SMSLog WHERE AccountId = %s),
        (SELECT COUNT(*) FROM AccountNotes WHERE AccountId = %s)
        """, (aid,)*10)[0]
    n = lambda v: int(v or 0)
    totals = {'work_sessions': n(t[0]), 'minutes_billed': n(t[1]),
              'paid_cents': n(t[2]), 'refunded_cents': n(t[3]),
              'collected_cents': n(t[2]) - n(t[3]), 'payments': n(t[4]),
              'free_minutes': n(t[5]), 'first_worked': _plain(t[6]),
              'last_worked': _plain(t[7]), 'sms_count': n(t[8]), 'note_count': n(t[9])}

    # the work log, with the call and its recording alongside
    work = [{'id': n(i), 'start': _plain(st), 'end': _plain(en),
             'agent': ('%s %s' % (fn or '', ln or '')).strip(),
             'minutes_billed': n(mb), 'note': note, 'task': task,
             'paused_sec': n(ps), 'call_id': n(cid),
             'phone': ph, 'direction': ('outbound' if out else 'inbound'),
             'call_started': _plain(cst), 'call_ended': _plain(cen),
             'recording': rec, 'dial_status': ds, 'missed': bool(miss),
             'call_note': cnote}
            for (i, st, en, fn, ln, mb, note, task, ps, cid, ph, out, cst, cen,
                 rec, ds, miss, cnote) in rows("""
        SELECT TOP %d w.Id, w.StartTime, w.EndTime, e.FirstName, e.LastName,
               w.MinutesBilled, w.Note, w.TaskDescription, w.PausedSec,
               w.PhoneCallId, p.Phone, p.IsOutbound, p.Started, p.Ended,
               p.RecordingFileUrl, p.DialStatus, p.IsMissed, p.Note
        FROM AccountWork w
        LEFT JOIN Employee e ON e.Id = w.EmployeeId
        LEFT JOIN PhoneCallsLog p ON p.Id = w.PhoneCallId
        WHERE w.AccountId = %%s ORDER BY w.StartTime DESC""" % int(limit), (aid,))]

    payments_list = [{'id': n(pid), 'when': _plain(cr), 'amount_cents': n(amt),
                      'minutes': n(mins), 'last4': l4, 'note': note,
                      'refunded': bool(refd), 'refund_amount_cents': n(ramt),
                      'refund_reason': rr, 'currency': (cur or 'USD'),
                      'agent': ('%s %s' % (efn or '', eln or '')).strip(),
                      'stripe': ch, 'can_refund': bool(ch) and not bool(refd) and n(amt) > 0}
                     for (pid, cr, amt, mins, l4, note, refd, ramt, rr, efn, eln, ch, cur) in rows("""
        SELECT TOP 100 ps.Id, ps.Created, ISNULL(ps.AmountPaid,0), ISNULL(ps.PackageMinutes,0),
               ps.Last4, ps.Note, ISNULL(ps.Refunded,0), ISNULL(ps.RefundAmount,0),
               ps.RefundReason, e.FirstName, e.LastName, ps.StripeChargeId, p.Currency
        FROM PackageSold ps
        LEFT JOIN Employee e ON e.Id = ps.EmployeId
        LEFT JOIN Packages p ON p.Id = ps.PackageId
        WHERE ps.AccountId = %s ORDER BY ps.Created DESC""", (aid,))]

    notes = [{'id': int(nid), 'when': _plain(cr), 'note': note,
              'by': ('%s %s' % (fn or '', ln or '')).strip()}
             for nid, cr, note, fn, ln in rows("""
        SELECT TOP 100 n.Id, n.Created, n.Note, e.FirstName, e.LastName
        FROM AccountNotes n LEFT JOIN Employee e ON e.Id = n.CreatedBy
        WHERE n.AccountId = %s ORDER BY n.Created DESC""", (aid,))]

    balance = [{'when': _plain(cr), 'from': n(pb), 'to': n(nb), 'change': n(nb) - n(pb),
                'reason': reason}
               for cr, pb, nb, reason in rows("""
        SELECT TOP 100 Created, PreviousBalance, NewBalance, AdjustmentReason
        FROM BalanceChangeLog WHERE AccountId = %s ORDER BY Created DESC""", (aid,))]

    # A picture message arrives as several rows: the picture itself, and a
    # .smil file the carrier adds describing how to lay it out. The second is
    # of no interest to anybody, so it is dropped here rather than shown as a
    # mysterious attachment.
    def _is_layout_file(url):
        u = str(url or '').lower().split('?')[0]
        return u.endswith('.smil') or u.endswith('.xml') or 'smil' in u.rsplit('/', 1)[-1]

    def _looks_like_a_picture(url):
        u = str(url or '').lower().split('?')[0]
        return u.endswith(('.jpg', '.jpeg', '.png', '.gif', '.webp', '.heic', '.bmp'))

    sms = []
    for d, io, cn, msg, media, unread, sid in rows("""
        SELECT TOP 300 smsDate, InOut, ContactNumber, message, MediaURL, ISNULL(smsNotRead, 0), Id
        FROM SMSLog WHERE AccountId = %s ORDER BY smsDate DESC""", (aid,)):
        if _is_layout_file(media):
            continue
        sms.append({'id': int(sid), 'when': _plain(d), 'direction': io, 'from_to': cn,
                    'message': msg, 'media': media, 'unread': bool(unread),
                    'is_picture': _looks_like_a_picture(media)})
    sms_contacts = None
    if len(sms) >= 250:                 # only a busy account can be missing people
        try:
            sms_contacts = [{'contact': c, 'last': _plain(l), 'count': int(k or 0), 'unread': int(u or 0)}
                            for c, l, k, u in rows("""
                SELECT TOP 500 ContactNumber, MAX(smsDate), COUNT(*),
                       SUM(CASE WHEN ISNULL(smsNotRead,0)=1 AND InOut='In' THEN 1 ELSE 0 END)
                FROM SMSLog WHERE AccountId = %s AND ISNULL(ContactNumber,'') <> ''
                GROUP BY ContactNumber ORDER BY MAX(smsDate) DESC""", (aid,))]
        except Exception:
            sms_contacts = None

    tickets = [{'created': _plain(cr), 'status': st, 'priority': pr,
                'subject': subj, 'description': desc, 'closed': _plain(cl)}
               for cr, st, pr, subj, desc, cl in rows("""
        SELECT TOP 50 CreatedTime, Status, Priority, Subject, Description, ClosedTime
        FROM Ticket WHERE AccountId = %s ORDER BY CreatedTime DESC""", (aid,))]

    # the id is what the Remove button sends back
    cards = [{'id': n(i), 'brand': b, 'last4': l4, 'added': _plain(cr), 'last_used': _plain(lu)}
             for i, b, l4, cr, lu in rows("""
        SELECT TOP 20 Id, Brand, Last4, Created, LastUsed FROM StripeCustomers
        WHERE AccountId = %s ORDER BY LastUsed DESC""", (aid,))]

    credentials = [{'id': n(i), 'title': ti, 'website': w, 'added': _plain(cr),
                    'fields': n(cnt)}
                   for i, ti, w, cr, cnt in rows("""
        SELECT TOP 40 c.Id, c.Title, c.Website, c.Created,
               (SELECT COUNT(*) FROM CustomerCredentialData d WHERE d.CredentialsId = c.Id)
        FROM CustomerCredentials c
        WHERE c.AccountId = %s ORDER BY c.Created DESC""", (aid,))]

    # The saved logins and details agents actually use — the old CMS's
    # "Personal Info" (AccountPersonalInfo). Titles only; the value is shown
    # one at a time, and every look is recorded.
    try:
        profiles = [{'id': n(i), 'title': ti, 'added': _plain(cr), 'changed': _plain(md),
                     'by': ('%s %s' % (fn or '', ln or '')).strip() or None}
                    for i, ti, cr, md, fn, ln in rows("""
            SELECT p.Id, p.Title, p.Created, p.Modified, e.FirstName, e.LastName
            FROM AccountPersonalInfo p LEFT JOIN Employee e ON e.Id = p.CreatedBy
            WHERE p.AccountId = %s ORDER BY p.Id""", (aid,))]
    except Exception as e:
        profiles = []
        print('[cms] personal info not read: ' + str(e)[:120])

    conn.close()
    return {'account': account, 'totals': totals, 'work': work, 'payments': payments_list,
            'notes': notes, 'balance': balance, 'sms': sms, 'sms_contacts': sms_contacts, 'tickets': tickets,
            'cards': cards, 'credentials': credentials, 'profiles': profiles}


def personal_info(info_id):
    """One saved login or detail, with its value. The caller records the look."""
    conn = _connect(); cu = conn.cursor()
    try:
        cu.execute("""SELECT Id, AccountId, Title, Description, Created, Modified
                      FROM AccountPersonalInfo WHERE Id = %s""", (int(info_id),))
        r = cu.fetchone()
    finally:
        conn.close()
    if not r:
        raise RuntimeError('That saved info no longer exists.')
    return {'id': int(r[0]), 'account_id': int(r[1]), 'title': r[2], 'value': vault.decrypt(r[3] or ''),
            'added': _plain(r[4]), 'changed': _plain(r[5])}


def _work_activity(conn, agents):
    """What each agent is doing between calls, the way the old CMS words it:
    working on an account right now (notes not submitted yet), or which came
    last — the last finished work or the last call. Sets a['activity'] =
    {'kind': 'working'|'last_work'|'last_call', 'at': time, 'with': who}.
    The newest AccountWork row per agent (last 16 hours) decides: no EndTime
    means they are still working on it."""
    import datetime as _d
    ids = [int(a['employee_id']) for a in agents if a.get('employee_id')]
    work = {}
    if ids:
        try:
            cu = conn.cursor()
            cu.execute("""SELECT w.EmployeeId, w.StartTime, w.EndTime,
                                 a.FirstName, a.LastName, a.Phone
                          FROM AccountWork w
                          JOIN (SELECT EmployeeId, MAX(Id) AS mid FROM AccountWork
                                WHERE EmployeeId IN (%s)
                                  AND StartTime >= DATEADD(hour, -16, GETDATE())
                                GROUP BY EmployeeId) m ON m.mid = w.Id
                          LEFT JOIN Account a ON a.Id = w.AccountId"""
                       % ','.join(str(i) for i in ids))
            for eid, st, en, fn, ln, ph in cu.fetchall():
                who = ('%s %s' % (fn or '', ln or '')).strip() or (ph or '')
                work[int(eid)] = (st, en, who, ph)
        except Exception as e:
            print('[live] work activity not read: ' + str(e)[:120])
    def parse(v):
        try:
            return _d.datetime.fromisoformat(str(v)[:19]) if v else None
        except Exception:
            return None
    for a in agents:
        w = work.get(int(a.get('employee_id') or 0))
        call_at = parse(a.get('last_call_at'))
        act = None
        if w and w[1] is None:
            act = {'kind': 'working', 'at': _plain(w[0]), 'with': w[2]}
        elif w and w[1] is not None and (call_at is None or w[1] >= call_at):
            act = {'kind': 'last_work', 'at': _plain(w[1]), 'with': w[2]}
        elif a.get('last_call_at'):
            act = {'kind': 'last_call', 'at': a.get('last_call_at'), 'with': a.get('last_call_phone')}
        a['activity'] = act


def _dnd_now(conn):
    """Who is on Do Not Disturb right now.

    NotDistrubStatus is a log of starts and ends, so the current state is the
    most recent row per agent: NOT_DISTRUB means still on it, END_NOT_DISTRUB
    means finished. The note usually says why, which is the part worth seeing.
    """
    out = {}
    try:
        cu = conn.cursor()
        # NO date limit here, deliberately. This used to look only at the last
        # two days, which quietly lost anyone who set DND earlier and never
        # ended it — they stay on DND in the CMS but vanished from ours. The
        # current state is simply the newest row per agent, whenever it was
        # written.
        cu.execute("""SELECT n.EmployeeID, n.Status, n.Created, n.Note, n.TypeDND
                      FROM NotDistrubStatus n
                      JOIN (SELECT EmployeeID, MAX(Id) AS Id
                            FROM NotDistrubStatus
                            GROUP BY EmployeeID) last
                        ON last.Id = n.Id""")
        while True:
            r = cu.fetchone()
            if not r:
                break
            status = str(r[1] or '').upper().strip()
            # anything that is not an explicit end counts as still on it — the
            # CMS treats it the same way, and guessing the other way hides
            # someone who is genuinely unavailable
            if status and not status.startswith('END'):
                out[int(r[0] or 0)] = {'since': _plain(r[2]), 'note': r[3],
                                       'type': r[4], 'status': status}
    except Exception as e:
        print('[cms] could not read DND status: ' + str(e)[:120])
    return out


def dnd_check():
    """Everyone currently on Do Not Disturb, with when and why.

    For comparing against the CMS's own screen. Shows the raw newest row per
    agent, including ones that are NOT being counted, so a difference can be
    seen rather than guessed at.
    """
    conn = _connect(); cu = conn.cursor()
    out = {'on_dnd': [], 'not_counted': []}
    try:
        cu.execute("""SELECT n.EmployeeID, n.Status, n.Created, n.Note, n.TypeDND,
                             e.FirstName, e.LastName, e.Extension, ISNULL(e.LeftFirm, 0)
                      FROM NotDistrubStatus n
                      JOIN (SELECT EmployeeID, MAX(Id) AS Id
                            FROM NotDistrubStatus GROUP BY EmployeeID) last
                        ON last.Id = n.Id
                      LEFT JOIN Employee e ON e.Id = n.EmployeeID
                      ORDER BY n.Created DESC""")
        while True:
            r = cu.fetchone()
            if not r:
                break
            status = str(r[1] or '').upper().strip()
            item = {'employee_id': int(r[0] or 0),
                    'name': ('%s %s' % (r[5] or '', r[6] or '')).strip() or '(unknown)',
                    'extension': r[7], 'status': status, 'since': _plain(r[2]),
                    'note': r[3], 'type': r[4], 'left_firm': bool(r[8])}
            if status and not status.startswith('END'):
                out['on_dnd'].append(item)
            else:
                out['not_counted'].append(item)
    except Exception as e:
        out['error'] = str(e)[:200]
    conn.close()
    out['count'] = len(out['on_dnd'])
    out['not_counted'] = out['not_counted'][:10]
    return out


def live_snapshot(feed_limit=70, hours=6):
    return _retrying(lambda: _live_snapshot(feed_limit, hours))


def _live_snapshot(feed_limit=70, hours=6):
    """One read of the whole floor: who is on, what is happening on the phones,
    and every recent event in one stream.

    Calls, work sessions and payments are fetched separately then merged by time
    in the caller, so the feed reads like the day actually unfolded.
    """
    conn = _connect()
    def rows(sql, prm=()):
        cu = conn.cursor()
        cu.execute(sql, prm) if prm else cu.execute(sql)
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append(r)
        return out
    n = lambda v: int(v or 0)

    agents = [{
        'employee_id': n(r[0]), 'name': (r[1] or '').strip(), 'extension': r[2],
        # EmployeeClockerStatus in the CMS source is Out = 0, In = 1,
        # OnBreak = 2 — there is no 3 here. (The CMS turns 1 into 3 only when
        # it writes cms_status into the phone system's own table, for an agent
        # on Do Not Disturb.) So 1 and 2 both mean on shift; 3 is accepted in
        # case this column ever carries the phone system's value instead.
        # DND itself is read from the NotDistrubStatus log below.
        'clocker_status': n(r[3]),
        'clocked_in': n(r[3]) in (1, 2, 3),
        'on_break': n(r[3]) == 2,
        'cms_dnd': n(r[3]) == 3,
        'clocker_since': _plain(r[4]), 'break_minutes': n(r[5]),
        'phone': (r[6] or ''), 'phone_since': _plain(r[7]), 'minutes_on_call': n(r[8]),
        'calls_in': n(r[9]), 'calls_out': n(r[10]),
        'last_call_phone': r[11], 'last_call_at': _plain(r[12]),
        'last_call_secs': (int(r[13]) if r[13] is not None else None),
        'last_call_end': _plain(r[14]),
        'last_call_end_secs': (int(r[15]) if r[15] is not None else None),
    } for r in rows("""SELECT EmployeeId, EmployeeName, Extension, ClockerStatus, ClockerTime,
                              BreakMinutes, SipPhoneStatus, SipPhoneTime, MinutesOnCall,
                              NumCallsIn, NumCallsOut, LastCallPhone, LastCallStartAt,
                              DATEDIFF(second, LastCallStartAt, GETDATE()),
                              LastCallEndAt, DATEDIFF(second, LastCallEndAt, GETDATE())
                       FROM Tmp_LiveEmployeesStatusFinal""")]

    # Tmp_LiveEmployeesStatusFinal is a summary the OLD CMS kept current; with
    # the old CMS off (Nov 24 2026) its clock columns froze. The clock state is
    # therefore taken from each agent's latest EmployeeClocker row instead.
    try:
        latest = {}
        for eid, st, at, mins in rows("""
                SELECT c.EmployeeId, c.Status, c.Created, c.BreakMinutes
                FROM EmployeeClocker c
                JOIN (SELECT EmployeeId, MAX(Id) AS mid FROM EmployeeClocker
                      WHERE Status IS NOT NULL AND Created >= DATEADD(day, -3, GETDATE())
                      GROUP BY EmployeeId) m ON m.mid = c.Id"""):
            latest[int(eid)] = (n(st), at, mins)
        for a in agents:
            x = latest.get(int(a['employee_id'] or 0))
            st = x[0] if x else 0
            a['clocker_status'] = st
            a['clocked_in'] = st in (1, 2)
            a['on_break'] = st == 2
            a['cms_dnd'] = False
            a['clocker_since'] = _plain(x[1]) if x else None
            a['break_minutes'] = n(x[2]) if x else 0
    except Exception as e:
        print('[live] live clock state not read, using summary table: ' + str(e)[:120])

    # Everyone on a break: how long they said it would be and how long it has
    # been, straight from their own clock rows and the CMS's clock — so the
    # floor can line them up by who is back soonest, whatever time zone the
    # viewer's computer is in.
    _work_activity(conn, agents)
    on_break = [int(a['employee_id']) for a in agents if a.get('on_break') and a.get('employee_id')]
    if on_break:
        try:
            marks = ','.join(str(i) for i in on_break)
            for eid, mins, secs, why in rows("""
                SELECT e.EmployeeId, e.BreakMinutes, DATEDIFF(second, e.Created, GETDATE()), e.BreakReason
                FROM EmployeeClocker e
                JOIN (SELECT EmployeeId, MAX(Id) AS mid FROM EmployeeClocker
                      WHERE EmployeeId IN (%s) AND Created >= DATEADD(hour, -16, GETDATE())
                      GROUP BY EmployeeId) m ON m.mid = e.Id
                WHERE e.Status = 2""" % marks):
                for a in agents:
                    if a.get('employee_id') == int(eid):
                        a['break_planned'] = int(mins) if mins is not None else None
                        a['break_elapsed_seconds'] = max(0, int(secs or 0))
                        a['break_reason'] = why
        except Exception as e:
            print('[live] break detail not read: ' + str(e)[:120])

    dnd = _dnd_now(conn)
    for a in agents:
        d = dnd.get(a['employee_id'])
        a['dnd'] = bool(d) or a.get('cms_dnd', False)
        a['dnd_since'] = d['since'] if d else (a.get('clocker_since') if a.get('cms_dnd') else None)
        a['dnd_note'] = (d.get('note') if d else None)
        a['dnd_type'] = (d.get('type') if d else None)

    # calls that have started but not ended — what is happening this second
    in_progress = [{'call_id': n(i), 'phone': ph, 'started': _plain(st),
                    'picked_up': _plain(pu), 'agent_ext': (by or ag or ''),
                    'outbound': bool(ob), 'status': ds, 'called': ce}
                   for i, ph, st, pu, by, ag, ob, ds, ce in rows("""
        SELECT TOP 60 Id, Phone, Started, PickedUpTime, PickedUpBy, Agent, IsOutbound,
               DialStatus, CalledExtension
        FROM PhoneCallsLog
        WHERE Ended IS NULL AND Started >= DATEADD(hour, -4, GETDATE())
        ORDER BY Started DESC""")]

    recent_calls = [{'kind': 'call', 'when': _plain(st), 'call_id': n(i), 'phone': ph,
                     'agent_ext': (by or ag or ''), 'outbound': bool(ob),
                     'missed': bool(miss), 'status': ds, 'recording': rec,
                     'seconds': (int((en - st).total_seconds()) if (en and st) else None)}
                    for i, ph, st, en, by, ag, ob, miss, ds, rec in rows("""
        SELECT TOP %d Id, Phone, Started, Ended, PickedUpBy, Agent, IsOutbound,
               IsMissed, DialStatus, RecordingFileUrl
        FROM PhoneCallsLog WHERE Started >= DATEADD(hour, -%d, GETDATE())
        ORDER BY Started DESC""" % (int(feed_limit), int(hours)))]

    recent_work = [{'kind': 'work', 'when': _plain(st), 'account': ('%s %s' % (fn or '', ln or '')).strip(),
                    'account_id': n(aid), 'agent': ('%s %s' % (efn or '', eln or '')).strip(),
                    'minutes': n(mb), 'note': note, 'ended': _plain(en)}
                   for st, en, aid, fn, ln, efn, eln, mb, note in rows("""
        SELECT TOP %d w.StartTime, w.EndTime, w.AccountId, a.FirstName, a.LastName,
               e.FirstName, e.LastName, w.MinutesBilled, w.Note
        FROM AccountWork w
        LEFT JOIN Account a ON a.Id = w.AccountId
        LEFT JOIN Employee e ON e.Id = w.EmployeeId
        WHERE w.StartTime >= DATEADD(hour, -%d, GETDATE())
        ORDER BY w.StartTime DESC""" % (int(feed_limit), int(hours)))]

    recent_payments = [{'kind': 'payment', 'when': _plain(cr),
                        'account': ('%s %s' % (fn or '', ln or '')).strip(), 'account_id': n(aid),
                        'agent': ('%s %s' % (efn or '', eln or '')).strip(),
                        'amount_cents': n(amt), 'minutes': n(mins), 'last4': l4,
                        'note': note, 'refunded': bool(refd)}
                       for cr, aid, fn, ln, efn, eln, amt, mins, l4, note, refd in rows("""
        SELECT TOP %d ps.Created, ps.AccountId, a.FirstName, a.LastName,
               e.FirstName, e.LastName, ISNULL(ps.AmountPaid,0), ISNULL(ps.PackageMinutes,0),
               ps.Last4, ps.Note, ISNULL(ps.Refunded,0)
        FROM PackageSold ps
        LEFT JOIN Account a ON a.Id = ps.AccountId
        LEFT JOIN Employee e ON e.Id = ps.EmployeId
        WHERE ps.Created >= DATEADD(hour, -%d, GETDATE())
        ORDER BY ps.Created DESC""" % (int(feed_limit), int(hours * 4)))]

    # today's running figures
    d = rows("""SELECT
        (SELECT COUNT(*) FROM PhoneCallsLog WHERE Started >= CAST(GETDATE() AS date)),
        (SELECT COUNT(*) FROM PhoneCallsLog WHERE Started >= CAST(GETDATE() AS date) AND ISNULL(IsMissed,0)=1),
        (SELECT COUNT(*) FROM AccountWork WHERE StartTime >= CAST(GETDATE() AS date)),
        (SELECT ISNULL(SUM(MinutesBilled),0) FROM AccountWork WHERE StartTime >= CAST(GETDATE() AS date)),
        (SELECT ISNULL(SUM(AmountPaid),0) FROM PackageSold WHERE Created >= CAST(GETDATE() AS date)),
        (SELECT COUNT(*) FROM PackageSold WHERE Created >= CAST(GETDATE() AS date) AND ISNULL(AmountPaid,0) > 0),
        (SELECT COUNT(DISTINCT AccountId) FROM AccountWork WHERE StartTime >= CAST(GETDATE() AS date))
        """)[0]
    today = {'calls': n(d[0]), 'missed': n(d[1]), 'work_sessions': n(d[2]),
             'minutes_billed': n(d[3]), 'collected_cents': n(d[4]), 'payments': n(d[5]),
             'accounts_touched': n(d[6])}

    # the CMS clock: times in here are its local time with no zone, so the page
    # measures "how long ago" against this instead of the viewer's computer
    # (staff in the Philippines would otherwise be 12-13 hours off)
    try:
        cms_now = _plain(rows('SELECT GETDATE()')[0][0])
    except Exception:
        cms_now = None
    conn.close()
    return {'agents': agents, 'in_progress': in_progress, 'today': today, 'cms_now': cms_now,
            'feed': recent_calls + recent_work + recent_payments}


def agents_live():
    """Who is working right now, from the CMS's own live status table."""
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT EmployeeId, EmployeeName, Extension, ClockerStatus, ClockerTime,
                         BreakMinutes, SipPhoneStatus, SipPhoneTime, MinutesOnCall,
                         NumCallsIn, NumCallsOut, LastCallPhone, LastCallStartAt,
                              DATEDIFF(second, LastCallStartAt, GETDATE())
                  FROM Tmp_LiveEmployeesStatusFinal ORDER BY EmployeeName""")
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        n = lambda v: int(v or 0)
        out.append({
            'employee_id': n(r[0]), 'name': (r[1] or '').strip(), 'extension': r[2],
            'clocker_status': n(r[3]),
            'clocked_in': n(r[3]) in (1, 2, 3),
            'on_break': n(r[3]) == 2,
            'cms_dnd': n(r[3]) == 3,
            'clocker_since': _plain(r[4]),
            'break_minutes': n(r[5]), 'phone': (r[6] or ''), 'phone_since': _plain(r[7]),
            'minutes_on_call': n(r[8]), 'calls_in': n(r[9]), 'calls_out': n(r[10]),
            'last_call_phone': r[11], 'last_call_at': _plain(r[12]),
        'last_call_secs': (int(r[13]) if r[13] is not None else None),
        })
    dnd = _dnd_now(conn)
    for a in out:
        d = dnd.get(a['employee_id'])
        a['dnd'] = bool(d) or a.get('cms_dnd', False)
        a['dnd_since'] = d['since'] if d else None
        a['dnd_note'] = (d.get('note') if d else None)
    _work_activity(conn, out)
    conn.close()
    return out


def agent_detail(employee_id, date_from, date_to, limit=150):
    """One agent's day-to-day: the calls handled, what was written, what was
    billed, when they clocked in and out, and what they sold."""
    eid = int(employee_id)
    conn = _connect()
    def rows(sql, prm):
        cu = conn.cursor(); cu.execute(sql, prm)
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append(r)
        return out
    span = (date_from + ' 00:00:00', date_to + ' 23:59:59')
    n = lambda v: int(v or 0)

    who = rows("""SELECT Id, FirstName, LastName, Extension, HourlyRate, LeftFirm, Created
                  FROM Employee WHERE Id = %s""", (eid,))
    if not who:
        conn.close()
        raise RuntimeError('No employee with id %d' % eid)
    w = who[0]
    agent = {'id': n(w[0]), 'name': ('%s %s' % (w[1] or '', w[2] or '')).strip(),
             'extension': w[3], 'hourly_rate_cents': n(w[4]), 'left_firm': bool(w[5]),
             'since': _plain(w[6])}

    t = rows("""SELECT COUNT(*), ISNULL(SUM(MinutesBilled),0),
                       COUNT(DISTINCT AccountId), MIN(StartTime), MAX(StartTime),
                       SUM(CASE WHEN ISNULL(Note,'') <> '' THEN 1 ELSE 0 END)
                FROM AccountWork WHERE EmployeeId = %s AND StartTime >= %s AND StartTime < %s""",
             (eid,) + span)[0]
    totals = {'calls_worked': n(t[0]), 'minutes_billed': n(t[1]), 'accounts': n(t[2]),
              'first': _plain(t[3]), 'last': _plain(t[4]), 'with_notes': n(t[5])}
    p = rows("""SELECT COUNT(*), ISNULL(SUM(AmountPaid),0),
                       SUM(CASE WHEN ISNULL(AmountPaid,0)=0 THEN ISNULL(PackageMinutes,0) ELSE 0 END)
                FROM PackageSold WHERE EmployeId = %s AND Created >= %s AND Created < %s""",
             (eid,) + span)[0]
    totals.update({'payments': n(p[0]), 'collected_cents': n(p[1]), 'free_minutes': n(p[2])})

    work = [{'start': _plain(st), 'end': _plain(en), 'account': ('%s %s' % (fn or '', ln or '')).strip(),
             'account_id': n(aid), 'minutes_billed': n(mb), 'note': note, 'task': task,
             'phone': ph, 'recording': rec, 'direction': ('outbound' if out else 'inbound'),
             'missed': bool(miss)}
            for (st, en, fn, ln, aid, mb, note, task, ph, rec, out, miss) in rows("""
        SELECT TOP %d w.StartTime, w.EndTime, a.FirstName, a.LastName, w.AccountId,
               w.MinutesBilled, w.Note, w.TaskDescription, p.Phone, p.RecordingFileUrl,
               p.IsOutbound, p.IsMissed
        FROM AccountWork w
        LEFT JOIN Account a ON a.Id = w.AccountId
        LEFT JOIN PhoneCallsLog p ON p.Id = w.PhoneCallId
        WHERE w.EmployeeId = %%s AND w.StartTime >= %%s AND w.StartTime < %%s
        ORDER BY w.StartTime DESC""" % int(limit), (eid,) + span)]

    clocker = [{'when': _plain(cr), 'inout': (io or '').strip(),
                'break_minutes': n(bm), 'reason': br}
               for cr, io, bm, br in rows("""
        SELECT TOP 200 Created, InOut, BreakMinutes, BreakReason FROM EmployeeClocker
        WHERE EmployeeId = %s AND Created >= %s AND Created < %s ORDER BY Created DESC""",
        (eid,) + span)]

    by_day = [{'day': str(d), 'calls': n(c), 'minutes': n(m)}
              for d, c, m in rows("""
        SELECT CONVERT(varchar(10), StartTime, 120), COUNT(*), ISNULL(SUM(MinutesBilled),0)
        FROM AccountWork WHERE EmployeeId = %s AND StartTime >= %s AND StartTime < %s
        GROUP BY CONVERT(varchar(10), StartTime, 120)
        ORDER BY CONVERT(varchar(10), StartTime, 120)""", (eid,) + span)]

    conn.close()
    return {'agent': agent, 'totals': totals, 'work': work,
            'clocker': clocker, 'by_day': by_day,
            'date_from': date_from, 'date_to': date_to}


def payments(date_from, date_to, employee_id=None, account_id=None,
             account_search=None, recent_limit=60):
    """Everything the payments page shows, from PackageSold.

    Notes on this table, learned from the schema:
      - AmountPaid and RefundAmount are CENTS (Packages.Price is 18900 = $189).
      - A row with AmountPaid = 0 is minutes GIVEN AWAY, not a sale. Those are
        counted separately rather than dropped, because who gives away minutes
        and why is worth seeing.
      - Refunded is a bit; RefundAmount can be null on an older refund, so we
        fall back to the amount paid.
      - The column really is spelled EmployeId.
    """
    k = kind()
    if k != 'mssql':
        raise RuntimeError('the payments view is written for the CMS (SQL Server)')

    where = ['ps.Created >= %s', 'ps.Created < %s']
    params = [date_from + ' 00:00:00', date_to + ' 23:59:59']
    if employee_id:
        where.append('ps.EmployeId = %s'); params.append(int(employee_id))
    if account_id:
        where.append('ps.AccountId = %s'); params.append(int(account_id))
    if account_search:
        where.append("""(a.FirstName + ' ' + a.LastName LIKE %s OR a.Phone LIKE %s
                         OR a.Email LIKE %s)""")
        params += ['%' + account_search + '%'] * 3
    W = ' AND '.join(where)

    FROM = """FROM PackageSold ps
              LEFT JOIN Account a ON a.Id = ps.AccountId
              LEFT JOIN Employee e ON e.Id = ps.EmployeId"""

    # money in cents; a refund with no recorded amount is treated as the full sale
    PAID = 'ISNULL(ps.AmountPaid, 0)'
    REF = "CASE WHEN ISNULL(ps.Refunded,0) = 1 THEN ISNULL(ps.RefundAmount, %s) ELSE 0 END" % PAID
    MIN_SOLD = "CASE WHEN %s > 0 THEN ISNULL(ps.PackageMinutes,0) ELSE 0 END" % PAID
    MIN_FREE = "CASE WHEN %s = 0 THEN ISNULL(ps.PackageMinutes,0) ELSE 0 END" % PAID

    conn = _connect()
    def rows(sql, prm):
        cu = conn.cursor()
        cu.execute(sql, tuple(prm))
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append(r)
        return out

    # ---- headline ----
    t = rows("""SELECT SUM(%s), SUM(%s), SUM(%s), SUM(%s),
                       SUM(CASE WHEN %s > 0 THEN 1 ELSE 0 END),
                       SUM(CASE WHEN %s = 0 THEN 1 ELSE 0 END),
                       SUM(CASE WHEN ISNULL(ps.Refunded,0) = 1 THEN 1 ELSE 0 END),
                       COUNT(DISTINCT ps.AccountId)
                %s WHERE %s""" % (PAID, REF, MIN_SOLD, MIN_FREE, PAID, PAID, FROM, W), params)
    r0 = t[0] if t else [0]*8
    n = lambda v: int(v or 0)
    totals = {
        'gross_cents': n(r0[0]), 'refunded_cents': n(r0[1]),
        'collected_cents': n(r0[0]) - n(r0[1]),
        'minutes_sold': n(r0[2]), 'minutes_free': n(r0[3]),
        'payments': n(r0[4]), 'free_grants': n(r0[5]),
        'refunds': n(r0[6]), 'accounts': n(r0[7]),
    }

    # ---- by month ----
    by_month = [{'month': m, 'collected_cents': n(g) - n(rf), 'refunded_cents': n(rf),
                 'minutes_sold': n(ms), 'minutes_free': n(mf), 'payments': n(cnt)}
                for m, g, rf, ms, mf, cnt in rows(
        """SELECT CONVERT(varchar(7), ps.Created, 120), SUM(%s), SUM(%s), SUM(%s), SUM(%s),
                  SUM(CASE WHEN %s > 0 THEN 1 ELSE 0 END)
           %s WHERE %s
           GROUP BY CONVERT(varchar(7), ps.Created, 120)
           ORDER BY CONVERT(varchar(7), ps.Created, 120)"""
        % (PAID, REF, MIN_SOLD, MIN_FREE, PAID, FROM, W), params)]

    # ---- per agent ----
    by_agent = [{'employee_id': n(eid),
                 'agent': (('%s %s' % (fn or '', ln or '')).strip() or 'Unknown'),
                 'extension': ext, 'collected_cents': n(g) - n(rf), 'refunded_cents': n(rf),
                 'payments': n(cnt), 'minutes_free': n(mf)}
                for eid, fn, ln, ext, g, rf, cnt, mf in rows(
        """SELECT ps.EmployeId, MAX(e.FirstName), MAX(e.LastName), MAX(e.Extension),
                  SUM(%s), SUM(%s), SUM(CASE WHEN %s > 0 THEN 1 ELSE 0 END), SUM(%s)
           %s WHERE %s GROUP BY ps.EmployeId
           ORDER BY SUM(%s) DESC""" % (PAID, REF, PAID, MIN_FREE, FROM, W, PAID), params)]

    # ---- per account ----
    top_accounts = [{'account_id': n(aid),
                     'account': (('%s %s' % (fn or '', ln or '')).strip() or 'Unknown'),
                     'phone': ph, 'collected_cents': n(g) - n(rf), 'payments': n(cnt),
                     'minutes_sold': n(ms), 'last_paid': _plain(last)}
                    for aid, fn, ln, ph, g, rf, cnt, ms, last in rows(
        """SELECT TOP 50 ps.AccountId, MAX(a.FirstName), MAX(a.LastName), MAX(a.Phone),
                  SUM(%s), SUM(%s), SUM(CASE WHEN %s > 0 THEN 1 ELSE 0 END), SUM(%s),
                  MAX(ps.Created)
           %s WHERE %s GROUP BY ps.AccountId
           ORDER BY SUM(%s) DESC""" % (PAID, REF, PAID, MIN_SOLD, FROM, W, PAID), params)]

    # ---- the transactions themselves ----
    recent = [{'id': n(i), 'when': _plain(created),
               'account': (('%s %s' % (fn or '', ln or '')).strip() or 'Unknown'),
               'account_id': n(aid),
               'agent': (('%s %s' % (efn or '', eln or '')).strip() or ''),
               'amount_cents': n(amt), 'minutes': n(mins), 'last4': l4,
               'note': note, 'refunded': bool(refd),
               'refund_amount_cents': n(refamt), 'refund_reason': refreason,
               'stripe': charge}
              for (i, created, aid, fn, ln, efn, eln, amt, mins, l4, note,
                   refd, refamt, refreason, charge) in rows(
        """SELECT TOP %d ps.Id, ps.Created, ps.AccountId, a.FirstName, a.LastName,
                  e.FirstName, e.LastName, %s, ISNULL(ps.PackageMinutes,0), ps.Last4, ps.Note,
                  ISNULL(ps.Refunded,0), ISNULL(ps.RefundAmount,0), ps.RefundReason, ps.StripeChargeId
           %s WHERE %s ORDER BY ps.Created DESC"""
        % (int(recent_limit), PAID, FROM, W), params)]

    # ---- why money went back ----
    refund_reasons = [{'reason': (rr or 'No reason recorded'), 'count': n(cnt), 'cents': n(amt)}
                      for rr, cnt, amt in rows(
        """SELECT ps.RefundReason, COUNT(*), SUM(ISNULL(ps.RefundAmount, %s))
           %s WHERE %s AND ISNULL(ps.Refunded,0) = 1
           GROUP BY ps.RefundReason ORDER BY SUM(ISNULL(ps.RefundAmount, %s)) DESC"""
        % (PAID, FROM, W, PAID), params)]

    # ---- why minutes were given away ----
    free_reasons = [{'reason': (nt or 'No note'), 'count': n(cnt), 'minutes': n(mins)}
                    for nt, cnt, mins in rows(
        """SELECT TOP 20 ps.Note, COUNT(*), SUM(ISNULL(ps.PackageMinutes,0))
           %s WHERE %s AND %s = 0
           GROUP BY ps.Note ORDER BY SUM(ISNULL(ps.PackageMinutes,0)) DESC"""
        % (FROM, W, PAID), params)]

    conn.close()
    return {'totals': totals, 'by_month': by_month, 'by_agent': by_agent,
            'top_accounts': top_accounts, 'recent': recent,
            'refund_reasons': refund_reasons, 'free_reasons': free_reasons,
            'date_from': date_from, 'date_to': date_to}


def payment_people(kind_wanted='agents', search=''):
    """Names for the agent and account pickers."""
    conn = _connect()
    cu = conn.cursor()
    out = []
    like = '%' + (search or '') + '%'
    if kind_wanted == 'agents':
        cu.execute("""SELECT DISTINCT TOP 200 e.Id, e.FirstName, e.LastName, e.Extension
                      FROM Employee e JOIN PackageSold ps ON ps.EmployeId = e.Id
                      WHERE (%s = '' OR e.FirstName + ' ' + e.LastName LIKE %s)
                      ORDER BY e.FirstName""", (search or '', like))
    else:
        cu.execute("""SELECT TOP 60 a.Id, a.FirstName, a.LastName, a.Phone
                      FROM Account a
                      WHERE a.FirstName + ' ' + a.LastName LIKE %s OR a.Phone LIKE %s
                      ORDER BY a.LastName""", (like, like))
    while True:
        r = cu.fetchone()
        if not r:
            break
        out.append({'id': int(r[0]), 'name': ('%s %s' % (r[1] or '', r[2] or '')).strip(),
                    'extra': r[3]})
    conn.close()
    return out


def schema_report(database=None, include_samples=False, sample_values=3):
    """A full map of the database: every table, its columns and types, its keys,
    and — most usefully — how the tables link to each other.

    The relationships matter more than anything else here. Knowing that
    PackageSold.EmployeeId points at Employee.Id is what makes a report
    possible; without it every join is a guess.
    """
    db = database or NAME
    conn = _connect()
    k = kind()
    cur = conn.cursor()

    def rows_of(sql, params=None):
        cu = conn.cursor()
        cu.execute(sql, params) if params else cu.execute(sql)
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            out.append(r)
        return out

    if k == 'mssql':
        try:
            conn.cursor().execute('USE [%s]' % _safe(db))
        except Exception:
            pass

    tables = {}

    # columns
    cols, problem = _searchable_columns(conn, k, db, True)
    if not cols:
        conn.close()
        raise RuntimeError('Could not read the schema of %s — %s' % (db, problem))

    # richer column detail where the dialect allows it
    detail = {}
    try:
        if k == 'mssql':
            for t, cname, ctype, ln, nullable, ident in rows_of(
                    """SELECT t.name, c.name, ty.name, c.max_length, c.is_nullable, c.is_identity
                       FROM sys.tables t
                       JOIN sys.columns c ON c.object_id = t.object_id
                       JOIN sys.types ty ON ty.user_type_id = c.user_type_id"""):
                detail[(t, cname)] = {'type': ty_fmt(ctype, ln), 'nullable': bool(nullable),
                                      'identity': bool(ident)}
        else:
            for t, cname, ctype, nullable in rows_of(
                    """SELECT table_name, column_name, data_type, is_nullable
                       FROM information_schema.columns WHERE table_schema = %s""", (db,)):
                detail[(t, cname)] = {'type': ctype, 'nullable': str(nullable).lower() == 'yes',
                                      'identity': False}
    except Exception:
        pass

    for t, cname, ctype in cols:
        d = tables.setdefault(t, {'table': t, 'columns': [], 'primary_key': [],
                                  'foreign_keys': [], 'referenced_by': [], 'rows': 0})
        info = detail.get((t, cname), {})
        d['columns'].append({'name': cname, 'type': info.get('type', str(ctype)),
                             'nullable': info.get('nullable'), 'identity': info.get('identity')})

    # row counts
    try:
        if k == 'mssql':
            for t, n in rows_of("""SELECT t.name, SUM(p.rows) FROM sys.tables t
                                   JOIN sys.partitions p ON p.object_id = t.object_id
                                    AND p.index_id IN (0,1) GROUP BY t.name"""):
                if t in tables:
                    tables[t]['rows'] = int(n or 0)
        elif k == 'mysql':
            for t, n in rows_of("""SELECT table_name, table_rows FROM information_schema.tables
                                   WHERE table_schema = %s""", (db,)):
                if t in tables:
                    tables[t]['rows'] = int(n or 0)
        else:
            for t, n in rows_of('SELECT relname, n_live_tup FROM pg_stat_user_tables'):
                if t in tables:
                    tables[t]['rows'] = int(n or 0)
    except Exception:
        pass

    # primary keys
    try:
        if k == 'mssql':
            pk_rows = rows_of("""SELECT t.name, c.name FROM sys.indexes i
                                 JOIN sys.index_columns ic ON ic.object_id = i.object_id
                                  AND ic.index_id = i.index_id
                                 JOIN sys.columns c ON c.object_id = ic.object_id
                                  AND c.column_id = ic.column_id
                                 JOIN sys.tables t ON t.object_id = i.object_id
                                 WHERE i.is_primary_key = 1""")
        else:
            pk_rows = rows_of("""SELECT k.table_name, k.column_name
                                 FROM information_schema.table_constraints c
                                 JOIN information_schema.key_column_usage k
                                   ON k.constraint_name = c.constraint_name
                                 WHERE c.constraint_type = 'PRIMARY KEY'
                                   AND c.table_schema = %s""", (db,))
        for t, cname in pk_rows:
            if t in tables:
                tables[t]['primary_key'].append(cname)
    except Exception:
        pass

    # relationships — the part that makes joins possible
    try:
        if k == 'mssql':
            fk_rows = rows_of("""SELECT pt.name, pc.name, rt.name, rc.name, fk.name
                                 FROM sys.foreign_keys fk
                                 JOIN sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id
                                 JOIN sys.tables pt ON pt.object_id = fkc.parent_object_id
                                 JOIN sys.columns pc ON pc.object_id = fkc.parent_object_id
                                  AND pc.column_id = fkc.parent_column_id
                                 JOIN sys.tables rt ON rt.object_id = fkc.referenced_object_id
                                 JOIN sys.columns rc ON rc.object_id = fkc.referenced_object_id
                                  AND rc.column_id = fkc.referenced_column_id""")
        else:
            fk_rows = rows_of("""SELECT k.table_name, k.column_name,
                                        k.referenced_table_name, k.referenced_column_name,
                                        k.constraint_name
                                 FROM information_schema.key_column_usage k
                                 WHERE k.referenced_table_name IS NOT NULL
                                   AND k.table_schema = %s""", (db,))
        for pt, pc, rt, rc, name in fk_rows:
            if pt in tables:
                tables[pt]['foreign_keys'].append({'column': pc, 'points_to': '%s.%s' % (rt, rc)})
            if rt in tables:
                tables[rt]['referenced_by'].append({'from': '%s.%s' % (pt, pc)})
    except Exception:
        pass

    # optional: a few real values per column, which often explain a column
    # better than its name does
    if include_samples:
        q_ = '[%s]' if k == 'mssql' else ('"%s"' if k == 'postgres' else '`%s`')
        for t, d in list(tables.items()):
            if d['rows'] == 0:
                continue
            try:
                names = [c['name'] for c in d['columns']][:25]
                sel = ', '.join(q_ % n for n in names)
                top = ('SELECT TOP %d %s FROM %s' % (sample_values, sel, q_ % t)) if k == 'mssql' \
                      else ('SELECT %s FROM %s LIMIT %d' % (sel, q_ % t, sample_values))
                got = rows_of(top)
                for i, cname in enumerate(names):
                    vals = [str(_plain(r[i]))[:40] for r in got if r[i] is not None]
                    if vals:
                        for cc in d['columns']:
                            if cc['name'] == cname:
                                cc['examples'] = vals[:sample_values]
            except Exception:
                continue

    conn.close()
    ordered = sorted(tables.values(), key=lambda d: -d['rows'])
    return {'database': db, 'kind': k, 'tables': ordered,
            'table_count': len(ordered),
            'column_count': sum(len(d['columns']) for d in ordered),
            'relationship_count': sum(len(d['foreign_keys']) for d in ordered)}


def ty_fmt(name, max_length):
    """varchar(50) reads better than varchar."""
    n = str(name)
    if n.lower() in ('varchar', 'nvarchar', 'char', 'nchar', 'varbinary', 'binary'):
        try:
            L = int(max_length)
            if L == -1:
                return '%s(max)' % n
            if n.lower().startswith('n'):
                L = L // 2
            return '%s(%d)' % (n, L)
        except Exception:
            pass
    return n


def schema_markdown(rep):
    """The schema as plain text — easy to read, easy to send to someone."""
    L = []
    L.append('# Database: %s  (%s)' % (rep['database'], rep['kind']))
    L.append('%d tables · %d columns · %d relationships'
             % (rep['table_count'], rep['column_count'], rep['relationship_count']))
    L.append('')
    L.append('## Tables by size')
    for d in rep['tables'][:40]:
        L.append('- %s — %s rows, %d columns' % (d['table'], format(d['rows'], ','), len(d['columns'])))
    L.append('')
    for d in rep['tables']:
        L.append('')
        L.append('## %s  (%s rows)' % (d['table'], format(d['rows'], ',')))
        if d['primary_key']:
            L.append('Primary key: %s' % ', '.join(d['primary_key']))
        for c in d['columns']:
            bits = [c['name'], c['type']]
            if c.get('identity'):
                bits.append('identity')
            if c.get('nullable') is False:
                bits.append('required')
            line = '  - %s' % '  '.join(bits)
            if c.get('examples'):
                line += '   e.g. ' + ' | '.join(c['examples'])
            L.append(line)
        if d['foreign_keys']:
            L.append('  Links to:')
            for fk in d['foreign_keys']:
                L.append('    - %s -> %s' % (fk['column'], fk['points_to']))
        if d['referenced_by']:
            L.append('  Linked from: %s' % ', '.join(r['from'] for r in d['referenced_by'][:12]))
    return '\n'.join(L)


def find_topic(topic, database=None, max_tables=60):
    """Find which tables hold a KIND of data — payments, orders, customers.

    Answers "where are the payments?" by looking at column NAMES rather than
    values: a table with amount, paid_date, card_last4 and currency is a
    payments table whatever it happens to be called. Tables are ranked by how
    many matching columns they have and how many rows they hold, because the
    real table is usually both the best match and a big one.
    """
    words = TOPIC_WORDS.get((topic or '').lower())
    if not words:
        words = [w.strip().lower() for w in str(topic or '').split(',') if len(w.strip()) > 2]
    if not words:
        raise RuntimeError('choose a topic, or type your own words separated by commas')

    db = database or NAME
    conn = _connect()
    k = kind()
    cols, problem = _searchable_columns(conn, k, db, db == NAME)
    if problem and not cols:
        conn.close()
        raise RuntimeError('Could not list columns of %s — %s' % (db, problem))

    by_table = {}
    for tname, cname, ctype in cols:
        low = str(cname).lower()
        hit = [w for w in words if w in low]
        if hit:
            d = by_table.setdefault(tname, {'table': tname, 'matched': [], 'score': 0})
            d['matched'].append({'column': cname, 'type': str(ctype), 'because': hit[0]})
            d['score'] += 1

    # row counts make the difference between a lookup table and the real thing
    counts = {}
    try:
        cur = conn.cursor()
        if k == 'mssql':
            cur.execute("""SELECT t.name, SUM(p.rows) FROM sys.tables t
                           JOIN sys.partitions p ON p.object_id = t.object_id
                            AND p.index_id IN (0,1) GROUP BY t.name""")
        elif k == 'mysql':
            cur.execute("""SELECT table_name, table_rows FROM information_schema.tables
                           WHERE table_schema = %s""", (db,))
        else:
            cur.execute('SELECT relname, n_live_tup FROM pg_stat_user_tables')
        while True:
            r = cur.fetchone()
            if not r:
                break
            counts[r[0]] = int(r[1] or 0)
    except Exception:
        pass
    conn.close()

    out = []
    for d in by_table.values():
        d['rows'] = counts.get(d['table'], 0)
        # a table with several matching columns AND real data ranks highest
        d['rank'] = d['score'] * 10 + min(20, (d['rows'] ** 0.25) if d['rows'] > 0 else 0)
        out.append(d)
    out.sort(key=lambda d: -d['rank'])
    return {'topic': topic, 'words': words, 'database': db,
            'tables': out[:max_tables], 'total_matched': len(out),
            'columns_scanned': len(cols)}


def find_value(value, database=None, all_databases=False,
               budget_seconds=150, max_checks=20000, count_matches=True):
    """Find every place a value appears.

    Give it something you can see on a CMS screen — an extension, an order
    number, an email — and it reports every table and column that contains it,
    how many rows match in each, and an example. Optionally across every
    database on the server, not just the configured one.

    Read-only and bounded: each column is probed with a single cheap lookup, and
    the whole thing stops at a time budget so it can't hang the page.
    """
    import time
    value = str(value or '').strip()
    if len(value) < 2:
        raise RuntimeError('give at least two characters to look for')

    k = kind()
    started = time.time()
    numeric = value.lstrip('-').isdigit()
    like = '%' + value + '%'
    TEXT = ('varchar', 'nvarchar', 'char', 'nchar', 'text', 'ntext', 'character varying', 'string')
    NUM = ('int', 'bigint', 'smallint', 'tinyint', 'numeric', 'decimal', 'integer', 'money', 'float', 'real')

    conn = _connect(); cur = conn.cursor()

    # which databases to look through
    if all_databases and k in ('mssql', 'mysql'):
        try:
            targets = [d for d in databases()['databases']
                       if d.lower() not in ('master', 'tempdb', 'model', 'msdb',
                                            'information_schema', 'performance_schema',
                                            'mysql', 'sys')]
        except Exception:
            targets = [database or NAME]
    else:
        targets = [database or NAME]

    hits, checked, skipped, candidates = [], 0, 0, 0
    errors, scanned_dbs, listing_problems = [], [], []
    stopped_early = False

    for db in targets:
        if time.time() - started > budget_seconds:
            stopped_early = True
            break
        is_current = (db == NAME)
        cols, problem = _searchable_columns(conn, k, db, is_current)
        if problem:
            listing_problems.append('%s: %s' % (db, problem))
            continue
        scanned_dbs.append({'database': db, 'columns': len(cols)})

        for tname, cname, ctype in cols:
            if time.time() - started > budget_seconds or checked >= max_checks:
                stopped_early = True
                break
            t = str(ctype).lower()
            is_text = any(x in t for x in TEXT)
            is_num = numeric and any(t == x or t.startswith(x) for x in NUM)
            if not (is_text or is_num):
                continue
            try:
                _safe(tname); _safe(cname)
            except Exception:
                skipped += 1
                continue
            candidates += 1
            target = _qualified(tname, None if is_current else db)
            q_ = '[%s]' if k == 'mssql' else ('"%s"' if k == 'postgres' else '`%s`')
            col = q_ % cname
            try:
                if is_text:
                    sql = ('SELECT TOP 1 %s FROM %s WHERE %s LIKE %%s' % (col, target, col)) if k == 'mssql' \
                          else ('SELECT %s FROM %s WHERE %s LIKE %%s LIMIT 1' % (col, target, col))
                    cur.execute(sql, (like,))
                else:
                    sql = ('SELECT TOP 1 %s FROM %s WHERE %s = %%s' % (col, target, col)) if k == 'mssql' \
                          else ('SELECT %s FROM %s WHERE %s = %%s LIMIT 1' % (col, target, col))
                    cur.execute(sql, (int(value),))
                checked += 1
                row = cur.fetchone()
                if not row:
                    continue

                hit = {'database': db, 'table': tname, 'column': cname,
                       'type': str(ctype), 'example': _plain(row[0]), 'matches': None}
                # only now, on a real hit, is a full count worth paying for
                if count_matches:
                    try:
                        if is_text:
                            cur.execute('SELECT COUNT(*) FROM %s WHERE %s LIKE %%s' % (target, col), (like,))
                        else:
                            cur.execute('SELECT COUNT(*) FROM %s WHERE %s = %%s' % (target, col), (int(value),))
                        hit['matches'] = int(cur.fetchone()[0] or 0)
                    except Exception:
                        pass
                hits.append(hit)
            except Exception as e:
                skipped += 1
                if len(errors) < 8:
                    errors.append('%s.%s.%s: %s' % (db, tname, cname, str(e)[:110]))
                continue

    conn.close()

    # Nothing listed anywhere? Ask the server why, now, rather than making
    # someone click a second button to find out.
    why = None
    if not scanned_dbs:
        try:
            why = diagnose()
        except Exception as e:
            why = {'meaning': 'could not run the permission check: ' + str(e)[:140]}

    hits.sort(key=lambda x: -(x.get('matches') or 0))
    tables = sorted({(h['database'], h['table']) for h in hits})
    return {
        'value': value,
        'database': database or NAME,
        'searched_databases': scanned_dbs,
        'all_databases': bool(all_databases),
        'hits': hits,
        'tables': ['%s.%s' % (d, t) for d, t in tables],
        'columns_found': sum(s['columns'] for s in scanned_dbs),
        'searchable_columns': candidates,
        'columns_checked': checked,
        'columns_skipped': skipped,
        'listing_problems': listing_problems,
        'errors': errors,
        'stopped_early': stopped_early,
        'seconds': round(time.time() - started, 1),
        'why': why,
    }


def columns(table, database=None):
    """Column names and types for one table."""
    _safe(table)
    conn = _connect(); c = conn.cursor()
    if kind() == 'mysql':
        c.execute('DESCRIBE `%s`' % table)
        cols = [{'name': r[0], 'type': str(r[1])} for r in c.fetchall()]
    else:
        c.execute("""SELECT column_name, data_type FROM information_schema.columns
                     WHERE table_name = %s ORDER BY ordinal_position""", (table,))
        cols = [{'name': r[0], 'type': r[1]} for r in c.fetchall()]
    conn.close()
    return {'table': table, 'columns': cols}


def sample(table, limit=15, database=None):
    """A few rows, so the meaning of each column is obvious at a glance."""
    limit = max(1, min(200, int(limit)))
    target = _qualified(table, database)
    conn = _connect(); c = conn.cursor()
    k = kind()
    if k == 'mssql':
        q = 'SELECT TOP %d * FROM %s' % (limit, target)       # SQL Server has no LIMIT
    else:
        q = 'SELECT * FROM %s LIMIT %d' % (target, limit)
    c.execute(q)
    names = [d[0] for d in c.description]
    rows = [[_plain(v) for v in r] for r in c.fetchall()]
    conn.close()
    return {'table': table, 'columns': names, 'rows': rows}


def fetch_events(mapping, date_from, date_to):
    """Read clock events for a date range using the discovered column mapping.

    mapping = {
        'table':        'agent_clocker',
        'employee':     'EmployeeId',      # who
        'time':         'Created',         # when
        'status':       'Status',          # In / OnBreak / Out
        'break_minutes':'BreakMinutes',    # optional
        'break_reason': 'BreakReason',     # optional
    }
    """
    for key in ('table', 'employee', 'time', 'status'):
        if not mapping.get(key):
            raise RuntimeError('mapping is missing "%s"' % key)
    t = mapping['table']
    _safe(t)
    cols = [mapping['employee'], mapping['time'], mapping['status']]
    for opt in ('break_minutes', 'break_reason'):
        cols.append(mapping.get(opt) or None)
    for cname in cols:
        if cname:
            _safe(cname)

    k = kind()
    q_ = '[%s]' if k == 'mssql' else ('"%s"' if k == 'postgres' else '`%s`')
    select = ', '.join(q_ % c for c in cols if c)
    # MySQL, PostgreSQL and SQL Server (via pymssql) all take %s placeholders,
    # so the dates stay parameters and never get pasted into the SQL text.
    sql = ('SELECT %s FROM %s WHERE %s >= %%s AND %s < %%s ORDER BY %s'
           % (select, q_ % t, q_ % mapping['time'], q_ % mapping['time'], q_ % mapping['time']))

    conn = _connect(); c = conn.cursor()
    c.execute(sql, (date_from + ' 00:00:00', date_to + ' 23:59:59'))
    raw = c.fetchall()
    conn.close()

    has_bm = bool(mapping.get('break_minutes'))
    has_br = bool(mapping.get('break_reason'))
    events = []
    for r in raw:
        i = 3
        bm = r[i] if has_bm else None
        if has_bm:
            i += 1
        br = r[i] if has_br else None
        events.append({
            'employee_name': str(r[0]).strip(),
            'event_time': _plain(r[1]),
            'status': str(r[2]).strip(),
            'break_minutes': float(bm) if bm not in (None, '') else None,
            'break_reason': str(br).strip() if br not in (None, '') else None,
        })
    return events


def _safe(name):
    """Table and column names come from a saved mapping, not from a user typing
    SQL — this makes sure nothing but a plain identifier can ever reach a query."""
    import re
    if not re.fullmatch(r'[A-Za-z0-9_$]{1,64}', str(name or '')):
        raise RuntimeError('unsafe table or column name: %r' % name)
    return name


def _plain(v):
    """Turns a database value into something JSON can carry.

    Opening hours come back as a bare time, which json refuses — that is what
    broke the settings page. uuid and memoryview appear in this database too.
    """
    from datetime import datetime, date, time, timedelta
    from decimal import Decimal
    import uuid as _uuid
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    if isinstance(v, time):
        return v.strftime('%H:%M') if not v.second else v.strftime('%H:%M:%S')
    if isinstance(v, _uuid.UUID):
        return str(v)
    if isinstance(v, memoryview):
        return bytes(v).decode('utf-8', 'replace')
    if isinstance(v, timedelta):
        return str(v)
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (bytes, bytearray)):
        return v.decode('utf-8', 'replace')
    return v


# ───────────────────────── payroll: live reads ─────────────────────────────
# Three plain reads the Timesheet and Payroll pages are built on. Everything is
# keyed by Employee.Id, never by a name, so two people with the same first name
# — or one person the CMS shows under a nickname — cannot be mixed up.

def _all_rows(cu):
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        out.append(r)
    return out


def _rate_dollars(v):
    """Employee.HourlyRate as dollars. The column is a whole number, and the CMS
    shows rates like 6.25, so it is held in cents — but a value under 100 can
    only be dollars, so that is honoured too rather than turned into pennies."""
    if v is None:
        return None
    try:
        f = float(v)
    except Exception:
        return None
    if f <= 0:
        return None
    return round(f / 100.0, 4) if f >= 100 else round(f, 4)


def payroll_people():
    """Everyone in Employee with what payroll needs: name, extension, hourly
    rate, how they are paid (PaymentType), and whether they have left."""
    conn = _connect(); cu = conn.cursor()
    try:
        cu.execute("""SELECT e.Id, e.FirstName, e.LastName, e.Extension, e.HourlyRate,
                             ISNULL(e.LeftFirm, 0), p.Type, e.PaymentTypeID
                      FROM Employee e
                      LEFT JOIN PaymentType p ON p.Id = e.PaymentTypeID""")
        rows = _all_rows(cu)
    finally:
        conn.close()
    out = []
    for r in rows:
        out.append({
            'employee_id': int(r[0]),
            'first_name': (r[1] or '').strip(),
            'last_name': (r[2] or '').strip(),
            'extension': (str(r[3]).strip() if r[3] not in (None, '') else None),
            'hourly_rate': _rate_dollars(r[4]),
            'left_firm': bool(r[5]),
            'payment_type': ((r[6] or '').strip() or None),
            'payment_type_id': (int(r[7]) if r[7] is not None else None),
        })
    return out


def payment_types():
    """The pay methods the CMS knows — PaymentType rows, [{id, name}]."""
    conn = _connect(); cu = conn.cursor()
    try:
        cu.execute('SELECT Id, Type FROM PaymentType ORDER BY Type')
        rows = _all_rows(cu)
    finally:
        conn.close()
    return [{'id': int(r[0]), 'name': (r[1] or '').strip()} for r in rows if r[0] is not None]


_CLOCK_STATUS = {0: 'Out', 1: 'In', 2: 'OnBreak'}


def clocker_between(dt_from, dt_to):
    """Raw clock events between two moments, oldest first.

    Status is the column that matters (0 out, 1 in, 2 on a break). InOut is a
    dead column on most rows, but a few old rows carry only that, so it is read
    as a fallback rather than dropping them."""
    conn = _connect(); cu = conn.cursor()
    try:
        cu.execute("""SELECT EmployeeId, Created, Status, InOut,
                             BreakMinutes, BreakReason, Id
                      FROM EmployeeClocker
                      WHERE Created >= %s AND Created < %s
                      ORDER BY EmployeeId, Created, Id""", (dt_from, dt_to))
        rows = _all_rows(cu)
    finally:
        conn.close()
    out = []
    for emp, created, status, inout, bm, br, rid in rows:
        if emp is None or created is None:
            continue
        st = None
        if status is not None:
            try:
                st = _CLOCK_STATUS.get(int(status))
            except Exception:
                st = None
        if st is None and inout:
            low = str(inout).strip().lower().replace(' ', '')
            st = {'in': 'In', 'out': 'Out', 'onbreak': 'OnBreak', 'break': 'OnBreak'}.get(low)
        if st is None:
            continue
        out.append({'employee_id': int(emp), 'event_time': created, 'status': st,
                    'break_minutes': (float(bm) if bm not in (None, '') else None),
                    'break_reason': (str(br).strip() if br not in (None, '') else None),
                    # the row number is the true order things happened in — the
                    # clock time is not, on the night the clocks go back
                    'cms_id': int(rid) if rid is not None else None})
    return out


def calls_between(dt_from, dt_to):
    """When each employee was actually busy with a customer: {employee_id: [(start, end)]}.

    Used for one rule only — overtime is paid for a stretch in which the agent
    took a call. Missed calls do not count; an outbound call does.

    A call whose end was never written (Ended empty, or no later than its
    start) used to count only as the moment it began — so a long call that
    started before the shift ended and ran past it looked like no call at all
    in the overtime (Marlon, ext 325, 10/14, on a call until 8:16 PM). Such a
    call now ends when the agent's work on it ended. The agent's own work on
    customer accounts counts as well — that is the call's notes and orders,
    finished after hanging up — capped at two hours per piece of work."""
    conn = _connect(); cu = conn.cursor()
    try:
        cu.execute("""SELECT e.Id, COALESCE(c.PickedUpTime, c.Started), c.Ended, w.EndTime
                      FROM PhoneCallsLog c
                      JOIN Employee e
                        ON CAST(e.Extension AS varchar(32)) =
                           COALESCE(NULLIF(LTRIM(RTRIM(c.PickedUpBy)), ''),
                                                  NULLIF(LTRIM(RTRIM(c.Agent)), ''))
                      LEFT JOIN AccountWork w ON w.Id = c.AccountWorkId
                      WHERE c.Started >= %s AND c.Started < %s
                        AND (ISNULL(c.IsMissed, 0) = 0 OR ISNULL(c.IsOutbound, 0) = 1)""",
                   (dt_from, dt_to))
        rows = _all_rows(cu)
        try:
            cu.execute("""SELECT EmployeeId, StartTime, EndTime FROM AccountWork
                          WHERE StartTime >= %s AND StartTime < %s""", (dt_from, dt_to))
            work = _all_rows(cu)
        except Exception as e:
            print('[cms] account work for overtime: ' + str(e)[:120])
            work = []
    finally:
        conn.close()
    from datetime import timedelta as _td
    out = {}
    for emp, start, end, work_end in rows:
        if emp is None or start is None:
            continue
        if not end or end <= start:
            end = work_end if (work_end and work_end > start and work_end - start <= _td(hours=4)) else start
        out.setdefault(int(emp), []).append((start, end))
    for emp, start, end in work:
        if emp is None or start is None:
            continue
        if not end or end <= start or end - start > _td(hours=2):
            end = start
        out.setdefault(int(emp), []).append((start, end))
    return out


def clocker_events(date_from, date_to, employee_id=None, limit=3000):
    """The old CMS's admin Employee Clocker page: every clock-in, break and
    clock-out, newest first, with who and when. Times are New York, as stored.

    A Status 1 row straight after a Status 2 row is someone coming back from a
    break, not starting a new shift, so it is labelled that way. The day before
    the range is read too, so the first row in the range is labelled right.
    """
    import datetime as _dt
    d0 = _dt.date.fromisoformat(str(date_from)[:10])
    d1 = _dt.date.fromisoformat(str(date_to)[:10]) + _dt.timedelta(days=1)
    look = d0 - _dt.timedelta(days=1)
    conn = _connect(); cu = conn.cursor()
    where = 'c.Created >= %s AND c.Created < %s'
    args = [look.isoformat(), d1.isoformat()]
    if employee_id:
        where += ' AND c.EmployeeId = %s'
        args.append(int(employee_id))
    cu.execute("""SELECT TOP %d * FROM (
                    SELECT c.Id, c.EmployeeId, c.Created, c.Status, c.BreakMinutes, c.BreakReason,
                           LAG(c.Status) OVER (PARTITION BY c.EmployeeId ORDER BY c.Created, c.Id) AS Prev,
                           LEAD(c.Created) OVER (PARTITION BY c.EmployeeId ORDER BY c.Created, c.Id) AS NextAt,
                           e.FirstName, e.LastName, e.Extension
                    FROM EmployeeClocker c
                    LEFT JOIN Employee e ON e.Id = c.EmployeeId
                    WHERE %s) x
                  WHERE x.Created >= %%s
                  ORDER BY x.Created DESC, x.Id DESC""" % (int(limit), where),
               tuple(args) + (d0.isoformat(),))
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        status = int(r[3]) if r[3] is not None else None
        prev = int(r[6]) if r[6] is not None else None
        if status == 2:
            kind = 'break'
        elif status == 1:
            kind = 'back' if prev == 2 else 'in'
        elif status == 0:
            kind = 'out'
        else:
            kind = 'other'
        lasted = None
        if r[7] is not None and r[2] is not None:
            try:
                a, b = r[2], r[7]
                if isinstance(a, str): a = _dt.datetime.fromisoformat(a[:19])
                if isinstance(b, str): b = _dt.datetime.fromisoformat(b[:19])
                lasted = int((b - a).total_seconds())
            except Exception:
                lasted = None
        out.append({'id': int(r[0]), 'employee_id': int(r[1]),
                    'name': ('%s %s' % (r[8] or '', r[9] or '')).strip() or ('#%s' % r[1]),
                    'extension': (r[10] or '').strip(),
                    'at': _plain(r[2]), 'kind': kind, 'status': status,
                    'break_minutes': int(r[4]) if r[4] is not None else None,
                    'break_reason': r[5], 'lasted_seconds': lasted})
    conn.close()
    return out


def clocked_on_now(hours=20):
    """Who is on the clock right now — their latest row is in or on a break,
    and it is recent enough to be this shift rather than a forgotten clock-out."""
    conn = _connect(); cu = conn.cursor()
    cu.execute("""SELECT c.EmployeeId, c.Status, c.Created, c.BreakMinutes, c.BreakReason,
                         e.FirstName, e.LastName, e.Extension,
                         DATEDIFF(second, c.Created, GETDATE())
                  FROM EmployeeClocker c
                  JOIN (SELECT EmployeeId, MAX(Id) AS mid FROM EmployeeClocker
                        WHERE Created > DATEADD(hour, -%d, GETDATE()) GROUP BY EmployeeId) m
                    ON m.mid = c.Id
                  LEFT JOIN Employee e ON e.Id = c.EmployeeId
                  WHERE c.Status IN (1, 2)
                  ORDER BY e.FirstName, e.LastName""" % int(hours))
    out = []
    while True:
        r = cu.fetchone()
        if not r:
            break
        out.append({'employee_id': int(r[0]), 'status': 'break' if r[1] == 2 else 'in',
                    'since': _plain(r[2]), 'break_minutes': r[3], 'break_reason': r[4],
                    'name': ('%s %s' % (r[5] or '', r[6] or '')).strip(),
                    'extension': (r[7] or '').strip(), 'seconds': int(r[8] or 0)})
    conn.close()
    return out


def _sms_contacts(cu, account_id):
    """Everyone this account has ever texted with, newest first — over ALL its
    messages, like the old CMS's contact list. The message list itself is
    capped at the newest 300, and a busy shared account (ProClick SMS) goes
    past 300 quickly, so a person who texted today could be missing from the
    list entirely."""
    cu.execute("""SELECT TOP 500 ContactNumber, MAX(smsDate), COUNT(*),
                         SUM(CASE WHEN ISNULL(smsNotRead,0)=1 AND InOut='In' THEN 1 ELSE 0 END)
                  FROM SMSLog WHERE AccountId = %s AND ISNULL(ContactNumber,'') <> ''
                  GROUP BY ContactNumber ORDER BY MAX(smsDate) DESC""", (int(account_id),))
    return [{'contact': r[0], 'last': _plain(r[1]), 'count': int(r[2] or 0),
             'unread': int(r[3] or 0)} for r in cu.fetchall()]


def contact_texts(account_id, contact):
    """All messages between this account and one number (newest 500)."""
    d = ''.join(ch for ch in str(contact or '') if ch.isdigit())
    if not d:
        return []
    tail = d[-10:] if len(d) >= 10 else d
    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute("""SELECT TOP 500 smsDate, InOut, ContactNumber, message, MediaURL, ISNULL(smsNotRead, 0), Id
                      FROM SMSLog WHERE AccountId = %s
                        AND (ContactNumber = %s OR ContactNumber LIKE %s)
                      ORDER BY smsDate DESC""", (int(account_id), tail, '%' + tail))
        out = []
        for r in cu.fetchall():
            u = str(r[4] or '').lower().split('?')[0]
            if u.endswith('.smil') or u.endswith('.xml') or 'smil' in u.rsplit('/', 1)[-1]:
                continue
            out.append({'id': int(r[6]), 'when': _plain(r[0]), 'direction': r[1], 'from_to': r[2],
                        'message': r[3], 'media': r[4], 'unread': bool(r[5]),
                        'is_picture': u.endswith(('.jpg', '.jpeg', '.png', '.gif', '.webp', '.heic', '.bmp'))})
        return out
    finally:
        conn.close()


def account_texts(account_id, with_contacts=False):
    """Only the texts for one account — what the Texts tab checks every few
    seconds for new messages. The full customer read pulls calls, payments,
    notes and more; doing all of that every ten seconds just to spot a new text
    was the heaviest thing an open customer page did."""
    def layout(url):
        u = str(url or '').lower().split('?')[0]
        return u.endswith('.smil') or u.endswith('.xml') or 'smil' in u.rsplit('/', 1)[-1]

    def picture(url):
        u = str(url or '').lower().split('?')[0]
        return u.endswith(('.jpg', '.jpeg', '.png', '.gif', '.webp', '.heic', '.bmp'))

    conn = _connect()
    try:
        cu = conn.cursor()
        cu.execute("""SELECT TOP 300 smsDate, InOut, ContactNumber, message, MediaURL, ISNULL(smsNotRead, 0), Id
                      FROM SMSLog WHERE AccountId = %s ORDER BY smsDate DESC""", (int(account_id),))
        out = []
        while True:
            r = cu.fetchone()
            if not r:
                break
            if layout(r[4]):
                continue
            out.append({'id': int(r[6]), 'when': _plain(r[0]), 'direction': r[1], 'from_to': r[2],
                        'message': r[3], 'media': r[4], 'unread': bool(r[5]),
                        'is_picture': picture(r[4])})
        if with_contacts:
            try:
                return out, _sms_contacts(cu, account_id)
            except Exception:
                return out, None
        return out
    finally:
        conn.close()



def _os_env(k, default=''):
    import os
    return os.getenv(k, default)


def waiting_why(overlay=None):
    """For each caller holding right now: which line they dialled, who the
    phone system already tried, and who is enrolled to answer that line and
    what each of those people is doing. Answers "why is someone waiting when
    people are free?" with names instead of guesses."""
    w = waiting_now()
    if w.get('error'):
        return w
    try:
        rows, m = companies_full()
    except Exception:
        rows, m = [], {}
    by_id = {r['id']: r for r in rows}

    conn = _connect(); cu = conn.cursor()
    names = _extension_names(cu)

    # the trail each waiting call has walked so far
    ids = [x['call_id'] for x in w['waiting']]
    trail = {}
    link = _queue_link_column(cu) if ids else None
    if ids and link:
        try:
            marks = ', '.join(['%s'] * len(ids[:40]))
            cu.execute("""SELECT [%s], Info, Created FROM QueueInfo
                          WHERE [%s] IN (%s) ORDER BY Id""" % (link, link, marks),
                       tuple(ids[:40]))
            for cid, info, created in cu.fetchall():
                trail.setdefault(int(cid), []).append(((info or '').strip(), created))
        except Exception as e:
            w['trail_error'] = str(e)[:160]

    # who is enrolled for which business line
    comp_ids = set()
    for x in w['waiting']:
        x['company_id'] = company_id_for(x['called'], m)
        if x['company_id']:
            comp_ids.add(x['company_id'])
    enrolled = {}
    if comp_ids:
        try:
            marks = ', '.join(['%s'] * len(comp_ids))
            cu.execute("""SELECT CompanyId, EmployeeId FROM EmployeeCompanyRelations
                          WHERE ISNULL(Enroled, 0) = 1 AND CompanyId IN (%s)""" % marks,
                       tuple(comp_ids))
            for cid, eid in cu.fetchall():
                enrolled.setdefault(int(cid), set()).add(int(eid or 0))
        except Exception as e:
            w['enrolled_error'] = str(e)[:160]
    conn.close()

    try:
        live = agents_live()
        if overlay:
            overlay(live)        # who is really on a call, from the call records
    except Exception as e:
        live = []
        w['live_error'] = str(e)[:160]

    def state(a):
        ph = (a.get('phone') or '').upper()
        if not a.get('clocked_in'):
            return 'off'
        if ph in ('IN_USE', 'BUSY', 'ONHOLD'):
            return 'on_call'
        if ph == 'RINGING':
            return 'ringing'
        if a.get('on_break'):
            return 'break'
        if a.get('dnd'):
            return 'dnd'
        if ph in ('UNAVAILABLE', 'INVALID', 'UNKNOWN', ''):
            return 'phone_off'
        return 'free'

    floor = {}
    for a in live:
        s = state(a)
        a['state'] = s
        floor[s] = floor.get(s, 0) + 1
    w['floor'] = floor
    w['free_phone_off'] = [{'name': a['name'], 'extension': a['extension'],
                            'phone': a.get('phone') or ''}
                           for a in live if a['state'] == 'phone_off']
    by_emp = {a['employee_id']: a for a in live}

    for x in w['waiting']:
        comp = by_id.get(x['company_id']) if x['company_id'] else None
        x['line'] = comp['name'] if comp else None
        tried, last = [], None
        for info, created in trail.get(x['call_id'], []):
            low = info.lower()
            last = created
            ext = ''.join(ch for ch in info if ch.isdigit())[:6]
            if low.startswith('calling'):
                tried.append({'extension': ext, 'name': names.get(ext), 'result': 'rang',
                              'when': _plain(created)})
            elif 'did not answer' in low or 'noanswer' in low:
                for t in tried:
                    if t['extension'] == ext and t['result'] == 'rang':
                        t['result'] = 'no answer'
            elif 'busy' in low or 'congestion' in low or 'unavailable' in low:
                for t in tried:
                    if t['extension'] == ext and t['result'] == 'rang':
                        t['result'] = 'busy / unreachable'
        x['tried'] = tried
        x['last_queue_entry'] = _plain(last)
        # how long nothing has happened on this call, worked out from the
        # CMS's own clock so a browser in another time zone cannot skew it
        x['quiet_seconds'] = None
        try:
            from datetime import datetime as _dt
            st = _dt.fromisoformat(str(x['started']))
            if last is not None:
                x['quiet_seconds'] = max(0, int(x['seconds'] - (last - st).total_seconds()))
            else:
                x['quiet_seconds'] = int(x['seconds'])
        except Exception:
            pass

        # who could take this line, and what each of them is doing right now
        who = {'free': [], 'phone_off': [], 'on_call': [], 'ringing': [],
               'break': [], 'dnd': []}
        ids_for_line = enrolled.get(x['company_id'], set()) if x['company_id'] else set()
        for eid in ids_for_line:
            a = by_emp.get(eid)
            if not a or a['state'] == 'off':
                continue
            who[a['state']].append({'name': a['name'], 'extension': a['extension']})
        x['enrolled_total'] = len(ids_for_line)
        x['enrolled_now'] = who
        x['free_not_enrolled'] = 0
        if x['company_id']:
            x['free_not_enrolled'] = sum(1 for a in live if a['state'] == 'free'
                                         and a['employee_id'] not in ids_for_line)
    return w


def status_table_origin():
    """How Tmp_LiveEmployeesStatusFinal — the table the phone system reads to
    know who is clocked in, on break or on DND (Igor, Nov 15) — gets filled.
    READ ONLY: object types, definitions, what refers to it, triggers, and
    whether it agrees with the clock records right now."""
    conn = _connect(); cu = conn.cursor()
    out = {}
    def q(sql, args=()):
        try:
            cu.execute(sql, args)
            return [[_plain(v) if hasattr(v, 'year') else v for v in r] for r in cu.fetchall()]
        except Exception as e:
            return [['error', str(e)[:200]]]
    out['objects'] = q("""SELECT name, type_desc, modify_date FROM sys.objects
                          WHERE name LIKE 'Tmp_LiveEmployee%' ORDER BY name""")
    out['definitions'] = q("""SELECT o.name, o.type_desc, OBJECT_DEFINITION(o.object_id)
                              FROM sys.objects o
                              WHERE o.name LIKE 'Tmp_LiveEmployee%'
                                AND o.type IN ('V','P','FN','IF','TF')""")
    out['used_by'] = q("""SELECT o.name, o.type_desc, LEN(m.definition)
                          FROM sys.sql_modules m JOIN sys.objects o ON o.object_id = m.object_id
                          WHERE m.definition LIKE '%Tmp_LiveEmployeesStatus%'
                            AND o.name NOT LIKE 'Tmp_LiveEmployee%'""")
    out['used_by_definitions'] = q("""SELECT TOP 5 o.name, OBJECT_DEFINITION(o.object_id)
                          FROM sys.sql_modules m JOIN sys.objects o ON o.object_id = m.object_id
                          WHERE m.definition LIKE '%Tmp_LiveEmployeesStatus%'
                            AND o.name NOT LIKE 'Tmp_LiveEmployee%'""")
    out['triggers'] = q("""SELECT t.name, OBJECT_NAME(t.parent_id), t.is_disabled,
                                  OBJECT_DEFINITION(t.object_id)
                           FROM sys.triggers t
                           WHERE OBJECT_NAME(t.parent_id) IN
                             ('EmployeeClocker','NotDistrubStatus','Tmp_LiveEmployeesStatusFinal',
                              'Tmp_LiveEmployeesStatus','Employee')""")
    out['jobs'] = q("""SELECT j.name, j.enabled, s.step_name, LEFT(s.command, 400)
                       FROM msdb.dbo.sysjobs j JOIN msdb.dbo.sysjobsteps s ON s.job_id = j.job_id
                       WHERE s.command LIKE '%LiveEmployees%'""")
    # does it agree with the clock records right now?
    out['in_sync'] = q("""SELECT t.EmployeeId, t.EmployeeName, t.ClockerStatus, c.Status,
                                 t.ClockerTime, c.Created
                          FROM Tmp_LiveEmployeesStatusFinal t
                          OUTER APPLY (SELECT TOP 1 Status, Created FROM EmployeeClocker
                                       WHERE EmployeeId = t.EmployeeId AND Status IS NOT NULL
                                       ORDER BY Created DESC, Id DESC) c
                          WHERE ISNULL(t.ClockerStatus, 0) <> ISNULL(c.Status, 0)""")
    out['freshest'] = q("SELECT COUNT(*), MAX(ClockerTime), MAX(SipPhoneTime), GETDATE() "
                        "FROM Tmp_LiveEmployeesStatusFinal")
    conn.close()
    return out
