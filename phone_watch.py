"""Which phones may be used with which accounts - WATCHING ONLY (Dec 24 2026).

Nothing here stops or changes a call. It builds the list of known phones once from the last 2 years, then notes
for every incoming call whether the saved logins and cards WOULD have been locked. The report is on the admin page
"Phone Check".

A phone counts as allowed on an account when
  * it is the account's main number, or
  * the owner added it himself (main number, press 7 - see _owner_numbers_pass in server.py), or
  * it was one of the account's other saved numbers on the day the list was built, or
  * in the 2 years before that day it was used on 2 different days on calls billed to that account - unless that same
    phone was used that way on 5 or more accounts, or it is a staff member's phone.
Calls where more than one account was worked on never count. The list does not grow by itself afterwards: otherwise
somebody could get a phone onto it just by calling twice.
"""
import json
import re
import time
from datetime import timedelta

MAX_ACCOUNTS = 4            # a phone used on more accounts than this is shared: never allowed automatically
_READY = {'ok': False}


def ten(p):
    d = re.sub(r'\D', '', str(p or ''))[-10:]
    return '' if len(d) != 10 or d[0] in '01' or len(set(d)) < 3 else d


def many(t):
    return {x for x in (ten(y) for y in re.findall(r'\+?\d[\d\-\(\) \.]{8,}\d', str(t or ''))) if x}


def tables(get_db):
    if _READY['ok']:
        return
    conn = get_db(); c = conn.cursor()
    c.execute("""CREATE TABLE IF NOT EXISTS allowed_phones (
        phone TEXT NOT NULL, account_id INTEGER NOT NULL, how TEXT NOT NULL, ok BOOLEAN NOT NULL,
        added TIMESTAMP DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (phone, account_id))""")
    c.execute("""CREATE TABLE IF NOT EXISTS phone_watch (
        work_id INTEGER PRIMARY KEY, call_id INTEGER, at TIMESTAMP, phone TEXT, account_id INTEGER, customer TEXT, agent TEXT,
        ok BOOLEAN NOT NULL, why TEXT, opened BOOLEAN DEFAULT FALSE)""")
    c.execute('CREATE INDEX IF NOT EXISTS idx_phone_watch_at ON phone_watch(at)')
    conn.commit(); conn.close()
    _READY['ok'] = True


def _get(c, key):
    c.execute('SELECT value FROM app_settings WHERE key = %s', (key,))
    r = c.fetchone()
    return r[0] if r else None


def _put(c, key, v):
    c.execute("""INSERT INTO app_settings (key, value, updated_at) VALUES (%s, %s, CURRENT_TIMESTAMP)
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = CURRENT_TIMESTAMP""", (key, v))


def owner(get_db, account_ids, phone, add):
    """The owner added or removed a phone with 7."""
    tables(get_db)
    conn = get_db(); c = conn.cursor()
    for a in account_ids:
        if add:
            c.execute("""INSERT INTO allowed_phones (phone, account_id, how, ok) VALUES (%s, %s, 'owner', TRUE)
                         ON CONFLICT (phone, account_id) DO UPDATE SET how = 'owner', ok = TRUE, added = CURRENT_TIMESTAMP""", (phone, a))
        else:
            c.execute("""INSERT INTO allowed_phones (phone, account_id, how, ok) VALUES (%s, %s, 'removed', FALSE)
                         ON CONFLICT (phone, account_id) DO UPDATE SET how = 'removed', ok = FALSE, added = CURRENT_TIMESTAMP""", (phone, a))
    conn.commit(); conn.close()


def build(open_cms, get_db, pause=0.4):
    """The list, once. Reads without locking anything, in small pieces."""
    from psycopg2.extras import execute_values
    cms = open_cms(); cu = cms.cursor()
    cu.execute('SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED')
    cu.execute('SELECT GETDATE()'); now = cu.fetchone()[0]
    cu.execute('SELECT Id, Phone, HomePhone, OtherPhone, Mobile FROM Account WHERE ISNULL(Deleted,0) = 0')
    box = set()
    for r in cu.fetchall():
        main = many(r[1])
        box |= {(p, r[0]) for x in r[2:] for p in many(x) if p not in main}
    staff = set()
    cu.execute("""SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = 'Employee'
                  AND (COLUMN_NAME LIKE '%Phone%' OR COLUMN_NAME LIKE '%Mobile%' OR COLUMN_NAME LIKE '%Cell%')""")
    cols = [r[0] for r in cu.fetchall()]
    if cols:
        cu.execute('SELECT %s FROM Employee' % ', '.join('[%s]' % x for x in cols))
        for r in cu.fetchall():
            for x in r:
                staff |= many(x)
    first, two, calls = {}, set(), 0
    a, end = now - timedelta(days=730), now
    while a < end:
        b = min(a + timedelta(days=7), end)
        cu.execute("""SELECT Id, AccountId, ISNULL(MinutesBilled,0), ISNULL(PhoneCallId,0) FROM AccountWork
                      WHERE StartTime >= %s AND StartTime < %s""", (a - timedelta(hours=6), b + timedelta(hours=6)))
        works, bycall = {}, {}
        for i, acc, m, call in cu.fetchall():
            works[i] = (acc, m or 0)
            if call:
                bycall.setdefault(call, set()).add(i)
        cu.execute("""SELECT Id, Phone, Started, ISNULL(AccountWorkId,0) FROM PhoneCallsLog
                      WHERE Started >= %s AND Started < %s AND ISNULL(IsOutbound,0) = 0""", (a, b))
        for i, ph, st, w in cu.fetchall():
            ws = set(bycall.get(i, ()))
            if w in works:
                ws.add(w)
            accs = {works[x][0] for x in ws if works[x][0]}
            num = ten(ph)
            if not num or len(accs) != 1 or sum(works[x][1] for x in ws) <= 0:
                continue
            calls += 1
            k = (num, next(iter(accs)))
            if first.setdefault(k, st.date()) != st.date():
                two.add(k)
        a = b
        time.sleep(pause)
    cms.close()
    shared = {}
    for num, acc in two:
        shared[num] = shared.get(num, 0) + 1
    rows = {k: ('once', False) for k in first}
    for k in two:
        rows[k] = ('used', True) if shared[k[0]] <= MAX_ACCOUNTS else ('shared', False)
    for k in box:
        rows[k] = ('saved', True)
    for k in rows:
        if k[0] in staff:
            rows[k] = ('staff', False)
    conn = get_db(); c = conn.cursor()
    c.execute("DELETE FROM allowed_phones WHERE how NOT IN ('owner', 'removed')")
    execute_values(c, 'INSERT INTO allowed_phones (phone, account_id, how, ok) VALUES %s ON CONFLICT (phone, account_id) DO NOTHING',
                   [(p, acc, h, ok) for (p, acc), (h, ok) in rows.items()], page_size=2000)
    n = {}
    for h, _ in rows.values():
        n[h] = n.get(h, 0) + 1
    out = {'at': now.isoformat(timespec='minutes'), 'calls_read': calls, 'phones': n}
    _put(c, 'phone_watch_built', json.dumps(out))
    if not _get(c, 'phone_watch_from'):
        _put(c, 'phone_watch_from', now.isoformat())
    conn.commit(); conn.close()
    return out


def check(phone, account_id, main_field, known):
    """(would it be allowed, why). `known` = {account_id: (how, ok)} for this phone."""
    if not phone:
        return False, 'hidden number'
    if phone in many(main_field):
        return True, 'main'
    h = known.get(account_id)
    if h:
        return h[1], h[0]
    return False, 'new phone'


def watch(open_cms, get_db):
    """Notes the calls since the last look (up to 20 minutes ago, so the agent has opened the account by then)."""
    conn = get_db(); c = conn.cursor()
    since = _get(c, 'phone_watch_from')
    conn.commit(); conn.close()
    from datetime import datetime
    since = datetime.fromisoformat(since)
    cms = open_cms(); cu = cms.cursor()
    cu.execute('SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED')
    cu.execute('SELECT GETDATE()'); now = cu.fetchone()[0]
    upto = min(now - timedelta(minutes=20), since + timedelta(days=1))
    if upto <= since:
        cms.close(); return 0
    sql = """SELECT w.Id, c.Id, w.StartTime, c.Phone, w.AccountId, a.FirstName, a.LastName, a.Phone, e.FirstName, e.LastName
             FROM AccountWork w JOIN PhoneCallsLog c ON %s
             JOIN Account a ON a.Id = w.AccountId LEFT JOIN Employee e ON e.Id = w.EmployeeId
             WHERE w.StartTime >= %%s AND w.StartTime < %%s AND ISNULL(c.IsOutbound,0) = 0"""
    got = {}
    for on in ('c.Id = w.PhoneCallId AND w.PhoneCallId > 0', 'c.AccountWorkId = w.Id AND ISNULL(w.PhoneCallId,0) = 0'):
        extra = '' if 'AccountWorkId' not in on else ' AND c.Started >= %s'
        cu.execute(sql % on + extra, (since, upto) + ((since - timedelta(hours=8),) if extra else ()))
        for r in cu.fetchall():
            got.setdefault(r[0], r)
    # who opened something saved, on calls of the last hours (it can happen later in the call)
    cu.execute("""SELECT DISTINCT ISNULL(m.AccountWorkId,0), ISNULL(m.PhoneCallId,0), p.AccountId FROM PersonalInfoMetadata m
                  JOIN AccountPersonalInfo p ON p.Id = m.PersonalInfoId WHERE m.Created >= %s""", (since - timedelta(hours=3),))
    seen = cu.fetchall()
    cms.close()
    name = lambda a, b: ('%s %s' % (a or '', b or '')).strip()
    conn = get_db(); c = conn.cursor()
    known = {}
    phones = list({ten(r[3]) for r in got.values()} - {''})
    if phones:
        c.execute('SELECT phone, account_id, how, ok FROM allowed_phones WHERE phone = ANY(%s)', (phones,))
        for p, a, h, ok in c.fetchall():
            known.setdefault(p, {})[a] = (h, ok)
    for w, call, at, ph, acc, f, l, main, ef, el in got.values():
        p = ten(ph)
        ok, why = check(p, acc, main, known.get(p, {}))
        c.execute("""INSERT INTO phone_watch (work_id, call_id, at, phone, account_id, customer, agent, ok, why)
                     VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (work_id) DO NOTHING""",
                  (w, call, at, p, acc, name(f, l)[:80], name(ef, el)[:60], ok, why))
    works = [int(x[0]) for x in seen if x[0]]
    if works:
        c.execute('UPDATE phone_watch SET opened = TRUE WHERE NOT opened AND work_id = ANY(%s)', (works,))
    for _, call, acc in seen:
        if call:
            c.execute('UPDATE phone_watch SET opened = TRUE WHERE NOT opened AND call_id = %s AND account_id = %s', (int(call), int(acc)))
    _put(c, 'phone_watch_from', upto.isoformat())
    conn.commit(); conn.close()
    return len(got)


def report(get_db, days=14):
    tables(get_db)
    conn = get_db(); c = conn.cursor()
    built = _get(c, 'phone_watch_built')
    out = {'built': json.loads(built) if built else None, 'error': _get(c, 'phone_watch_error') or None}
    c.execute("""SELECT at::date, COUNT(*), COUNT(*) FILTER (WHERE NOT ok), COUNT(*) FILTER (WHERE NOT ok AND opened),
                        COUNT(DISTINCT account_id) FILTER (WHERE NOT ok)
                 FROM phone_watch WHERE at >= CURRENT_DATE - %s GROUP BY 1 ORDER BY 1 DESC""", (days,))
    out['by_day'] = [{'day': r[0].isoformat(), 'calls': r[1], 'locked': r[2], 'needed': r[3], 'customers': r[4]} for r in c.fetchall()]
    c.execute("""SELECT why, COUNT(*), COUNT(*) FILTER (WHERE opened), COUNT(DISTINCT account_id) FROM phone_watch
                 WHERE NOT ok AND at >= CURRENT_DATE - %s GROUP BY 1 ORDER BY 2 DESC""", (days,))
    out['why'] = [{'why': r[0], 'calls': r[1], 'needed': r[2], 'customers': r[3]} for r in c.fetchall()]
    c.execute("""SELECT at, phone, account_id, customer, agent, why, opened FROM phone_watch
                 WHERE NOT ok AND at >= CURRENT_DATE - %s ORDER BY at DESC LIMIT 300""", (days,))
    out['rows'] = [{'at': r[0].isoformat(timespec='minutes'), 'phone': r[1], 'account_id': r[2], 'customer': r[3], 'agent': r[4],
                    'why': r[5], 'opened': bool(r[6])} for r in c.fetchall()]
    conn.commit(); conn.close()
    return out


def turn(open_cms, get_db):
    """One round, by one worker: builds the list the first time, then watches."""
    tables(get_db)
    conn = get_db(); c = conn.cursor(); built = _get(c, 'phone_watch_built'); conn.commit(); conn.close()
    err = ''
    try:
        if not built:
            print('[phone-watch] list built: %s' % build(open_cms, get_db), flush=True)
        for _ in range(20):
            if not watch(open_cms, get_db):
                break
    except Exception as e:
        err = str(e)[:300]
        print('[phone-watch] ' + err, flush=True)
    conn = get_db(); c = conn.cursor(); _put(c, 'phone_watch_error', err); conn.commit(); conn.close()
