import base64
import functools
import hashlib
import hmac
import io
import ipaddress
import math
import os
import re
import shutil
import socket
import sqlite3
import tempfile
import threading
import time
from datetime import datetime, timedelta

from flask import Response, current_app, g, jsonify, request, send_file
from werkzeug.wsgi import ClosingIterator


KEY = 'key'
MANAGER = 'manager'
OWNER = 'owner'
MAC = 'mac'

DOORS = {
    '/api/crm/backup': (KEY, MANAGER, MAC),
    '/api/export/backup': (KEY, MANAGER, MAC),
    '/api/admin/export': (KEY,),
    '/api/admin/export/everything': (KEY, MANAGER),
    '/api/export/stores': (KEY, MANAGER),
    '/api/export/activities': (KEY, MANAGER),
    '/api/export/pipeline': (KEY, MANAGER),
    '/api/export/visits.xlsx': (KEY, MANAGER),
    '/api/admin/db-stats': (KEY, MANAGER),
    '/api/crm/event-log': (KEY, MANAGER),
    '/api/listings/ledger': (KEY, MANAGER),
    '/api/admin/test-alert': (KEY, MANAGER),
    '/api/admin/send-tasting-digest': (KEY, MANAGER),
    '/api/cron/morning-digest': (KEY, MANAGER),
    '/api/sod/raw-probe': (KEY, MANAGER),
    '/api/owner/check': (KEY,),
    '/api/admin/clean-store-reps': (KEY, MANAGER),
    '/api/admin/sod/replay-archive': (KEY, MANAGER),
    '/api/crm/admin/purge-test-activities': (KEY, MANAGER),
    '/api/crm/admin/restamp-territories': (KEY, MANAGER),
    '/api/crm/backfill-store-changes': (KEY, MANAGER),
    '/api/geo/backfill': (KEY, MANAGER),
    '/api/horeca/seed-book': (KEY, MANAGER),
    '/api/listings/backfill': (KEY, MANAGER),
    '/api/listings/rebuild': (KEY, MANAGER),
    '/api/listings/record': (KEY, MANAGER),
    '/api/mandakini/mirror-touches': (KEY, MANAGER),
    '/api/sales/commission/program': (KEY, MANAGER),
    '/api/sales/geocode-pipeline': (KEY, MANAGER),
    '/api/sales/top100/import': (KEY, MANAGER),
    '/api/sod/backfill': (KEY, MANAGER),
    '/api/system/coverage/fold': (KEY, MANAGER),
    '/api/admin/sod/rollback-snapshot': (KEY, MANAGER),
    'DELETE /api/crm/deals/<int:deal_id>': (KEY, MANAGER),
    'DELETE /api/crm/goals/<int:goal_id>': (KEY, MANAGER),
    'DELETE /api/crm/horeca/<int:hid>': (KEY, MANAGER),
}

PASSCODE_APPS = ('imports', 'nb', 'mandakini')

MAC_PUBLIC_KEY = 'C2E303ADAA0B9F8901348594D76D6BDE24750F19842ED9F5E76C2A6D930BBBA61D970A9D50485C5849B99B3B6BCD9EDD80DBC8ECFDEEA8E51CAA3BF89D03917671036166DE681C24D953A7B139F9C3DEFAE8EF82EAAE028C094E7379D0B477EBC3FDA8C9B8E2E78CDED50B4B192CE855DF53CC32D5A138A13E1E162EE5DD8FB8C236E17E43089ADFEA3F18167B3E0F078B8C22F98B31CF17FBC26168858E3425AE6137C32F552E8782A8A37D7078F6D1E2D53EAED7C27608BE0A3BEEE9C7E9E267DE0C7B51552FFF0524279DE45891657E8298F028CD47192C23581C33F676813315FF70D247D5C500D4D5F81C5957B48C8A94DFF96F6E9F95BC5A8F7C60FA79'
MAC_SECONDS = 300

PINS_FROM = ''

ASK_TABLES = {'sod_inventory', 'sod_products', 'sod_listing_changes', 'stores', 'territories', 'horeca_accounts',
              'sales_goals'}
ASK_FUNCTIONS = set('''
    abs age array_agg avg bool_and bool_or cast ceil ceiling char char_length coalesce concat concat_ws count cume_dist
    date date_part date_trunc decimal dense_rank extract first_value floor greatest initcap lag last_value lead least
    left length lower ltrim max min mode mod now nth_value ntile nullif numeric percent_rank percentile_cont
    percentile_disc position power rank replace right round row row_number rtrim split_part sqrt stddev strpos
    strftime string_agg substr substring sum to_char to_date to_number trim upper varchar variance
    all and any as between by case distinct else except exists filter from group having ilike in intersect interval
    join lateral like limit materialized not offset on or order over partition select some then union using values
    when where with within'''.split())


SHORT_KEY = 20
PIN_PASS = 'pin.'
LONG_PIN_PASS = 'pin6.'


def install(app, name, get_conn, use_postgres):
    app.extensions['door_locks'] = {
        'name': name, 'get_conn': get_conn, 'postgres': bool(use_postgres),
        'pins': {'phone': Tries(5, 60, 900), 'place': Tries(20, 60, 900), 'rep': Tries(20, 15, 60)},
        'keys': Tries(10, 60, 900)}
    app.before_request(_at_the_door)
    app.before_request(_before_a_pin)
    app.after_request(_on_the_way_out)
    app.add_url_rule('/robots.txt', 'door_locks_robots', _robots)
    app.wsgi_app = TakeIn(app.wsgi_app)


def _here():
    return current_app.extensions['door_locks']


def _rule():
    return request.url_rule.rule if request.url_rule else ''


def _who():
    return DOORS.get(_rule()) or DOORS.get(f'{request.method} {_rule()}')


def _at_the_door():
    if TakeIn.CUT in request.environ:
        status, words = request.environ[TakeIn.CUT]
        return jsonify({'error': words, 'detail': words}), status
    who = _who()
    if not who or request.method == 'OPTIONS' or may_open(*who):
        return None
    wait = _here()['keys'].wait(where_from())
    return jsonify({'error': 'forbidden', 'detail': f'Too many wrong keys. Wait {_words(wait)} and try again.' if wait
                    else 'This is locked. It opens with the owner key' +
                         (', or for a manager signed in with a PIN.' if MANAGER in who and _has_sign_in() else '.')}), 403


def _on_the_way_out(resp):
    if _who():
        resp.headers['Cache-Control'] = 'no-store'
    resp.headers['X-Robots-Tag'] = 'noindex, nofollow, noarchive'
    return _after_a_pin(resp)


def _robots():
    return Response('User-agent: *\nDisallow: /\n', mimetype='text/plain')


def may_open(*who):
    return bool((KEY in who and has_key()) or (MANAGER in who and is_manager()) or (OWNER in who and is_owner())
                or (MAC in who and is_the_mac()))


def may_ask():
    return bool(has_key() or signed_in_with_pin())


def has_key():
    if 'door_key' not in g:
        g.door_key = _check_key()
    return g.door_key


def _check_key():
    tried = False
    for header, setting in (('X-Admin-Token', 'ADMIN_TOKEN'), ('X-Owner-Passcode', 'OWNER_PASSCODE')):
        got, want = (request.headers.get(header) or '').strip(), (os.environ.get(setting) or '').strip()
        if setting == 'OWNER_PASSCODE' and _here()['name'] not in PASSCODE_APPS:
            want = ''
        if _same(got, want):
            return len(want) >= SHORT_KEY or not _here()['keys'].wait(where_from())
        tried = tried or bool(got)
    if tried:
        _here()['keys'].add(where_from())
    return False


def _same(got, want):
    a, b = (hashlib.sha256(t.encode('utf-8', 'replace')).digest() for t in (got, want))
    return bool(got and want) and hmac.compare_digest(a, b)


def is_manager(roles=('manager', 'owner')):
    rep = signed_in_with_pin()
    return bool(rep and rep['role'] in roles and rep['long_pin'])


def is_owner():
    return is_manager(('owner',))


def signed_in_with_pin():
    rep = _pin_pass()
    if not rep or not rep['active'] or not rep['pin_hash']:
        return None
    try:
        made, ends, pin_set = (_time(rep[k]) for k in ('created_at', 'expires_at', 'pin_set_at'))
    except (TypeError, ValueError):
        return None
    if ends <= datetime.utcnow() or made < pin_set - timedelta(minutes=2) or (PINS_FROM and pin_set < _time(PINS_FROM)):
        return None
    return rep


def _has_sign_in():
    return any(r.rule == '/api/auth/login' for r in current_app.url_map.iter_rules())


def _pin_pass():
    token = (request.headers.get('X-Rep-Token') or '').strip()
    if not token.startswith((PIN_PASS, LONG_PIN_PASS)) or not _has_sign_in():
        return None
    cols = ('name', 'role', 'active', 'pin_hash', 'pin_set_at', 'created_at', 'expires_at')
    try:
        row = _fetch("SELECT r.name, r.role, r.active, r.pin_hash, r.pin_set_at, s.created_at, s.expires_at "
                     "FROM rep_sessions s JOIN reps r ON r.id = s.rep_id WHERE s.token = ?", (token,))
    except Exception:
        return None
    return dict(zip(cols, row[0]), long_pin=token.startswith(LONG_PIN_PASS)) if row else None


def _fetch(sql, params=()):
    conn = _here()['get_conn']()
    try:
        cur = conn.cursor()
        cur.execute(sql.replace('?', '%s') if _here()['postgres'] else sql, params)
        return cur.fetchall()
    finally:
        conn.close()


def _time(v):
    return (v if isinstance(v, datetime) else datetime.fromisoformat(str(v).replace('Z', ''))).replace(tzinfo=None)


def is_the_mac():
    if _same((request.headers.get('X-Backup-Token') or '').strip(), (os.environ.get('BACKUP_TOKEN') or '').strip()):
        return True
    when = request.headers.get('X-Backup-Time') or ''
    if not MAC_PUBLIC_KEY or not re.fullmatch(r'[0-9]{1,12}', when) or abs(time.time() - int(when)) > MAC_SECONDS:
        return False
    message = f"{_here()['name']}\n{request.path}\n{when}".encode()
    return _signed(message, request.headers.get('X-Backup-Signature') or '', MAC_PUBLIC_KEY)


def _signed(message, signature, public_key):
    try:
        n, sig = int(public_key, 16), base64.b64decode(signature, validate=True)
    except ValueError:
        return False
    size, number = (n.bit_length() + 7) // 8, int.from_bytes(sig, 'big')
    if size < 256 or len(sig) != size or number >= n:
        return False
    tail = bytes.fromhex('3031300d060960864801650304020105000420') + hashlib.sha256(message).digest()
    want = b'\x00\x01' + b'\xff' * (size - len(tail) - 3) + b'\x00' + tail
    return hmac.compare_digest(pow(number, 65537, n).to_bytes(size, 'big'), want)


_now = time.monotonic
_LOCK = threading.RLock()


class Tries:

    def __init__(self, free, first, longest):
        self.free, self.first, self.longest, self.rows = free, first, longest, {}

    def wait(self, who):
        count, last = self.rows.get(who, (0, 0))
        if count < self.free or _now() - last > 3600:
            return 0
        return max(0, math.ceil(last + min(self.first * 2 ** min(count - self.free, 10), self.longest) - _now()))

    def add(self, who, number=1):
        with _LOCK:
            count, last = self.rows.pop(who, (0, 0))
            count = (0 if _now() - last > 3600 else count) + number
            if count > 0:
                self.rows[who] = (count, _now() if number > 0 else last)
            while len(self.rows) > 5000:
                self.rows.pop(next(iter(self.rows)))

    def forget(self, who):
        self.rows.pop(who, None)


def where_from(environ=None):
    environ = request.environ if environ is None else environ
    ip = (environ.get('HTTP_CF_CONNECTING_IP') or (environ.get('HTTP_X_FORWARDED_FOR') or '').split(',')[0]
          or environ.get('REMOTE_ADDR') or '').strip()
    try:
        address = ipaddress.ip_address(ip)
        return ip if address.version == 4 else str(ipaddress.ip_network(f'{ip}/64', strict=False))
    except ValueError:
        return 'unknown'


def _before_a_pin():
    if _rule() != '/api/auth/login' or request.method != 'POST':
        return None
    body = request.get_json(silent=True)
    body = body if isinstance(body, dict) else {}
    if not body.get('pin'):
        return None
    name, place, tries = str(body.get('name') or '').strip().lower()[:80], where_from(), _here()['pins']
    known = _pin_pass()
    if known and str(known['name']).strip().lower() == name:
        mine = hashlib.sha256(request.headers['X-Rep-Token'].strip().encode()).hexdigest()
        counted = [('phone', (mine, name))]
    else:
        counted = [('phone', (place, name)), ('place', place), ('rep', name)]
    with _LOCK:
        wait = max(tries[kind].wait(who) for kind, who in counted)
        if not wait:
            for kind, who in counted:
                tries[kind].add(who)
            g.pin_try = counted
            return None
    resp = jsonify({'error': f'Too many wrong PINs. Wait {_words(wait)} and try again.', 'pin_required': True,
                    'wait_seconds': wait})
    resp.headers['Retry-After'] = str(wait)
    return resp, 401


def _after_a_pin(resp):
    if resp.status_code != 401:
        tries = _here()['pins']
        for kind, who in g.pop('pin_try', ()):
            tries[kind].add(who, -1)
            if kind == 'phone' and resp.status_code == 200:
                tries[kind].forget(who)
    return resp


def _words(seconds):
    return f'{seconds} seconds' if seconds <= 90 else f'{math.ceil(seconds / 60)} minutes'


class TakeIn:

    CUT = 'door_locks.cut'
    SAVE, FILES = 10 * 2 ** 20, 300 * 2 ** 20
    MOMENT, QUIET, ALL = 0.3, 30, 600
    SLOW, SLOW_EACH = 4, 3

    def __init__(self, app):
        self.app, self.slow, self.late = app, {}, Tries(1, 600, 600)

    def __call__(self, environ, start_response):
        length = environ.get('CONTENT_LENGTH') or '0'
        if length == '0' and not environ.get('HTTP_TRANSFER_ENCODING'):
            return self.app(environ, start_response)
        body = tempfile.SpooledTemporaryFile(max_size=2 ** 20)
        try:
            cut = self._take(environ, int(length) if length.isdigit() and length != '0' else None, body)
            environ.pop('HTTP_TRANSFER_ENCODING', None)
            environ['wsgi.input_terminated'] = True
            if cut:
                environ.update({self.CUT: cut, 'CONTENT_LENGTH': '0', 'wsgi.input': io.BytesIO()})
                _last_answer(environ, start_response)
            else:
                environ.update({'CONTENT_LENGTH': str(body.tell()), 'wsgi.input': body})
                body.seek(0)
            return ClosingIterator(self.app(environ, start_response), body.close)
        except BaseException:
            body.close()
            raise

    def _take(self, environ, length, body):
        files = (environ.get('CONTENT_TYPE') or '').lower().startswith('multipart/') or environ.get('PATH_INFO') == '/api/admin/import'
        limit, size, stream, place = self.FILES if files else self.SAVE, 0, environ['wsgi.input'], where_from(environ)
        if (length or 0) > limit:
            return 413, 'That is more than the tracker takes in one go.'
        reader = getattr(stream, 'reader', None)
        source = getattr(reader, 'unreader', None) or getattr(getattr(reader, 'req', None), 'unreader', None)
        line = _Line(self, source.sock, place) if hasattr(source, 'sock') else None
        if line:
            source.sock = line
        try:
            while length is None or size < length:
                piece = stream.read(2 ** 16 if length is None else min(2 ** 16, length - size))
                if not piece:
                    break
                size += len(piece)
                if size > limit:
                    return 413, 'That is more than the tracker takes in one go.'
                body.write(piece)
        except _NoPlace:
            self.late.add(place)
            return 503, 'The tracker is busy with other uploads. Wait a minute and try again.'
        except Exception:
            length = size + 1
        finally:
            if line:
                source.sock = line.leave()
        if size < (length or 0):
            self.late.add(place)
            return 400, 'That did not arrive whole. Check your connection and try again.'
        return None

    def full(self):
        with _LOCK:
            return sum(self.slow.values()) >= self.SLOW

    def sit_down(self, place):
        with _LOCK:
            if self.full() or self.slow.get(place, 0) >= self.SLOW_EACH:
                raise _NoPlace()
            self.slow[place] = self.slow.get(place, 0) + 1

    def get_up(self, place):
        with _LOCK:
            self.slow[place] = self.slow.get(place, 1) - 1
            if self.slow[place] < 1:
                del self.slow[place]


class _NoPlace(Exception):
    pass


class _Line:

    def __init__(self, host, sock, place):
        self.host, self.sock, self.place, self.sits = host, sock, place, False
        self.start = _now()
        self.moment = self.start + (0.05 if host.late.wait(place) or host.full() else host.MOMENT)

    def recv(self, size):
        if not self.sits:
            left = self.moment - _now()
            if left > 0:
                self.sock.settimeout(left)
                try:
                    return self.sock.recv(size)
                except socket.timeout:
                    pass
            self.host.sit_down(self.place)
            self.sits = True
        left = min(self.host.QUIET, self.start + self.host.ALL - _now())
        if left <= 0:
            raise socket.timeout()
        self.sock.settimeout(left)
        return self.sock.recv(size)

    def leave(self):
        if self.sits:
            self.host.get_up(self.place)
        try:
            self.sock.settimeout(None)
        except OSError:
            pass
        return self.sock


def _last_answer(environ, start_response):
    while isinstance(start_response, functools.partial):
        start_response = start_response.args[0]
    answer, line = getattr(start_response, '__self__', None), environ.get('gunicorn.socket')
    if hasattr(answer, 'force_close'):
        answer.force_close()
    elif line:
        try:
            line.shutdown(socket.SHUT_RD)
        except OSError:
            pass


def without_secrets(table, cols, rows):
    if table not in ('reps', 'rep_sessions'):
        return cols, rows
    keep, out = [c for c in cols if c != 'pin_hash'], []
    for row in rows:
        d = dict(row) if isinstance(row, dict) else dict(zip(cols, row))
        if table == 'rep_sessions' and 'token' in d:
            d['token'] = _fingerprint(d['token'])
        out.append({c: d.get(c) for c in keep} if isinstance(row, dict) else [d[c] for c in keep])
    return keep, out


def without_contacts(rep):
    return {k: ('' if k in ('email', 'phone', 'notes') else v) for k, v in rep.items()}


PHONE_POSITION = ('lat', 'lng', 'client_lat', 'client_lng', 'accuracy_m', 'client_ts', 'distance_from_store_m')


def without_position(visit, say=None):
    return {k: say if k in PHONE_POSITION else v for k, v in visit.items() if say or k not in PHONE_POSITION}


def _fingerprint(token):
    token = str(token)
    return token if token.startswith('hidden-') else 'hidden-' + hashlib.sha256(token.encode()).hexdigest()[:20]


def send_clean_copy(db_path, name, keep_pins=False):
    folder = tempfile.mkdtemp(prefix='door_copy_')
    try:
        path = os.path.join(folder, 'copy.db')
        live = sqlite3.connect(db_path, timeout=30)
        try:
            live.execute('VACUUM INTO ?', (path,))
        finally:
            live.close()
        if not keep_pins:
            _wipe(path)
        copy = open(path, 'rb')
    finally:
        shutil.rmtree(folder, ignore_errors=True)
    resp = send_file(copy, as_attachment=True, download_name=name)
    resp.content_length = os.fstat(copy.fileno()).st_size
    return resp


def _wipe(path):
    copy = sqlite3.connect(path)
    try:
        copy.execute('PRAGMA secure_delete = ON')
        copy.create_function('fingerprint', 1, _fingerprint)
        tables = {r[0] for r in copy.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if 'reps' in tables and 'pin_hash' in {r[1] for r in copy.execute('PRAGMA table_info(reps)')}:
            copy.execute('UPDATE reps SET pin_hash = NULL')
        if 'rep_sessions' in tables:
            copy.execute('UPDATE OR REPLACE rep_sessions SET token = fingerprint(token)')
        copy.commit()
    finally:
        copy.close()


def sql_refused(sql):
    low = sql.strip().rstrip(';').lower()
    bare = re.sub(r"'[^']*'|\"([^\"]*)\"", lambda m: f" {re.sub(r'[^a-z0-9_]', '_', m.group(1) or '')} ", low)
    if '\\' in low or re.search(r"--|/\*|[;$'\"`\[]|u&", bare):
        return 'That query has something in it we do not run.'
    names = set(re.findall(r'[^\W\d]\w*', bare))
    try:
        rows = _fetch("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                      "WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')" if _here()['postgres']
                      else "SELECT name FROM sqlite_master")
    except Exception:
        return 'The list of tables could not be read, so the query was not run.'
    if names & ({str(r[0]).lower() for r in rows} - ASK_TABLES) or 'into' in names or any(
            n.startswith(('pg_', 'sqlite_', 'information_schema')) for n in names):
        return 'That question reaches past the sales tables, so it was not run.'
    if set(re.findall(r'([^\W\d]\w*)\s*\(', bare)) - ASK_FUNCTIONS:
        return 'That query uses a function we do not run.'
    if not _here()['postgres'] and not _sqlite_agrees(sql):
        return 'That question reaches past the sales tables, so it was not run.'
    return None


def _sqlite_agrees(sql):
    def allowed(what, name, *_):
        return sqlite3.SQLITE_OK if what in (sqlite3.SQLITE_SELECT, sqlite3.SQLITE_FUNCTION) or (
            what == sqlite3.SQLITE_READ and str(name).lower() in ASK_TABLES) else sqlite3.SQLITE_DENY
    conn = _here()['get_conn']()
    try:
        conn.set_authorizer(allowed)
        conn.execute('EXPLAIN ' + sql.strip().rstrip(';'))
    except sqlite3.DatabaseError as e:
        return not re.search('prohibited|not authorized', str(e))
    finally:
        conn.close()
    return True
