"""The plain downloads need the owner key, and search robots are asked to stay out.
Why: on 23 and 25 December 2026 two robots found the open downloads and took them."""
import importlib.util
import os
import sys
import tempfile

import pytest

os.environ.pop('DATABASE_URL', None)
_TMP = tempfile.mkdtemp(prefix='quick_lock_')
os.environ['DB_DIR'] = _TMP
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

DOORS = ['/api/export/stores', '/api/export/activities', '/api/export/pipeline', '/api/export/backup',
         '/api/crm/backup', '/api/crm/event-log']
KEY = 'test-owner-key-for-tests-only'
_n = [0]


def elsewhere():
    """A new outside address each time, so the app's own speed limit does not answer for the lock."""
    _n[0] += 1
    return {'REMOTE_ADDR': '203.0.%d.%d' % (_n[0] // 250, _n[0] % 250 + 1)}


@pytest.fixture(scope='module')
def app_module():
    for m in list(sys.modules):
        if m == 'app' or m.startswith('app.'):
            del sys.modules[m]
    os.environ['DB_DIR'] = _TMP
    spec = importlib.util.spec_from_file_location('app', os.path.join(os.path.dirname(__file__), '..', 'app.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def client(app_module, monkeypatch):
    monkeypatch.setenv('ADMIN_TOKEN', KEY)
    return app_module.app.test_client()


@pytest.mark.parametrize('path', DOORS)
def test_a_stranger_is_refused(client, path):
    for headers in ({}, {'X-Admin-Token': ''}, {'X-Admin-Token': 'wrong'}, {'X-Admin-Token': 'x' * len(KEY)},
                    {'Origin': 'https://anu-imports-web.vercel.app'}, {'X-Forwarded-For': '127.0.0.1'},
                    {'Authorization': 'Bearer ' + KEY}):
        for where in (elsewhere(), {'REMOTE_ADDR': '127.0.0.%d' % (_n[0] % 200 + 1)}):
            r = client.get(path, headers=headers, environ_overrides=where)
            assert r.status_code == 403, (path, headers, where, r.status_code)
            assert len(r.data) < 400
    assert client.get(path + '?token=' + KEY + '&X-Admin-Token=' + KEY, environ_overrides=elsewhere()).status_code == 403
    assert client.head(path, environ_overrides=elsewhere()).status_code == 403


@pytest.mark.parametrize('path', DOORS)
def test_the_owner_key_opens_it(client, path):
    r = client.get(path, headers={'X-Admin-Token': KEY}, environ_overrides=elsewhere())
    assert r.status_code == 200, (path, r.status_code, r.data[:200])


def test_the_doors_a_rep_uses_are_untouched(client):
    for path in ('/', '/healthz', '/api/reps', '/api/dashboard'):
        r = client.get(path, environ_overrides=elsewhere())
        assert r.status_code == 200, (path, r.status_code)


def test_robots_are_asked_to_stay_out(client):
    r = client.get('/robots.txt', environ_overrides=elsewhere())
    assert r.status_code == 200 and r.mimetype == 'text/plain'
    assert r.get_data(as_text=True) == 'User-agent: *\nDisallow: /\n'
    for path in ('/', '/api/reps', '/api/export/backup'):
        assert client.get(path, environ_overrides=elsewhere()).headers['X-Robots-Tag'] == 'noindex, nofollow, noarchive'
