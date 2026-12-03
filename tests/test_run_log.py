"""Tests for run history and the daily digest. Run: API_KEY=test python -m pytest tests"""
import io
import os
import time
from datetime import datetime, timedelta, timezone

import pytest

os.environ.setdefault('API_KEY', 'test-key-0123456789abcdef')

from lib import run_log  # noqa: E402
import app as app_module  # noqa: E402

KEY = os.environ['API_KEY']
SRC = 'https://services1.arcgis.com/a/arcgis/rest/services/S/FeatureServer/0'
TGT = 'https://services2.arcgis.com/b/arcgis/rest/services/T/FeatureServer/0'


@pytest.fixture
def runs(tmp_path, monkeypatch):
    monkeypatch.setenv('RUN_LOG_DIR', str(tmp_path))
    monkeypatch.delenv('RUN_LOG', raising=False)
    return tmp_path


def entries():
    now = datetime.now(timezone.utc)
    return run_log.load(now - timedelta(hours=1), now + timedelta(minutes=1))


class FakeProcess:
    def __init__(self, lines, rc):
        self.stdout = io.StringIO(''.join(l + '\n' for l in lines))
        self._rc = rc
        self.killed = False

    def wait(self):
        return self._rc

    def poll(self):
        return None if not self.killed else self._rc

    def kill(self):
        self.killed = True


def fake_popen(monkeypatch, lines, rc):
    procs = []

    def popen(*a, **kw):
        procs.append(FakeProcess(lines, rc))
        return procs[-1]
    monkeypatch.setattr(app_module.subprocess, 'Popen', popen)
    return procs


def post(path, **data):
    return app_module.app.test_client().post(path, headers={'X-API-Key': KEY}, data=data)


# --- recording -------------------------------------------------------------

def test_streamed_failure_recorded_with_tail(runs, monkeypatch):
    fake_popen(monkeypatch, ['Field mapping...', 'Error: Target layer is missing capabilities: delete'], 1)
    r = post('/agol2agol', source_url=SRC, target_url=TGT, mode='truncate', api_key='nope')
    assert b'__EXIT_CODE__=1' in r.get_data()
    [e] = entries()
    assert e['endpoint'] == 'agol2agol' and e['status'] == 'failed' and e['exit_code'] == 1
    assert e['tail'][-1].startswith('Error: Target layer')
    assert e['params']['target_url'] == TGT and 'api_key' not in e['params']


def test_streamed_success_recorded(runs, monkeypatch):
    fake_popen(monkeypatch, ['Summary: added=3'], 0)
    post('/agol2agol', source_url=SRC, target_url=TGT).get_data()
    assert [e['status'] for e in entries()] == ['ok']


def test_disconnect_recorded_as_aborted_and_process_killed(runs, monkeypatch):
    procs = fake_popen(monkeypatch, ['line 1', 'line 2', 'line 3'], 0)
    r = app_module.app.test_client().post(
        '/agol2agol', headers={'X-API-Key': KEY}, data={'source_url': SRC, 'target_url': TGT}, buffered=False)
    next(iter(r.response))
    r.close()
    [e] = entries()
    assert e['status'] == 'aborted' and procs[0].killed


def test_rejected_request_recorded_but_bad_api_key_is_not(runs):
    assert post('/agol2agol', source_url=SRC).status_code == 400
    assert app_module.app.test_client().post('/agol2agol', data={'source_url': SRC}).status_code == 403
    [e] = entries()
    assert e['status'] == 'rejected' and e['http_status'] == 400 and 'url' in e['tail'][0].lower()


def test_recording_can_be_disabled_and_never_breaks_a_run(runs, monkeypatch):
    monkeypatch.setenv('RUN_LOG', 'off')
    fake_popen(monkeypatch, ['ok'], 0)
    post('/agol2agol', source_url=SRC, target_url=TGT).get_data()
    assert not list(runs.iterdir())
    monkeypatch.setenv('RUN_LOG', 'on')
    monkeypatch.setenv('RUN_LOG_DIR', '/proc/not-writable')
    r = post('/agol2agol', source_url=SRC, target_url=TGT)
    assert b'__EXIT_CODE__=0' in r.get_data()


def test_safe_params_drops_secrets():
    p = run_log.safe_params({'api_key': 'x', 'token': 'y', 'SMTP_PASSWORD': 'z', 'where': 'a' * 400, 'table': 't'})
    assert set(p) == {'where', 'table'} and p['where'].endswith('...')


# --- digest ----------------------------------------------------------------

def _entry(endpoint, status, minutes_ago, **params):
    return {'endpoint': endpoint, 'status': status, 'params': params, 'host': 'core1',
            'started': time.time() - minutes_ago * 60, 'tail': [f'{status} output']}


def test_digest_groups_failures_by_job(runs):
    for e in [_entry('agol2agol', 'failed', 300, target_url=TGT),
              _entry('agol2agol', 'failed', 200, target_url=TGT),
              _entry('agol2agol', 'ok', 100, target_url=TGT),
              _entry('agol2pg', 'failed', 50, table='hydrants'),
              _entry('pg2agol', 'ok', 40, table='parcels'),
              _entry('agol2pg', 'ok', 60 * 30, table='old')]:  # outside the window
        run_log.record(e)
    now = datetime.now(timezone.utc)
    subject, body, problems = run_log.build_digest(
        run_log.load(now - timedelta(hours=24), now), now - timedelta(hours=24), now)
    assert subject == 'RESTerville: 3 of 5 runs had problems' and problems == 3
    assert 'agol2agol: 2 failed, 1 ok' in body
    assert body.count(f'* agol2agol target_url={TGT}') == 1
    assert '2x failed' in body and 'Succeeded on a later run.' in body
    assert '* agol2pg table=hydrants' in body and 'table=old' not in body


def test_digest_with_no_runs_warns(runs):
    now = datetime.now(timezone.utc)
    subject, body, _ = run_log.build_digest([], now - timedelta(hours=24), now)
    assert 'no runs' in subject and 'check the scheduler' in body


def test_digest_sends_email(runs, monkeypatch):
    sent = []

    class FakeSMTP:
        def __init__(self, host, port, timeout):
            sent.append({'host': host, 'port': port})

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def starttls(self):
            sent[-1]['tls'] = True

        def login(self, user, password):
            sent[-1]['user'] = user

        def send_message(self, msg):
            sent[-1]['msg'] = msg

    monkeypatch.setattr(run_log.smtplib, 'SMTP', FakeSMTP)
    monkeypatch.setenv('SMTP_HOST', 'smtp.gmail.com')
    monkeypatch.setenv('SMTP_USER', 'aaron@geoace.net')
    monkeypatch.setenv('SMTP_PASSWORD', 'app-password')
    monkeypatch.setenv('DIGEST_TO', 'aaron@geoace.net')
    run_log.record(_entry('agol2agol', 'failed', 5, target_url=TGT))
    assert run_log.main(['digest']) == 0
    msg = sent[0]['msg']
    assert sent[0]['port'] == 587 and sent[0]['tls'] and msg['To'] == 'aaron@geoace.net'
    assert '1 of 1 runs had problems' in msg['Subject'] and 'failed output' in msg.get_content()


def test_clean_day_not_sent_when_disabled(runs, monkeypatch):
    monkeypatch.setenv('DIGEST_SEND_WHEN_CLEAN', 'no')
    monkeypatch.setattr(run_log, 'send_email', lambda *a: pytest.fail('should not send'))
    run_log.record(_entry('pg2agol', 'ok', 5))
    assert run_log.digest()[2] is False


def test_missing_smtp_config_fails_clearly(runs, monkeypatch, capsys):
    monkeypatch.delenv('SMTP_HOST', raising=False)
    assert run_log.main(['digest']) == 1
    assert 'SMTP_HOST' in capsys.readouterr().err


def test_digest_endpoint_dry_run(runs):
    run_log.record(_entry('agol2agol', 'failed', 5, target_url=TGT))
    r = post('/digest', dry_run='yes')
    text = r.get_data(as_text=True)
    assert r.status_code == 200 and '(not sent)' in text and 'had problems' in text
    assert len(entries()) == 1  # the digest itself is not recorded
    assert post('/digest', hours='0').status_code == 400


def test_prune(runs):
    old = runs / (datetime.now(timezone.utc) - timedelta(days=40)).date().isoformat()
    old.mkdir()
    run_log.record(_entry('pg2agol', 'ok', 1))
    assert run_log.prune(30) == 1 and not old.exists() and len(entries()) == 1
