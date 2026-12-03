"""Tests for /agol2agol against an in-memory fake of the ArcGIS REST API.

Run from the repo root: API_KEY=test python -m pytest tests
"""
import json
import os
import re
import time

import pytest

os.environ.setdefault('API_KEY', 'test-key-0123456789abcdef')

from lib import agol_to_agol as a2a  # noqa: E402
from lib import security  # noqa: E402
import app as app_module  # noqa: E402

KEY = os.environ['API_KEY']
TOKEN = 'TOK'
SRC = 'https://services1.arcgis.com/src/arcgis/rest/services/Hydrants/FeatureServer/0'
TGT = 'https://services2.arcgis.com/tgt/arcgis/rest/services/Hydrants/FeatureServer/0'

FIELDS = [
    {'name': 'OBJECTID', 'type': 'esriFieldTypeOID', 'editable': False},
    {'name': 'GlobalID', 'type': 'esriFieldTypeGlobalID', 'editable': False},
    {'name': 'asset_id', 'type': 'esriFieldTypeString', 'length': 20, 'editable': True},
    {'name': 'status', 'type': 'esriFieldTypeString', 'length': 20, 'editable': True},
]


class FakeResponse:
    def __init__(self, payload=None, content=None, status=200, content_type='application/json'):
        self.status_code = status
        self._payload = payload
        self.content = content if content is not None else json.dumps(payload).encode()
        self.text = self.content.decode(errors='replace')
        self.headers = {'Content-Type': content_type}

    def json(self):
        if self._payload is None:
            raise ValueError('not json')
        return self._payload


class FakeLayer:
    gid_counter = 0

    def __init__(self, url, fields=None, features=(), secured=False, geometry='esriGeometryPoint',
                 wkid=3857, attachments=False, extra_fields=(), **meta):
        self.url = url
        self.secured = secured
        self.fields = [dict(f) for f in (fields or FIELDS)] + list(extra_fields)
        self.meta = {
            'type': 'Feature Layer', 'geometryType': geometry, 'objectIdField': 'OBJECTID',
            'globalIdField': 'GlobalID', 'fields': self.fields, 'maxRecordCount': 2,
            'capabilities': 'Create,Delete,Query,Update,Editing',
            'extent': {'spatialReference': {'wkid': wkid}}, 'hasAttachments': attachments,
            'supportsQueryAttachments': True, **meta}
        self.rows = {}
        self.next_oid = 1
        self.attachments = {}  # oid -> list of dicts
        self.next_att = 1
        self.edits = []
        self.queries = []
        for f in features:
            self._add(f)

    def _add(self, feature, use_gids=False):
        oid = self.next_oid
        self.next_oid += 1
        attrs = dict(feature.get('attributes') or {})
        attrs['OBJECTID'] = oid
        if not use_gids or not attrs.get('GlobalID'):
            FakeLayer.gid_counter += 1
            attrs['GlobalID'] = '{%08d-0000-0000-0000-000000000000}' % FakeLayer.gid_counter
        self.rows[oid] = {'attributes': attrs, 'geometry': feature.get('geometry')}
        return oid

    def _where(self, where):
        where = (where or '1=1').strip()
        if where == '1=1':
            return list(self.rows)
        m = re.fullmatch(r"(\w+)\s*=\s*'([^']*)'", where)
        assert m, where
        return [o for o, r in self.rows.items() if r['attributes'].get(m.group(1)) == m.group(2)]

    def handle(self, op, data, files):
        if self.secured and data.get('token') != TOKEN:
            return {'error': {'code': 499, 'message': 'Token Required'}}
        if op == '':
            return self.meta
        if op == 'query':
            self.queries.append(dict(data))
            if data.get('returnIdsOnly') == 'true':
                ids = self._where(data.get('where'))
                if data.get('objectIds'):
                    ids = [i for i in ids if str(i) in data['objectIds'].split(',')]
                return {'objectIdFieldName': 'OBJECTID', 'objectIds': ids}
            ids = [int(i) for i in data['objectIds'].split(',')]
            assert len(ids) <= self.meta['maxRecordCount']
            out = data.get('outFields', '*').split(',')
            feats = []
            for i in ids:
                row = self.rows[i]
                attrs = {k: v for k, v in row['attributes'].items() if out == ['*'] or k in out}
                feat = {'attributes': attrs}
                if data.get('returnGeometry') == 'true':
                    feat['geometry'] = row['geometry']
                feats.append(feat)
            return {'features': feats}
        if op == 'applyEdits':
            self.edits.append(dict(data))
            use_gids = data.get('useGlobalIds') == 'true'
            res = {'addResults': [], 'updateResults': [], 'deleteResults': []}
            for f in json.loads(data.get('adds', '[]')):
                if f['attributes'].get('status') == 'BAD':
                    res['addResults'].append({'success': False, 'error': {'code': 1000}})
                    continue
                oid = self._add(f, use_gids)
                res['addResults'].append({'success': True, 'objectId': oid})
            for f in json.loads(data.get('updates', '[]')):
                if use_gids:
                    oid = next(o for o, r in self.rows.items()
                               if r['attributes']['GlobalID'] == f['attributes']['GlobalID'])
                else:
                    oid = f['attributes']['OBJECTID']
                self.rows[oid]['attributes'].update(f['attributes'])
                if 'geometry' in f:
                    self.rows[oid]['geometry'] = f['geometry']
                res['updateResults'].append({'success': True, 'objectId': oid})
            for oid in filter(None, data.get('deletes', '').split(',')):
                self.rows.pop(int(oid))
                res['deleteResults'].append({'success': True, 'objectId': int(oid)})
            return res
        if op == 'queryAttachments':
            groups = []
            for oid in map(int, data['objectIds'].split(',')):
                if self.attachments.get(oid):
                    groups.append({'parentObjectId': oid, 'attachmentInfos': [
                        {k: v for k, v in a.items() if k != 'data'} for a in self.attachments[oid]]})
            return {'attachmentGroups': groups}
        m = re.fullmatch(r'(\d+)/addAttachment', op)
        if m:
            name, content, ctype = files['attachment']
            self.add_attachment(int(m.group(1)), name, content, ctype)
            return {'addAttachmentResult': {'objectId': self.next_att - 1, 'success': True}}
        raise AssertionError(f'unexpected op {op}')

    def add_attachment(self, oid, name, content, ctype='image/jpeg'):
        self.attachments.setdefault(oid, []).append(
            {'id': self.next_att, 'name': name, 'size': len(content), 'contentType': ctype, 'data': content})
        self.next_att += 1

    def download(self, path, headers, params):
        if self.secured and headers.get('X-Esri-Authorization') != f'Bearer {TOKEN}':
            return FakeResponse({'error': {'code': 499}})
        oid, att = re.fullmatch(r'(\d+)/attachments/(\d+)', path).groups()
        a = next(x for x in self.attachments[int(oid)] if x['id'] == int(att))
        return FakeResponse(content=a['data'], content_type=a['contentType'])


class FakeServer:
    def __init__(self, *layers):
        self.layers = {l.url: l for l in layers}
        self.token_hosts_seen = []

    def _find(self, url):
        for base, layer in self.layers.items():
            if url == base or url.startswith(base + '/'):
                return layer, url[len(base) + 1:]
        raise AssertionError(f'no fake layer for {url}')

    def session(self):
        server = self

        class Session:
            headers = {}

            def post(self, url, data=None, files=None, timeout=None):
                layer, op = server._find(url)
                if data.get('token'):
                    server.token_hosts_seen.append(url)
                return FakeResponse(layer.handle(op, data, files))

            def get(self, url, headers=None, params=None, timeout=None):
                layer, path = server._find(url)
                return layer.download(path, headers or {}, params or {})
        return Session()


@pytest.fixture
def env(monkeypatch):
    for k in list(os.environ):
        if k.startswith('ARCGIS_'):
            monkeypatch.delenv(k)
    monkeypatch.setenv('ARCGIS_USER', 'u')
    monkeypatch.setenv('ARCGIS_PASSWORD', 'p')
    monkeypatch.setattr(a2a.time, 'sleep', lambda s: None)
    calls = []

    def fake_post(url, data=None, headers=None, timeout=None):
        calls.append(url)
        assert url.endswith('/sharing/rest/generateToken')
        return FakeResponse({'token': TOKEN, 'expires': (time.time() + 3600) * 1000})
    monkeypatch.setattr(a2a.requests, 'post', fake_post)
    return calls


def install(monkeypatch, *layers):
    server = FakeServer(*layers)
    monkeypatch.setattr(a2a.requests, 'Session', server.session)
    return server


def run(*extra):
    return a2a.main([f'--source_url={SRC}', f'--target_url={TGT}', *extra])


def feat(asset, status='ok', x=1):
    return {'attributes': {'asset_id': asset, 'status': status}, 'geometry': {'x': x, 'y': x}}


# --- copying ---------------------------------------------------------------

def test_append_copies_matching_fields_and_pages(env, monkeypatch, capsys):
    src = FakeLayer(SRC, features=[feat(f'H{i}') for i in range(5)], wkid=4326,
                    extra_fields=[{'name': 'only_in_source', 'type': 'esriFieldTypeString'}])
    tgt = FakeLayer(TGT, secured=True, extra_fields=[
        {'name': 'Shape__Area', 'type': 'esriFieldTypeDouble', 'editable': False},
        {'name': 'source_system', 'type': 'esriFieldTypeString', 'editable': True}])
    install(monkeypatch, src, tgt)
    assert run('--static_values={"source_system": "county"}') == 0
    rows = [r['attributes'] for r in tgt.rows.values()]
    assert [r['asset_id'] for r in rows] == [f'H{i}' for i in range(5)]
    assert all(r['source_system'] == 'county' and 'only_in_source' not in r for r in rows)
    # Source GlobalIDs are not copied unless preserve_globalids is set.
    assert {r['GlobalID'] for r in rows}.isdisjoint({r['attributes']['GlobalID'] for r in src.rows.values()})
    fetches = [q for q in src.queries if q.get('objectIds')]
    assert json.loads(fetches[0]['outSR']) == {'wkid': 3857}  # reprojected to the target's SR
    assert len(fetches) == 3  # maxRecordCount=2 caps the page size below batch=100
    out = capsys.readouterr().out
    assert 'only_in_source' in out and 'added=5' in out


def test_source_filter_is_passed_through(env, monkeypatch):
    src = FakeLayer(SRC, features=[feat('A', 'ok'), feat('B', 'retired'), feat('C', 'ok')])
    tgt = FakeLayer(TGT)
    install(monkeypatch, src, tgt)
    assert run('--query={"where": "status=\'ok\'"}') == 0
    assert sorted(r['attributes']['asset_id'] for r in tgt.rows.values()) == ['A', 'C']


def test_field_map_rename_and_exclude(env, monkeypatch):
    src = FakeLayer(SRC, features=[feat('A', 'ok')], extra_fields=[{'name': 'FACILITYID', 'type': 'esriFieldTypeString'}])
    src.rows[1]['attributes']['FACILITYID'] = 'F-1'
    tgt = FakeLayer(TGT)
    install(monkeypatch, src, tgt)
    assert run('--field_map={"FACILITYID": "asset_id", "asset_id": null}', '--exclude=status') == 0
    attrs = tgt.rows[1]['attributes']
    assert attrs['asset_id'] == 'F-1' and 'status' not in attrs


def test_failed_adds_exit_1(env, monkeypatch, capsys):
    src = FakeLayer(SRC, features=[feat('A'), feat('B', 'BAD')])
    tgt = FakeLayer(TGT)
    install(monkeypatch, src, tgt)
    assert run() == 1
    assert 'failed=1' in capsys.readouterr().out


def test_truncate_scoped_by_target_where(env, monkeypatch):
    src = FakeLayer(SRC, features=[feat('NEW')])
    tgt = FakeLayer(TGT, features=[feat('OLD1', 'county'), feat('KEEP', 'city')])
    install(monkeypatch, src, tgt)
    assert run('--mode=truncate', "--target_where=status='county'") == 0
    assert sorted(r['attributes']['asset_id'] for r in tgt.rows.values()) == ['KEEP', 'NEW']


def test_truncate_refuses_empty_source(env, monkeypatch, capsys):
    src = FakeLayer(SRC)
    tgt = FakeLayer(TGT, features=[feat('OLD')])
    install(monkeypatch, src, tgt)
    assert run('--mode=truncate') == 1
    assert len(tgt.rows) == 1 and 'allow_empty' in capsys.readouterr().out
    assert run('--mode=truncate', '--allow_empty') == 0
    assert not tgt.rows


def test_upsert_updates_adds_and_deletes_missing(env, monkeypatch, capsys):
    src = FakeLayer(SRC, features=[feat('A', 'new'), feat('B', 'new'), feat('B', 'dupe')])
    tgt = FakeLayer(TGT, features=[feat('A', 'old'), feat('Z', 'old')])
    install(monkeypatch, src, tgt)
    assert run('--mode=upsert', '--upsert_key=asset_id', '--delete_missing') == 0
    rows = {r['attributes']['asset_id']: r['attributes'] for r in tgt.rows.values()}
    assert set(rows) == {'A', 'B'}
    assert rows['A']['OBJECTID'] == 1 and rows['A']['status'] == 'new'  # updated in place
    assert rows['B']['status'] == 'new'  # first duplicate wins
    out = capsys.readouterr().out
    assert 'updated=1' in out and 'added=1' in out and 'deleted=1' in out and 'skipped=1' in out


def test_dry_run_makes_no_edits(env, monkeypatch, capsys):
    src = FakeLayer(SRC, features=[feat('A'), feat('B')])
    tgt = FakeLayer(TGT, features=[feat('A'), feat('Z')])
    install(monkeypatch, src, tgt)
    assert run('--mode=upsert', '--upsert_key=asset_id', '--delete_missing', '--dry_run') == 0
    assert not tgt.edits
    assert 'Would update 1 and add 1 features, and delete 1.' in capsys.readouterr().out


def test_preserve_globalids(env, monkeypatch):
    src = FakeLayer(SRC, features=[feat('A')])
    tgt = FakeLayer(TGT)
    install(monkeypatch, src, tgt)
    assert run('--preserve_globalids') == 0
    assert tgt.edits[0]['useGlobalIds'] == 'true'
    assert tgt.rows[1]['attributes']['GlobalID'] == src.rows[1]['attributes']['GlobalID']


def test_attachments_copied_and_not_duplicated_on_update(env, monkeypatch):
    src = FakeLayer(SRC, features=[feat('A'), feat('B')], attachments=True, secured=True)
    src.add_attachment(1, 'a.jpg', b'aaaa')
    src.add_attachment(2, 'b.jpg', b'bbbb')
    tgt = FakeLayer(TGT, features=[feat('Z'), feat('A')], attachments=True)
    tgt.add_attachment(2, 'a.jpg', b'aaaa')  # already on the target's copy of A
    install(monkeypatch, src, tgt)
    assert run('--mode=upsert', '--upsert_key=asset_id', '--attachments') == 0
    new_b = next(o for o, r in tgt.rows.items() if r['attributes']['asset_id'] == 'B')
    assert [a['data'] for a in tgt.attachments[new_b]] == [b'bbbb']
    assert len(tgt.attachments[2]) == 1


# --- auth ------------------------------------------------------------------

def test_secured_source_gets_token_only_when_needed(env, monkeypatch):
    src = FakeLayer(SRC, features=[feat('A')], secured=True)
    tgt = FakeLayer(TGT)
    server = install(monkeypatch, src, tgt)
    assert run() == 0
    assert len(tgt.rows) == 1
    assert any(u.startswith(SRC) for u in server.token_hosts_seen)


def test_token_not_sent_to_foreign_host(env, monkeypatch, capsys):
    evil = 'https://evil.example.com/arcgis/rest/services/X/FeatureServer/0'
    src = FakeLayer(evil, features=[feat('A')], secured=True)
    tgt = FakeLayer(TGT)
    server = install(monkeypatch, src, tgt)
    assert a2a.main([f'--source_url={evil}', f'--target_url={TGT}']) == 1
    assert not any(u.startswith(evil) for u in server.token_hosts_seen)
    assert 'TOKEN_HOSTS' in capsys.readouterr().out


def test_named_profile_for_enterprise_target(env, monkeypatch):
    ent = 'https://gis.city.gov/server/rest/services/Hydrants/FeatureServer/0'
    monkeypatch.setenv('ARCGIS_CITY_PORTAL_URL', 'https://gis.city.gov/portal')
    monkeypatch.setenv('ARCGIS_CITY_TOKEN', TOKEN)
    src = FakeLayer(SRC, features=[feat('A')])
    tgt = FakeLayer(ent, secured=True)
    install(monkeypatch, src, tgt)
    assert a2a.main([f'--source_url={SRC}', f'--target_url={ent}', '--target_auth=city']) == 0
    assert len(tgt.rows) == 1
    assert not env  # static token: no token request


def test_target_without_credentials_fails(env, monkeypatch, capsys):
    monkeypatch.delenv('ARCGIS_USER')
    install(monkeypatch, FakeLayer(SRC, features=[feat('A')]), FakeLayer(TGT))
    assert run() == 1
    assert 'ARCGIS_USER' in capsys.readouterr().out


# --- validation ------------------------------------------------------------

def test_same_layer_and_geometry_mismatch(env, monkeypatch, capsys):
    install(monkeypatch, FakeLayer(SRC), FakeLayer(TGT, geometry='esriGeometryPolygon'))
    assert a2a.main([f'--source_url={SRC}', f'--target_url={SRC}/']) == 1
    assert run() == 1
    out = capsys.readouterr().out
    assert 'same layer' in out and 'Geometry types differ' in out


def _params(**kw):
    base = {'source_url': SRC, 'target_url': TGT}
    base.update(kw)
    return base.get


@pytest.mark.parametrize('kw, msg', [
    ({'mode': 'merge'}, 'mode'),
    ({'orderByFields': 'x', 'query': '{"outSR": 4326}'}, 'Unsupported query parameter'),
    ({'delete_missing': 'yes'}, 'delete_missing'),
    ({'upsert_key': 'asset_id'}, 'upsert_key'),
    ({'field_map': '{"a": 5}'}, 'field_map'),
    ({'field_map': '[1]'}, 'JSON object'),
    ({'batch': '0'}, 'batch'),
    ({'target_auth': 'bad name'}, 'profile'),
    ({'source_url': 'http://x/FeatureServer/0'}, 'https'),
    ({'attachments': 'maybe'}, 'yes or no'),
])
def test_parse_request_rejects(kw, msg):
    with pytest.raises(security.ValidationError, match=msg):
        a2a.parse_request(_params(**kw))


def test_parse_request_builds_args():
    args = a2a.parse_request(_params(where="status='ok'", geometry='{"x":1,"y":2}', mode='upsert',
                                     upsert_key='asset_id', attachments='yes', target_auth='city'))
    parsed = a2a.build_parser().parse_args(args)
    assert parsed.query == {'where': "status='ok'", 'geometry': '{"x":1,"y":2}'}
    assert parsed.mode == 'upsert' and parsed.upsert_key == ['asset_id']
    assert parsed.attachments and parsed.target_auth == 'city' and parsed.source_auth == 'auto'


def test_endpoint_returns_400_for_bad_params():
    client = app_module.app.test_client()
    r = client.post('/agol2agol', headers={'X-API-Key': KEY},
                    data={'source_url': SRC, 'target_url': TGT, 'mode': 'nope'})
    assert r.status_code == 400
    assert client.post('/agol2agol', data={'source_url': SRC}).status_code == 403
