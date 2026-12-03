# This file is part of RESTerville, a Workflow Automation toolkit.
# Copyright (C) 2024  GEOACE
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.
"""Copy features (and optionally attachments) from one ArcGIS layer to another.

Works between any combination of ArcGIS Online and ArcGIS Enterprise layers
using the REST API only (no ArcGIS API for Python, no database in between).

Credentials come from named profiles in the environment, never from the
request, so callers can choose which org to use but cannot see or supply
secrets:

    default profile:  ARCGIS_PORTAL_URL, ARCGIS_USER / ARCGIS_PASSWORD,
                      or ARCGIS_CLIENT_ID / ARCGIS_CLIENT_SECRET, or ARCGIS_TOKEN
    profile "cityx":  ARCGIS_CITYX_PORTAL_URL, ARCGIS_CITYX_USER, ... and
                      ARCGIS_CITYX_TOKEN_HOSTS (federated server hosts)

Modes:
    append    add every source feature to the target
    truncate  delete target features (all, or those matching target_where), then add
    upsert    update target features whose upsert_key matches, add the rest;
              with delete_missing, also delete target features not in the source

Run from the repo root: python -m lib.agol_to_agol --help
"""
import argparse
import json
import os
import re
import sys
import time
from typing import Callable, Dict, Iterable, List, Optional, Tuple
from urllib.parse import urlparse

import requests

from lib import security

REFERER = os.getenv('ARCGIS_REFERER', 'https://resterville.local')
DEFAULT_PORTAL = 'https://www.arcgis.com'

MODES = ('append', 'truncate', 'upsert')

# Query parameters passed through to the source layer's /query, by their REST
# names. Paging, output and token parameters are set by this module.
SOURCE_QUERY_PARAMS = (
    'where', 'objectIds', 'geometry', 'geometryType', 'inSR', 'spatialRel',
    'distance', 'units', 'time', 'gdbVersion', 'historicMoment',
    'datumTransformation', 'sqlFormat',
)
# Of those, the ones that change what a feature looks like (not which
# features match) and so must also go on the requests that fetch features.
_FETCH_PARAMS = ('gdbVersion', 'historicMoment', 'datumTransformation')

_PROFILE_RE = re.compile(r'^[A-Za-z0-9_]{1,32}$')
_FIELD_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]{0,127}$')
_SKIP_TYPES = {'esriFieldTypeOID', 'esriFieldTypeGeometry', 'esriFieldTypeRaster'}
_TRUE = ('yes', 'true', '1')
_FALSE = ('no', 'false', '0')


class CopyError(Exception):
    """Raised when the copy cannot continue."""


def log(msg: str) -> None:
    print(msg, flush=True)


def _chunks(seq: List, size: int) -> Iterable[List]:
    for i in range(0, len(seq), size):
        yield seq[i:i + size]


# ---------------------------------------------------------------------------
# Credentials
# ---------------------------------------------------------------------------

def _portal_url(value: Optional[str]) -> str:
    value = (value or DEFAULT_PORTAL).strip().rstrip('/')
    if '://' not in value:
        value = f'https://{value}'
    if value.endswith('/sharing/rest'):
        value = value[:-len('/sharing/rest')]
    if urlparse(value).scheme != 'https':
        raise security.ValidationError(f"Portal URL '{value}' must use https.")
    return value


def profile_name(value: Optional[str]) -> str:
    """Validate a credential profile name ('default' or a name like 'cityx')."""
    value = (value or 'default').strip()
    if not _PROFILE_RE.match(value) or value.lower() in ('none', 'auto'):
        raise security.ValidationError(
            f"Invalid credential profile '{value}': use letters, digits and underscores.")
    return value


class Credentials:
    """ArcGIS credentials for one profile, with a cached token."""

    def __init__(self, profile: str = 'default'):
        self.name = profile_name(profile)
        self.prefix = 'ARCGIS_' if self.name.lower() == 'default' else f'ARCGIS_{self.name.upper()}_'
        env = lambda key: os.getenv(self.prefix + key)  # noqa: E731
        self.portal_url = _portal_url(env('PORTAL_URL'))
        self.user, self.password = env('USER'), env('PASSWORD')
        self.client_id, self.client_secret = env('CLIENT_ID'), env('CLIENT_SECRET')
        self.static_token = env('TOKEN')
        hosts = {urlparse(self.portal_url).hostname or ''}
        hosts.update(h.strip().lower() for h in (env('TOKEN_HOSTS') or '').split(',') if h.strip())
        self.token_hosts = {h for h in hosts if h}
        self._token: Optional[str] = None
        self._expires = 0.0

    def configured(self) -> bool:
        return bool(self.static_token or (self.user and self.password)
                    or (self.client_id and self.client_secret))

    def allowed(self, url: str) -> bool:
        return security.token_allowed(url, self.token_hosts)

    def token(self, refresh: bool = False) -> str:
        if self.static_token:
            return self.static_token
        if self._token and not refresh and time.time() < self._expires:
            return self._token
        if self.user and self.password:
            data = _post_json(f'{self.portal_url}/sharing/rest/generateToken', {
                'username': self.user, 'password': self.password, 'client': 'referer',
                'referer': REFERER, 'expiration': 120, 'f': 'json'})
            token, expires = data.get('token'), (data.get('expires') or 0) / 1000
        elif self.client_id and self.client_secret:
            data = _post_json(f'{self.portal_url}/sharing/rest/oauth2/token', {
                'client_id': self.client_id, 'client_secret': self.client_secret,
                'grant_type': 'client_credentials', 'expiration': 120, 'f': 'json'})
            token, expires = data.get('access_token'), time.time() + (data.get('expires_in') or 0)
        else:
            raise CopyError(
                f"No ArcGIS credentials for profile '{self.name}'. Set {self.prefix}USER and "
                f"{self.prefix}PASSWORD, {self.prefix}CLIENT_ID and {self.prefix}CLIENT_SECRET, "
                f"or {self.prefix}TOKEN.")
        if not token:
            raise CopyError(f"Could not get a token for profile '{self.name}': "
                            f"{json.dumps(data.get('error') or data)[:300]}")
        self._token = token
        # Refresh five minutes early; fall back to 25 minutes if no expiry came back.
        self._expires = (expires - 300) if expires > time.time() + 300 else time.time() + 1500
        return token


def _post_json(url: str, data: dict) -> dict:
    try:
        resp = requests.post(url, data=data, headers={'Referer': REFERER},
                             timeout=security.HTTP_TIMEOUT)
        return resp.json()
    except (requests.RequestException, ValueError) as e:
        raise CopyError(f"Token request to {urlparse(url).hostname} failed: {e}") from e


# ---------------------------------------------------------------------------
# Layer access
# ---------------------------------------------------------------------------

class Layer:
    """A feature layer or table, reached over REST with optional token auth.

    auth: 'token' always sends a token, 'none' never does, 'auto' tries
    anonymously and switches to a token when the service asks for one.
    """

    RETRIES = 3

    def __init__(self, url: str, creds: Credentials, auth: str, label: str):
        self.url = url
        self.creds = creds
        self.auth = auth
        self.label = label
        self.use_token = False
        self.session = requests.Session()
        self.session.headers['Referer'] = REFERER
        if auth == 'token':
            self._enable_token()
        self.meta = self.call('', {})
        if self.meta.get('type') not in ('Feature Layer', 'Table'):
            raise CopyError(f"{label} {url} is a '{self.meta.get('type')}', not a feature layer "
                            "or table. Point at the layer, e.g. .../FeatureServer/0.")

    # -- auth ---------------------------------------------------------------

    def _enable_token(self) -> None:
        if not self.creds.allowed(self.url):
            raise CopyError(
                f"{self.label} needs a token, but {urlparse(self.url).hostname} is not ArcGIS "
                f"Online, the '{self.creds.name}' portal, or a listed token host. Add it to "
                f"{self.creds.prefix}TOKEN_HOSTS.")
        if not self.creds.configured():
            self.creds.token()  # raises with the list of variables to set
        self.use_token = True

    def _auth_error(self, code) -> bool:
        """Handle a 498/499. Return True if the request should be retried."""
        if code not in (498, 499):
            return False
        if not self.use_token and self.auth == 'auto':
            log(f"{self.label} is secured; using profile '{self.creds.name}'.")
            self._enable_token()
            return True
        return False

    # -- requests -----------------------------------------------------------

    def call(self, op: str, params: dict, files=None, retry: bool = True) -> dict:
        """POST to the layer or one of its operations and return the JSON payload.

        Reads are retried on network errors and 5xx. Edits (retry=False) are
        not, since a timed-out edit may still have been applied.
        """
        url = f'{self.url}/{op}' if op else self.url
        attempt, refreshed = 0, False
        while True:
            data = {'f': 'json', **params}
            if self.use_token:
                data['token'] = self.creds.token()
            try:
                resp = self.session.post(url, data=data, files=files, timeout=security.HTTP_TIMEOUT)
                transient = resp.status_code >= 500
            except (requests.ConnectionError, requests.Timeout) as e:
                resp, transient = e, True
            if transient:
                if retry and attempt < self.RETRIES:
                    attempt += 1
                    time.sleep(2 ** attempt)
                    continue
                detail = resp if isinstance(resp, Exception) else f'HTTP {resp.status_code}'
                raise CopyError(f"{self.label} {op or 'metadata'} request failed: {detail}")
            try:
                payload = resp.json()
            except ValueError as e:
                raise CopyError(f"{self.label} {op or 'metadata'} returned non-JSON "
                                f"(HTTP {resp.status_code}): {resp.text[:300]}") from e
            err = payload.get('error') if isinstance(payload, dict) else None
            if err:
                code = err.get('code')
                if self._auth_error(code):
                    continue
                if code == 498 and self.use_token and not refreshed and not self.creds.static_token:
                    self.creds.token(refresh=True)
                    refreshed = True
                    continue
                if retry and isinstance(code, int) and code >= 500 and attempt < self.RETRIES:
                    attempt += 1
                    time.sleep(2 ** attempt)
                    continue
                raise CopyError(f"{self.label} {op or 'metadata'} error: {json.dumps(err)[:500]}")
            return payload

    def download(self, path: str) -> bytes:
        """GET a binary resource (an attachment) under the layer URL."""
        url = f'{self.url}/{path}'
        for _ in range(3):
            headers = {}
            if self.use_token:
                headers['X-Esri-Authorization'] = f'Bearer {self.creds.token()}'
            resp = self.session.get(url, headers=headers, timeout=security.HTTP_TIMEOUT)
            if resp.status_code == 200 and 'json' not in resp.headers.get('Content-Type', ''):
                return resp.content
            code = _json_error_code(resp)
            if code is None and resp.status_code == 200:
                return resp.content  # a .json attachment, not an error
            if self._auth_error(code):
                continue
            if code in (498, 499) and self.use_token:
                # Older ArcGIS Server ignores the header; fall back to the token parameter.
                resp = self.session.get(url, params={'token': self.creds.token()},
                                        timeout=security.HTTP_TIMEOUT)
                if resp.status_code == 200 and _json_error_code(resp) is None:
                    return resp.content
            raise CopyError(f"Download of {path} failed: HTTP {resp.status_code} {resp.text[:200]}")
        raise CopyError(f"Download of {path} failed after switching to a token.")

    # -- convenience --------------------------------------------------------

    @property
    def oid_field(self) -> str:
        return self.meta.get('objectIdField') or next(
            (f['name'] for f in self.meta.get('fields') or [] if f.get('type') == 'esriFieldTypeOID'),
            'OBJECTID')

    @property
    def globalid_field(self) -> Optional[str]:
        return self.meta.get('globalIdField') or next(
            (f['name'] for f in self.meta.get('fields') or [] if f.get('type') == 'esriFieldTypeGlobalID'),
            None)

    @property
    def geometry_type(self) -> Optional[str]:
        return self.meta.get('geometryType') if self.meta.get('type') == 'Feature Layer' else None

    @property
    def page_size(self) -> int:
        return int(self.meta.get('maxRecordCount') or 1000)

    def capabilities(self) -> set:
        return {c.strip().lower() for c in (self.meta.get('capabilities') or '').split(',')}

    def object_ids(self, query: dict) -> List[int]:
        params = {'where': '1=1', **query, 'returnIdsOnly': 'true'}
        return sorted(self.call('query', params).get('objectIds') or [])

    def features(self, ids: List[int], size: int, extra: dict) -> Iterable[List[dict]]:
        """Yield the features for ids, in batches of at most size."""
        size = max(1, min(size, self.page_size))
        for batch in _chunks(ids, size):
            data = self.call('query', {**extra, 'objectIds': ','.join(map(str, batch))})
            yield data.get('features') or []

    def attachment_infos(self, oids: List[int]) -> Dict[int, List[dict]]:
        """Map parent OID to its attachment infos."""
        result: Dict[int, List[dict]] = {}
        if not oids:
            return result
        if self.meta.get('supportsQueryAttachments') or \
                (self.meta.get('advancedQueryCapabilities') or {}).get('supportsQueryAttachments'):
            for batch in _chunks(oids, 100):
                data = self.call('queryAttachments', {'objectIds': ','.join(map(str, batch))})
                for group in data.get('attachmentGroups') or []:
                    result[group['parentObjectId']] = group.get('attachmentInfos') or []
        else:
            for oid in oids:
                result[oid] = self.call(f'{oid}/attachments', {}).get('attachmentInfos') or []
        return result


def _json_error_code(resp: requests.Response):
    try:
        payload = resp.json()
    except ValueError:
        return None
    if isinstance(payload, dict) and isinstance(payload.get('error'), dict):
        return payload['error'].get('code') or resp.status_code
    return None


# ---------------------------------------------------------------------------
# Field mapping
# ---------------------------------------------------------------------------

def editable_fields(layer: Layer, include_globalid: bool) -> Dict[str, dict]:
    """Target fields that can be written, keyed by lowercase name."""
    edit_info = layer.meta.get('editFieldsInfo') or {}
    tracking = {(v or '').lower() for v in edit_info.values() if isinstance(v, str)}
    out = {}
    for f in layer.meta.get('fields') or []:
        name, ftype = f['name'], f.get('type')
        if ftype in _SKIP_TYPES or name.lower() in tracking:
            continue
        if ftype == 'esriFieldTypeGlobalID':
            if include_globalid:
                out[name.lower()] = f
            continue
        if f.get('editable') is False:
            continue
        out[name.lower()] = f
    return out


def build_field_map(source: Layer, target: Layer, overrides: Dict[str, Optional[str]],
                    exclude: List[str], preserve_globalids: bool) -> Tuple[Dict[str, str], List[str]]:
    """Return ({source field: target field}, warnings).

    Fields match by name, case-insensitively. overrides maps a source field to
    a target field (or to null to skip it); exclude lists source fields to skip.
    """
    warnings: List[str] = []
    src_fields = {f['name'].lower(): f for f in source.meta.get('fields') or []}
    tgt_fields = editable_fields(target, include_globalid=preserve_globalids)
    src_gid = (source.globalid_field or '').lower()

    mapping: Dict[str, str] = {}
    for key, f in src_fields.items():
        if f.get('type') in _SKIP_TYPES:
            continue
        if f.get('type') == 'esriFieldTypeGlobalID' and not preserve_globalids:
            continue
        if key in tgt_fields:
            mapping[f['name']] = tgt_fields[key]['name']

    if preserve_globalids:
        tgt_gid = target.globalid_field
        if not src_gid or not tgt_gid:
            raise security.ValidationError(
                "preserve_globalids needs a GlobalID field on both the source and the target.")
        if target.meta.get('supportsApplyEditsWithGlobalIds') is False:
            raise security.ValidationError(
                "The target layer does not support applyEdits with GlobalIDs (preserve_globalids).")
        mapping = {s: t for s, t in mapping.items() if t.lower() != tgt_gid.lower()}
        mapping[src_fields[src_gid]['name']] = tgt_gid

    lower_exclude = {e.lower() for e in exclude}
    for src, tgt in (overrides or {}).items():
        sf = src_fields.get(src.lower())
        if not sf:
            raise security.ValidationError(f"field_map: source field '{src}' not found.")
        lower_exclude.discard(src.lower())
        mapping = {s: t for s, t in mapping.items() if s.lower() != src.lower()}
        if tgt is None:
            lower_exclude.add(src.lower())
            continue
        tf = tgt_fields.get(tgt.lower())
        if not tf:
            raise security.ValidationError(f"field_map: target field '{tgt}' not found or not editable.")
        mapping = {s: t for s, t in mapping.items() if t.lower() != tf['name'].lower()}
        mapping[sf['name']] = tf['name']
    for name in lower_exclude:
        if name not in src_fields:
            raise security.ValidationError(f"exclude: source field '{name}' not found.")
    mapping = {s: t for s, t in mapping.items() if s.lower() not in lower_exclude}

    tgt_by_name = {f['name']: f for f in target.meta.get('fields') or []}
    for src, tgt in mapping.items():
        sf, tf = src_fields[src.lower()], tgt_by_name[tgt]
        if sf.get('type') != tf.get('type') and tf.get('type') != 'esriFieldTypeGlobalID':
            warnings.append(f"{src} ({sf.get('type')}) -> {tgt} ({tf.get('type')}): types differ.")
        s_len, t_len = sf.get('length'), tf.get('length')
        if tf.get('type') == 'esriFieldTypeString' and s_len and t_len and s_len > t_len:
            warnings.append(f"{src} -> {tgt}: target length {t_len} is shorter than {s_len}; "
                            "longer values will fail.")
        if (tf.get('domain') or {}).get('type') == 'codedValue':
            s_codes = {c.get('code') for c in (sf.get('domain') or {}).get('codedValues') or []}
            t_codes = {c.get('code') for c in tf['domain'].get('codedValues') or []}
            if s_codes and not s_codes <= t_codes:
                warnings.append(f"{src} -> {tgt}: source domain codes not in the target domain: "
                                f"{sorted(map(str, s_codes - t_codes))[:10]}")
    return mapping, warnings


# ---------------------------------------------------------------------------
# Copy
# ---------------------------------------------------------------------------

def _key_value(value, is_globalid: bool):
    if value is None:
        return None
    if is_globalid:
        return '{' + str(value).strip('{}').upper() + '}'
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


class Copier:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.stats = {'read': 0, 'added': 0, 'updated': 0, 'deleted': 0, 'skipped': 0, 'failed': 0,
                      'attachments_added': 0, 'attachments_skipped': 0, 'attachments_failed': 0}

    # -- setup --------------------------------------------------------------

    def connect(self) -> None:
        a = self.args
        if a.source_url.rstrip('/').lower() == a.target_url.rstrip('/').lower():
            raise CopyError("source_url and target_url are the same layer.")
        src_auth = a.source_auth
        if src_auth.lower() in ('none', 'auto'):
            self.source = Layer(a.source_url, Credentials('default'), src_auth.lower(), 'Source')
        else:
            self.source = Layer(a.source_url, Credentials(src_auth), 'token', 'Source')
        self.target = Layer(a.target_url, Credentials(a.target_auth), 'token', 'Target')

        caps = self.target.capabilities()
        need = {'create'} if a.mode != 'upsert' else {'create', 'update'}
        if a.mode == 'truncate' or a.delete_missing:
            need.add('delete')
        if a.mode == 'upsert':
            need.add('query')
        missing = need - caps
        if missing and not a.dry_run:
            raise CopyError(f"Target layer is missing capabilities: {', '.join(sorted(missing))} "
                            f"(has: {self.target.meta.get('capabilities')}).")

        s_geom, t_geom = self.source.geometry_type, self.target.geometry_type
        if t_geom and s_geom and s_geom != t_geom:
            raise CopyError(f"Geometry types differ: source {s_geom}, target {t_geom}.")
        if t_geom and not s_geom:
            log("Warning: source has no geometry; target features will have none.")
        if s_geom and not t_geom:
            log("Target is a table; source geometry is dropped.")
        self.copy_geometry = bool(s_geom and t_geom)
        if self.copy_geometry and self.target.meta.get('hasZ') and not self.source.meta.get('hasZ'):
            log("Warning: target is Z-enabled but the source is not; geometries are sent without Z.")

        self.field_map, warnings = build_field_map(
            self.source, self.target, a.field_map, a.exclude, a.preserve_globalids)
        tgt_editable = editable_fields(self.target, a.preserve_globalids)
        for name in a.static_values:
            if name.lower() not in tgt_editable:
                raise security.ValidationError(f"static_values: target field '{name}' not found or not editable.")
        self.static_values = {tgt_editable[k.lower()]['name']: v for k, v in a.static_values.items()}
        overlap = {t.lower() for t in self.field_map.values()} & {k.lower() for k in self.static_values}
        if overlap:
            raise security.ValidationError(f"static_values sets field(s) already mapped from the source: "
                                           f"{', '.join(sorted(overlap))}.")

        log("Field mapping (source -> target):")
        for s, t in sorted(self.field_map.items()):
            log(f"  {s} -> {t}")
        for t, v in self.static_values.items():
            log(f"  (static) {json.dumps(v)} -> {t}")
        unmapped_src = sorted(f['name'] for f in self.source.meta.get('fields') or []
                              if f['name'] not in self.field_map and f.get('type') not in _SKIP_TYPES
                              and f.get('type') != 'esriFieldTypeGlobalID')
        if unmapped_src:
            log(f"Source fields not copied: {', '.join(unmapped_src)}")
        mapped_tgt = {t.lower() for t in self.field_map.values()} | {k.lower() for k in self.static_values}
        unfilled = sorted(f['name'] for k, f in tgt_editable.items() if k not in mapped_tgt)
        if unfilled:
            log(f"Target fields left empty (or default): {', '.join(unfilled)}")
        for w in warnings:
            log(f"Warning: {w}")
        if not self.field_map and not self.static_values and not self.copy_geometry:
            raise CopyError("Nothing to copy: no fields match and there is no geometry.")

        # Upsert key: target field names, each fed by a mapped source field.
        self.key_fields: List[str] = []
        self.key_sources: List[str] = []
        self.key_is_gid = False
        if a.mode == 'upsert':
            tgt_gid = (self.target.globalid_field or '').lower()
            keys = a.upsert_key or ([self.target.globalid_field] if a.preserve_globalids else [])
            if not keys:
                raise security.ValidationError("mode=upsert needs upsert_key (target field name(s)).")
            if a.preserve_globalids and [k.lower() for k in keys] != [tgt_gid]:
                raise security.ValidationError(
                    "With preserve_globalids, upsert matches on the GlobalID; omit upsert_key "
                    f"or set it to {self.target.globalid_field}.")
            reverse = {t.lower(): s for s, t in self.field_map.items()}
            for k in keys:
                if k.lower() not in reverse:
                    raise security.ValidationError(f"upsert_key '{k}' is not a target field mapped from the source.")
                self.key_fields.append(self.field_map[reverse[k.lower()]])
                self.key_sources.append(reverse[k.lower()])
            self.key_is_gid = len(keys) == 1 and keys[0].lower() == tgt_gid and bool(tgt_gid)

        self.copy_attachments = a.attachments
        if a.attachments:
            if not self.source.meta.get('hasAttachments'):
                log("Source layer has no attachments; skipping attachments.")
                self.copy_attachments = False
            elif not self.target.meta.get('hasAttachments'):
                raise CopyError("attachments=yes, but attachments are not enabled on the target layer.")

    # -- helpers ------------------------------------------------------------

    def _fetch_params(self, out_fields: List[str], geometry: bool) -> dict:
        params = {k: v for k, v in self.args.query.items() if k in _FETCH_PARAMS}
        params['outFields'] = ','.join(sorted(set(out_fields) | {self.source.oid_field}))
        params['returnGeometry'] = 'true' if geometry else 'false'
        if geometry:
            sr = (self.target.meta.get('extent') or {}).get('spatialReference') \
                or self.target.meta.get('sourceSpatialReference')
            if sr:
                params['outSR'] = json.dumps(sr)
            params['returnZ'] = str(bool(self.source.meta.get('hasZ') and self.target.meta.get('hasZ'))).lower()
            params['returnM'] = str(bool(self.source.meta.get('hasM') and self.target.meta.get('hasM'))).lower()
        return params

    def _key(self, attrs: dict, fields: List[str]):
        values = tuple(_key_value(attrs.get(f), self.key_is_gid) for f in fields)
        return None if any(v is None for v in values) else values

    def _target_index(self) -> Dict[tuple, int]:
        """Map upsert key -> target OID, for target features in scope (target_where)."""
        ids = self.target.object_ids({'where': self.args.target_where})
        index: Dict[tuple, int] = {}
        dupes = 0
        params = {'outFields': ','.join(self.key_fields + [self.target.oid_field]), 'returnGeometry': 'false'}
        for feats in self.target.features(ids, 2000, params):
            for f in feats:
                key = self._key(f['attributes'], self.key_fields)
                if key is None:
                    continue
                if key in index:
                    dupes += 1
                    continue
                index[key] = f['attributes'][self.target.oid_field]
        if dupes:
            log(f"Warning: {dupes} target features share an upsert key with another; only one of each is updated.")
        log(f"Target has {len(ids)} features in scope, {len(index)} with a key.")
        return index

    def _convert(self, feature: dict) -> dict:
        attrs = feature.get('attributes') or {}
        out = {t: attrs.get(s) for s, t in self.field_map.items()}
        out.update(self.static_values)
        result = {'attributes': out}
        if self.copy_geometry:
            result['geometry'] = feature.get('geometry')
        return result

    def _apply(self, adds: List[dict], updates: List[dict]) -> Tuple[List, List]:
        params = {'rollbackOnFailure': 'true' if self.args.rollback else 'false'}
        if adds:
            params['adds'] = json.dumps(adds)
        if updates:
            params['updates'] = json.dumps(updates)
        if self.args.preserve_globalids:
            params['useGlobalIds'] = 'true'
        try:
            data = self.target.call('applyEdits', params, retry=False)
        except CopyError as e:
            log(f"applyEdits failed for {len(adds)} adds / {len(updates)} updates: {e}")
            return [{'success': False}] * len(adds), [{'success': False}] * len(updates)
        return data.get('addResults') or [], data.get('updateResults') or []

    def _delete(self, oids: List[int]) -> None:
        for batch in _chunks(oids, 1000):
            try:
                data = self.target.call('applyEdits', {'deletes': ','.join(map(str, batch)),
                                                       'rollbackOnFailure': 'false'}, retry=False)
                results = data.get('deleteResults') or []
                ok = sum(1 for r in results if r.get('success'))
            except CopyError as e:
                log(f"Delete failed: {e}")
                ok = 0
            self.stats['deleted'] += ok
            self.stats['failed'] += len(batch) - ok
            log(f"Deleted {ok} of {len(batch)} target features.")

    def _copy_attachments(self, pairs: List[Tuple[int, int, bool]]) -> None:
        """Copy attachments for (source OID, target OID, was_update) pairs."""
        src_infos = self.source.attachment_infos([p[0] for p in pairs])
        updated = [p[1] for p in pairs if p[2] and src_infos.get(p[0])]
        existing = self.target.attachment_infos(updated) if updated else {}
        for src_oid, tgt_oid, _ in pairs:
            have = {(i.get('name'), i.get('size')) for i in existing.get(tgt_oid, [])}
            for info in src_infos.get(src_oid, []):
                if (info.get('name'), info.get('size')) in have:
                    self.stats['attachments_skipped'] += 1
                    continue
                try:
                    content = self.source.download(f"{src_oid}/attachments/{info['id']}")
                    files = {'attachment': (info.get('name') or f"attachment_{info['id']}", content,
                                            info.get('contentType') or 'application/octet-stream')}
                    params = {}
                    if info.get('keywords'):
                        params['keywords'] = info['keywords']
                    res = self.target.call(f'{tgt_oid}/addAttachment', params, files=files, retry=False)
                    if (res.get('addAttachmentResult') or {}).get('success'):
                        self.stats['attachments_added'] += 1
                    else:
                        raise CopyError(json.dumps(res)[:300])
                except CopyError as e:
                    self.stats['attachments_failed'] += 1
                    log(f"Attachment {info.get('name')} (source OID {src_oid}) failed: {e}")

    # -- run ----------------------------------------------------------------

    def run(self) -> int:
        a = self.args
        self.connect()
        query = {k: v for k, v in a.query.items()}
        ids = self.source.object_ids(query)
        log(f"Source: {len(ids)} features match the query.")

        destructive = a.mode == 'truncate' or a.delete_missing
        if not ids and destructive and not a.allow_empty:
            raise CopyError("The source query matched no features; refusing to delete target features. "
                            "Pass allow_empty=yes if that is intended.")

        index = self._target_index() if a.mode == 'upsert' else {}
        out_fields = list(self.field_map)

        if a.dry_run:
            return self._dry_run(ids, index)

        if a.mode == 'truncate':
            doomed = self.target.object_ids({'where': a.target_where})
            log(f"Truncate: deleting {len(doomed)} target features where {a.target_where}.")
            self._delete(doomed)
            if self.stats['failed']:
                raise CopyError("Some target features could not be deleted; stopping before adding.")

        seen = set()
        params = self._fetch_params(out_fields, self.copy_geometry)
        source_oid = self.source.oid_field
        for feats in self.source.features(ids, a.batch, params):
            self.stats['read'] += len(feats)
            adds, add_src, updates, upd_src = [], [], [], []
            for f in feats:
                converted = self._convert(f)
                src_oid = f['attributes'][source_oid]
                if a.mode == 'upsert':
                    key = self._key(f['attributes'], self.key_sources)
                    if key is not None and key in seen:
                        log(f"Warning: duplicate upsert key {key} in source (OID {src_oid}); skipped.")
                        self.stats['skipped'] += 1
                        continue
                    if key is not None:
                        seen.add(key)
                    if key is not None and key in index:
                        converted['attributes'][self.target.oid_field] = index[key]
                        updates.append(converted)
                        upd_src.append((src_oid, index[key]))
                        continue
                adds.append(converted)
                add_src.append((src_oid, key if a.mode == 'upsert' else None))

            add_results, upd_results = self._apply(adds, updates)
            pairs = []
            for (src_oid, key), res in zip(add_src, add_results):
                if res.get('success'):
                    self.stats['added'] += 1
                    pairs.append((src_oid, res.get('objectId'), False))
                    if key is not None:
                        index[key] = res.get('objectId')
                else:
                    self.stats['failed'] += 1
                    if res.get('error'):
                        log(f"Add failed (source OID {src_oid}): {res['error']}")
            for (src_oid, tgt_oid), res in zip(upd_src, upd_results):
                if res.get('success'):
                    self.stats['updated'] += 1
                    pairs.append((src_oid, tgt_oid, True))
                else:
                    self.stats['failed'] += 1
                    if res.get('error'):
                        log(f"Update failed (source OID {src_oid}): {res['error']}")
            self.stats['failed'] += max(0, len(adds) - len(add_results)) + max(0, len(updates) - len(upd_results))
            log(f"Read {self.stats['read']} of {len(ids)}: {self.stats['added']} added, "
                f"{self.stats['updated']} updated, {self.stats['failed']} failed.")
            if self.copy_attachments and pairs:
                self._copy_attachments(pairs)

        if a.delete_missing:
            if self.stats['read'] != len(ids) or self.stats['failed']:
                log("Skipping delete_missing because some source features were not read or written.")
                self.stats['failed'] += 1
            else:
                missing = [oid for key, oid in index.items() if key not in seen]
                log(f"delete_missing: {len(missing)} target features are not in the source.")
                self._delete(missing)

        log("Summary: " + ', '.join(f'{k}={v}' for k, v in self.stats.items()))
        ok = not self.stats['failed'] and not self.stats['attachments_failed'] \
            and self.stats['read'] == len(ids)
        return 0 if ok else 1

    def _dry_run(self, ids: List[int], index: Dict[tuple, int]) -> int:
        a = self.args
        log("Dry run: no changes will be made.")
        if a.mode == 'truncate':
            log(f"Would delete {len(self.target.object_ids({'where': a.target_where}))} target features, "
                f"then add {len(ids)}.")
        elif a.mode == 'append':
            log(f"Would add {len(ids)} features.")
        else:
            seen, updates, adds, skipped = set(), 0, 0, 0
            params = self._fetch_params(self.key_sources, geometry=False)
            for feats in self.source.features(ids, 2000, params):
                for f in feats:
                    key = self._key(f['attributes'], self.key_sources)
                    if key is not None and key in seen:
                        skipped += 1
                        continue
                    if key is not None and key in index:
                        updates += 1
                    else:
                        adds += 1
                    if key is not None:
                        seen.add(key)
            msg = f"Would update {updates} and add {adds} features"
            if skipped:
                msg += f", skipping {skipped} with duplicate keys"
            if a.delete_missing:
                msg += f", and delete {sum(1 for k in index if k not in seen)}"
            log(msg + ".")
        if self.copy_attachments:
            log("Attachments would be copied for added and updated features.")
        return 0


# ---------------------------------------------------------------------------
# Request parsing (shared by the Flask endpoint and the command line)
# ---------------------------------------------------------------------------

def _bool(value, name: str, default: bool = False) -> bool:
    if value is None or value == '':
        return default
    v = str(value).strip().lower()
    if v in _TRUE:
        return True
    if v in _FALSE:
        return False
    raise security.ValidationError(f"{name} must be yes or no.")


def _json_object(value, name: str) -> dict:
    if value is None or value == '':
        return {}
    try:
        obj = json.loads(value) if isinstance(value, str) else value
    except ValueError as e:
        raise security.ValidationError(f"{name} must be a JSON object: {e}") from e
    if not isinstance(obj, dict):
        raise security.ValidationError(f"{name} must be a JSON object.")
    return obj


def _field_list(value, name: str) -> List[str]:
    names = [v.strip() for v in (value or '').split(',') if v.strip()]
    for n in names:
        if not _FIELD_RE.match(n):
            raise security.ValidationError(f"{name}: invalid field name '{n}'.")
    return names


def parse_request(get: Callable[[str], Optional[str]]) -> List[str]:
    """Validate request parameters and return command-line arguments for main().

    get(name) returns a request parameter or None. Raises ValidationError.
    """
    source_url = security.layer_url(get('source_url'))
    target_url = security.layer_url(get('target_url'))

    query = _json_object(get('query'), 'query')
    for name in SOURCE_QUERY_PARAMS:
        value = get(name)
        if value not in (None, ''):
            query[name] = value
    bad = set(query) - set(SOURCE_QUERY_PARAMS)
    if bad:
        raise security.ValidationError(
            f"Unsupported query parameter(s): {', '.join(sorted(bad))}. "
            f"Allowed: {', '.join(SOURCE_QUERY_PARAMS)}.")
    query = {k: (json.dumps(v) if isinstance(v, (dict, list)) else str(v)) for k, v in query.items()}

    mode = (get('mode') or 'append').strip().lower()
    if mode not in MODES:
        raise security.ValidationError(f"mode must be one of {', '.join(MODES)}.")

    field_map = _json_object(get('field_map'), 'field_map')
    for k, v in field_map.items():
        if not _FIELD_RE.match(k) or (v is not None and (not isinstance(v, str) or not _FIELD_RE.match(v))):
            raise security.ValidationError(f"field_map: invalid entry {json.dumps({k: v})}.")
    static_values = _json_object(get('static_values'), 'static_values')
    for k, v in static_values.items():
        if not _FIELD_RE.match(k) or isinstance(v, (dict, list)):
            raise security.ValidationError(f"static_values: invalid entry {json.dumps({k: v})}.")

    batch = (get('batch') or '100').strip()
    if not batch.isdigit() or not 1 <= int(batch) <= 2000:
        raise security.ValidationError("batch must be an integer from 1 to 2000.")

    delete_missing = _bool(get('delete_missing'), 'delete_missing')
    if delete_missing and mode != 'upsert':
        raise security.ValidationError("delete_missing only applies to mode=upsert.")
    upsert_key = _field_list(get('upsert_key'), 'upsert_key')
    if upsert_key and mode != 'upsert':
        raise security.ValidationError("upsert_key only applies to mode=upsert.")

    source_auth = (get('source_auth') or 'auto').strip()
    if source_auth.lower() not in ('auto', 'none'):
        source_auth = profile_name(source_auth)
    target_auth = profile_name(get('target_auth'))

    args = [
        f'--source_url={source_url}', f'--target_url={target_url}',
        f'--source_auth={source_auth}', f'--target_auth={target_auth}',
        f'--mode={mode}', f'--batch={batch}',
        f'--query={json.dumps(query)}',
        f'--field_map={json.dumps(field_map)}',
        f'--static_values={json.dumps(static_values)}',
        f"--exclude={','.join(_field_list(get('exclude'), 'exclude'))}",
        f"--upsert_key={','.join(upsert_key)}",
        f"--target_where={(get('target_where') or '1=1')}",
    ]
    for flag, default in (('attachments', False), ('preserve_globalids', False), ('dry_run', False),
                          ('allow_empty', False), ('rollback', False)):
        if _bool(get(flag), flag, default):
            args.append(f'--{flag}')
    if delete_missing:
        args.append('--delete_missing')
    return args


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description='Copy features from one ArcGIS layer to another.')
    p.add_argument('--source_url', required=True)
    p.add_argument('--target_url', required=True)
    p.add_argument('--source_auth', default='auto',
                   help="auto (anonymous, token if required), none, or a credential profile name")
    p.add_argument('--target_auth', default='default', help='credential profile for the target')
    p.add_argument('--mode', choices=MODES, default='append')
    p.add_argument('--batch', type=int, default=100)
    p.add_argument('--query', type=json.loads, default={}, help='JSON object of source query parameters')
    p.add_argument('--field_map', type=json.loads, default={})
    p.add_argument('--static_values', type=json.loads, default={})
    p.add_argument('--exclude', type=lambda s: [x for x in s.split(',') if x], default=[])
    p.add_argument('--upsert_key', type=lambda s: [x for x in s.split(',') if x], default=[])
    p.add_argument('--target_where', default='1=1')
    p.add_argument('--delete_missing', action='store_true')
    p.add_argument('--attachments', action='store_true')
    p.add_argument('--preserve_globalids', action='store_true')
    p.add_argument('--rollback', action='store_true', help='rollbackOnFailure per edit batch')
    p.add_argument('--allow_empty', action='store_true')
    p.add_argument('--dry_run', action='store_true')
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return Copier(args).run()
    except (CopyError, security.ValidationError) as e:
        log(f"Error: {e}")
        return 1


if __name__ == '__main__':
    sys.exit(main())
