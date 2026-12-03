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
"""Run history and the daily digest email.

Every endpoint call is recorded as one small JSON file under RUN_LOG_DIR
(default /app/logs/runs), in one folder per UTC day. One file per run means
no locking, so it also works with several workers or a Cloud Storage volume.

The digest summarises the last 24 hours (failures first, with the end of
their output) and emails it to DIGEST_TO. Run it once a day from cron or
Cloud Scheduler:

    python -m lib.run_log digest            # send
    python -m lib.run_log digest --dry_run  # print instead
    POST /digest                            # same, over HTTP (API key required)

Environment:
    RUN_LOG_DIR             where runs are recorded; RUN_LOG=off disables recording
    RUN_LOG_RETENTION_DAYS  days of history kept (default 30)
    DIGEST_TO               comma-separated recipients
    DIGEST_TZ               time zone for times in the digest (default America/New_York)
    DIGEST_SEND_WHEN_CLEAN  send even when nothing failed (default yes), so a
                            missing email means the service or its scheduler is down
    SMTP_HOST, SMTP_PORT (587), SMTP_USER, SMTP_PASSWORD, SMTP_FROM,
    SMTP_SSL (yes for port 465; otherwise STARTTLS is used)
"""
import argparse
import json
import logging
import os
import re
import shutil
import smtplib
import socket
import sys
import time
import uuid
from collections import Counter, OrderedDict, deque
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from typing import Iterable, List, Optional, Tuple
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

TAIL_LINES = 40
_EXIT_RE = re.compile(r'__EXIT_CODE__=(\d+)')
_SECRET_RE = re.compile(r'key|token|password|secret|credential', re.I)
# Parameters that identify what a run was working on, shown in the digest.
SUMMARY_PARAMS = ('source_url', 'target_url', 'url', 'service', 'schema', 'table',
                  'function', 'mode', 'where', 'items', 'bucket')
_TRUE = ('yes', 'true', '1', 'on')


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    return default if value in (None, '') else value.strip().lower() in _TRUE


def log_dir() -> Optional[str]:
    if os.getenv('RUN_LOG', 'on').strip().lower() in ('off', 'no', 'false', '0'):
        return None
    return os.getenv('RUN_LOG_DIR', '/app/logs/runs')


def safe_params(params: dict) -> dict:
    """Request parameters with anything secret-looking removed and long values cut."""
    out = {}
    for k, v in list(params.items())[:50]:
        if _SECRET_RE.search(k):
            continue
        v = str(v)
        out[k] = v if len(v) <= 300 else v[:300] + '...'
    return out


# ---------------------------------------------------------------------------
# Recording
# ---------------------------------------------------------------------------

def record(entry: dict) -> None:
    """Write one run record. Never raises: a logging problem must not fail a sync."""
    root = log_dir()
    if not root:
        return
    try:
        started = datetime.fromtimestamp(entry['started'], timezone.utc)
        folder = os.path.join(root, started.strftime('%Y-%m-%d'))
        os.makedirs(folder, exist_ok=True)
        name = f"{started.strftime('%H%M%S')}-{uuid.uuid4().hex[:8]}.json"
        tmp = os.path.join(folder, f'.{name}.tmp')
        with open(tmp, 'w') as f:
            json.dump(entry, f)
        os.replace(tmp, os.path.join(folder, name))
    except Exception as e:  # pylint: disable=broad-exception-caught
        logger.warning("Could not record run in %s: %s", root, e)


def base_entry(endpoint: str, params: dict) -> dict:
    return {'endpoint': endpoint, 'params': safe_params(params), 'started': time.time(),
            'host': socket.gethostname()}


def record_response(entry: dict, status: int, body: str) -> None:
    """Record a request that was answered without streaming (e.g. a 400)."""
    entry.update(status='rejected' if status < 500 else 'error', http_status=status,
                 duration=round(time.time() - entry['started'], 1),
                 tail=(body or '').strip().splitlines()[-TAIL_LINES:])
    record(entry)


def watch_stream(chunks: Iterable, entry: dict):
    """Pass a streamed response through, then record how it ended.

    The exit code comes from the __EXIT_CODE__=N line every streamed endpoint
    ends with. If the stream stops without one (client disconnected, worker
    killed), the run is recorded as aborted.
    """
    tail: deque = deque(maxlen=TAIL_LINES)
    exit_code = None
    try:
        for chunk in chunks:
            text = chunk.decode(errors='replace') if isinstance(chunk, bytes) else str(chunk)
            for line in text.splitlines():
                line = line[5:] if line.startswith('data:') else line
                if not line.strip() or line.strip() == '.':
                    continue
                match = _EXIT_RE.search(line)
                if match:
                    exit_code = int(match.group(1))
                else:
                    tail.append(line.rstrip())
            yield chunk
    finally:
        # Close the inner stream too, so a subprocess behind it is stopped.
        close = getattr(chunks, 'close', None)
        if close:
            close()
        if exit_code is None:
            status = 'aborted'
        else:
            status = 'ok' if exit_code == 0 else 'failed'
        entry.update(status=status, exit_code=exit_code,
                     duration=round(time.time() - entry['started'], 1), tail=list(tail))
        record(entry)


# ---------------------------------------------------------------------------
# Reading and pruning
# ---------------------------------------------------------------------------

def load(since: datetime, until: datetime, root: Optional[str] = None) -> List[dict]:
    root = root or log_dir()
    entries: List[dict] = []
    if not root or not os.path.isdir(root):
        return entries
    day = since.astimezone(timezone.utc).date()
    while day <= until.astimezone(timezone.utc).date():
        folder = os.path.join(root, day.isoformat())
        if os.path.isdir(folder):
            for name in sorted(os.listdir(folder)):
                if not name.endswith('.json') or name.startswith('.'):
                    continue
                try:
                    with open(os.path.join(folder, name)) as f:
                        entry = json.load(f)
                except (OSError, ValueError) as e:
                    logger.warning("Skipping unreadable run record %s: %s", name, e)
                    continue
                if since.timestamp() <= entry.get('started', 0) < until.timestamp():
                    entries.append(entry)
        day += timedelta(days=1)
    return sorted(entries, key=lambda e: e['started'])


def prune(days: Optional[int] = None, root: Optional[str] = None) -> int:
    """Delete day folders older than the retention period. Returns how many."""
    root = root or log_dir()
    days = days if days is not None else int(os.getenv('RUN_LOG_RETENTION_DAYS', '30'))
    if not root or not os.path.isdir(root):
        return 0
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).date().isoformat()
    removed = 0
    for name in os.listdir(root):
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}', name) and name < cutoff:
            shutil.rmtree(os.path.join(root, name), ignore_errors=True)
            removed += 1
    return removed


# ---------------------------------------------------------------------------
# Digest
# ---------------------------------------------------------------------------

def _job(entry: dict) -> str:
    """A short description of what a run was working on."""
    p = entry.get('params') or {}
    parts = [entry['endpoint']]
    for k in SUMMARY_PARAMS:
        if p.get(k):
            parts.append(f'{k}={p[k]}')
    return ' '.join(parts)


def build_digest(entries: List[dict], since: datetime, until: datetime,
                 tz: Optional[str] = None) -> Tuple[str, str, int]:
    """Return (subject, body, number of problem runs)."""
    zone = ZoneInfo(tz or os.getenv('DIGEST_TZ', 'America/New_York'))
    fmt = lambda ts: datetime.fromtimestamp(ts, zone).strftime('%b %d %H:%M')  # noqa: E731
    problems = [e for e in entries if e.get('status') != 'ok']
    name = os.getenv('DIGEST_NAME', 'RESTerville')

    if not entries:
        subject = f"{name}: no runs in the last 24 hours"
    elif problems:
        subject = f"{name}: {len(problems)} of {len(entries)} runs had problems"
    else:
        subject = f"{name}: all {len(entries)} runs OK"

    lines = [f"{name} runs from {since.astimezone(zone):%b %d %H:%M} to {until.astimezone(zone):%b %d %H:%M %Z}",
             f"Host: {', '.join(sorted({e.get('host', '?') for e in entries})) or socket.gethostname()}", '']
    if not entries:
        lines.append("Nothing was recorded. If syncs are scheduled, check the scheduler and the service.")
        return subject, '\n'.join(lines), 0

    by_endpoint: 'OrderedDict[str, Counter]' = OrderedDict()
    for e in entries:
        by_endpoint.setdefault(e['endpoint'], Counter())[e.get('status', '?')] += 1
    lines.append('Summary')
    for endpoint, counts in by_endpoint.items():
        detail = ', '.join(f'{n} {s}' for s, n in counts.most_common())
        lines.append(f"  {endpoint}: {detail}")
    lines.append('')

    if problems:
        # One section per job, so a sync that failed every hour shows once.
        jobs: 'OrderedDict[str, List[dict]]' = OrderedDict()
        for e in problems:
            jobs.setdefault(_job(e), []).append(e)
        lines.append(f"Problems ({len(problems)} runs, {len(jobs)} jobs)")
        for job, runs in jobs.items():
            last = runs[-1]
            lines.append('')
            lines.append(f"* {job}")
            when = ', '.join(fmt(r['started']) for r in runs[-5:])
            more = f" (+{len(runs) - 5} earlier)" if len(runs) > 5 else ''
            lines.append(f"  {len(runs)}x {last.get('status')}: {when}{more}")
            if any(e.get('status') == 'ok' and e['started'] > last['started'] and _job(e) == job
                   for e in entries):
                lines.append("  Succeeded on a later run.")
            if last.get('http_status'):
                lines.append(f"  HTTP {last['http_status']}")
            tail = last.get('tail') or []
            if tail:
                lines.append("  Last output:")
                lines.extend(f"    {t}" for t in tail[-15:])
    else:
        lines.append("No problems.")

    return subject, '\n'.join(lines), len(problems)


def send_email(subject: str, body: str) -> None:
    host = os.getenv('SMTP_HOST')
    recipients = [r.strip() for r in os.getenv('DIGEST_TO', '').split(',') if r.strip()]
    if not host or not recipients:
        raise RuntimeError("Set SMTP_HOST and DIGEST_TO to send the digest.")
    user, password = os.getenv('SMTP_USER'), os.getenv('SMTP_PASSWORD')
    msg = EmailMessage()
    msg['Subject'] = subject
    msg['From'] = os.getenv('SMTP_FROM') or user or f'resterville@{socket.gethostname()}'
    msg['To'] = ', '.join(recipients)
    msg.set_content(body)

    use_ssl = _env_bool('SMTP_SSL', False)
    port = int(os.getenv('SMTP_PORT') or (465 if use_ssl else 587))
    smtp_cls = smtplib.SMTP_SSL if use_ssl else smtplib.SMTP
    with smtp_cls(host, port, timeout=30) as smtp:
        if not use_ssl:
            smtp.starttls()
        if user and password:
            smtp.login(user, password)
        smtp.send_message(msg)


def digest(hours: int = 24, dry_run: bool = False, now: Optional[datetime] = None) -> Tuple[str, str, bool]:
    """Build the digest for the last `hours` and send it. Returns (subject, body, sent)."""
    until = now or datetime.now(timezone.utc)
    since = until - timedelta(hours=hours)
    subject, body, problems = build_digest(load(since, until), since, until)
    send = not dry_run and (problems or _env_bool('DIGEST_SEND_WHEN_CLEAN', True))
    if send:
        send_email(subject, body)
    prune()
    return subject, body, bool(send)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description='RESTerville run history.')
    sub = parser.add_subparsers(dest='command', required=True)
    d = sub.add_parser('digest', help='email a summary of recent runs')
    d.add_argument('--hours', type=int, default=24)
    d.add_argument('--dry_run', action='store_true', help='print instead of sending')
    sub.add_parser('prune', help='delete run history past RUN_LOG_RETENTION_DAYS')
    args = parser.parse_args(argv)

    if args.command == 'prune':
        print(f"Removed {prune()} day folders.")
        return 0
    try:
        subject, body, sent = digest(args.hours, args.dry_run)
    except (OSError, RuntimeError, smtplib.SMTPException) as e:
        print(f"Digest not sent: {e}", file=sys.stderr)
        return 1
    print(subject)
    print()
    print(body)
    if not sent:
        print("\n(not sent)")
    return 0


if __name__ == '__main__':
    sys.exit(main())
