"""Keeps scripts off this site's public forms. The same file is used by Chris's small sites (with static form-check.js).

    why = form_guard.check(data, 'signup', per_hour=10, per_day=30)
    if why: return jsonify({'error': why}), 400

A form is refused when its hidden field is filled in, it was sent within 2 seconds of the page opening, this visitor has
sent too many, or Cloudflare's Turnstile does not confirm a person. Turnstile is asked only when TURNSTILE_SECRET_KEY is
set in .env. For payments use too_many() alone: Stripe does the rest.
"""
import hashlib
import ipaddress
import json
import logging
import os
import sqlite3
import tempfile
import time
import urllib.parse
import urllib.request

from flask import request

log = logging.getLogger('form_guard')
REFUSED = 'The spam check did not finish. Reload the page and try again.'
TOO_MANY = 'Too many tries. Please wait a while and try again.'
MIN_SECONDS = 2
# The header our nginx sets to whoever connected to it: X-Real-IP, or its last entry in
# X-Forwarded-For when .env says FORM_GUARD_PEER=X-Forwarded-For
PEER = 'X-Real-IP'
# Visits are counted here, shared by the app's workers
COUNTS = os.environ.get('FORM_LIMITS_DB') or os.path.join(
    tempfile.gettempdir(), 'form-limits-%s.db' % hashlib.sha256(os.path.abspath(__file__).encode()).hexdigest()[:12])
CLOUDFLARE = [ipaddress.ip_network(n) for n in (
    '173.245.48.0/20', '103.21.244.0/22', '103.22.200.0/22', '103.31.4.0/22', '141.101.64.0/18', '108.162.192.0/18',
    '190.93.240.0/20', '188.114.96.0/20', '197.234.240.0/22', '198.41.128.0/17', '162.158.0.0/15', '104.16.0.0/13',
    '104.24.0.0/14', '172.64.0.0/13', '131.0.72.0/22', '2400:cb00::/32', '2606:4700::/32', '2803:f800::/32',
    '2405:b500::/32', '2405:8100::/32', '2a06:98c0::/29', '2c0f:f248::/32')]


def client_ip():
    """The visitor's address. Cloudflare's header counts only when Cloudflare sent the request; a script could type it."""
    peer = (request.headers.get(os.environ.get('FORM_GUARD_PEER', PEER)) or request.remote_addr or '').split(',')[-1].strip()
    try:
        if any(ipaddress.ip_address(peer) in n for n in CLOUDFLARE):
            return (request.headers.get('CF-Connecting-IP') or peer).strip()
    except ValueError:
        pass
    return peer


def too_many(form, per_hour, per_day):
    """Counts this try. True when the visitor is over either limit."""
    now, who = time.time(), client_ip()
    try:
        c = sqlite3.connect(COUNTS, timeout=5)
        try:
            with c:
                c.execute('CREATE TABLE IF NOT EXISTS tries (form TEXT, ip TEXT, at REAL)')
                c.execute('CREATE INDEX IF NOT EXISTS tries_ip ON tries (ip, form, at)')
                c.execute('DELETE FROM tries WHERE at < ?', (now - 86400,))
                c.execute('INSERT INTO tries VALUES (?, ?, ?)', (form, who, now))
                hour, day = (c.execute('SELECT count(*) FROM tries WHERE ip=? AND form=? AND at>?', (who, form, now - s)).fetchone()[0]
                             for s in (3600, 86400))
        finally:
            c.close()
    except sqlite3.Error:
        log.exception('form limits could not be counted')
        return False
    return hour > per_hour or day > per_day


def human(token):
    secret = os.environ.get('TURNSTILE_SECRET_KEY')
    if not secret:
        return True
    if not token:
        return False
    try:
        ask = urllib.request.Request('https://challenges.cloudflare.com/turnstile/v0/siteverify', headers={'User-Agent': 'form-guard'},
                                     data=urllib.parse.urlencode({'secret': secret, 'response': token, 'remoteip': client_ip()}).encode())
        with urllib.request.urlopen(ask, timeout=10) as r:
            return bool(json.load(r).get('success'))
    except Exception:
        log.exception('Turnstile could not be asked')
        return False


def check(data, form, per_hour=10, per_day=30):
    """None when the form may go ahead, otherwise what to tell the visitor"""
    if too_many(form, per_hour, per_day):
        return TOO_MANY
    try:
        quick = float(data.get('open_seconds')) < MIN_SECONDS
    except (TypeError, ValueError):
        quick = True                            # not sent by our page
    if quick or str(data.get('fax_number') or '').strip() or not human(str(data.get('cf-turnstile-response') or '')):
        log.warning('form %s refused, from %s', form, client_ip())
        return REFUSED
    return None
