import io
import json

import pytest
from flask import Flask
import form_guard as fg

OK = {'open_seconds': '9', 'fax_number': ''}


@pytest.fixture
def ask(monkeypatch, tmp_path):
    monkeypatch.setattr(fg, 'COUNTS', str(tmp_path / 'c.db'))
    monkeypatch.delenv('TURNSTILE_SECRET_KEY', raising=False)
    app = Flask(__name__)

    def ask(data, ip='198.51.100.1', headers=None, **k):
        with app.test_request_context('/', headers={'X-Real-IP': ip, **(headers or {})}):
            return fg.check(data, 'signup', **k)
    return ask


def test_a_person_passes_and_a_script_does_not(ask):
    assert ask(OK) is None
    for bad in ({}, {'open_seconds': '0.4'}, {'open_seconds': 'x'}, {**OK, 'fax_number': '1'}):
        assert ask(bad) == fg.REFUSED


def test_limits_are_per_visitor(ask):
    assert [ask(OK, per_hour=2) for _ in range(3)] == [None, None, fg.TOO_MANY]
    assert ask(OK, ip='198.51.100.2', per_hour=2) is None
    assert ask(OK, ip='198.51.100.1', per_hour=99, per_day=3) == fg.TOO_MANY


def test_a_made_up_cloudflare_header_does_not_reset_the_limit(ask):
    for n in range(3):
        last = ask(OK, headers={'CF-Connecting-IP': f'203.0.113.{n}'}, per_hour=2)
    assert last == fg.TOO_MANY
    seen = [ask(OK, ip='172.64.1.1', headers={'CF-Connecting-IP': f'203.0.113.{n}'}, per_hour=1) for n in range(3)]
    assert seen == [None] * 3                       # through Cloudflare each visitor counts alone


def test_with_a_key_the_token_is_checked(ask, monkeypatch):
    monkeypatch.setenv('TURNSTILE_SECRET_KEY', 's')

    def cloudflare(req, timeout):
        return io.BytesIO(json.dumps({'success': b'response=good' in req.data}).encode())
    monkeypatch.setattr(fg.urllib.request, 'urlopen', cloudflare)
    assert ask(OK) == ask({**OK, 'cf-turnstile-response': 'bad'}) == fg.REFUSED
    assert ask({**OK, 'cf-turnstile-response': 'good'}) is None

    def down(*a, **k): raise OSError
    monkeypatch.setattr(fg.urllib.request, 'urlopen', down)
    assert ask({**OK, 'cf-turnstile-response': 'good'}) == fg.REFUSED
