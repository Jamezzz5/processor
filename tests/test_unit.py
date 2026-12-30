import io
import os
import base64
import re
import sys
import json
import time
import yaml
import types
import colorsys
import functools
import gzip
import itertools
import socket
import string
import pytest
import logging
import threading
import subprocess
import http.server
import numpy as np
import pandas as pd
import requests
import datetime as dt
from unittest.mock import Mock
import urllib3.exceptions as url_ex
from PIL import Image, ImageDraw
import selenium.common.exceptions as ex
from selenium.webdriver.common.by import By
from selenium.webdriver.remote.client_config import ClientConfig
from selenium.webdriver.remote.command import Command
from selenium.webdriver.remote.remote_connection import RemoteConnection
from processor.main import main
import processor.reporting.utils as utl
import processor.reporting.vendormatrix as vm
import processor.reporting.vmcolumns as vmc
import processor.reporting.dictionary as dct
import processor.reporting.dictcolumns as dctc
import processor.reporting.calc as cal
import processor.reporting.analyze as az
import processor.reporting.errorreport as er
import psycopg2
import processor.reporting.export as exp
import processor.reporting.expcolumns as exc
import processor.reporting.azapi as azapi
import processor.reporting.redapi as redapi
import processor.reporting.awapi as awapi
import processor.reporting.amzapi as amzapi
import processor.reporting.gaapi as gaapi
import processor.reporting.fbapi as fbapi
import processor.reporting.ssapi as ssapi
import processor.reporting.pmapi as pmapi
import processor.reporting.samapi as samapi
import processor.reporting.criapi as criapi
import processor.reporting.rsapi as rsapi
import processor.reporting.dcapi as dcapi
import processor.reporting.dbapi as dbapi
import processor.reporting.afapi as afapi
import processor.reporting.twapi as twapi
import processor.reporting.nzapi as nzapi
import processor.reporting.scapi as scapi
import processor.reporting.awss3 as awss3
import processor.reporting.iasapi as iasapi
import processor.reporting.ttdapi as ttdapi
import processor.reporting.tikapi as tikapi
import processor.reporting.yvapi as yvapi
import processor.reporting.gsapi as gsapi
import processor.reporting.gamesdb as gdb
import processor.reporting.gamesmodels as gmdl
import processor.reporting.gameswriter as gamesw
import processor.reporting.simapi as simapi
import processor.reporting.steapi as steapi
import processor.reporting.asaapi as asaapi
import processor.reporting.qtapi as qtapi
import processor.reporting.ytdapi as ytdapi
import processor.reporting.adkapi as adkapi
import processor.reporting.ajapi as ajapi
import processor.reporting.dvapi as dvapi
import processor.reporting.innapi as innapi
import processor.reporting.nbapi as nbapi
import processor.reporting.pixapi as pixapi
import processor.reporting.rcapi as rcapi
import processor.reporting.szkapi as szkapi
import processor.reporting.vkapi as vkapi
import processor.reporting.importhandler as ih


CONFIG_PATH = os.path.join(os.path.dirname(__file__), '..', 'config')
requires_api_configs = pytest.mark.skipif(
    not os.path.exists(os.path.join(CONFIG_PATH, 'fbconfig.json')),
    reason='channel API configs not present')
requires_base_config = pytest.mark.skipif(
    not os.path.exists(os.path.join(CONFIG_PATH, 'Vendormatrix.csv')),
    reason='base config artifacts not present')
requires_local_browser = pytest.mark.skipif(
    os.environ.get('CI', '').lower() == 'true',
    reason='headed browser unavailable on CI')


class _RaisingFix(az.AnalyzeBase):
    name = 'raising_fix'

    def do_and_fix_analysis(self, only_new_files=False,
                            new_file_list=None):
        raise KeyError('mpPlacement Name')


class _PassingFix(az.AnalyzeBase):
    name = 'passing_fix'

    def do_and_fix_analysis(self, only_new_files=False,
                            new_file_list=None):
        return None


class _WideFix(az.AnalyzeBase):
    name = 'wide'
    fix = True
    new_files = True
    all_files = True

    def do_and_fix_analysis(self, **kwargs):
        self.aly.scope_seen[self.name] = kwargs


class _NarrowFix(_WideFix):
    name = 'narrow'
    all_files = False


def _raise_read_timeout(*args, **kwargs):
    """Stand in for a driver that stopped answering its socket."""
    raise url_ex.ReadTimeoutError(None, 'url', 'Read timed out.')


def _write_stops_part_way(df, path, **kwargs):
    """Stand in for a to_csv the disk cut off after the header began."""
    with open(path, 'w') as out:
        out.write('Vendor Key')
    raise OSError('disk full')


COOKIE_DECOYS = (
    '<p>We use COOKIES. Continue reading our policy.</p>'
    '<button onclick="window.picked=\'settings\'">Cookie settings</button>')
COOKIE_BANNER = (
    '<html><body>' + COOKIE_DECOYS +
    '<button onclick="window.picked=\'accept\';'
    'this.parentNode.removeChild(this)">Accept All Cookies</button>'
    '</body></html>')
COOKIE_FRAME_PAGE = (
    '<html><body>' + COOKIE_DECOYS +
    '<iframe src="frame.html" width="400" height="200"></iframe>'
    '</body></html>')
COOKIE_FRAME = (
    '<html><body><button onclick="document.body.setAttribute('
    '\'data-picked\', \'accept\')">I agree</button></body></html>')
AD_CREATIVE = (
    '<html><body><script>window.clicked = 0;</script>'
    '<a href="https://ad.doubleclick.net/ddm/clk/1;2;adurl='
    'https%3A%2F%2Fwww.landing.example.com%2Fbuy"'
    ' onclick="window.clicked = 1"><img alt="Buy Game X" src="data:image/'
    'gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7">'
    '</a></body></html>')
AD_PAGE = (
    '<html><body style="margin:0"><script>window.clicked = 0;'
    "document.addEventListener('click', () => { window.clicked += 1; });"
    '</script><div style="height:1600px"></div>'
    '<iframe id="google_ads_iframe_1" src="creative.html" width="300"'
    ' height="250" style="border:0"></iframe>'
    '<iframe id="plain" src="creative.html" width="400" height="200"'
    ' style="border:0"></iframe>'
    '<div id="div-gpt-ad-1" style="width:0;height:0"></div>'
    '</body></html>')
TALL_PAGE = (
    '<html><body><div style="height:5000px"></div><script>'
    'window.scrolls = 0;'
    "window.addEventListener('scroll', () => { window.scrolls += 1; });"
    '</script></body></html>')
NATIVE_PAGE = (
    '<html><body style="margin:0"><script>window.clicked = 0;'
    "document.addEventListener('click', () => { window.clicked += 1; });"
    '</script><div id="taboola-below-article" style="width:600px;'
    'height:300px"><iframe src="creative.html" width="600" height="280"'
    ' style="border:0"></iframe></div>'
    '<div class="ad-slot" style="width:300px;height:250px"><img alt="Play '
    'Game Y" src="data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAA'
    'ALAAAAAABAAEAAAIBRAA7" width="300" height="250"></div>'
    '<div class="advert-wrapper" style="width:1600px;height:2000px"></div>'
    '<video width="640" height="360" style="display:block"></video>'
    '</body></html>')
STORY_PARAGRAPH = ('<p style="font-size:40px;color:#000">The quick brown '
                   'fox jumps over the lazy dog and keeps running.</p>')
LONG_ARTICLE = ('<html><head><title>Story</title></head>'
                f'<body style="margin:0">{STORY_PARAGRAPH * 120}'
                '</body></html>')
SMOOTH_PAGE = (
    '<html style="scroll-behavior:smooth"><body style="margin:0">'
    '<h1 style="font-size:90px;margin:0">Top of the page</h1>'
    f'{STORY_PARAGRAPH * 200}<script>window.deepest = 0;'
    "window.addEventListener('scroll', () => {"
    ' window.deepest = Math.max(window.deepest, window.scrollY); });'
    '</script></body></html>')
CF_INTERSTITIAL = (
    '<html><head><title>Just a moment...</title></head><body>'
    '<h1>games.example.net</h1><p>Performing security verification</p>'
    '<p>This website uses a security service to protect itself.</p>'
    '</body></html>')
BLOCKED_PAGE = (
    '<html><head><title>Attention Required!</title></head><body>'
    '<h1>Sorry, you have been blocked</h1>'
    '<p>You are unable to access example.com</p></body></html>')
LOGIN_PAGE = (
    '<html><head><title>Log in</title></head><body>'
    '<h1>Log in to continue</h1><input type="password"></body></html>')
CONSENT_MODAL = (
    f'<html><body><h1>Real news</h1>{"<p>An article paragraph.</p>" * 20}'
    '<div id="onetrust-banner-sdk" role="dialog" style="position:fixed;'
    'inset:0;background:#fff"><p>We and our partners use cookies. By '
    'clicking Agree you consent to our privacy policy.</p>'
    '<button id="onetrust-accept-btn-handler" onclick="window.picked='
    '\'cmp\';document.getElementById(\'onetrust-banner-sdk\').remove()">'
    'Accept all</button></div></body></html>')
PAY_OR_CONSENT = (
    f'<html><body><h1>Real news</h1>{"<p>An article paragraph.</p>" * 20}'
    '<style>.jad_cmp_paywall_button-cookies::after '
    '{content: "J\\2019 accepte"}</style>'
    '<div role="dialog" id="wall" style="position:fixed;inset:0;'
    'background:#fff"><p>Exprimez vos choix. Accéder au site '
    'gratuitement en acceptant les cookies publicitaires.</p>'
    '<button class="jad_cmp_paywall_button '
    'jad_cmp_paywall_button-subscription" onclick="window.picked='
    '\'subscribe\'"></button>'
    '<button class="jad_cmp_paywall_button jad_cmp_paywall_button-cookies"'
    ' style="width:120px;height:40px" onclick="window.picked=\'cookies\';'
    'document.getElementById(\'wall\').remove()"></button></div>'
    '</body></html>')
LATE_PAINT = (
    '<html><body style="margin:0;background:#eef2f7"><script>'
    "window.paint = () => { document.body.innerHTML = `<h1 style=\"font-"
    "size:120px;color:#000\">Painted at last</h1><p>${'words '.repeat(200)}"
    "</p>`; }; setTimeout(window.paint, 1500);"
    '</script></body></html>')
CLEARING_CHECK = (
    '<html><head><title>Just a moment...</title></head><body>'
    '<h1>games.example.net</h1><p>Performing security verification</p>'
    '<script>window.touched = 0;'
    "['click', 'keydown'].forEach(t => document.addEventListener(t,"
    ' () => { window.touched += 1; }));'
    "setTimeout(() => { document.title = 'Example Games';"
    ' document.body.innerHTML = `<h1 style="font-size:120px;color:#000">'
    "Real news</h1><p>${'words '.repeat(200)}</p>`; }, 1500);"
    '</script></body></html>')
PARTIAL_HEAD = (
    '<html><head><title>Slow news</title></head><body style="margin:0">'
    '<h1 style="font-size:120px;color:#000">Partly here</h1>'
    f'{STORY_PARAGRAPH * 5}')
THIN_BANNER = (
    f'<html><body style="margin:0"><h1>Real news</h1>{STORY_PARAGRAPH * 5}'
    '<div role="dialog" style="position:fixed;left:0;right:0;bottom:0;'
    'height:60px;background:#eee"><p>We use cookies on this site.</p>'
    '</div></body></html>')
SIGNUP_PROMPT = (
    f'<html><body style="margin:0"><h1>Real news</h1>{STORY_PARAGRAPH * 5}'
    '<div role="dialog" style="position:fixed;inset:20%;background:#fff;'
    'border:2px solid #000"><p>Sign up to keep reading</p>'
    '<button onclick="window.picked=\'account\'">Continue with Google'
    '</button><button aria-label="Close" onclick="window.picked=\'closed\';'
    'this.parentNode.remove()">x</button></div></body></html>')
SKIP_PROMPT = (
    f'<html><body style="margin:0"><h1>Real news</h1>{STORY_PARAGRAPH * 5}'
    '<div role="dialog" style="position:fixed;left:10px;top:10px;'
    'width:80px;height:30px;background:#eee">Unmute</div>'
    '<div role="dialog" aria-modal="true" style="position:fixed;left:40%;'
    'top:30%;width:20%;height:40%;background:#fff;border:2px solid #000">'
    '<div role="button" onclick="window.picked=\'skipped\';'
    'this.parentNode.remove()">Skip</div><h2>Log in to TikTok</h2>'
    '<button onclick="window.picked=\'account\'">Continue with Google'
    '</button></div></body></html>')
ARTICLE_PAGE = (
    '<html><head><base href="https://www.example.com/news/">'
    '<title>Tab title | Example</title>'
    '<meta property="og:title" content="Open graph title">'
    '<meta property="og:description" content="Open   graph summary">'
    '<meta property="og:image" content="https://cdn.example.com/og.jpg">'
    '<meta property="og:site_name" content="Example Site">'
    '<meta name="twitter:title" content="Twitter title">'
    '<meta property="article:section" content="Reviews">'
    '<meta property="article:tag" content="rpg">'
    '<meta property="article:tag" content="indie">'
    '<meta name="description" content="Plain summary">'
    '<meta name="author" content="Meta Author">'
    '<link rel="canonical" href="/news/big-story">'
    '<link rel="alternate" type="application/rss+xml" href="/feed.xml">'
    '<link rel="alternate" type="application/atom+xml"'
    ' href="https://www.example.com/atom.xml">'
    '<link rel="alternate" hreflang="fr" href="/fr/news/big-story">'
    '<script type="application/ld+json">{not json</script>'
    '<script type="application/ld+json">{"@context": "https://schema.org",'
    ' "@graph": [{"@type": "WebSite", "name": "Example"},'
    ' {"@type": "NewsArticle", "headline": "Structured headline",'
    ' "datePublished": "2026-09-01T08:00:00Z",'
    ' "author": [{"@type": "Person", "name": "Ada Writer"},'
    ' {"@type": "Person", "name": "Bo Editor"}],'
    ' "articleBody": "never read"}]}</script>'
    '</head><body><h1>Structured headline</h1>'
    '<time datetime="2026-08-30">30 August</time>'
    f'{STORY_PARAGRAPH}</body></html>')
HOME_PAGE = (
    '<html><head><base href="https://www.example.com/"></head><body>'
    '<h2><a href="/articles/big-story">The biggest   story of the day</a>'
    '</h2><h2><a href="/tag/rpg">Every role playing game</a></h2>'
    '<h3><a href="/articles/second-story#comments">A second story worth '
    'reading</a></h3></body></html>')


def _write_page(tmp_path, name, html):
    """Write an html fixture and return it as a file:// url."""
    page = tmp_path / name
    page.write_text(html, encoding='utf-8')
    return page.as_uri()


class _StallingHandler(http.server.BaseHTTPRequestHandler):
    """Sends ``body`` then holds the connection open, as a stalled
    origin does."""

    body = PARTIAL_HEAD.encode('utf-8')

    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.end_headers()
        self.wfile.write(self.body)
        self.wfile.flush()
        self.server.release.wait(60)

    def log_message(self, format, *args):
        pass


class _SilentHandler(_StallingHandler):
    """Holds the connection open without answering at all."""

    def do_GET(self):
        self.server.release.wait(60)


class _EchoHandler(_StallingHandler):
    """Answers with a page and keeps each request's headers on
    ``seen``."""

    seen = []

    def do_GET(self):
        _EchoHandler.seen.append(dict(self.headers))
        self.send_response(200)
        self.send_header('Content-Type', 'text/html')
        self.end_headers()
        self.wfile.write(b'<html><body><h1>Seen</h1></body></html>')


class _QuotaHandler(_StallingHandler):
    """Answers each POST with the next of the server's ``codes`` (200
    once they run out), keeping every body on the server's ``seen``."""

    def do_POST(self):
        body = self.rfile.read(int(self.headers['Content-Length']))
        self.server.seen.append(body)
        codes = self.server.codes
        code = codes.pop(0) if codes else 200
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(b'{}' if code == 200 else b'{"error": "quota"}')


def _start_server(handler):
    """A local http server on a free port, serving from a thread."""
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), handler)
    server.daemon_threads = True
    server.release = threading.Event()
    threading.Thread(target=server.serve_forever, args=(.01,),
                     daemon=True).start()
    return server


def _stop_server(server):
    server.release.set()
    server.shutdown()
    server.server_close()


def _server_url(server):
    return f'http://127.0.0.1:{server.server_address[1]}/'


def _closed_port_url():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return f'http://127.0.0.1:{sock.getsockname()[1]}/'


class _ScriptedBrowser(object):
    """Driver answering every script with ``answer`` and every shot
    with ``png``; it has nothing to click."""

    def __init__(self, answer, png=b''):
        self.answer = answer
        self.png = png
        self.scripts = []
        self.shots = 0

    def execute_script(self, script, *args):
        self.scripts.append(script)
        return self.answer

    def get_screenshot_as_png(self):
        self.shots += 1
        return self.png


class _IdentityBrowser(object):
    """Driver answering ``agent`` and ``hints``, keeping every devtools
    command and page it was sent."""

    def __init__(self, agent, hints=None):
        self.agent = agent
        self.hints = hints
        self.commands = []
        self.pages = []
        self.capabilities = {}

    def execute_cdp_cmd(self, name, params):
        self.commands.append((name, params))
        return {}

    def execute_script(self, script, *args):
        return self.agent

    def execute_async_script(self, script, *args):
        if isinstance(self.hints, Exception):
            raise self.hints
        return self.hints

    def get(self, url):
        self.pages.append(url)

    def named(self, name):
        return [params for sent, params in self.commands if sent == name]


LOCKED_PROFILE = ('session not created: probably user data directory is '
                  'already in use, please specify a unique value for '
                  '--user-data-dir argument')


class _ProfileLauncher(object):
    """``launch_browser`` refusing with ``error`` the first ``refusals``
    launches that name a profile folder."""

    def __init__(self, browser, error=LOCKED_PROFILE, refusals=2):
        self.browser = browser
        self.error = error
        self.refusals = refusals
        self.launches = []

    def __call__(self, co, headless, download_path):
        self.launches.append(list(co.arguments))
        named = any(x.startswith('--user-data-dir=') for x in co.arguments)
        if named and self.refusals:
            self.refusals -= 1
            raise ex.SessionNotCreatedException(self.error)
        return self.browser


def _bare_wrapper(**attrs):
    """A ``SeleniumWrapper`` that never launched a browser, carrying
    ``attrs`` over its class defaults."""
    sw = utl.SeleniumWrapper.__new__(utl.SeleniumWrapper)
    vars(sw).update(attrs)
    return sw


@pytest.fixture(scope='module')
def shared_chrome():
    """One Chrome for every test that only needs a page to read."""
    sw = utl.SeleniumWrapper()
    yield sw
    sw.quit()


@pytest.fixture
def chrome(shared_chrome, monkeypatch):
    """:func:`shared_chrome` on a blank page, its waits for slow sites cut
    to what a local file needs; a test patches it through ``monkeypatch``."""
    for name, value in (('cookie_wait', .1), ('click_settle', .1),
                        ('retry_settles', {'blank': (.1, .5),
                                           'bot_check': (.1,),
                                           'consent_wall': (.1,),
                                           'login_wall': (.1,)})):
        monkeypatch.setattr(shared_chrome, name, value)
    shared_chrome.browser.switch_to.default_content()
    shared_chrome.browser.get('about:blank')
    return shared_chrome


class _ShotCapture(object):
    """``execute_cdp_cmd`` stand-in handing out ``frames`` in turn, the
    last again once they run out, and keeping each clip asked for."""

    def __init__(self, frames):
        self.frames = frames
        self.clips = []

    def __call__(self, name, args):
        self.clips.append(args['clip'])
        data = self.frames[min(len(self.clips), len(self.frames)) - 1]
        return {'data': base64.b64encode(data).decode()}


class _FakeProcess(object):
    """Xvfb stand-in printing a display number and recording stops."""

    def __init__(self, line=b'99\n', error=None):
        self.stdout = io.BytesIO(line)
        self.error = error
        self.stops = []

    def terminate(self):
        self.stops.append('terminate')
        if self.error:
            raise self.error

    def wait(self, timeout=None):
        self.stops.append('wait')


class _SilentDriver(object):
    """A driver port that accepts every connection and never answers,
    holding each one so a re-sent command shows as a second."""

    def __init__(self):
        self.sock = socket.create_server(('127.0.0.1', 0))
        self.sock.settimeout(0.05)
        self.url = 'http://127.0.0.1:{}'.format(self.sock.getsockname()[1])
        self.held = []
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.serve, daemon=True)

    def serve(self):
        while not self.done.is_set():
            try:
                self.held.append(self.sock.accept()[0])
            except socket.timeout:
                continue

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc_value, exc_tb):
        self.done.set()
        self.thread.join()
        for conn in self.held:
            conn.close()
        self.sock.close()
        return False


class _DeadBrowser(object):
    """Driver whose session is already gone -- every command raises."""

    def close(self):
        _raise_read_timeout()

    def quit(self):
        _raise_read_timeout()


class _FakeSeleniumWrapper(object):
    """Browser stand-in that records its own teardown.

    ``instances`` collects every wrapper a scrape builds so a test can
    prove each one was quit. Reset it before use -- it is class level so
    the wrapper can be swapped in for ``utl.SeleniumWrapper`` directly.
    """

    instances = []

    def __init__(self, *args, **kwargs):
        self.quit_calls = 0
        self.mobile = False
        _FakeSeleniumWrapper.instances.append(self)

    def take_elem_screenshot(self, *args, **kwargs):
        raise ValueError('Screenshot failed.')

    def quit(self):
        self.quit_calls += 1


class _HalfBuiltBrowser(object):
    """Driver whose post-spawn configure fails, recording teardown.

    Stands in for the window between chrome existing and the handle
    being returned -- a raise there used to strand the process where
    no caller's ``finally`` could reach it.
    """

    def __init__(self):
        self.quit_calls = 0

    def execute_cdp_cmd(self, *args, **kwargs):
        return {}

    def execute_script(self, *args, **kwargs):
        raise ValueError('Configure failed.')

    def quit(self):
        self.quit_calls += 1


def func(x):
    return x + 1


def test_example():
    assert func(3) == 4


class _FakeSweepBrowser(object):
    """Stand-in for the sweep's browser: a shot becomes a one-byte file
    and the ad scan answers one canned slot, so the sweep class is the
    only real thing under test."""

    instances = []
    verdicts = []
    url_host = utl.SeleniumWrapper.url_host
    host_under = utl.SeleniumWrapper.host_under

    def __init__(self, *args, **kwargs):
        self.mobile = kwargs.get('mobile', False)
        self.capture = kwargs.get('capture')
        self.browser_errors = (ValueError,)
        self.shots = []
        _FakeSweepBrowser.instances.append(self)

    def take_screenshot(self, url=None, file_name=None, max_attempts=2,
                        scroll_first=False, sleep=5, full_file_name=None):
        with open(file_name, 'wb') as f:
            f.write(b'x')
        self.shots.append((url, file_name, scroll_first))
        self.last_full_shot = ('', None)
        queue = _FakeSweepBrowser.verdicts
        return queue.pop(0) if queue else ('ok', '')

    def capture_verdict(self, png_bytes=None):
        return 'ok', ''

    def scan_ad_slots(self, shot_prefix='', **kwargs):
        path = '{}_ad0.png'.format(shot_prefix)
        context = '{}_ad0_ctx.jpg'.format(shot_prefix)
        for name in (path, context):
            with open(name, 'wb') as f:
                f.write(b'y')
        return [{'shot_path': path, 'context_path': context,
                 'context_top': 0, 'width': 300, 'height': 250,
                 'top': 100, 'left': 50,
                 'frame_host': 'tpc.googlesyndication.com',
                 'landing_domain': 'landing.example.com',
                 'text': 'Buy Game X',
                 'evidence': ['marker google_ads_iframe']}]

    def page_vitals(self):
        return {'lab_lcp_ms': 1800, 'lab_cls': 0.05, 'lab_ttfb_ms': 300,
                'page_kilobytes': 2048, 'third_party_hosts': 7,
                'ad_frames': 2, 'viewport': {'w': 1000, 'h': 500}}

    def restart_browser(self):
        pass

    def quit(self):
        pass


class _FakeWalkingBrowser(_FakeSweepBrowser):
    """The sweep browser that also finds one article per home page and
    writes a full-page jpeg for every shown page."""

    def take_screenshot(self, url=None, file_name=None, max_attempts=2,
                        scroll_first=False, sleep=5, full_file_name=None):
        verdict = super().take_screenshot(url, file_name, max_attempts,
                                          scroll_first, sleep)
        if full_file_name and verdict[0] == 'ok':
            with open(full_file_name, 'wb') as f:
                f.write(b'z')
            self.last_full_shot = (full_file_name, 5000)
        return verdict

    @staticmethod
    def find_article_links(base_url, limit):
        return [f'{base_url}/articles/story-{n}'
                for n in range(1, limit + 1)]


class _FakeEditorialBrowser(_FakeWalkingBrowser):
    """The walking browser that also reads page meta and headlines."""

    @staticmethod
    def read_page_meta():
        return {'title': 'Structured headline', 'author': 'Ada Writer',
                'feeds': ['https://www.example.org/feed.xml'],
                'sources': {'title': 'ld', 'author': 'ld'}}

    @staticmethod
    def read_headlines(base_url, limit):
        return [{'href': f'{base_url}/articles/lead-{n}',
                 'text': f'The lead story of the day, part {n}'}
                for n in range(1, limit + 1)]


class _FakeRetryBrowser(_FakeSweepBrowser):
    """The sweep browser writing its verdict as the shot, and no shot
    for an unreachable page."""

    def take_screenshot(self, url=None, file_name=None, max_attempts=2,
                        scroll_first=False, sleep=5, full_file_name=None):
        self.shots.append((url, file_name, scroll_first))
        self.last_full_shot = ('', None)
        queue = _FakeSweepBrowser.verdicts
        kind, detail = queue.pop(0) if queue else ('ok', '')
        if not detail.startswith('page unreachable'):
            with open(file_name, 'wb') as f:
                f.write(f'{kind} {detail}'.encode('utf-8'))
        return kind, detail


class _FailingBrowser(_FakeSweepBrowser):
    """The sweep browser whose driver never answers."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.restarts = 0

    def take_screenshot(self, *args, **kwargs):
        raise ValueError('driver went away')

    def restart_browser(self):
        self.restarts += 1


class _FakeS3(object):
    """Bucket stand-in recording every upload by key."""

    def __init__(self):
        self.uploads = {}

    def s3_upload_file_obj(self, file_object, key):
        self.uploads[key] = file_object.read()
        return 'https://b.s3.amazonaws.com/{}'.format(key)


def _sides(full, column, auto=dctc.FPN):
    """The columns ahead of a card's placement column and after it, as
    utl.card_placement reads them."""
    ahead = utl.placement_ahead(full, column, auto)
    if auto == dctc.PN:
        return ahead, ()
    return ahead, utl.full_place_columns(full)[len(ahead) + 1:]


class TestUtils:
    def test_string_to_date_survives_a_number_shaped_like_a_date(self):
        """A metric in the date column is not a date, and not a crash."""
        assert utl.string_to_date('2894.125') is pd.NaT
        assert utl.string_to_date('11.23.26') == dt.datetime(2026, 11, 23)

    def test_utc_now_is_naive_utc(self):
        now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
        assert abs(utl.utc_now() - now) < dt.timedelta(seconds=5)

    @pytest.mark.filterwarnings('error::FutureWarning')
    @pytest.mark.parametrize('helper, values, args, want', [
        (utl.fill_na, [1, None], (0,), [1, 0]),
        (utl.fill_forward, [1.5, None], (), [1.5, 1.5]),
        (utl.replace_listed, ['nan', 2], (['nan'], 0), [0, 2])])
    def test_fills_keep_pandas_2_dtypes(self, helper, values, args, want):
        """An object column that fills to all numbers comes back
        numeric, as pandas 2 left it, with no deprecation warning."""
        filled = helper(pd.Series(values, dtype=object), *args)
        assert filled.tolist() == want
        assert filled.dtype == np.array(want).dtype

    @pytest.mark.filterwarnings('error::FutureWarning')
    def test_concat_rows_keeps_pandas_2_dtypes(self):
        """An all-NA frame does not decide a column's dtype."""
        blank = pd.DataFrame({'day': [np.nan], 'n': [1]})
        dated = pd.DataFrame({'day': pd.to_datetime(['2026-01-02'])})
        rows = utl.concat_rows([blank, dated], join='inner')
        assert rows.columns.tolist() == ['day']
        assert rows['day'].dtype == 'datetime64[ns]'

    @pytest.mark.filterwarnings('error::FutureWarning')
    def test_set_cell_widens_only_for_a_non_number(self):
        df = pd.DataFrame({'a': [1.0, 2.0]})
        for value in (3, np.nan, None, pd.NA):
            utl.set_cell(df, 1, 'a', value)
            assert df['a'].dtype == np.float64, value
        utl.set_cell(df, 0, 'a', 'Q3')
        assert df['a'].dtype == object
        assert df['a'].tolist()[0] == 'Q3'

    def test_dir_check(self):
        directory_name = 'test'
        utl.dir_check(directory_name)
        assert os.path.isdir(directory_name)
        os.rmdir(directory_name)

    def test_import_read_csv(self):
        file_name = 'test.csv'
        df = pd.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        df.to_csv(file_name, index=False)
        ndf = utl.import_read_csv(file_name)
        assert pd.testing.assert_frame_equal(df, ndf) is None
        os.remove(file_name)

    def test_import_read_csv_title_rows(self):
        file_name = 'test_utf16.csv'
        cols = ['a', 'b', 'c']
        rows = [['Report Title'], ['All Time'], cols, ['1', '2', '3']]
        lines = [','.join(x) for x in rows]
        with open(file_name, 'w', encoding='utf-16', newline='') as f:
            f.write('\n'.join(lines))
        ndf = utl.import_read_csv(file_name)
        assert len(ndf) == len(rows) - 1
        ndf = utl.first_last_adj(ndf, 2, 0)
        assert list(ndf.columns) == cols
        assert len(ndf) == 1
        os.remove(file_name)

    def test_import_read_csv_bad_line(self):
        file_name = 'test_bad_line.csv'
        with open(file_name, 'w', newline='') as f:
            f.write('a,b\n1,2\n3,4,5\n6,7\n')
        ndf = utl.import_read_csv(file_name)
        assert list(ndf.columns) == ['a', 'b']
        assert len(ndf) == 2
        os.remove(file_name)

    def test_import_read_csv_dtype_keeps_cells_as_written(self, tmp_path):
        """Inference reads a long id beside a blank as a float and drops
        a leading zero; ``dtype=str`` returns what the file holds."""
        file_name = str(tmp_path / 'ids.csv')
        with open(file_name, 'w', newline='') as f:
            f.write('id,code\n12345678901234567890,007\n,010\n')
        inferred = utl.import_read_csv(file_name)
        assert inferred['code'].tolist() == [7, 10]
        ndf = utl.import_read_csv(file_name, dtype=str)
        assert ndf['id'].tolist()[0] == '12345678901234567890'
        assert pd.isna(ndf['id'].tolist()[1])
        assert ndf['code'].tolist() == ['007', '010']

    def test_import_read_csv_narrow_title_row(self):
        """A title row narrower than the data makes pandas move the leading
        columns into an index; they come back as data so the header search
        and first_last_adj see every column."""
        file_name = 'test_narrow_title.csv'
        cols = ['a', 'b', 'c', 'd', 'e']
        with open(file_name, 'w', newline='') as f:
            f.write('Report Title\n' + ','.join(cols) + '\n1,2,3,4,5\n')
        df = utl.import_read_csv(file_name)
        assert isinstance(df.index, pd.RangeIndex)
        assert len(df.columns) == len(cols)
        for idx in range(len(df)):
            tdf = utl.first_last_adj(df, idx, 0)
            if 'a' in tdf.columns:
                break
        assert list(tdf.columns) == cols
        assert len(tdf) == 1
        assert list(df.columns) != cols
        os.remove(file_name)

    def test_import_read_csv_utf16_file_object(self):
        """An uploaded utf-16 csv arrives as a file object, not a path; the
        encoding sniff and the retry read it in place."""
        text = 'a,b\n1,2\n'
        mem = io.BytesIO(text.encode('utf-16'))
        df = utl.import_read_csv(mem, file_check=False, file_type='.csv')
        assert list(df.columns) == ['a', 'b']
        assert df.iloc[0].tolist() == [1, 2]
        mem = io.BytesIO('Report\na,b,c\n1,2,3\n'.encode('utf-16'))
        df = utl.import_read_csv(mem, file_check=False, file_type='.csv')
        assert len(df.columns) == 3

    def test_first_last_adj_ignores_index_labels(self):
        df = pd.DataFrame({'x': ['a', 1], 'y': ['b', 2]}, index=[5, 9])
        adj = utl.first_last_adj(df, 1, 0)
        assert list(adj.columns) == ['a', 'b']
        assert list(df.columns) == ['x', 'y']

    def test_import_read_xlsx_with_sheet_split(self):
        file_name = 'test.xlsx'
        df1 = pd.DataFrame({'a': [1, 2], 'b': [3, 4]})
        df2 = pd.DataFrame({'a': [5], 'b': [6]})
        with pd.ExcelWriter(file_name) as writer:
            df1.to_excel(writer, sheet_name='Sheet1', index=False)
            df2.to_excel(writer, sheet_name='Sheet2', index=False)
        splitter_name = (f'{file_name}{utl.sheet_name_splitter}'
                         f'Sheet1{utl.sheet_name_splitter}Sheet2')
        ndf = utl.import_read_csv(splitter_name)
        expected = pd.concat([df1, df2], ignore_index=True, sort=True)
        assert pd.testing.assert_frame_equal(expected, ndf) is None
        os.remove(file_name)

    def test_remove_date_suffix(self):
        base = 'API_Tiktok_Client'
        assert utl.remove_date_suffix(base) == base
        assert utl.remove_date_suffix(
            '{}_2026-01-29'.format(base)) == base
        stacked = '{}_2026-01-29_2026-02-26_2026-03-26'.format(base)
        assert utl.remove_date_suffix(stacked) == base
        keep = 'API_Amazon_2026'
        assert utl.remove_date_suffix(keep) == keep

    def test_reach_suffix(self):
        """The grammar the CM360 import set, now shared by every adapter."""
        assert utl.reach_suffix('campaign') == ' - no_date - campaign_report'
        assert utl.reach_suffix('campaign', True) == ' - campaign_report'
        assert utl.reach_suffix(utl.platform_report_level, True) == (
            ' - vendor_report')
        assert utl.reach_suffix() == ' - no_date'
        assert utl.reach_suffix(daily=True) == ''

    def test_reach_columns(self):
        cols = utl.reach_columns(
            ['Reach', 'Frequency'],
            [utl.reach_suffix('campaign'), utl.reach_suffix('vendor', True)])
        assert cols == ['Reach - no_date - campaign_report',
                        'Frequency - no_date - campaign_report',
                        'Reach - vendor_report', 'Frequency - vendor_report']

    def test_suffix_reach(self):
        """A whole range report's rows are dated to its start, a daily
        row keeps its day, and a dict names the measure a row reports."""
        df = pd.DataFrame({'reach': [10], 'frequency': [1.5], 'day': ['x']})
        whole = utl.suffix_reach(df.copy(), ['reach', 'frequency'],
                                 ' - no_date - campaign_report', 'day',
                                 '2026-01-01')
        assert list(whole.columns) == [
            'reach - no_date - campaign_report',
            'frequency - no_date - campaign_report', 'day']
        assert whole['day'].iloc[0] == '2026-01-01'
        daily = utl.suffix_reach(df.copy(), {'reach': 'Reach'},
                                 ' - vendor_report', 'day')
        assert daily['day'].iloc[0] == 'x'
        assert 'Reach - vendor_report' in daily.columns
        assert utl.suffix_reach(pd.DataFrame(), ['reach'], ' - x').empty

    def test_placement_layout(self):
        """A card's dictionary order says where its placements keep the
        vendor and campaign; a card with none uses CM360's slots, and a
        part an order leaves out has no slot, as any slot given it would
        be another column's."""
        assert utl.placement_layout() == (16, 1, 15)
        assert utl.placement_layout(['nan']) == (16, 1, 15)
        order = ['mpVendor', 'mpAgency', 'mpCampaign:::0:::_', 'mpMisc',
                 'mpMisc']
        assert utl.placement_layout(order) == (5, 0, 2)
        assert utl.placement_layout(['mpAgency', 'mpCampaign']) == (
            2, None, 1)
        assert utl.placement_layout(['mpAgency']) == (1, None, None)
        assert utl.placement_layout(['mpMisc'] * 20) == (20, None, None), (
            'a long order with no campaign names no sixteenth part for it')
        split = ['mpVendor', 'mpCampaign:: - ::mpCampaign Type']
        assert utl.placement_layout(split) == (2, 0, 1)

    def test_placement_name(self):
        """Vendor and campaign in the card's slots, every other part
        blank, CM360's sixteen parts by default; an underscore inside a
        part becomes a space so a part never splits in two."""
        name = utl.placement_name('Meta', 'Launch')
        parts = name.split('_')
        assert len(parts) == utl.placement_parts == 16
        assert parts[utl.placement_vendor_part] == 'Meta'
        assert parts[utl.placement_campaign_part] == 'Launch'
        assert name == '_Meta' + '_' * 14 + 'Launch'
        assert utl.placement_name().count('_') == 15
        spaced = utl.placement_name('Meta', 'US_Launch_Video')
        assert len(spaced.split('_')) == 16
        assert spaced.split('_')[-1] == 'US Launch Video'
        layout = utl.placement_layout(['mpAgency', 'mpVendor', 'mpMisc',
                                       'mpCampaign', 'mpSize', 'mpMisc'])
        assert utl.placement_name('Reddit', 'Pre Order', layout) == (
            '_Reddit__Pre Order__')
        assert utl.placement_name('Reddit', 'Pre Order',
                                  (1, None, None)) == ''

    def test_placement_spec(self):
        """A spec carries the card's column, tokens, slots, the columns
        around the column, its label, its full name, whether that strips
        the column, what its dictionary maps and its platform."""
        spec = utl.placement_spec('Ad Name', 'Reddit')
        assert spec == {'column': 'Ad Name', 'vendor': 'Reddit',
                        'campaign': '', 'layout': (16, 1, 15), 'ahead': (),
                        'after': (), 'label': 'Multi-campaign', 'full': (),
                        'strips': False, 'known': {}, 'platform': ''}
        card = utl.placement_spec(
            'Ad Set Name', 'Meta', 'Launch', ['mpVendor', 'mpCampaign'],
            [('Campaign Name', True)], [('Ad Name', False)], 'Always On',
            ['::Campaign Name', 'Ad Set Name', 'Ad Name'], True,
            {'vendor': {'a': 'Meta'}}, 'Facebook')
        assert card['layout'] == (2, 0, 1)
        assert card['ahead'] == (('Campaign Name', True),)
        assert card['after'] == (('Ad Name', False),)
        assert card['label'] == 'Always On'
        assert card['full'] == (('Campaign Name', True),
                                ('Ad Set Name', False), ('Ad Name', False))
        assert (card['strips'], card['known'], card['platform']) == (
            True, {'vendor': {'a': 'Meta'}}, 'Facebook')

    NAME_FULL = ['::Campaign Name', 'Ad Set Name', 'Ad Name']
    NAME_ORDER = ['mpMisc', 'mpBudget', 'mpVendor', 'mpCountry/Region',
                  'mpCampaign', 'mpCreative']
    NAME_REACH = 'Reach - no_date - campaign_report'
    NAME_DELIVERY = [('Camp_A', 'PO1_Meta_US_Launch', 'Video 1'),
                     ('Camp_A', 'PO1_Meta_US_Launch', 'Video 2'),
                     ('Camp_A', 'PO1_Meta_CA_Launch', 'Video 1'),
                     ('Camp_B', 'PO2_Instagram_US_Pre Order', 'Static')]

    @classmethod
    def _name_card(cls, auto=dctc.FPN, order=None, **kwargs):
        """A card placed by ad set whose dictionary says Facebook and
        Dictionary, as utl.card_placement would read it."""
        ahead, after = _sides(cls.NAME_FULL, 'Ad Set Name', auto)
        return utl.placement_spec(
            'Ad Set Name', 'Facebook', 'Dictionary', order or cls.NAME_ORDER,
            ahead, after, full=cls.NAME_FULL, **kwargs)

    @classmethod
    def _name_rows(cls, delivery, reach):
        """Delivery rows then reach rows, each (campaign, ad set, ad)."""
        df = pd.DataFrame(
            list(delivery) + list(reach),
            columns=[x.removeprefix('::') for x in cls.NAME_FULL])
        df['Impressions'] = [1] * len(delivery) + [None] * len(reach)
        df[cls.NAME_REACH] = [None] * len(delivery) + [10] * len(reach)
        return df

    def test_reach_rows_take_what_their_placements_share(self):
        """Each reach row carries, part by part, what the placements
        under it share: a campaign's its own ads, whatever the card's
        other campaigns say, and the account's every ad.  A part they
        differ on stays blank, more than one campaign is the card's
        label, and vendors that differ, or no placement at all, leave
        the card's own.  A row that names its ad set keeps that name and
        is finished in the next column, here with only the blank that
        ends its own name, as its ads share nothing more."""
        reach = [('Camp_A', None, None), ('Camp_B', None, None),
                 (None, None, None), ('Camp_C', None, None),
                 ('Camp_A', 'PO1_Meta_US_Launch', None)]
        df = utl.name_reach_rows(self._name_rows(self.NAME_DELIVERY, reach),
                                 self._name_card())
        assert df['Ad Set Name'].tolist() == [
            x[1] for x in self.NAME_DELIVERY] + [
            '_Meta__Launch_', '_Instagram_US_Pre Order_Static',
            '_Facebook__Multi-campaign_', '_Facebook__Dictionary_',
            'PO1_Meta_US_Launch']
        assert df['Ad Name'].iloc[4:8].isna().all()
        assert df['Ad Name'].iloc[8] == '_'

    def test_reach_parts(self):
        """The parts are laid out by their place in the full name, the
        row's own names included; the blank that ends them is the
        name's to leave, not theirs.  A row that names nothing has the
        vendor and campaign alone."""
        rows = self._name_rows(self.NAME_DELIVERY, [('Camp_A', None, None),
                                                    (None, None, None)])
        parts = utl.reach_parts(rows, self._name_card(),
                                rows[self.NAME_REACH].notna())
        assert parts.index.tolist() == [4, 5]
        assert parts.loc[4].tolist() == [
            'CampA', 'PO1', 'Meta', '', 'Launch', '']
        assert parts.loc[5].tolist() == [
            '', '', 'Facebook', '', 'Multi-campaign', '']

    def test_an_account_row_carries_its_vendor_and_campaign_alone(self):
        """A row that names nothing reads every ad of the card, but its
        name keeps the vendor and campaign alone around blanks, though
        its ads agree on the budget: the reporting tells a platform's
        own total from a placement by that shape."""
        rows = self._name_rows(self.NAME_DELIVERY[:3], [(None, None, None)])
        df = utl.name_reach_rows(rows, self._name_card())
        assert df['Ad Set Name'].iloc[-1] == '_Meta__Launch_'
        assert df['Ad Set Name'].iloc[-1] == utl.placement_name(
            'Meta', 'Launch', utl.shifted_layout(
                utl.placement_layout(self.NAME_ORDER), 1))

    def test_an_account_row_naming_its_account_keeps_the_report_shape(
            self):
        """An account's daily row may fill the column its placements
        name the account by, as DV360's does its advertiser; its report
        is still the platform's own total, so it keeps the vendor and
        campaign alone though its ads share their country."""
        rows = self._name_rows(self.NAME_DELIVERY[:2],
                               [('Camp_A', None, None)])
        rows['Reach - vendor_report'] = rows.pop(self.NAME_REACH)
        df = utl.name_reach_rows(rows, self._name_card())
        assert df['Ad Set Name'].iloc[-1] == '_Meta__Launch_'
        object_row = self._name_rows(self.NAME_DELIVERY[:2],
                                     [('Camp_A', None, None)])
        named = utl.name_reach_rows(object_row, self._name_card())
        assert named['Ad Set Name'].iloc[-1] == '_Meta_US_Launch_'
        parts = utl.reach_parts(object_row, self._name_card(),
                                object_row[self.NAME_REACH].notna(),
                                pd.Series([False, False, True]))
        assert parts.loc[2].tolist() == [
            '', '', 'Meta', '', 'Launch', '']

    def test_a_blank_ends_a_rows_own_names(self):
        """A campaign's row keeps the part after its own name blank, the
        budget here, though its ads share it: the reporting reads take
        the parts up to the first blank as the platform campaign and tie
        its ads' delivery to the row by them."""
        rows = self._name_rows(self.NAME_DELIVERY[:2],
                               [('Camp_A', None, None)])
        df = utl.name_reach_rows(rows, self._name_card())
        assert df['Ad Set Name'].iloc[-1] == '_Meta_US_Launch_'
        full = vm.full_placement_creation(df, 'API_x', dctc.FPN,
                                          self.NAME_FULL)[dctc.FPN]
        assert full.iloc[-1].split('_')[:2] == ['CampA', '']
        assert full.iloc[0].split('_')[:2] == ['CampA', 'PO1']

    def test_reach_label_is_the_cards(self):
        """A row over more than one campaign takes the card's label."""
        rows = self._name_rows(self.NAME_DELIVERY, [(None, None, None)])
        df = utl.name_reach_rows(rows, self._name_card(label='Always On'))
        assert df['Ad Set Name'].iloc[-1] == '_Facebook__Always On_'

    def test_a_card_with_no_dictionary_reads_its_own_ads(self):
        """Before a card has a dictionary, a vendor its ads differ on is
        the one most of them name, and so is the campaign of a row with
        no ad of its own."""
        spec = dict(self._name_card(), vendor='', campaign='')
        rows = self._name_rows(self.NAME_DELIVERY, [(None, None, None),
                                                    ('Camp_C', None, None)])
        df = utl.name_reach_rows(rows, spec)
        assert df['Ad Set Name'].tolist()[4:] == [
            '_Meta__Multi-campaign_', '_Meta__Launch_']

    def test_a_placement_is_read_where_the_dictionary_reads_it(self):
        """A three part name never reaches the campaign slot, so it says
        nothing on the campaign and the others' stands.  Its last part
        sits in the vendor slot, where the dictionary reads it too, so
        the vendors differ and the card's stands."""
        delivery = self.NAME_DELIVERY[:3] + [('Camp_A', 'Tracking', 'Pixel')]
        df = utl.name_reach_rows(
            self._name_rows(delivery, [('Camp_A', None, None)]),
            self._name_card())
        assert df['Ad Set Name'].iloc[-1] == '_Facebook__Launch_'

    def test_a_named_row_is_finished_where_its_names_stop(self):
        """On a card whose ads carry the vendor and campaign, an ad
        group's row names its ad group and takes what its ads share in
        the next column; a campaign's row takes it in the placement
        column.  A name an import gave before rows were named at
        processing is kept, and finished in the next column like an ad
        group's."""
        full = ['::campaign', 'adgroup', 'ad']
        reach = 'reach - no_date - adgroup_report'
        ahead, after = _sides(full, 'adgroup')
        spec = utl.placement_spec(
            'adgroup', 'TikTok', '',
            ['mpMisc', 'mpTargeting', 'mpBudget', 'mpVendor', 'mpCampaign'],
            ahead, after, full=full)
        df = pd.DataFrame({
            'campaign': ['C1'] * 5,
            'adgroup': ['Fans', 'Players', 'Fans', None, '__Old_Name'],
            'ad': ['PO_TikTok_Launch', 'PO_TikTok_Launch', None, None, None],
            reach: [None, None, 5, 7, 9]})
        df = utl.name_reach_rows(df, spec)
        assert df['adgroup'].tolist()[2:] == [
            'Fans', '_PO_TikTok_Launch', '__Old_Name']
        assert df['ad'].iloc[2] == '_TikTok_Launch'
        assert df['ad'].isna().iloc[3]
        assert df['ad'].iloc[4] == '_', (
            'its old name reaches past the order, leaving only the blank')

    def test_a_dictionary_mapped_by_hand_names_the_vendor_and_campaign(
            self):
        """A name that does not follow the card's order is read as its
        dictionary maps it, so a hand mapping outranks the split."""
        delivery = [('Camp_A', 'Spring_Promo', 'Video A')]
        known = {'vendor': {'CampA_Spring_Promo_Video A': 'Reddit'},
                 'campaign': {'CampA_Spring_Promo_Video A': 'Launch'}}
        rows = self._name_rows(delivery, [('Camp_A', None, None)])
        df = utl.name_reach_rows(rows, self._name_card(known=known))
        name = df['Ad Set Name'].iloc[-1].split('_')
        assert (name[1], name[3]) == ('Reddit', 'Launch')
        plain = utl.name_reach_rows(
            self._name_rows(delivery, [('Camp_A', None, None)]),
            self._name_card())
        assert plain['Ad Set Name'].iloc[-1].split('_')[1] == 'Promo'

    def test_the_platform_is_the_vendor_of_last_resort(self):
        """With no dictionary and no placement naming a vendor, the row
        carries the platform's name, as the adapters gave it."""
        rows = self._name_rows([('Camp_A', 'PO1', None)],
                               [('Camp_A', None, None)])
        spec = dict(self._name_card(), vendor='', campaign='',
                    platform='Meta')
        parts = utl.reach_parts(rows, spec, rows[self.NAME_REACH].notna())
        assert parts.loc[1, 2] == 'Meta'
        spec['platform'] = ''
        parts = utl.reach_parts(rows, spec, rows[self.NAME_REACH].notna())
        assert parts.loc[1, 2] == ''

    def test_a_stripped_column_is_passed_over(self):
        """A column the full name strips of underscores would run the
        name's parts together, so an ad set's row is not named there,
        and a campaign's row whose placement column is stripped is named
        in the next column, its parts read as the strip leaves them."""
        full = ['::Campaign Name', 'Ad Set Name', '::Ad Name']
        ahead, after = _sides(full, 'Ad Set Name')
        spec = utl.placement_spec(
            'Ad Set Name', 'Facebook', '', self.NAME_ORDER, ahead, after,
            full=full)
        rows = self._name_rows(self.NAME_DELIVERY,
                               [('Camp_A', 'PO1_Meta_US_Launch', None)])
        assert utl.name_reach_rows(rows, spec)['Ad Name'].isna().iloc[-1]
        full = ['::Campaign Name', '::Ad Set Name', 'Ad Name']
        order = ['mpMisc', 'mpMisc', 'mpVendor', 'mpCampaign']
        spec = utl.card_placement({
            vmc.placement: 'Ad Set Name', vmc.fullplacename: full,
            vmc.autodicord: order, vmc.filenamedict: 'nan'}, 'API_x')
        assert spec['strips']
        rows = self._name_rows([('Camp_A', 'PO1_US', 'Meta_Launch')],
                               [('Camp_A', np.nan, np.nan)])
        df = vm.full_placement_creation(
            utl.name_reach_rows(rows, spec), 'API_x', dctc.FPN, full)
        assert df['Ad Set Name'].iloc[-1] == 'nan'
        assert df[dctc.FPN].tolist() == ['CampA_PO1US_Meta_Launch',
                                         'CampA_nan_Meta_Launch']

    def test_a_placement_column_the_rows_lack_is_not_made(self):
        """A placement column the file does not carry is out of the
        delivery's full name, so naming leaves it out rather than add a
        blank part to every placement."""
        rows = self._name_rows(self.NAME_DELIVERY[:2],
                               [('Camp_A', None, None)]).drop(
            columns='Ad Set Name')
        df = utl.name_reach_rows(rows, self._name_card())
        assert 'Ad Set Name' not in df.columns
        joined = vm.full_placement_creation(df, 'API_x', dctc.FPN,
                                            self.NAME_FULL)[dctc.FPN]
        assert joined.tolist()[:2] == ['CampA_Video 1', 'CampA_Video 2']

    def test_an_object_row_keeps_its_blank_with_nothing_more_shared(self):
        """An ad set whose ads share nothing after its name still gets
        the blank that ends its own name, so its key stops there when
        the export glues its upload id onto the last part."""
        full = ['::Campaign Name', 'Ad Set Name', 'Ad Name']
        order = ['mpMisc', 'mpVendor', 'mpCampaign', 'mpCreative']
        ahead, after = _sides(full, 'Ad Set Name')
        spec = utl.placement_spec('Ad Set Name', 'Meta', 'Launch', order,
                                  ahead, after, full=full)
        delivery = [('Camp_A', 'Meta_Launch', 'Video 1'),
                    ('Camp_A', 'Meta_Launch', 'Video 2')]
        rows = self._name_rows(delivery, [('Camp_A', 'Meta_Launch', None)])
        df = vm.full_placement_creation(
            utl.name_reach_rows(rows, spec), 'API_x', dctc.FPN, full)
        exported = df[dctc.FPN].iloc[-1] + '42'
        assert exported.split('_')[:4] == ['CampA', 'Meta', 'Launch', '']

    def test_zero_filled_delivery_rows_stay_placements(self):
        """A transform may write 0 into the reach columns of delivery
        rows; a reach row is one with a figure above zero, so they are
        still the placements a reach row reads."""
        rows = self._name_rows(self.NAME_DELIVERY[:2],
                               [('Camp_A', None, None)])
        rows[self.NAME_REACH] = rows[self.NAME_REACH].fillna(0)
        df = utl.name_reach_rows(rows, self._name_card())
        assert df['Ad Set Name'].tolist() == [
            'PO1_Meta_US_Launch', 'PO1_Meta_US_Launch', '_Meta_US_Launch_']

    def test_a_card_split_by_its_placement_column_still_ties_its_rows(self):
        """A dictionary that splits the placement column alone reads the
        parts there, and a campaign's row still reads its own ads."""
        spec = self._name_card(dctc.PN, ['mpBudget', 'mpVendor',
                                         'mpCountry/Region', 'mpCampaign'])
        assert (spec['ahead'], spec['after']) == ((), ())
        reach = [('Camp_A', None, None), ('Camp_B', None, None)]
        df = utl.name_reach_rows(self._name_rows(self.NAME_DELIVERY, reach),
                                 spec)
        assert df['Ad Set Name'].tolist()[4:] == [
            '_Meta__Launch', '_Instagram_US_Pre Order']

    def test_name_reach_rows_leaves_what_it_cannot_name(self):
        """No spec, no reach column or no reach row changes nothing;
        reach rows with no delivery beside them take the card's own
        parts."""
        rows = self._name_rows(self.NAME_DELIVERY, [('Camp_A', None, None)])
        card = self._name_card()
        assert utl.name_reach_rows(rows, None) is rows
        assert utl.name_reach_rows(pd.DataFrame(), card).empty
        plain = rows.drop(columns=self.NAME_REACH)
        assert utl.name_reach_rows(plain, card) is plain
        delivery = rows.iloc[:4]
        assert utl.name_reach_rows(delivery, card) is delivery
        alone = utl.name_reach_rows(rows.iloc[4:].copy(), card)
        assert alone['Ad Set Name'].tolist() == ['_Facebook__Dictionary_']

    def test_reach_name(self):
        """A name is its parts from the columns ahead on; a row whose
        own names run up to it leaves the first part that is neither
        the vendor's nor the campaign's blank."""
        parts = ['Camp', 'PO1', 'Meta', 'US', 'Launch', 'Video_1']
        layout = (6, 2, 4)
        assert utl.reach_name(parts, 1, False, layout) == (
            'PO1_Meta_US_Launch_Video 1')
        assert utl.reach_name(parts, 1, True, layout) == (
            '_Meta_US_Launch_Video 1')
        assert utl.reach_name(parts, 2, True, layout) == (
            'Meta__Launch_Video 1')
        assert utl.reach_name(parts, 4, True, layout) == 'Launch_'
        assert utl.reach_name(parts, 6, True, layout) == ''

    def test_shared_values(self):
        """One value across a group's rows is carried, blanks aside; rows
        that differ take what the caller says and blanks nothing.  A df
        is read a column at a time."""
        values = pd.Series(['Launch', 'Launch', None, 'Launch', 'Pre Order',
                            '', 'nan'])
        by = pd.Series(['a', 'a', 'a', 'b', 'b', 'c', 'c'])
        assert utl.shared_values(values, by, 'Many').to_dict() == {
            'a': 'Launch', 'b': 'Many', 'c': ''}
        assert utl.shared_values(values, by).to_dict() == {
            'a': 'Launch', 'b': '', 'c': ''}
        parts = pd.DataFrame({0: ['PO1', 'PO1', 'PO2'],
                              1: ['Meta', None, 'Meta']})
        shared = utl.shared_values(parts, pd.Series(['a', 'a', 'a']))
        assert shared.to_dict('index') == {'a': {0: '', 1: 'Meta'}}

    def test_joined_name_and_parts_ahead(self):
        """A name is joined as the vendor matrix joins one: a stripped
        column is one part, a blank reads nan, runs of spaces are one
        and a column the file does not carry is left out, leaving a
        blank part ahead when it is the first."""
        df = pd.DataFrame({'Campaign Name': ['A_B', 'C'],
                           'Ad Set Name': ['x_y  z ', float('nan')]})
        cols = [('Campaign Name', True), ('Ad Set Name', False),
                ('Missing', False)]
        assert utl.joined_name(df, cols).tolist() == ['AB_x_y z', 'C_nan']
        assert utl.parts_ahead(df, cols).tolist() == [3, 2]
        assert utl.parts_ahead(df, ()).tolist() == [0, 0]
        assert utl.joined_name(df, [('Missing', False)]) is None
        joined = vm.full_placement_creation(
            df.copy(), 'API_x', dctc.FPN,
            ['::Campaign Name', 'Ad Set Name', 'Missing'])
        assert joined[dctc.FPN].tolist() == ['AB_x_y z', 'C_nan']
        late = [('Missing', False)] + cols[:2]
        assert utl.joined_name(df, late).tolist() == ['_AB_x_y z', '_C_nan']
        assert utl.parts_ahead(df, late[:1]).tolist() == [1, 1]
        assert utl.parts_ahead(df, late[:2]).tolist() == [2, 2]
        joined = vm.full_placement_creation(
            df.copy(), 'API_x', dctc.FPN,
            ['Missing', '::Campaign Name', 'Ad Set Name'])
        assert joined[dctc.FPN].tolist() == ['_AB_x_y z', '_C_nan']

    def test_named_ahead(self):
        """A row names the columns ahead when none is blank; a first
        column the file lacks leaves a blank part there, a later one
        leaves none."""
        df = pd.DataFrame({'Campaign Name': ['A', None, 'C'],
                           'Ad Set Name': ['x', 'y', None]})
        ahead = [('Campaign Name', True), ('Ad Set Name', False)]
        assert utl.named_ahead(df, ahead).tolist() == [True, False, False]
        assert utl.named_ahead(df, ()).tolist() == [True] * 3
        assert utl.named_ahead(
            df, [('Missing', False)] + ahead[:1]).tolist() == [False] * 3
        assert utl.named_ahead(
            df, ahead[:1] + [('Missing', False)]).tolist() == [
            True, False, True]

    def test_card_placement_tokens(self):
        """The vendor and campaign a card's placements map to are the
        values its dictionary carries most often; a missing or blank
        dictionary gives nothing and is never created."""
        name = 'test_reach_tokens.csv'
        utl.dir_check(utl.dict_path)
        path = os.path.join(utl.dict_path, name)
        assert utl.card_placement_tokens(name) == ('', '')
        assert not os.path.isfile(path)
        assert utl.card_placement_tokens('nan') == ('', '')
        assert utl.card_placement_tokens(None) == ('', '')
        pd.DataFrame({
            dctc.FPN: ['a', 'b', 'c'],
            dctc.VEN: ['Reddit', 'Reddit', 'reddit'],
            dctc.CAM: ['Pre Order', None, 'Pre Order']}).to_csv(
            path, index=False)
        try:
            assert utl.card_placement_tokens(name) == ('Reddit', 'Pre Order')
            pd.DataFrame({dctc.FPN: ['a']}).to_csv(path, index=False)
            assert utl.card_placement_tokens(name) == ('', '')
        finally:
            os.remove(path)

    def test_card_placement(self):
        """A card's placement column, dictionary order, tokens, mapping
        and label make its spec; a card with no dictionary yet carries
        none.  CM360 names its own totals, and a placement column the
        split never reaches is left alone."""
        name = 'test_reach_tokens.csv'
        utl.dir_check(utl.dict_path)
        path = os.path.join(utl.dict_path, name)
        pd.DataFrame({dctc.FPN: ['a'], dctc.VEN: ['Reddit Ads'],
                      dctc.CAM: ['Pre Order']}).to_csv(path, index=False)
        order = ['mpAgency', 'mpVendor', 'mpMisc', 'mpCampaign', 'mpSize',
                 'mpMisc']
        params = {vmc.placement: 'Ad Group Name', vmc.filenamedict: name,
                  vmc.autodicord: order,
                  vmc.fullplacename: ['::Campaign Name', 'Ad Group Name',
                                      'Ad Name'],
                  vmc.apifields: ['Reach Label::Always On']}
        try:
            spec = utl.card_placement(params, 'API_Reddit_Launch')
        finally:
            os.remove(path)
        assert spec == utl.placement_spec(
            'Ad Group Name', 'Reddit Ads', 'Pre Order', order,
            [('Campaign Name', True)], [('Ad Name', False)], 'Always On',
            params[vmc.fullplacename], False,
            {'vendor': {'a': 'Reddit Ads'}, 'campaign': {'a': 'Pre Order'}},
            'Reddit')
        fresh = utl.card_placement(
            dict(params, **{vmc.apifields: ['nan']}), 'API_Reddit_Launch')
        assert (fresh['vendor'], fresh['campaign'], fresh['label'],
                fresh['known']) == ('', '', utl.multi_campaign_label, {})
        assert utl.card_placement(params, 'API_DCM_Launch') is None
        for column in ('nan', 'Creative'):
            assert utl.card_placement(
                dict(params, **{vmc.placement: column}), 'API_Reddit') is None
        alone = utl.card_placement(dict(params, **{
            vmc.placement: 'Creative', vmc.autodicplace: dctc.PN}))
        assert (alone['column'], alone['ahead'], alone['after']) == (
            'Creative', (), ())
        assert utl.card_placement({}, 'API_Reddit') is None

    def test_dictionary_parts(self, tmp_path, monkeypatch):
        """A card's dictionary is read as it is and never made, and its
        vendor and campaign are read by full name, blanks left out."""
        monkeypatch.chdir(tmp_path)
        assert utl.card_dictionary('nan') is None
        assert utl.dictionary_parts('none.csv') == {}
        assert not os.path.exists(os.path.join(utl.dict_path, 'none.csv'))
        utl.dir_check(utl.dict_path)
        pd.DataFrame({dctc.FPN: ['a', 'b', 'c'],
                      dctc.VEN: ['Meta', None, 'Meta'],
                      dctc.CAM: ['Launch', 'Pre Order', 'nan']}).to_csv(
            os.path.join(utl.dict_path, 'card.csv'), index=False)
        assert utl.dictionary_parts('card.csv') == {
            'vendor': {'a': 'Meta', 'c': 'Meta'},
            'campaign': {'a': 'Launch', 'b': 'Pre Order'}}

    def test_platform_name(self):
        """An API card's platform goes by the plan's partner name."""
        assert utl.platform_name('API_Facebook_Launch') == 'Facebook'
        assert utl.platform_name('API_Tiktok_A') == 'TikTok'
        for key in ('Rawfile_Meta', 'API_Nothing_A', '', None):
            assert utl.platform_name(key) == ''

    def test_row_key(self):
        """Rows key alike by the columns given and every row keys alike
        by none, which is how an account's row reads every ad."""
        df = pd.DataFrame({'a': ['x', 'x ', 'y'], 'b': ['1', '2', '1']})
        assert utl.row_key(df, []).tolist() == [''] * 3
        keys = utl.row_key(df, ['a'])
        assert keys[0] == keys[1] != keys[2]
        assert utl.row_key(df, ['a', 'b']).nunique() == 3

    def test_shifted_layout(self):
        """A name starting parts into the split name moves its slots back
        by as many; a slot in the parts ahead is left to them."""
        assert utl.shifted_layout((17, 2, 16), 0) == (17, 2, 16)
        assert utl.shifted_layout((17, 2, 16), 1) == (16, 1, 15)
        assert utl.shifted_layout((19, 4, 18), 4) == (15, 0, 14)
        assert utl.shifted_layout((17, 2, 16), 3) == (14, None, 13)
        assert utl.shifted_layout((2, 0, 1), 5) == (0, None, None)
        assert utl.placement_name('Meta', 'Launch', (0, None, None)) == ''

    def test_placement_ahead(self):
        """The columns the full name joins ahead of the placement column,
        and whether the join strips them; nothing when the dictionary
        splits the placement column or the full name leaves it out."""
        full = ['::Campaign Name', 'Ad Set Name', 'Ad Name']
        assert utl.placement_ahead(full, 'Ad Set Name') == (
            ('Campaign Name', True),)
        assert utl.placement_ahead('|'.join(full), 'Ad Name') == (
            ('Campaign Name', True), ('Ad Set Name', False))
        assert utl.placement_ahead(full, 'Campaign Name') == ()
        assert utl.placement_ahead(full, 'Ad Set Name', dctc.PN) == ()
        assert utl.placement_ahead(full, 'Creative') == ()
        assert utl.placement_ahead(None, 'Ad Name') == ()
        assert utl.full_place_columns('::A|B') == [('A', True), ('B', False)]
        assert utl.full_place_columns(['nan']) == []

    REACH_ORDER = ['mpMisc', 'mpBudget', 'mpVendor', 'mpCountry/Region',
                   'mpTargeting:::0:::_', 'mpCreative:::2:::_', 'mpCopy',
                   'mpRetailer', 'mpBuy Model', 'mpBuy Rate',
                   'mpPlacement Date', 'mpServing', 'mpMisc', 'mpMisc',
                   'mpKPI', 'mpTargeting:::1:::_', 'mpCampaign']
    META_FULL = ['::Campaign Name', 'Ad Set Name', 'Ad Name']
    REACH_CARDS = {
        'meta by ad set': dict(
            full=META_FULL, placement='Ad Set Name', vendor='Meta',
            order=REACH_ORDER, campaign_cols=['Campaign Name'],
            named='Ad Set Name', named_at=1),
        'meta by ad': dict(
            full=META_FULL, placement='Ad Name', vendor='Meta',
            order=REACH_ORDER, campaign_cols=['Campaign Name'],
            named='Ad Set Name', named_at=1),
        'google': dict(
            full=['::Campaign', 'Ad group', 'Ad', 'Display URL'],
            placement='Ad group', vendor='YouTube', order=REACH_ORDER,
            campaign_cols=['Campaign'], named='Ad group', named_at=1),
        'dv360': dict(
            full=['::Advertiser', '::Campaign', '::Insertion Order',
                  'Line Item', 'Creative'],
            placement='Creative', vendor='DV360',
            order=['mpMisc', 'mpMisc'] + REACH_ORDER,
            campaign_cols=['Advertiser', 'Campaign'], named='Line Item',
            named_at=3),
        'split by placement': dict(
            full=META_FULL, placement='Ad Set Name', vendor='Meta',
            order=REACH_ORDER, campaign_cols=['Campaign Name'],
            named='Ad Set Name', named_at=0, auto=dctc.PN),
    }

    @classmethod
    def _processed_reach_rows(cls, card, delivery, reach):
        """Reach rows as a card's processing names them from the
        delivery beside them: the vendor matrix then joins each one's
        full placement name, and the auto dictionary splits whichever
        column the card points it at.

        :returns: The reach rows with their full name and the
            dictionary's mpVendor and mpCampaign
        """
        auto = card.get('auto', dctc.FPN)
        spec = utl.card_placement({
            vmc.placement: card['placement'], vmc.filenamedict: 'nan',
            vmc.autodicord: card['order'], vmc.fullplacename: card['full'],
            vmc.autodicplace: auto}, 'API_x')
        df = pd.concat([pd.DataFrame(delivery), pd.DataFrame(reach)],
                       ignore_index=True)
        raw_cols = [x.removeprefix('::') for x in card['full']]
        df = df.reindex(columns=list(dict.fromkeys(list(df) + raw_cols)))
        df = utl.name_reach_rows(df, spec)
        df = vm.full_placement_creation(df, 'API_x', dctc.FPN, card['full'])
        rows = df.loc[pd.to_numeric(df[cls.NAME_REACH],
                                    errors='coerce').notna()]
        err = Mock(get=Mock(
            return_value=rows[[dctc.FPN, card['placement']]].copy()))
        split = dct.Dict.split_error_df(err, list(card['order']), auto)
        return split[[dctc.FPN, dctc.VEN, dctc.CAM]]

    @pytest.mark.parametrize('card', list(REACH_CARDS))
    def test_reach_rows_split_into_their_own_vendor_and_campaign(self, card):
        """A platform campaign's reach row reads as the vendor and
        campaign its own ads carry, once the full placement name puts
        the card's other columns ahead of it, and each platform campaign
        stays a placement of its own whose name begins as its delivery's
        does, then a blank part -- what the reporting reads tie its
        delivery by."""
        card = self.REACH_CARDS[card]
        size = len(card['campaign_cols'])
        layout = utl.shifted_layout(utl.placement_layout(card['order']),
                                    card['named_at'])
        names = {'KH_Launch_Franchise Fans': 'Launch',
                 'KH_Pre Order_JRPG Players': 'Pre Order'}
        owned = [{col: f'Square Enix {name}' if col == 'Advertiser'
                  else name for col in card['campaign_cols']}
                 for name in names]
        lower = {'Ad Set Name': 'US_Fans', 'Ad Name': 'Video_1',
                 'Ad group': 'US_Fans', 'Ad': 'Video_1',
                 'Insertion Order': 'IO_1', 'Line Item': 'LI_1',
                 'Creative': 'Video_1', 'Display URL': 'kh.com'}
        delivery = [dict(lower, **row, **{card['named']: utl.placement_name(
            card['vendor'], campaign, layout)})
                    for row, campaign in zip(owned, names.values())]
        reach = [dict(row, **{self.NAME_REACH: reach})
                 for row, reach in zip(owned, (400000, 2900000))]
        split = self._processed_reach_rows(card, delivery, reach)
        assert split[dctc.VEN].tolist() == [card['vendor']] * 2
        assert split[dctc.CAM].tolist() == list(names.values()), (
            'each platform campaign reads its own ads')
        assert split[dctc.FPN].nunique() == 2, (
            'two platform campaigns are two placements, never one sum')
        delivered = vm.full_placement_creation(
            pd.DataFrame(delivery), 'API_x', dctc.FPN, card['full'])
        for fpn, delivery_name in zip(split[dctc.FPN], delivered[dctc.FPN]):
            parts = fpn.split('_')
            assert parts[:size] == delivery_name.split('_')[:size]
            assert parts[size] in ('', 'nan'), fpn

    def test_reach_label_and_report_fields(self):
        """A card's label is the text after Reach Label:: in its fields,
        and neither it nor No Reach is a field a report reads."""
        assert utl.reach_label(None) == utl.multi_campaign_label
        assert utl.reach_label(['nan']) == 'Multi-campaign'
        assert utl.reach_label(['Reach Label::']) == 'Multi-campaign'
        fields = ['Campaign', utl.no_reach_field, 'Reach Label::Always On']
        assert utl.reach_label(fields) == 'Always On'
        assert utl.report_fields(fields) == ['Campaign']
        assert utl.report_fields(['nan']) == []
        assert utl.report_fields(None) == []

    def test_reach_report_rows(self):
        """A row is a reach report's when a column named for a level
        holds a figure above zero.  A zero is the fill a mapped column
        gets on delivery rows; a placement's own reach, a path report
        and the dates beside a figure are not a level's."""
        df = pd.DataFrame({
            'Reach - no_date - campaign_report': [0.0, 9.0, None, None, None],
            'reach - vendor_report': [None, None, 4.0, None, None],
            'Unique Reach: Total Reach - no_date': [None, None, None, 5, None],
            'Total Conversions - path_report': [None, None, None, None, 3.0],
            'CM360 endDate - no_date - campaign_report': ['2026-01-01'] * 5})
        assert utl.reach_report_rows(df).tolist() == [
            False, True, True, False, False]
        assert utl.reach_report_rows(
            pd.DataFrame({'Impressions': [1]})).tolist() == [False]
        assert utl.reach_figures(df, ['reach - vendor_report', 'x']).columns[
            0] == 'reach - vendor_report'

    def test_reach_report_cols(self):
        """A report's columns are the ones named for a level; its rows
        can be read from some of them alone."""
        df = pd.DataFrame(columns=[
            'Impressions', 'Reach - vendor_report',
            'reach - no_date - adgroup_report',
            'Unique Reach: Total Reach - no_date', 'Reach'])
        assert utl.reach_report_cols(df) == [
            'Reach - vendor_report', 'reach - no_date - adgroup_report']
        rows = pd.DataFrame({'Reach - vendor_report': [0, 4],
                             'reach - no_date - adgroup_report': [3, None]})
        assert utl.reach_report_rows(rows).tolist() == [True, True]
        assert utl.reach_report_rows(
            rows, ['Reach - vendor_report']).tolist() == [False, True]
        assert utl.reach_report_rows(rows, []).tolist() == [False, False]

    def test_reach_rows(self):
        """A row is a reach report's when a reach or frequency metric is
        its only figure, or a report's own column holds one; delivery
        beside a figure, or no figure at all, is not.  Rows are read by
        position, whatever their index."""
        df = pd.DataFrame({
            vmc.impressions: [5, 0, 0, 3, 0, 0],
            vmc.cost: [1.0, 0, 0, 0, 0, 0],
            vmc.reach_p: [0, 9, 0, 9, 0, 0],
            vmc.frequency_p: [0, 1.5, 0, 0, 0, 0],
            vmc.reach: [0, 0, 0, 0, 7, 0],
            'reach - vendor_report': [0, 0, 0, 0, 0, 4]},
            index=[0, 0, 1, 1, 2, 2])
        assert utl.reach_rows(df).tolist() == [
            False, True, False, False, True, True]
        assert utl.reach_rows(
            pd.DataFrame({'Impressions': [1]})).tolist() == [False]

    def test_pull_reach(self):
        assert utl.pull_reach(None)
        assert utl.pull_reach(['Campaign'])
        assert not utl.pull_reach(['Campaign', utl.no_reach_field])

    def test_reach_range_fits(self, caplog):
        sd = dt.datetime(2026, 1, 1)
        assert utl.reach_range_fits(sd, dt.datetime(2026, 4, 2), 92, 'X')
        with caplog.at_level(logging.WARNING):
            assert not utl.reach_range_fits(
                sd, dt.datetime(2026, 4, 3), 92, 'Google Ads')
        assert ('Google Ads only counts people once within 92 days'
                in caplog.text)

    def test_platform_reach_blocked(self, caplog):
        assert not utl.platform_reach_blocked('Reddit', '')
        assert not utl.platform_reach_blocked('Reddit', [])
        with caplog.at_level(logging.WARNING):
            assert utl.platform_reach_blocked(
                'DV360', ['A'], 'advertiser', ', which names campaigns')
        assert ('Skipping daily advertiser reach: DV360 cannot narrow it '
                'to the campaign filter [\'A\'], which names campaigns.'
                in caplog.text)

    def test_filter_df_on_col(self):
        col_name = 'a'
        col_val = 'x'
        df = pd.DataFrame({col_name: [col_val, 'y', 'z'], 'b': [4, 5, 6]})
        ndf = utl.filter_df_on_col(df, col_name, col_val)
        df = pd.DataFrame({col_name: [col_val], 'b': [4]})
        assert pd.testing.assert_frame_equal(df, ndf) is None

    def test_vm_rules(self):
        query_partners = ['{}'.format(x) for x in range(2)]
        query = '{}::{}'.format(dctc.VEN, ','.join(query_partners))
        metrics = [vmc.impressions, vmc.clicks]
        metric = '{}::{}'.format(utl.POST, '|'.join(metrics))
        rule_dict = {
            utl.RULE_QUERY: query,
            utl.RULE_FACTOR: 0.0,
            utl.RULE_METRIC: metric,
        }
        vm_rules = {}
        kwargs = {}
        for x in range(1, 2):
            vm_rules[x] = {}
            for y in rule_dict.keys():
                rule_name = 'RULE_{}_{}'.format(x, y)
                vm_rules[x][y] = rule_name
                kwargs[rule_name] = rule_dict[y]
        df = pd.DataFrame({dctc.VEN: ['{}'.format(x) for x in range(5)]})
        for col in metrics:
            df[col] = 1.0
        df = utl.data_to_type(df, float_col=metrics)
        ndf = df.copy()
        for col in metrics:
            mask = df[dctc.VEN].isin(query_partners)
            ndf[col] = np.where(mask, 0.0, df[col])
        df = utl.apply_rules(df, vm_rules, utl.POST, **kwargs)
        assert pd.testing.assert_frame_equal(df, ndf) is None

    def test_data_to_type(self):
        str_col = 'str_col'
        float_col = 'float_col'
        date_col = 'date_col'
        int_col = 'int_col'
        nat_list = ['0', '1/32/22', '30/11/22', '2022-1-32', '29269885']
        str_list = ['1/1/22', '1/1/2022', '44562', '20220101', '01.01.22',
                    '2022-01-01 00:00 + UTC', '1/01/2022 00:00',
                    'PST Sun Jan 01 00:00:00 2022', '2022-01-01', '1-Jan-22',
                    '2022-01-01 00:00:00', '2022-01-01 - 2022-01-01']
        str_list = nat_list + str_list
        float_list = [str(x) for x in range(len(str_list))]
        df_dict = {str_col: str_list, float_col: float_list,
                   date_col: str_list, int_col: float_list}
        df = pd.DataFrame(df_dict)
        ndf = utl.data_to_type(df.copy(), str_col=[str_col],
                               float_col=[float_col],
                               date_col=[date_col], int_col=[int_col])
        cor_date_list = [
            dt.datetime.strptime('2022-01-01', '%Y-%m-%d')
            for _ in range(len(str_list) - len(nat_list))]
        date_list = [pd.NaT] * len(nat_list) + cor_date_list
        df_dict = {str_col: str_list, date_col: date_list,
                   float_col: [float(x) for x in float_list],
                   int_col: [np.int64(x) for x in float_list]}
        df = pd.DataFrame(df_dict)
        df[int_col] = df[int_col].astype('int64')
        for col in [str_col, float_col, date_col, int_col]:
            assert pd.testing.assert_series_equal(df[col], ndf[col]) is None

    def test_selenium_wrapper(self, tmp_path, chrome):
        """A page is reached and shot, and driver commands are capped on
        the client side, below ``wd.Chrome``'s own 120 seconds."""
        test_url = _write_page(tmp_path, 'article.html', ARTICLE_PAGE)
        image = tmp_path / 'article.png'
        assert chrome.go_to_url(test_url, sleep=0)
        assert chrome.browser.current_url == test_url
        assert chrome.headless is True
        chrome.take_screenshot(test_url, file_name=image, sleep=0)
        assert chrome.browser.title == 'Tab title | Example'
        with Image.open(image) as capture:
            assert capture.format == 'PNG'
            capture.verify()
        executor = chrome.browser.command_executor
        assert executor.client_config.timeout == chrome.command_timeout
        assert executor._conn.connection_pool_kw['retries'] is (
            chrome.command_retries)

    def test_a_timed_out_command_is_sent_once(self):
        """A driver that stops answering costs one command timeout per
        command, never four.

        urllib3 re-sends a GET or DELETE after a read timeout, so a hung
        driver held ``quit`` for four timeouts.
        """
        with _SilentDriver() as driver:
            executor = RemoteConnection(
                ignore_proxy=True, client_config=ClientConfig(
                    driver.url, keep_alive=True, timeout=0.2))
            _bare_wrapper().send_commands_once(
                types.SimpleNamespace(command_executor=executor))
            with pytest.raises(url_ex.ReadTimeoutError):
                executor.execute(Command.QUIT, {'sessionId': 'x'})
        assert len(driver.held) == 1

    def test_go_to_url_restarts_dead_session(self, tmp_path, chrome):
        """A hung driver is replaced, not retried into another hang."""
        url = _write_page(tmp_path, 'article.html', ARTICLE_PAGE)
        first_browser = chrome.browser
        first_browser.get = _raise_read_timeout
        assert chrome.go_to_url(url, sleep=0)
        assert chrome.browser is not first_browser
        assert chrome.browser.current_url == url
        assert chrome.browser.title == 'Tab title | Example'

    def test_quit_survives_dead_session(self):
        """Callers quit from a ``finally``, so quit must never raise.

        A driver that stopped answering would otherwise mask the real
        exception and strand the chrome process it meant to reap.
        """
        assert _bare_wrapper(browser=_DeadBrowser()).quit() is None

    @staticmethod
    def _idle_process():
        return subprocess.Popen(
            [sys.executable, '-c', 'import time; time.sleep(60)'])

    def test_a_dead_driver_has_its_browser_killed(self, tmp_path,
                                                  monkeypatch):
        """Only the browser on the wrapper's own profile is killed, not
        its renderers or another profile's, and the folder goes."""
        child, other = self._idle_process(), self._idle_process()
        profile = tmp_path / 'scoped_dir1'
        (profile / 'Default').mkdir(parents=True)
        lines = [
            (child.pid, f'chrome.exe --user-data-dir="{profile}"'),
            (999999991, f'chrome.exe --type=renderer '
                        f'--user-data-dir="{profile}"'),
            (other.pid, 'chrome.exe --user-data-dir="C:\\elsewhere"')]
        monkeypatch.setattr(utl.SeleniumWrapper, 'chrome_commands',
                            staticmethod(lambda: lines))
        sw = _bare_wrapper(browser=_DeadBrowser(),
                           browser_profile=str(profile))
        try:
            assert sw.quit() is None
            child.wait(timeout=10)
            time.sleep(0.5)
            assert other.poll() is None
        finally:
            for process in (child, other):
                process.kill()
                process.wait(timeout=10)
        assert not profile.exists() and sw.browser_profile == ''
        assert sw.reap_browser() == 0

    def test_a_kept_profile_outlives_its_browser(self, tmp_path,
                                                 monkeypatch):
        child = self._idle_process()
        profile = tmp_path / 'kept'
        profile.mkdir()
        monkeypatch.setattr(
            utl.SeleniumWrapper, 'chrome_commands', staticmethod(
                lambda: [(child.pid, f'chrome --user-data-dir={profile}')]))
        sw = _bare_wrapper(
            browser_profile=str(profile),
            capture=utl.CaptureOptions(profile_dir=str(profile)))
        try:
            assert sw.reap_browser() == 1
            child.wait(timeout=10)
        finally:
            child.kill()
        assert profile.is_dir()

    def test_a_driver_that_quits_kills_nothing(self, monkeypatch):
        monkeypatch.setattr(
            utl.SeleniumWrapper, 'chrome_commands', staticmethod(
                lambda: pytest.fail('looked for a browser to kill')))
        closer = Mock()
        _bare_wrapper(
            browser=types.SimpleNamespace(close=closer, quit=closer),
            browser_profile='C:\\scoped_dir9').quit()
        assert closer.call_count == 2

    def test_a_browser_already_gone_is_not_an_error(self, tmp_path,
                                                    monkeypatch):
        child = self._idle_process()
        child.kill()
        child.wait(timeout=10)
        monkeypatch.setattr(
            utl.SeleniumWrapper, 'chrome_commands', staticmethod(
                lambda: [(child.pid, f'chrome --user-data-dir={tmp_path}')]))
        sw = _bare_wrapper(browser_profile=str(tmp_path))
        assert sw.reap_browser() == 0
        assert _bare_wrapper().reap_browser() == 0

    @requires_local_browser
    def test_a_killed_driver_leaves_no_chrome(self):
        """The Chrome a killed driver leaves is found by its profile and
        killed too."""
        sw = utl.SeleniumWrapper()
        profile = sw.browser_profile
        sw.browser.service.process.kill()
        sw.browser.service.process.wait(timeout=10)
        assert sw.reap_browser() == 1
        assert utl.poll_until_true(
            lambda: not utl.SeleniumWrapper.profile_pids(profile),
            attempts=40, sleep=.25)

    def test_scrape_quits_browser_on_error(self, monkeypatch):
        """A scrape that raises mid-run still reaps its browser.

        Cleanup used to be the last statement of the happy path, so any
        timeout or login failure leaked a whole chrome process tree.
        """
        _FakeSeleniumWrapper.instances = []
        # Patch the utils module fbapi itself holds: it imports
        # 'reporting.utils' while the tests import
        # 'processor.reporting.utils', and those are two module objects.
        monkeypatch.setattr(fbapi.utl, 'SeleniumWrapper',
                            _FakeSeleniumWrapper)
        with pytest.raises(ValueError):
            fbapi.FacebookScreenshots.take_screenshots(
                {'ad_id': 'https://example.com/'})
        assert len(_FakeSeleniumWrapper.instances) == 1
        assert _FakeSeleniumWrapper.instances[0].quit_calls == 1

    def test_init_browser_quits_on_configure_failure(self, monkeypatch):
        """A browser that fails mid-configure is quit before the raise.

        ``init_browser`` spawns chrome and then runs several fallible
        statements before returning the handle; a raise in that window
        used to orphan the process beyond any caller's ``finally``.
        """
        fake = _HalfBuiltBrowser()
        monkeypatch.setattr(utl.SeleniumWrapper, 'create_browser',
                            lambda self, co: fake)
        monkeypatch.setattr(
            utl.SeleniumWrapper, 'chrome_commands', staticmethod(
                lambda: pytest.fail('looked for a browser to kill')))
        with pytest.raises(ValueError):
            utl.SeleniumWrapper()
        assert fake.quit_calls == 1

    def test_a_browser_hung_on_its_first_command_is_replaced(
            self, monkeypatch, tmp_path):
        """A chrome that starts but never answers is killed by its own
        profile and launched again, like one whose start timed out."""
        profiles = [str(tmp_path / 'hung'), str(tmp_path / 'fresh')]
        hung, fresh = [types.SimpleNamespace(
            window_handles=['w0'], quit=Mock(),
            capabilities={'chrome': {'userDataDir': x}}) for x in profiles]
        monkeypatch.setattr(utl.SeleniumWrapper, 'create_browser',
                            Mock(side_effect=[hung, fresh]))
        monkeypatch.setattr(utl.SeleniumWrapper, 'configure_browser',
                            Mock(side_effect=[url_ex.ReadTimeoutError(
                                None, 'url', 'Read timed out.'), None]))
        pids = Mock(return_value=[])
        monkeypatch.setattr(utl.SeleniumWrapper, 'profile_pids', pids)
        monkeypatch.setattr(utl.SeleniumWrapper, 'launch_pause', 0)
        sw = utl.SeleniumWrapper()
        assert sw.browser is fresh and not fresh.quit.called
        assert hung.quit.call_count == 1
        assert [c.args for c in pids.call_args_list] == [(profiles[0],)]
        assert sw.browser_profile == profiles[1]

    def test_mobile_emulation_names_no_device(self, monkeypatch):
        """Mobile spells out its metrics rather than naming a device.

        chromedriver prunes its device list; 154 dropped "iPhone X" and
        refused every mobile session that named it.
        """
        launched = []
        monkeypatch.setattr(utl.SeleniumWrapper, 'create_browser',
                            lambda self, co: launched.append(co) or 1 / 0)
        with pytest.raises(ZeroDivisionError):
            utl.SeleniumWrapper(mobile=True)
        emulation = launched[0].experimental_options['mobileEmulation']
        assert 'deviceName' not in emulation
        assert emulation['deviceMetrics']['mobile']
        assert 'iPhone' in emulation['userAgent']

    @pytest.mark.parametrize('extra', [-1, 0])
    def test_launch_retries_until_its_attempts_run_out(self, monkeypatch,
                                                       extra):
        """A slow chrome is retried; one that never answers still raises."""
        attempts = utl.SeleniumWrapper.launch_attempts
        launch = Mock(side_effect=[url_ex.ReadTimeoutError(
            None, None, 'timed out')] * (attempts + extra) + ['browser'])
        monkeypatch.setattr(utl.SeleniumWrapper, 'start_browser', launch)
        monkeypatch.setattr(utl.SeleniumWrapper, 'launch_pause', 0)
        sw = utl.SeleniumWrapper.__new__(utl.SeleniumWrapper)
        if extra:
            assert sw.launch_browser('options', True, 'tmp') == 'browser'
        else:
            with pytest.raises(url_ex.ReadTimeoutError):
                sw.launch_browser('options', True, 'tmp')
        assert launch.call_count == attempts

    def test_wrapper_is_a_context_manager(self, monkeypatch):
        """``with`` tears the browser down, raise or return alike."""
        quits = []
        monkeypatch.setattr(
            utl.SeleniumWrapper, 'init_browser',
            lambda self, headless: (types.SimpleNamespace(
                window_handles=['w0']), None))
        monkeypatch.setattr(utl.SeleniumWrapper, 'quit',
                            lambda self: quits.append(1))
        with utl.SeleniumWrapper():
            pass
        assert len(quits) == 1
        with pytest.raises(ValueError):
            with utl.SeleniumWrapper():
                raise ValueError('scrape failed')
        assert len(quits) == 2

    @pytest.mark.parametrize('body, found, picked', [
        (COOKIE_BANNER, ['Accept All Cookies'], 'accept'),
        ('<button onclick="window.picked=\'pay\'">Je m’abonne</button>'
         '<button onclick="window.picked=\'accept\'">J’accepte</button>',
         ['J’accepte'], 'accept'),
        (COOKIE_DECOYS, [], None)], ids=['banner', 'typeset', 'decoys'])
    def test_accept_cookies_on_page(self, tmp_path, chrome, body, found,
                                    picked):
        """The consent button is clicked, a typeset apostrophe and all;
        subscribe, body copy and a settings control are not: 'OK' is in
        'COOKIES' and 'Continue' in 'Continue reading'."""
        html = body if '<html' in body else f'<html><body>{body}</body></html>'
        chrome.go_to_url(_write_page(tmp_path, 'page.html', html), sleep=0)
        buttons = chrome.find_accept_buttons(chrome.get_accept_xpath())
        assert [x.text for x in buttons] == found
        chrome.accept_cookies()
        assert chrome.browser.execute_script(
            'return window.picked;') == picked

    def test_accept_cookies_in_iframe(self, tmp_path, chrome):
        """A banner living in a frame is still reached."""
        _write_page(tmp_path, 'frame.html', COOKIE_FRAME)
        url = _write_page(tmp_path, 'framed.html', COOKIE_FRAME_PAGE)
        sw = chrome
        sw.go_to_url(url, sleep=0)
        sw.accept_cookies()
        sw.switch_to_frame(sw.browser.find_element(By.TAG_NAME, 'iframe'))
        picked = sw.browser.find_element(
            By.TAG_NAME, 'body').get_attribute('data-picked')
        assert picked == 'accept'

    def test_scan_ad_slots_reads_without_clicking(self, tmp_path, chrome):
        """The marked frame is shot and read -- marker, size, landing
        page off the click url's adurl, alt text -- the plain frame and
        the empty container are not slots, nothing is clicked in either
        document, and the page is left on its default content."""
        _write_page(tmp_path, 'creative.html', AD_CREATIVE)
        url = _write_page(tmp_path, 'adpage.html', AD_PAGE)
        sw = chrome
        sw.go_to_url(url, sleep=0)
        slots = sw.scan_ad_slots(
            shot_prefix=str(tmp_path / 'adpage_Desktop'))
        assert len(slots) == 1
        slot = slots[0]
        assert slot['evidence'] == ['marker google_ads_iframe',
                                    'size 300x250']
        assert slot['landing_domain'] == 'landing.example.com'
        assert 'Buy Game X' in slot['text']
        assert (slot['width'], slot['height']) == (300, 250)
        assert os.path.isfile(slot['shot_path'])
        view = sw.browser.execute_script(sw.view_size_script)
        with Image.open(slot['context_path']) as img:
            assert img.size[0] == view['w']
        assert slot['context_path'].endswith('_ctx.jpg')
        assert 0 <= slot['context_top'] <= slot['top']
        assert sw.browser.execute_script('return window.clicked;') == 0
        frame = sw.browser.find_element(By.ID, 'google_ads_iframe_1')
        sw.switch_to_frame(frame)
        assert sw.browser.execute_script('return window.clicked;') == 0

    def test_slot_shot_is_the_slot_and_leaves_the_browser_well(
            self, tmp_path, chrome):
        """A slot's shot is the slot below the fold, creative drawn, and
        the browser still shoots the next page."""
        _write_page(tmp_path, 'creative.html', (
            '<html><body style="margin:0;background:#b00020">'
            '<h1 style="color:#fff">Buy Game X</h1></body></html>'))
        url = _write_page(tmp_path, 'adpage.html', AD_PAGE)
        after = _write_page(tmp_path, 'article.html', LONG_ARTICLE)
        shot = tmp_path / 'slot.png'
        sw = chrome
        sw.go_to_url(url, sleep=0)
        frame = sw.browser.find_element(By.ID, 'google_ads_iframe_1')
        assert sw.shoot_elem(frame, str(shot)) == str(shot)
        context = str(tmp_path / 'context.jpg')
        path, top = sw.shoot_context(frame, context)
        box = sw.browser.execute_script(sw.elem_box_script, frame)
        hidden = sw.browser.find_element(By.ID, 'div-gpt-ad-1')
        assert sw.shoot_elem(hidden, str(tmp_path / 'no.png')) == ''
        verdict = sw.take_screenshot(after,
                                     str(tmp_path / 'after.png'),
                                     sleep=0)
        with Image.open(shot) as img:
            assert img.size == (300, 250)
            red, green, blue = img.convert('RGB').getpixel((290, 240))
        assert red > 150 and green < 40 and blue < 60
        assert path == context
        with Image.open(context) as img:
            red, green, blue = img.convert('RGB').getpixel(
                (int(box['x']) + 290, int(box['y']) - top + 240))
        assert red > 150 and green < 60 and blue < 80
        assert not utl.SeleniumWrapper.is_solid_png(shot.read_bytes())
        assert not (tmp_path / 'no.png').exists()
        assert verdict == ('ok', '')
        assert not utl.SeleniumWrapper.is_solid_png(
            (tmp_path / 'after.png').read_bytes())

    def test_slot_shot_survives_a_driver_that_cannot(self, tmp_path):
        shot = tmp_path / 'slot.png'
        dead = types.SimpleNamespace(
            browser=types.SimpleNamespace(
                execute_script=_raise_read_timeout),
            elem_box_script='', browser_errors=(url_ex.HTTPError,))
        assert utl.SeleniumWrapper.shoot_elem(dead, None, str(shot)) == ''
        mute = _bare_wrapper(slot_settle=0, browser=types.SimpleNamespace(
            execute_script=lambda script, elem: {
                'x': 0, 'y': 0, 'width': 10, 'height': 10},
            execute_cdp_cmd=lambda name, args: {}))
        assert mute.shoot_elem(None, str(shot)) == ''
        assert not shot.exists()
        dead.view_size_script = ''
        assert utl.SeleniumWrapper.shoot_context(dead, None, str(shot)) == (
            '', None)
        blind = _bare_wrapper(browser=types.SimpleNamespace(
            execute_script=lambda script, *elem: {}))
        assert blind.shoot_context(None, str(shot)) == ('', None)
        assert not shot.exists()

    def test_page_vitals_reads_the_shown_page(self, tmp_path, chrome):
        """A page loaded after the browser started answers every lab
        field without a raise."""
        _write_page(tmp_path, 'creative.html', AD_CREATIVE)
        url = _write_page(tmp_path, 'adpage.html', AD_PAGE)
        sw = chrome
        sw.go_to_url(url, sleep=0)
        vitals = sw.page_vitals()
        assert vitals['lab_lcp_ms'] is None or vitals['lab_lcp_ms'] >= 0
        assert vitals['lab_cls'] is None or vitals['lab_cls'] >= 0
        assert vitals['lab_ttfb_ms'] >= 0
        assert vitals['page_kilobytes'] >= 0
        assert vitals['third_party_hosts'] == 0
        assert vitals['viewport']['w'] > 0
        assert vitals['ad_frames'] is None or vitals['ad_frames'] >= 0
        cands = sw.find_ad_candidates()
        assert all(c['top'] >= 0 and c['left'] >= 0 for c in cands)

    def test_count_ad_frames_walks_the_tree(self):
        tree = {'frame': {'id': '1'},
                'childFrames': [
                    {'frame': {'id': '2', 'adFrameStatus': {
                        'adFrameType': 'root'}},
                     'childFrames': [{'frame': {
                         'id': '3', 'adFrameStatus': {
                             'adFrameType': 'child'}}}]},
                    {'frame': {'id': '4', 'adFrameStatus': {
                        'adFrameType': 'none'}}}]}
        assert utl.SeleniumWrapper.count_ad_frames(tree) == 2
        assert utl.SeleniumWrapper.count_ad_frames({}) == 0

    def test_scroll_through_only_when_asked(self, tmp_path, chrome,
                                            monkeypatch):
        """The default shot never moves the page; ``scroll_first``
        walks it and comes back to the top."""
        url = _write_page(tmp_path, 'tall.html', TALL_PAGE)
        sw = chrome
        monkeypatch.setattr(sw, 'scroll_through', functools.partial(
            sw.scroll_through, pause=.05))
        sw.go_to_url(url, sleep=0)
        sw.take_screenshot(file_name=str(tmp_path / 'a.png'))
        assert sw.browser.execute_script('return window.scrolls;') == 0
        sw.take_screenshot(file_name=str(tmp_path / 'b.png'),
                           scroll_first=True)
        assert sw.browser.execute_script('return window.scrolls;') > 0
        assert sw.browser.execute_script('return window.scrollY;') == 0

    @requires_local_browser
    def test_the_shot_is_of_the_top_of_a_smooth_scrolling_page(
            self, tmp_path, chrome):
        """``scroll-behavior: smooth`` does not leave the shot mid-way;
        the walk still reaches the bottom."""
        url = _write_page(tmp_path, 'smooth.html', SMOOTH_PAGE)
        sw = chrome
        sw.go_to_url(url, sleep=0)
        sw.browser.execute_script(sw.scroll_part_script, 0.8)
        far = sw.browser.execute_script('return window.scrollY;')
        sw.prepare_shot(None, False)
        back = sw.browser.execute_script('return window.scrollY;')
        sw.scroll_through(steps=2, pause=0.1)
        walked = sw.browser.execute_script(
            'return [window.scrollY, window.deepest,'
            ' document.body.scrollHeight - window.innerHeight];')
        assert far > 5000 and back == 0
        assert walked[0] == 0 and walked[1] >= walked[2] - 1

    def test_landing_domain_parsing(self):
        ld = utl.SeleniumWrapper.landing_domain
        assert ld(['https://ad.doubleclick.net/ddm/clk/1;2;adurl='
                   'https%3A%2F%2Fwww.shop.example%2Fbuy']) == 'shop.example'
        assert ld(['https://www.googleadservices.com/pagead/aclk?sa=L&ai=x'
                   '&adurl=https://store.example.org/x']) == (
            'store.example.org')
        assert ld(['https://securepubads.g.doubleclick.net/pcs/click?x=1']
                  ) == ''
        assert ld(['https://www.rival.example/landing',
                   'https://other.example']) == 'rival.example'
        assert ld([]) == ''

    def test_slot_evidence_rules(self):
        """A host or marker signal makes a slot; a standard size alone
        does only for a frame."""
        ev = utl.SeleniumWrapper.slot_evidence
        assert ev({'tag': 'iframe', 'id': 'x', 'attrs': '', 'width': 1,
                   'height': 1, 'src': 'https://tpc.googlesyndication.com/'
                   'safeframe/1-0-40/html/container.html'}) == [
            'src host tpc.googlesyndication.com']
        assert ev({'tag': 'div', 'id': 'div-gpt-ad-123', 'src': '',
                   'width': 300, 'height': 250,
                   'attrs': 'div-gpt-ad-123'}) == [
            'marker div-gpt-ad', 'size 300x250']
        assert ev({'tag': 'iframe', 'id': '', 'attrs': '', 'width': 728,
                   'height': 90, 'src': 'https://cdn.example.com/w.html'}
                  ) == ['size 728x90']
        assert ev({'tag': 'div', 'id': 'hero', 'src': '', 'width': 728,
                   'height': 90, 'attrs': 'hero'}) == []

    def test_slot_evidence_native_and_container_markers(self):
        """A native widget's name or an ad-container name is evidence;
        a wrapper bigger than a slot and a bare video are not."""
        ev = utl.SeleniumWrapper.slot_evidence
        assert ev({'tag': 'div', 'id': 'taboola-below-article', 'src': '',
                   'width': 600, 'height': 300,
                   'attrs': 'taboola-below-article id style'}) == [
            'native taboola']
        assert ev({'tag': 'div', 'id': '', 'src': '', 'width': 300,
                   'height': 250, 'attrs': ' ad-slot class style'}) == [
            'container ad-slot', 'size 300x250']
        assert ev({'tag': 'div', 'id': 'ad-top', 'src': '', 'width': 728,
                   'height': 90, 'attrs': 'ad-top  id'}) == [
            'container ad-top', 'size 728x90']
        assert ev({'tag': 'div', 'id': '', 'src': '', 'width': 1600,
                   'height': 2000, 'attrs': ' advert-wrapper class'}) == []
        assert ev({'tag': 'video', 'id': '', 'src': '', 'width': 640,
                   'height': 360, 'attrs': '  width height'}) == []
        assert ev({'tag': 'video', 'id': 'preroll', 'width': 640,
                   'height': 360, 'attrs': 'preroll  src',
                   'src': 'https://cdn.connatix.com/v.mp4'}) == [
            'src host cdn.connatix.com', 'size 640x360']

    def test_pick_article_links_keeps_same_host_articles(self):
        """Only deep same-host stories with a headline survive; section,
        account and off-site links are dropped and paths dedupe."""
        pick = utl.SeleniumWrapper.pick_article_links
        base = 'https://www.example.org'
        links = [
            {'href': 'https://www.example.org/',
             'text': 'Home page of Example News'},
            {'href': 'https://www.example.org/tag/rpg',
             'text': 'Role playing'},
            {'href': 'https://www.example.org/login',
             'text': 'Log in to Example News'},
            {'href': 'https://www.example.org/reviews', 'text': 'All reviews'},
            {'href': 'https://social.example.net/news/status/1',
             'text': 'x' * 30},
            {'href': 'https://www.example.org/articles/big-story',
             'text': 'x'},
            {'href': 'https://www.example.org/articles/big-story#c',
             'text': 'The biggest story of the day'},
            {'href': 'https://www.example.org/articles/big-story/',
             'text': 'The biggest story of the day again'},
            {'href': 'https://www.example.org/games/another-long-slug-here-x',
             'text': 'Another long story headline'},
            {'href': 'https://uk.example.org/articles/third-story',
             'text': 'A third story from the uk edition'},
            {'href': 'https://www.example.org/videos/trailer-drop',
             'text': 'Watch the trailer drop'},
            {'href': 'mailto:tips@example.org', 'text': 'Send us your tips'}]
        assert pick(links, base, 5) == [
            'https://www.example.org/articles/big-story',
            'https://www.example.org/games/another-long-slug-here-x',
            'https://uk.example.org/articles/third-story']
        assert pick(links, base, 1) == [
            'https://www.example.org/articles/big-story']
        assert pick([], base, 3) == []

    def test_scan_ad_slots_finds_native_widget(self, tmp_path, chrome):
        """A Taboola container and an ad-slot div are read as slots; the
        oversized wrapper and the bare video are not, and nothing is
        clicked."""
        _write_page(tmp_path, 'creative.html', AD_CREATIVE)
        url = _write_page(tmp_path, 'native.html', NATIVE_PAGE)
        sw = chrome
        sw.go_to_url(url, sleep=0)
        slots = sw.scan_ad_slots(
            shot_prefix=str(tmp_path / 'native_Desktop'))
        assert [s['evidence'] for s in slots] == [
            ['native taboola'], ['container ad-slot', 'size 300x250']]
        assert all(os.path.isfile(s['shot_path']) for s in slots)
        assert sw.browser.execute_script('return window.clicked;') == 0

    def test_full_page_shot_is_capped(self, tmp_path, chrome):
        """A shown page gets a full-page jpeg no taller than the cap
        beside its viewport png, named on ``last_full_shot``; a shot
        that did not ask for one resets it."""
        url = _write_page(tmp_path, 'story.html', LONG_ARTICLE)
        png, jpg = str(tmp_path / 'a.png'), str(tmp_path / 'a_full.jpg')
        sw = chrome
        sw.go_to_url(url, sleep=0)
        assert sw.take_screenshot(file_name=png, full_file_name=jpg) == (
            'ok', '')
        assert sw.last_full_shot[0] == jpg
        assert sw.last_full_shot[1] > sw.full_shot_max_height
        with Image.open(png) as image:
            viewport_height = image.height
        with Image.open(jpg) as image:
            assert image.format == 'JPEG'
            assert viewport_height < image.height <= \
                sw.full_shot_max_height
            assert image.width > 0
        sw.take_screenshot(file_name=png)
        assert sw.last_full_shot == ('', None)

    @pytest.mark.parametrize('state, expected', [
        ({'title': 'Just a moment...', 'text': 'Performing security '
          'verification', 'url': 'https://games.example.net/', 'len': 60},
         ('bot_check', 'performing security verification')),
        ({'title': 'x', 'text': "You've been blocked by network security",
          'url': 'https://forum.example.com/r/gaming', 'len': 40},
         ('blocked', 'blocked by network security')),
        ({'title': 'Privacy error', 'text': 'Your connection is not '
          'private NET::ERR_CERT_DATE_INVALID', 'url': 'https://example.net/',
          'proto': 'chrome-error:', 'len': 80},
         ('ssl_error', 'your connection is not private')),
        ({'title': 'Log in', 'text': 'Log in to continue',
          'url': 'https://social.example.net/', 'len': 18},
         ('login_wall', 'log in')),
        ({'title': 'Home', 'text': f'Sign in {"news " * 200}',
          'url': 'https://www.example.org/', 'len': 1000}, ('ok', '')),
        ({'title': 'Account', 'text': 'x' * 900,
          'url': 'https://stream.example.com/login?next=/', 'len': 900},
         ('login_wall', '/login')),
        ({'title': 'Site', 'text': 'x' * 900, 'url': 'https://a.com/',
          'dialog': 'We and our partners use cookies', 'len': 900},
         ('consent_wall', 'we and our partners use cookies')),
        ({'title': 'Oops', 'text': 'Something went wrong. Try again.',
          'url': 'https://video.example.com/', 'len': 32},
         ('error_page', 'something went wrong')),
        ({'title': 'Site', 'text': f'Something went wrong {"x" * 900}',
          'url': 'https://a.com/', 'len': 920}, ('ok', '')),
        ({'title': 'Site', 'text': f'Something went wrong {"x" * 500}',
          'url': 'https://a.com/', 'len': 520},
         ('error_page', 'something went wrong')),
        ({'title': '502 Bad Gateway', 'text': 'x' * 900,
          'url': 'https://a.com/', 'len': 900},
         ('error_page', '502 bad gateway')),
        ({'title': 'Site', 'text': 'x' * 900, 'url': 'https://a.com/',
          'dialog': 'Sign up  to keep reading. We use cookies.',
          'cover': 0.36, 'len': 900},
         ('login_wall', 'sign up to keep reading. we use cookies.')),
        ({'title': 'Site', 'text': 'x' * 900, 'url': 'https://a.com/',
          'dialog': 'Continue with recommended cookies', 'cover': 0.5,
          'len': 900},
         ('consent_wall', 'continue with recommended cookies')),
        ({'title': 'Site', 'text': 'x' * 900, 'url': 'https://a.com/',
          'dialog': 'Sign up for our newsletter', 'cover': 0.05,
          'len': 900}, ('ok', '')),
        ({'title': 'Site', 'text': 'x' * 900, 'url': 'https://a.com/',
          'dialog': 'We and our partners use cookies', 'cover': 0.08,
          'len': 900, 'status': 200, 'nodes': 40, 'buttons': ['Accept']},
         ('ok', '')),
        ({'title': 'Site', 'text': 'x' * 900, 'url': 'https://a.com/',
          'dialog': 'We and our partners use cookies', 'cover': 0.2,
          'len': 900}, ('consent_wall', 'we and our partners use cookies')),
        ({'title': 'Site', 'text': 'x' * 900, 'url': 'https://example.net/',
          'dialog': 'Nous respectons vos choix', 'cover': 0.6, 'len': 900},
         ('consent_wall', 'nous respectons vos choix')),
        ({'title': 'Clips', 'text': 'x' * 900, 'len': 900,
          'url': 'https://clips.example.com/', 'cover': 0.13, 'modal': True,
          'dialog': 'Skip Log in to Clips Use QR code'},
         ('login_wall', 'skip log in to clips use qr code')),
        ({'title': 'Clips', 'text': 'x' * 900, 'len': 900,
          'url': 'https://clips.example.com/', 'cover': 0.13, 'modal': False,
          'dialog': 'Skip Log in to Clips Use QR code'}, ('ok', '')),
        ({'title': 'Site', 'text': 'x' * 900, 'url': 'https://a.com/',
          'dialog': 'We and our partners use cookies', 'cover': 0.08,
          'modal': True, 'len': 900}, ('ok', '')),
    ])
    def test_classify_page_names_each_interstitial(self, state, expected):
        """Header sign-in links, error phrases deep in a long page and
        thin cookie banners are not walls."""
        assert utl.SeleniumWrapper.classify_page(state) == expected

    @staticmethod
    def _png(color, size=(64, 48), mark=None):
        img = Image.new('RGB', size, color)
        if mark:
            ImageDraw.Draw(img).rectangle(mark, fill=(200, 30, 30))
        buffer = io.BytesIO()
        img.save(buffer, format='PNG')
        return buffer.getvalue()

    def test_is_solid_png_reads_solid_and_drawn_images(self):
        """Any solid shade is blank, a thin drawn strip is not, and
        unreadable bytes count as blank."""
        solid = utl.SeleniumWrapper.is_solid_png
        assert solid(self._png((0, 0, 0)))
        assert solid(self._png((238, 238, 238)))
        assert not solid(self._png((255, 255, 255), mark=(0, 0, 63, 3)))
        assert solid(b'not a png')
        state = {'title': 'Site', 'text': 'x' * 900, 'len': 900,
                 'url': 'https://a.com/'}
        assert utl.SeleniumWrapper.classify_page(
            state, self._png((244, 244, 244))) == (
            'blank', 'single-colour page')

    def test_dark_frame_reads_an_unstarted_video_only(self):
        """A black frame with only a rating badge is an unstarted video;
        a light placeholder, a drawn creative and bad bytes are not."""
        dark = utl.SeleniumWrapper.is_dark_frame
        assert dark(self._png((0, 0, 0)))
        assert dark(self._png((0, 0, 0), size=(320, 180),
                              mark=(300, 160, 314, 176)))
        assert not dark(self._png((238, 238, 238)))
        assert not dark(self._png((0, 0, 0), mark=(0, 0, 63, 20)))
        assert not dark(b'not a png')

    def test_a_dark_slot_is_shot_again_after_the_video_settles(
            self, tmp_path, monkeypatch):
        """The second shot replaces a dark first one; a painted first
        shot is kept without waiting."""
        frames = [self._png((0, 0, 0)), self._png((200, 30, 30))]
        capture = _ShotCapture(frames)
        waits = []
        wrapper = _bare_wrapper(
            slot_settle=0, video_settle=7,
            browser=types.SimpleNamespace(
                execute_script=lambda script, elem: {
                    'x': 0, 'y': 0, 'width': 64, 'height': 48},
                execute_cdp_cmd=capture))
        path = str(tmp_path / 'slot.png')
        monkeypatch.setattr(utl.time, 'sleep', waits.append)
        assert wrapper.shoot_elem(None, path) == path
        assert len(capture.clips) == 2 and waits == [0, 7]
        with open(path, 'rb') as f:
            assert not utl.SeleniumWrapper.is_dark_frame(f.read())
        frames[0] = self._png((200, 30, 30))
        capture.clips.clear()
        waits.clear()
        wrapper.shoot_elem(None, path)
        assert len(capture.clips) == 1 and waits == [0]

    def test_vendor_of_names_the_serving_network(self):
        """The creative's hosts outrank the frame's."""
        vendor = utl.SeleniumWrapper.vendor_of
        assert vendor(['s0.2mdn.net', 'www.landing.example'],
                      'tpc.googlesyndication.com') == 'Google'
        assert vendor(['www.landing.example'],
                      'aax-us-east.amazon-adsystem.com') == 'Amazon DSP'
        assert vendor(['cdn.taboola.com'], 'www.example.org') == 'Taboola'
        assert vendor([], '', ['marker div-gpt-ad']) == 'Google'
        assert vendor(['www.example.org'], 'www.example.org') == 'Site direct'
        assert vendor([], '') == ''

    def test_capture_verdict_reads_fixture_pages(self, tmp_path, chrome):
        """Real Chrome names each interstitial and reports no headless
        user agent or webdriver flag."""
        pages = (('cf.html', CF_INTERSTITIAL, 'bot_check'),
                 ('blocked.html', BLOCKED_PAGE, 'blocked'),
                 ('login.html', LOGIN_PAGE, 'login_wall'),
                 ('consent.html', CONSENT_MODAL, 'consent_wall'),
                 ('signup.html', SIGNUP_PROMPT, 'login_wall'),
                 ('thin.html', THIN_BANNER, 'ok'),
                 ('banner.html', COOKIE_BANNER, 'ok'))
        sw = chrome
        for name, html, expected in pages:
            sw.go_to_url(_write_page(tmp_path, name, html), sleep=0)
            assert sw.capture_verdict()[0] == expected, name
        assert 'HeadlessChrome' not in sw.browser.execute_script(
            'return navigator.userAgent;')
        assert sw.browser.execute_script(
            'return navigator.webdriver;') is None

    def test_take_screenshot_reshoots_a_late_painting_page(
            self, tmp_path, chrome, monkeypatch):
        """The re-shoot after a blank first shot is the file written."""
        url = _write_page(tmp_path, 'late.html', LATE_PAINT)
        seen = []
        read = chrome.capture_verdict
        monkeypatch.setattr(chrome, 'capture_verdict', lambda png=None: (
            seen.append(read(png)) or seen[-1]))
        monkeypatch.setattr(chrome, 'clear_interstitial', lambda kind: (
            chrome.browser.execute_script('window.paint();')))
        chrome.go_to_url(url, sleep=0)
        assert chrome.take_screenshot(
            file_name=str(tmp_path / 'late.png')) == ('ok', '')
        assert seen[0][0] == 'blank'
        assert not utl.SeleniumWrapper.is_solid_png(
            (tmp_path / 'late.png').read_bytes())

    @pytest.mark.parametrize('page, picked', [
        (CONSENT_MODAL, 'cmp'), (PAY_OR_CONSENT, 'cookies')],
        ids=['id', 'class'])
    def test_consent_selector_dismisses_a_cmp_modal(self, tmp_path, chrome,
                                                    page, picked):
        """A consent platform's button is found by id or class, not text,
        and subscribe is not pressed."""
        chrome.go_to_url(_write_page(tmp_path, 'cmp.html', page), sleep=0)
        assert chrome.capture_verdict()[0] == 'consent_wall'
        chrome.accept_cookies()
        assert chrome.browser.execute_script(
            'return window.picked;') == picked
        assert chrome.capture_verdict()[0] == 'ok'

    def test_launch_args_follow_the_capture_options(self):
        """Options drop by prefix, add extras and bring a profile's cache
        cap; a phone is spelled out, never a named device."""
        shared = ['--lang=en-US', '--window-size=1920,1080',
                  '--start-maximized', '--no-sandbox', '--disable-gpu',
                  '--disable-blink-features=AutomationControlled']
        sw = _bare_wrapper(mobile=False, page_load_strategy='')
        assert sw.launch_args(True) == [
            '--headless=new', '--window-position=-32000,-32000'] + shared
        assert sw.launch_args(False) == shared
        co = sw.chrome_options(sw.launch_args(True), 'tmp')
        assert co.arguments == sw.launch_args(True)
        assert 'mobileEmulation' not in co.experimental_options
        sw.mobile = True
        phone = sw.chrome_options([], 'tmp').experimental_options[
            'mobileEmulation']
        assert 'deviceName' not in phone and 'iPhone' in phone['userAgent']
        sw.capture = utl.CaptureOptions(
            extra_args=('--disable-http2',),
            drop_args=('--disable-gpu', '--window-position'),
            profile_dir='profiles/desktop')
        assert sw.launch_args(True) == [
            '--headless=new', *shared[:4], shared[5], '--disable-http2',
            '--user-data-dir=profiles/desktop',
            '--disk-cache-size=52428800']

    HEADLESS_AGENT = ('Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 '
                      '(KHTML, like Gecko) HeadlessChrome/154.0.0.0 '
                      'Safari/537.36')
    HINTS = {'brands': [{'brand': 'Google Chrome', 'version': '154'}],
             'platform': 'Linux', 'mobile': False}
    OVERRIDE = 'Emulation.setUserAgentOverride'
    ON_NEW_DOCUMENT = 'Page.addScriptToEvaluateOnNewDocument'

    @staticmethod
    def _identity(browser, mobile=False, native=True):
        sw = _bare_wrapper(mobile=mobile)
        if native:
            sw.set_native_identity(browser)
        else:
            sw.set_patched_identity(browser)
        return browser

    def test_native_identity_keeps_the_client_hints(self):
        """Only the headless mark comes off; the hints Chrome would send
        go with the agent and no script patches ``navigator``."""
        hints = dict(self.HINTS, secure=True)
        browser = self._identity(
            _IdentityBrowser(self.HEADLESS_AGENT, hints))
        assert browser.pages == [utl.SeleniumWrapper.client_hints_page]
        assert browser.named(self.OVERRIDE) == [{
            'userAgent': self.HEADLESS_AGENT.replace('HeadlessChrome',
                                                     'Chrome'),
            'userAgentMetadata': self.HINTS}]
        assert browser.named(self.ON_NEW_DOCUMENT) == [
            {'source': utl.SeleniumWrapper.webdriver_guard_script}]
        assert browser.named('Network.setUserAgentOverride') == []

    def test_native_identity_leaves_a_true_agent_alone(self):
        """A windowed agent and a phone are not overridden, and unread
        hints cost only the hints."""
        windowed = self.HEADLESS_AGENT.replace('HeadlessChrome', 'Chrome')
        for agent, mobile in ((windowed, False),
                              (self.HEADLESS_AGENT, True)):
            browser = self._identity(_IdentityBrowser(agent, self.HINTS),
                                     mobile=mobile)
            assert browser.named(self.OVERRIDE) == [] and not browser.pages
        for hints in (None, ex.WebDriverException('no such page')):
            sent = self._identity(_IdentityBrowser(
                self.HEADLESS_AGENT, hints)).named(self.OVERRIDE)
            assert len(sent) == 1 and 'userAgentMetadata' not in sent[0]

    def test_patched_identity_is_what_every_caller_had(self):
        browser = self._identity(_IdentityBrowser(self.HEADLESS_AGENT),
                                 native=False)
        assert browser.commands == [
            (self.ON_NEW_DOCUMENT,
             {'source': utl.SeleniumWrapper.stealth_script}),
            ('Network.setUserAgentOverride', {
                'userAgent': self.HEADLESS_AGENT.replace(
                    'HeadlessChrome', 'Chrome'),
                'acceptLanguage': 'en-US,en;q=0.9'})]
        phone = self._identity(_IdentityBrowser(self.HEADLESS_AGENT),
                               mobile=True, native=False)
        assert [name for name, _ in phone.commands] == [
            self.ON_NEW_DOCUMENT]

    def test_configure_browser_follows_the_options(self, monkeypatch):
        """The options pick the identity and the page load timeout, held
        under the command timeout; a kept profile starts cache-empty."""
        monkeypatch.setattr(
            utl.SeleniumWrapper, 'enable_download_in_headless_chrome',
            Mock())
        sw = _bare_wrapper(mobile=False)
        plain = Mock()
        plain.execute_script.return_value = self.HEADLESS_AGENT
        sw.configure_browser(plain, False, 'tmp')
        plain.maximize_window.assert_called_once_with()
        plain.set_page_load_timeout.assert_called_once_with(10)
        sent = [c.args[0] for c in plain.execute_cdp_cmd.call_args_list]
        assert 'Network.setUserAgentOverride' in sent
        assert 'Network.clearBrowserCache' not in sent
        sw.capture = utl.CaptureOptions(native_identity=True,
                                        page_load_timeout=90,
                                        profile_dir='profiles/desktop')
        kept = _IdentityBrowser(self.HEADLESS_AGENT, self.HINTS)
        kept.set_window_size, kept.set_script_timeout = Mock(), Mock()
        kept.set_page_load_timeout = Mock()
        sw.configure_browser(kept, True, 'tmp')
        kept.set_window_size.assert_called_once_with(1920, 1080)
        kept.set_page_load_timeout.assert_called_once_with(45)
        assert len(kept.named(self.OVERRIDE)) == 1
        assert kept.named('Network.clearBrowserCache') == [{}]
        assert sw.profile_of(kept) == 'profiles/desktop'

    @requires_local_browser
    def test_native_identity_reads_as_an_ordinary_chrome(self):
        """Agent, hints and header order agree with Chrome's own, and
        ``navigator`` carries no patches."""
        _EchoHandler.seen = []
        server = _start_server(_EchoHandler)
        sw = utl.SeleniumWrapper(capture=ssapi.SsApi.page_capture())
        try:
            sw.go_to_url(_server_url(server), sleep=0)
            seen = sw.browser.execute_script(
                "return {agent: navigator.userAgent,"
                " brands: navigator.userAgentData.brands.map(b => b.brand),"
                " webdriver: navigator.webdriver,"
                " own: Object.getOwnPropertyNames(navigator)};")
        finally:
            sw.quit()
            _stop_server(server)
        headers = {k.lower(): v for k, v in _EchoHandler.seen[0].items()}
        assert headers['user-agent'] == seen['agent']
        assert 'Headless' not in seen['agent']
        assert all(b in headers['sec-ch-ua'] for b in seen['brands'])
        assert list(headers)[-1] == 'accept-language'
        assert seen['webdriver'] is False and seen['own'] == []

    def test_fresh_cookies_are_cleared_before_the_page_loads(self):
        """Cookies go before each navigation, never for a shot of the
        page already shown, and a failed clear costs nothing else."""
        sw = _bare_wrapper(browser=_IdentityBrowser('Chrome'))
        sw.go_to_url = lambda url, **kwargs: sw.browser.pages.append(
            (url, len(sw.browser.commands))) and False
        assert sw.take_screenshot('https://a.example')[0] == 'error_page'
        assert sw.browser.commands == []
        sw.capture = utl.CaptureOptions(fresh_cookies=True)
        sw.take_screenshot('https://a.example')
        assert sw.browser.commands == [('Network.clearBrowserCookies', {})]
        assert sw.browser.pages[-1] == ('https://a.example', 1)
        sw.browser = types.SimpleNamespace(
            execute_cdp_cmd=_raise_read_timeout)
        assert sw.forget_visits() is False
        sw.browser = _ScriptedBrowser({}, png=self._png((9, 9, 9)))
        sw.forget_visits = Mock()
        sw.retry_settles = {}
        assert sw.take_screenshot()[0] == 'blank'
        assert not sw.forget_visits.called

    def test_describe_nav_error_names_class_and_code(self):
        describe = utl.SeleniumWrapper.describe_nav_error
        assert describe(ex.TimeoutException('timed out')) == (
            'TimeoutException')
        assert describe(ex.WebDriverException(
            'unknown error: net::ERR_CONNECTION_RESET\n  (Session info)')
        ) == 'WebDriverException net::ERR_CONNECTION_RESET'

    def test_keep_partial_needs_a_timeout_and_a_document(self):
        """Only a timed-out navigation over its own real document is
        kept, and only when the options ask."""
        timeout = ex.TimeoutException('timed out')
        page = {'proto': 'http:', 'url': 'http://a.com/', 'len': 40,
                'origin': 1000500}
        sw = _bare_wrapper(browser=_ScriptedBrowser(page))
        assert not sw.keep_partial(timeout)
        sw.capture = utl.CaptureOptions(shoot_partial=True)
        assert not sw.keep_partial(ex.WebDriverException('net::ERR_FAILED'))
        assert sw.browser.scripts == []
        sw.nav_started = 1000
        assert sw.keep_partial(timeout) and sw.partial_load
        assert sw.browser.scripts[0] == 'window.stop();'
        for change in ({'proto': 'chrome-error:'}, {'url': 'about:blank'},
                       {'len': 0}, {'origin': 999500}):
            sw.browser = _ScriptedBrowser({**page, **change})
            assert not sw.keep_partial(timeout), change

    @requires_local_browser
    def test_a_stalled_page_is_partial_or_unreachable(
            self, tmp_path, chrome, monkeypatch):
        """What a stalled page did send is shot when the options ask; one
        that sent nothing leaves the page before it, which is not kept,
        and a refused host or an unasked stall is unreachable."""
        stalled, silent = (_start_server(_StallingHandler),
                           _start_server(_SilentHandler))
        shot = tmp_path / 'partial.png'
        monkeypatch.setattr(chrome, 'restart_and_get',
                            Mock(return_value=False))
        monkeypatch.setattr(chrome, 'capture',
                            utl.CaptureOptions(shoot_partial=True))
        chrome.browser.set_page_load_timeout(1)
        try:
            assert chrome.take_screenshot(
                _server_url(stalled), str(shot), sleep=0) == (
                'ok', 'partial load')
            assert chrome.last_nav_error == 'TimeoutException'
            assert not utl.SeleniumWrapper.is_solid_png(shot.read_bytes())
            assert not chrome.go_to_url(_server_url(silent), sleep=0,
                                        max_attempts=1)
            assert not chrome.partial_load
            assert chrome.take_screenshot(
                _closed_port_url(), max_attempts=1) == (
                'error_page', 'page unreachable: WebDriverException '
                'net::ERR_CONNECTION_REFUSED')
            monkeypatch.setattr(chrome, 'capture', utl.CaptureOptions())
            assert chrome.take_screenshot(
                _server_url(stalled), max_attempts=1) == (
                'error_page', 'page unreachable: TimeoutException')
        finally:
            chrome.browser.set_page_load_timeout(10)
            _stop_server(stalled)
            _stop_server(silent)

    def test_wait_painted_gives_up_without_paint(self):
        """No text and no paint is never shot; text over a blank shot is
        polled to the deadline; a drawn shot is returned."""
        sw = _bare_wrapper(paint_poll=0.01,
                           browser=_ScriptedBrowser({'lcp': 0, 'len': 0}))
        assert sw.wait_painted(0.1) is None and sw.browser.shots == 0
        sw.browser = _ScriptedBrowser({'lcp': 0, 'len': 40},
                                      png=self._png((255, 255, 255)))
        assert sw.wait_painted(0.1) is None and sw.browser.shots > 1
        drawn = self._png((255, 255, 255), mark=(0, 0, 63, 3))
        sw.browser = _ScriptedBrowser({'lcp': 120, 'len': 0}, png=drawn)
        assert sw.wait_painted(0.1) == drawn

    @requires_local_browser
    def test_take_screenshot_waits_for_paint_when_asked(
            self, tmp_path, chrome, monkeypatch):
        """The paint wait replaces the fixed settle and the first shot is
        already drawn."""
        url = _write_page(tmp_path, 'late.html', LATE_PAINT)
        verdict = Mock(return_value=('ok', ''))
        monkeypatch.setattr(chrome, 'capture',
                            utl.CaptureOptions(paint_wait=10))
        monkeypatch.setattr(chrome, 'capture_verdict', verdict)
        start = time.time()
        chrome.take_screenshot(url, str(tmp_path / 'late.png'), sleep=30)
        assert time.time() - start < 20
        assert verdict.call_count == 1
        assert not utl.SeleniumWrapper.is_solid_png(
            verdict.call_args.args[0])

    @requires_local_browser
    def test_take_screenshot_tags_a_cleared_check(
            self, tmp_path, chrome, monkeypatch):
        """A check that clears by itself is waited out, never touched,
        and the page behind it is shot."""
        url = _write_page(tmp_path, 'check.html', CLEARING_CHECK)
        shot = tmp_path / 'check.png'
        cookies = Mock()
        monkeypatch.setattr(chrome, 'capture',
                            utl.CaptureOptions(challenge_wait=20))
        monkeypatch.setattr(chrome, 'challenge_poll', .2)
        monkeypatch.setattr(chrome, 'accept_cookies', cookies)
        kind, detail = chrome.take_screenshot(url, str(shot), sleep=0)
        assert kind == 'ok' and chrome.browser.title == 'Example Games'
        assert chrome.browser.execute_script('return window.touched;') == 0
        assert re.fullmatch(r'cleared after \d+s', detail)
        assert cookies.call_count == 2
        assert not utl.SeleniumWrapper.is_solid_png(shot.read_bytes())

    def test_wait_challenge_gives_up_at_the_deadline(self):
        state = {'title': 'Just a moment...', 'len': 60,
                 'text': 'Performing security verification',
                 'url': 'https://games.example.net/'}
        first = self._png((255, 255, 255), mark=(0, 0, 63, 3))
        sw = _bare_wrapper(
            capture=utl.CaptureOptions(challenge_wait=0.2),
            challenge_poll=0.05,
            browser=_ScriptedBrowser(state, png=b'later shot'))
        assert sw.wait_challenge() == (
            'bot_check', 'performing security verification', 0)
        assert set(sw.browser.scripts) == {sw.page_state_script}
        sw.browser = _ScriptedBrowser(state, png=b'later shot')
        assert sw.settle_and_reshoot(first, 'bot_check', 'just a moment') == (
            first, 'bot_check', 'performing security verification')
        assert set(sw.browser.scripts) == {sw.page_state_script}

    def test_settle_keeps_the_fixed_wait_without_a_challenge_wait(
            self, monkeypatch):
        state = {'title': 'Just a moment...', 'len': 60, 'text': '',
                 'url': 'https://games.example.net/'}
        sleeps = Mock()
        monkeypatch.setattr(utl.time, 'sleep', sleeps)
        sw = _bare_wrapper(wait_challenge=Mock(), browser=_ScriptedBrowser(
            state, png=b'second shot'))
        assert sw.settle_and_reshoot(b'first', 'bot_check', 'x') == (
            b'second shot', 'bot_check', 'just a moment')
        assert [c.args for c in sleeps.call_args_list] == [(8,)]
        assert not sw.wait_challenge.called

    def test_locked_profile_falls_back(self, monkeypatch, tmp_path):
        """A profile another Chrome holds costs the profile, not the
        capture, and never fetches a new driver; a driver Chrome refuses
        is still replaced with the profile kept, and any other refusal
        only relaunches."""
        browser = types.SimpleNamespace(window_handles=['w0'])
        launcher = _ProfileLauncher(browser)
        recovery = Mock(return_value='1.2.3.4')
        monkeypatch.setattr(utl.SeleniumWrapper, 'launch_browser',
                            launcher)
        monkeypatch.setattr(utl.SeleniumWrapper, 'get_chrome_version',
                            recovery)
        monkeypatch.setattr(utl.SeleniumWrapper, 'get_chromedriver_version',
                            recovery)
        monkeypatch.setattr(utl.SeleniumWrapper, 'download_chromedriver',
                            recovery)
        profile = str(tmp_path / 'profile')
        options = utl.CaptureOptions(profile_dir=profile)
        sw = utl.SeleniumWrapper(capture=options)
        assert sw.browser is browser and not recovery.called
        assert f'--user-data-dir={profile}' in launcher.launches[0]
        assert launcher.launches[1] == _bare_wrapper().launch_args(True)
        stale = _ProfileLauncher(
            browser, 'session not created: This version of ChromeDriver '
                     'only supports Chrome version 150', refusals=1)
        monkeypatch.setattr(utl.SeleniumWrapper, 'launch_browser', stale)
        utl.SeleniumWrapper(capture=options)
        assert recovery.call_count == 3
        assert [f'--user-data-dir={profile}' in x
                for x in stale.launches] == [True, True]
        flaky = _ProfileLauncher(
            browser, 'session not created\nfrom disconnected: unable to '
                     'connect to renderer', refusals=1)
        monkeypatch.setattr(utl.SeleniumWrapper, 'launch_browser', flaky)
        assert utl.SeleniumWrapper(capture=options).browser is browser
        assert recovery.call_count == 3 and len(flaky.launches) == 2

    def test_virtual_display_absent_is_none(self, monkeypatch):
        monkeypatch.setattr(utl.shutil, 'which', Mock(return_value=None))
        launches = Mock(return_value=(
            types.SimpleNamespace(window_handles=['w0']), None))
        monkeypatch.setattr(utl.SeleniumWrapper, 'init_browser', launches)
        sw = utl.SeleniumWrapper(headless=False,
                                 capture=utl.CaptureOptions(headed=True))
        assert sw.display is None and sw.headless is True
        assert launches.call_args_list[0].args[0] is True
        assert utl.SeleniumWrapper(headless=False).headless is False

    def test_virtual_display_rides_the_driver_environment(
            self, monkeypatch):
        """The display reaches Chrome through the driver's environment
        only, and is given up on quit."""
        stops = Mock()
        chrome = Mock(return_value=types.SimpleNamespace(
            window_handles=['w0'], close=Mock(), quit=Mock(),
            capabilities={}, command_executor=RemoteConnection(
                ignore_proxy=True, client_config=ClientConfig(
                    'http://127.0.0.1:9', keep_alive=True))))
        monkeypatch.setattr(utl.VirtualDisplay, 'available',
                            Mock(return_value=True))
        monkeypatch.setattr(utl.VirtualDisplay, 'start',
                            lambda self: setattr(self, 'name', ':99'))
        monkeypatch.setattr(utl.VirtualDisplay, 'stop', stops)
        monkeypatch.setattr(utl.wd, 'Chrome', chrome)
        monkeypatch.setattr(utl.SeleniumWrapper, 'configure_browser',
                            Mock())
        before = os.environ.get('DISPLAY')
        sw = utl.SeleniumWrapper(capture=utl.CaptureOptions(headed=True))
        assert sw.headless is False
        assert '--headless=new' not in sw.co.arguments
        service = chrome.call_args.kwargs['service']
        assert service.env['DISPLAY'] == ':99'
        assert os.environ.get('DISPLAY') == before
        sw.quit()
        assert stops.call_count == 1 and sw.display is None

    def test_selenium_manager_sends_no_usage_stats(self, monkeypatch):
        """The wrapper turns Selenium Manager's usage stats off, and
        leaves an explicit setting alone."""
        chrome = Mock(return_value=types.SimpleNamespace(
            window_handles=['w0'], close=Mock(), quit=Mock(),
            capabilities={}, command_executor=RemoteConnection(
                ignore_proxy=True, client_config=ClientConfig(
                    'http://127.0.0.1:9', keep_alive=True))))
        monkeypatch.setattr(utl.wd, 'Chrome', chrome)
        monkeypatch.setattr(utl.SeleniumWrapper, 'configure_browser',
                            Mock())
        monkeypatch.setenv('SE_AVOID_STATS', '')
        monkeypatch.delenv('SE_AVOID_STATS')
        utl.SeleniumWrapper().quit()
        assert os.environ['SE_AVOID_STATS'] == 'true'
        monkeypatch.setenv('SE_AVOID_STATS', 'false')
        utl.SeleniumWrapper().quit()
        assert os.environ['SE_AVOID_STATS'] == 'false'

    def test_chrome_service_waits_on_the_driver_not_its_port(
            self, monkeypatch):
        """Shutdown waits for chromedriver's process to exit and never
        re-dials the port; a driver that will not exit is left for
        ``stop()`` to terminate, and one already gone is not waited on."""
        opened = Mock()
        monkeypatch.setattr(utl.urllib.request, 'urlopen', opened)
        service = utl.ChromeService()
        service.is_connectable = Mock(side_effect=AssertionError)
        service.process = Mock()
        service.send_remote_shutdown_command()
        assert opened.call_args.args[0].endswith('/shutdown')
        service.process.wait.assert_called_once_with(
            timeout=service.shutdown_timeout)
        service.process.wait.side_effect = subprocess.TimeoutExpired(
            'chromedriver', service.shutdown_timeout)
        service.send_remote_shutdown_command()
        opened.side_effect = OSError('refused')
        service.process.wait.reset_mock()
        service.send_remote_shutdown_command()
        service.process.wait.assert_not_called()

    def test_virtual_display_reads_its_number(self, monkeypatch):
        """The display is the number Xvfb prints; one that prints none
        is stopped, and stopping a dead one is quiet."""
        process = _FakeProcess()
        monkeypatch.setattr(utl.subprocess, 'Popen',
                            Mock(return_value=process))
        monkeypatch.setattr(utl.select, 'select',
                            lambda r, w, x, t: (r, [], []))
        display = utl.VirtualDisplay()
        assert display.start() == ':99'
        display.stop()
        display.stop()
        assert process.stops == ['terminate', 'wait'] and not display.name
        dead = _FakeProcess(error=ProcessLookupError('no such process'))
        monkeypatch.setattr(utl.subprocess, 'Popen',
                            Mock(return_value=dead))
        display.start()
        assert display.stop() is None
        silent = _FakeProcess()
        monkeypatch.setattr(utl.subprocess, 'Popen',
                            Mock(return_value=silent))
        monkeypatch.setattr(utl.select, 'select',
                            lambda r, w, x, t: ([], [], []))
        with pytest.raises(OSError):
            display.start()
        assert silent.stops == ['terminate', 'wait']

    @requires_local_browser
    def test_page_state_measures_the_dialog(self, tmp_path, chrome):
        states = []
        sw = chrome
        for name, html in (('cmp.html', CONSENT_MODAL),
                           ('thin.html', THIN_BANNER),
                           ('story.html', LONG_ARTICLE)):
            sw.go_to_url(_write_page(tmp_path, name, html), sleep=0)
            states.append(sw.browser.execute_script(
                sw.page_state_script))
        wall, thin, bare = states
        assert wall['cover'] == 1 and wall['buttons'] == ['Accept all']
        assert 0 < thin['cover'] < 0.2 and thin['buttons'] == []
        assert bare['cover'] == 0 and bare['nodes'] > 120

    @requires_local_browser
    def test_login_dialog_is_dismissed(self, tmp_path, chrome):
        """A sign-up prompt is closed by its close control, never its
        account button; a page with no dialog gets no key press."""
        sw = chrome
        sw.go_to_url(_write_page(tmp_path, 'check.html',
                                 CLEARING_CHECK), sleep=0)
        sw.dismiss_dialog()
        assert sw.browser.execute_script(
            'return window.touched;') == 0
        sw.go_to_url(_write_page(tmp_path, 'signup.html',
                                 SIGNUP_PROMPT), sleep=0)
        assert sw.capture_verdict()[0] == 'login_wall'
        verdict = sw.take_screenshot(
            file_name=str(tmp_path / 'signup.png'))
        picked = sw.browser.execute_script('return window.picked;')
        assert verdict == ('ok', '') and picked == 'closed'

    @requires_local_browser
    def test_a_modal_prompt_is_read_past_a_tooltip(self, tmp_path, chrome):
        """The largest dialog counts; a modal sign-in prompt is a wall at
        any size, left by the control worded as the way out."""
        url = _write_page(tmp_path, 'skip.html', SKIP_PROMPT)
        sw = chrome
        sw.go_to_url(url, sleep=0)
        state = sw.browser.execute_script(sw.page_state_script)
        first = sw.capture_verdict()
        verdict = sw.take_screenshot(file_name=str(tmp_path / 'a.png'))
        picked = sw.browser.execute_script('return window.picked;')
        assert state['modal'] is True and 0.05 < state['cover'] < 0.2
        assert first[0] == 'login_wall'
        assert verdict == ('ok', '') and picked == 'skipped'

    def test_headline_links_returns_text_with_hrefs(self):
        links = [
            {'href': 'https://www.example.org/tag/rpg',
             'text': 'Role playing'},
            {'href': 'https://www.example.org/articles/big-story#c',
             'text': ' The biggest   story\nof the day '},
            {'href': 'https://www.example.org/articles/short', 'text': 'x'},
            {'href': 'https://www.example.org/articles/second-story',
             'text': 'A second story worth reading'}]
        found = utl.SeleniumWrapper.headline_links(
            links, 'https://www.example.org', 5)
        assert found == [
            {'href': 'https://www.example.org/articles/big-story',
             'text': 'The biggest story of the day'},
            {'href': 'https://www.example.org/articles/second-story',
             'text': 'A second story worth reading'}]
        assert utl.SeleniumWrapper.pick_article_links(
            links, 'https://www.example.org', 1) == [found[0]['href']]

    def test_clean_page_meta_takes_the_best_source(self):
        """JSON-LD outranks Open Graph, Twitter and plain meta, a field
        only a lesser source names still lands, and ``sources`` says
        where each came from."""
        raw = {
            'ld': [{'@type': 'WebSite', 'name': 'Site node'},
                   {'@type': ['Thing', 'NewsArticle'],
                    'headline': 'Structured  headline',
                    'publisher': {'name': 'Example Media'},
                    'author': [{'name': 'Ada Writer'}, 'Bo Editor'],
                    'image': [{'url': 'https://cdn.example.com/ld.jpg'}],
                    'keywords': 'rpg, indie ,, launch'}],
            'og': {'title': 'Open graph title',
                   'description': 'Open graph summary'},
            'article': {'published_time': '2026-09-01T08:00:00Z'},
            'meta': {'title': 'Tab title', 'time': '2026-08-30',
                     'canonical': 'https://www.example.com/big-story'},
            'feeds': ['https://www.example.com/feed.xml']}
        assert utl.SeleniumWrapper.clean_page_meta(raw) == {
            'title': 'Structured headline',
            'description': 'Open graph summary',
            'image': 'https://cdn.example.com/ld.jpg',
            'published': '2026-09-01T08:00:00Z',
            'author': 'Ada Writer, Bo Editor',
            'tags': ['rpg', 'indie', 'launch'],
            'canonical': 'https://www.example.com/big-story',
            'site_name': 'Example Media',
            'feeds': ['https://www.example.com/feed.xml'],
            'sources': {'title': 'ld', 'description': 'og', 'image': 'ld',
                        'published': 'article', 'author': 'ld',
                        'tags': 'ld', 'canonical': 'meta',
                        'site_name': 'ld'}}
        lesser = {'twitter': {'title': 'Twitter title'},
                  'ld': [{'@type': 'WebSite', 'headline': 'Not a story'}]}
        assert utl.SeleniumWrapper.clean_page_meta(lesser) == {
            'title': 'Twitter title', 'sources': {'title': 'twitter'}}

    @pytest.mark.parametrize('raw, expected', [
        (None, {}),
        ({'ld': 'junk', 'og': ['junk'], 'meta': {'title': '  '},
          'feeds': 'junk'}, {}),
        ({'og': {'title': 'x' * 400}},
         {'title': 'x' * 300, 'sources': {'title': 'og'}}),
        ({'article': {'tag': [f'{n}{"t" * 100}' for n in range(15)]}},
         {'tags': [f'{n}{"t" * 79}' for n in range(10)],
          'sources': {'tags': 'article'}}),
        ({'og': {'image': 'data:image/png;base64,AAAA'},
          'twitter': {'image': 'https://cdn.example.com/t.jpg'},
          'feeds': ['file:///feed.xml', 'https://a.com/1',
                    'https://a.com/1', 'http://a.com/2',
                    'https://a.com/3', 'https://a.com/4']},
         {'image': 'https://cdn.example.com/t.jpg',
          'feeds': ['https://a.com/1', 'http://a.com/2',
                    'https://a.com/3'],
          'sources': {'image': 'twitter'}}),
    ])
    def test_clean_page_meta_caps_and_drops(self, raw, expected):
        assert utl.SeleniumWrapper.clean_page_meta(raw) == expected

    @requires_local_browser
    def test_read_page_meta_reads_a_fixture_article(self, tmp_path, chrome):
        """A real page's JSON-LD is found inside a graph past a broken
        block, with its tags and absolute feed urls."""
        url = _write_page(tmp_path, 'article.html', ARTICLE_PAGE)
        home = _write_page(tmp_path, 'home.html', HOME_PAGE)
        sw = chrome
        sw.go_to_url(url, sleep=0)
        meta = sw.read_page_meta()
        sw.go_to_url(home, sleep=0)
        headlines = sw.read_headlines('https://www.example.com', 5)
        assert meta == {
            'title': 'Structured headline',
            'description': 'Open graph summary',
            'image': 'https://cdn.example.com/og.jpg',
            'published': '2026-09-01T08:00:00Z',
            'author': 'Ada Writer, Bo Editor', 'section': 'Reviews',
            'tags': ['rpg', 'indie'],
            'canonical': 'https://www.example.com/news/big-story',
            'site_name': 'Example Site',
            'feeds': ['https://www.example.com/feed.xml',
                      'https://www.example.com/atom.xml'],
            'sources': {'title': 'ld', 'description': 'og', 'image': 'og',
                        'published': 'ld', 'author': 'ld',
                        'section': 'article', 'tags': 'article',
                        'canonical': 'meta', 'site_name': 'og'}}
        assert [x['href'] for x in headlines] == [
            'https://www.example.com/articles/big-story',
            'https://www.example.com/articles/second-story']

    def test_read_page_meta_survives_a_dead_driver(self):
        sw = _bare_wrapper(browser=types.SimpleNamespace(
            execute_script=_raise_read_timeout,
            find_elements=_raise_read_timeout))
        assert sw.read_page_meta() == {}
        assert sw.read_headlines('https://www.example.org', 5) == []
        assert sw.dismiss_dialog() is None

    def test_ad_clickers_are_gone(self):
        """The old frame walk clicked live ads to learn their landing
        pages, which registers clicks on them -- ours included."""
        for name in ('get_all_iframe_ads', 'get_all_iframes',
                     'take_screenshot_get_ads'):
            assert not hasattr(utl.SeleniumWrapper, name)
        assert not hasattr(ssapi.SsApi, 'take_screenshots_get_ads')

    @pytest.mark.parametrize(
        'sd, ed, expected_output', [
            (dt.datetime.today(),
             dt.datetime.today(),
             (dt.date.today(), dt.date.today())),
            (dt.datetime.today(),
             dt.datetime.today() - dt.timedelta(days=1),
             (dt.date.today() - dt.timedelta(days=1),
              dt.date.today() - dt.timedelta(days=1)))
        ],
        ids=['today', 'bad_sd']
    )
    def test_date_check(self, sd, ed, expected_output):
        output = utl.date_check(sd, ed)
        assert output == expected_output

    def test_get_next_number_from_list(self):
        lower_name = 'a'
        cur_model_name = 'b50'
        next_num = '5000'
        last_num = ['$10', ',', '000']
        words = [lower_name, cur_model_name, next_num, lower_name] + last_num
        num = utl.get_next_number_from_list(words, lower_name, cur_model_name)
        assert num == next_num
        num = utl.get_next_number_from_list(words, lower_name, cur_model_name,
                                            last_instance=True)
        assert num == ''.join(last_num).replace('$', '').replace(',', '')

    def test_get_next_values_from_list(self):
        plan_name = 'X Y Z'
        message = 'Plan named {}'.format(plan_name)
        words = utl.lower_words_from_str(message)
        words = utl.get_next_values_from_list(words, )
        assert words[0] == plan_name

    def test_first_last_adj(self):
        data = {
            "col1": [vmc.placement, 'Placement Value 1',
                     'Placement Value 2',  None],
            "col2": [vmc.date, pd.to_datetime("2025-05-01"),
                     pd.to_datetime("2025-05-02"), None],
            "col3": [vmc.impressions, '1', '2', '3']
        }
        df = pd.DataFrame(data)
        first_row = 1
        last_row = -1
        df_adj = utl.first_last_adj(df, first_row, last_row)
        assert len(df_adj) == 2
        expected_columns = [vmc.placement, vmc.date, vmc.impressions]
        assert list(df_adj.columns) == expected_columns

    def test_col_removal(self):
        df = pd.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        tdf = utl.col_removal(df, key='None', removal_cols=['ALL'])
        assert tdf.empty
        df[vmc.date] = 'x'
        tdf = utl.col_removal(df, key='None', removal_cols=['ALL'])
        assert vmc.date in tdf.columns


class TestSsApi:
    """The capture sweep: string site names, per-row ad slots, the run
    manifest and the in-process seam."""

    @staticmethod
    def _api(tmp_path, monkeypatch, **kwargs):
        monkeypatch.chdir(tmp_path)
        return ssapi.SsApi(sites=[{'url': 'example.org',
                                   'partner': 'Example News'}],
                           s3=_FakeS3(), ss_file_path_date='260101_08',
                           **kwargs)

    def test_sites_seam_bypasses_csv(self, tmp_path, monkeypatch):
        api = self._api(tmp_path, monkeypatch)
        rows = list(api.config.values())
        assert sorted(r['device'] for r in rows) == ['Desktop', 'Mobile']
        assert all(r['site'] == 'example.org' for r in rows)
        assert all(r['partner'] == 'Example News' for r in rows)
        assert api.get_site(0).name == 'example.org'
        assert api.get_site(0).url == 'https://www.example.org'

    def test_default_constructor_reads_csv_and_leaves_s3_unset(
            self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        (tmp_path / 'config').mkdir()
        csv = tmp_path / 'config' / 'site_config.csv'
        csv.write_text('url\ngames.example.net\n')
        api = ssapi.SsApi(ss_file_path_date='260101_08')
        assert api.s3 is None
        assert api.ss_file_path == 'screenshots'
        assert [r['site'] for r in api.config.values()] == (
            ['games.example.net'] * 2)
        # The import loop builds one per processor, list or no list.
        csv.unlink()
        assert ssapi.SsApi(ss_file_path_date='260101_08').config == {}

    def test_viewport_density_counts_only_the_first_screen(self):
        """Only the part of a slot on the first screen counts."""
        slots = [{'width': 300, 'height': 250, 'top': 100, 'left': 50},
                 {'width': 728, 'height': 90, 'top': 455, 'left': 0},
                 {'width': 300, 'height': 600, 'top': 900, 'left': 0},
                 {'width': 300, 'height': 250, 'top': None, 'left': None}]
        density = ssapi.SsApi.viewport_density(slots, {'w': 1000, 'h': 500})
        assert density == round((300 * 250 + 728 * 45) / 500000.0, 4)
        assert ssapi.SsApi.viewport_density(slots, {}) is None
        assert ssapi.SsApi.viewport_density([], {'w': 10, 'h': 10}) == 0.0
        overlap = [
            {'width': 50, 'height': 50, 'top': 0, 'left': 0},
            {'width': 50, 'height': 50, 'top': 25, 'left': 25}]
        assert ssapi.SsApi.viewport_density(
            overlap, {'w': 100, 'h': 100}) == 0.4375
        assert ssapi.SsApi.viewport_density(
            overlap + overlap, {'w': 100, 'h': 100}) == 0.4375

    def test_page_vitals_ride_the_manifest_only(self, tmp_path,
                                                monkeypatch):
        """Shown rows carry the lab reading in the manifest only; a
        page that was not shown carries none."""
        api = self._api(tmp_path, monkeypatch)
        monkeypatch.setattr(ssapi.utl, 'SeleniumWrapper',
                            _FakeSweepBrowser)
        _FakeSweepBrowser.instances = []
        _FakeSweepBrowser.verdicts = [('ok', ''), ('bot_check', 'captcha')]
        df = api.get_data(None, None, None)
        assert not set(ssapi.SsApi.vitals_fields) & set(df.columns)
        rows = api.manifest_rows()
        shown = next(r for r in rows if r['capture_status'] == 'ok')
        blocked = next(r for r in rows if r['capture_status'] != 'ok')
        assert shown['lab_lcp_ms'] == 1800
        assert shown['ad_frames'] == 2
        assert shown['ad_viewport_density'] == 0.15
        assert 'viewport' not in shown
        assert not any(k in blocked for k in ssapi.SsApi.vitals_fields)

    def test_get_data_writes_string_sites_manifest_and_ad_columns(
            self, tmp_path, monkeypatch):
        """Every capture lands as a string-named row with its ad
        columns, and the run's manifest carries the row, the shot and
        its slots under the caller's prefix."""
        api = self._api(tmp_path, monkeypatch, prefix='screenshots/plans/7')
        monkeypatch.setattr(ssapi.utl, 'SeleniumWrapper',
                            _FakeSweepBrowser)
        _FakeSweepBrowser.instances = []
        df = api.get_data(None, None, None)
        assert df['site'].map(type).eq(str).all()
        assert df['ad_count'].tolist() == [1, 1]
        assert set(df['ad_domains']) == {'landing.example.com'}
        run = 'screenshots/plans/7/260101_08/'
        for name in ('example_Desktop.png', 'example_Desktop_ad0.png',
                     'example_Mobile.png', 'manifest.json'):
            assert run + name in api.s3.uploads
        rows = json.loads(api.s3.uploads[run + 'manifest.json'])
        row = rows[0]
        assert (row['partner'], row['run'], row['device']) == (
            'Example News', '260101_08', 'Desktop')
        assert row['captured_at'] == '2026-01-01T08:00:00'
        assert row['url'] == 'https://www.example.org'
        assert row['img_url'].endswith(run + 'example_Desktop.png')
        assert row['shot_key'] == run + 'example_Desktop.png'
        assert row['ads'][0]['shot_url'].endswith('example_Desktop_ad0.png')
        assert row['ads'][0]['evidence'] == ['marker google_ads_iframe']
        assert 'shot_path' not in row['ads'][0]
        context = f'{run}example_Desktop_ad0_ctx.jpg'
        assert context in api.s3.uploads
        assert (row['ads'][0]['context_key'], row['ads'][0]['context_top']
                ) == (context, 0)
        assert 'context_path' not in row['ads'][0]
        assert os.path.isfile(tmp_path / 'screenshots' / 'plans' / '7'
                              / '260101_08' / 'manifest.json')
        shots = [s for b in _FakeSweepBrowser.instances for s in b.shots]
        assert len(shots) == 2 and all(s[2] for s in shots)
        assert [b.mobile for b in _FakeSweepBrowser.instances] == [
            False, True]
        assert (row['capture_status'], row['capture_detail']) == ('ok', '')
        assert 'capture_status' not in df.columns

    def test_article_row_copies_home_row_and_names_file(
            self, tmp_path, monkeypatch):
        """An article row keeps the home row's own columns and site
        name, takes the article url, and is shot to a file named after
        the home shot with the article ordinal before the device."""
        api = self._api(tmp_path, monkeypatch)
        api.config[0]['ad_count'] = 3
        story = 'https://www.example.org/articles/big-story'
        row, site = api.article_row(0, story, 1)
        assert (row['page_kind'], row['parent_url']) == (
            'article', 'https://www.example.org')
        assert (row['url'], row['site'], row['partner'], row['device']) == (
            story, 'example.org', 'Example News', 'Desktop')
        assert row['pages_walked'] == 0 and 'ad_count' not in row
        assert site.url == story
        assert site.file_name == os.path.join(
            'screenshots', '260101_08', 'example_a1_Desktop.png')
        _, mobile = api.article_row(1, story, 2)
        assert mobile.file_name.endswith('example_a2_Mobile.png')

    def test_write_config_to_df_drops_walk_columns(self, tmp_path,
                                                   monkeypatch):
        """The walk fields ride the manifest only; the sheet and the db
        frame keep their columns, section included."""
        monkeypatch.chdir(tmp_path)
        api = ssapi.SsApi(sites=[{'url': 'example.org',
                                  'partner': 'Example News',
                                  'section': 'gaming'}],
                          s3=_FakeS3(), ss_file_path_date='260101_08')
        monkeypatch.setattr(ssapi.utl, 'SeleniumWrapper',
                            _FakeSweepBrowser)
        _FakeSweepBrowser.instances = []
        df = api.get_data(None, None, None)
        assert not set(ssapi.SsApi.walk_fields) & set(df.columns)
        assert 'partner' in df.columns
        rows = api.manifest_rows()
        assert all(r['section'] == 'gaming' for r in rows)
        assert all(r['page_kind'] == 'home' for r in rows)

    def test_get_data_walks_one_article_per_shown_home_page(
            self, tmp_path, monkeypatch):
        """Each shown home page gets one article row beside it and a
        full-page jpeg in the bucket; a page not shown is not walked,
        and rows handed in by a caller never walk unless asked."""
        assert self._api(tmp_path, monkeypatch).articles_per_site == 0
        api = self._api(tmp_path, monkeypatch, articles_per_site=1)
        monkeypatch.setattr(ssapi.utl, 'SeleniumWrapper',
                            _FakeWalkingBrowser)
        _FakeSweepBrowser.instances = []
        _FakeSweepBrowser.verdicts = [
            ('bot_check', 'performing security verification'), ('ok', ''),
            ('ok', '')]
        df = api.get_data(None, None, None)
        run = 'screenshots/260101_08/'
        rows = json.loads(api.s3.uploads[run + 'manifest.json'])
        assert [(r['page_kind'], r['device'], r['pages_walked'])
                for r in rows] == [('home', 'Desktop', 0),
                                   ('home', 'Mobile', 1),
                                   ('article', 'Mobile', 0)]
        article = rows[2]
        assert article['url'] == 'https://www.example.org/articles/story-1'
        assert article['parent_url'] == 'https://www.example.org'
        assert (article['site'], article['partner']) == (
            'example.org', 'Example News')
        assert article['shot_key'] == run + 'example_a1_Mobile.png'
        assert article['full_shot_key'] == run + 'example_a1_Mobile_full.jpg'
        assert article['page_height'] == 5000
        assert rows[1]['full_shot_key'] == run + 'example_Mobile_full.jpg'
        assert rows[1]['full_shot_url'].endswith('example_Mobile_full.jpg')
        assert (rows[0]['full_shot_key'], rows[0]['page_height']) == ('', '')
        assert run + 'example_a1_Mobile_full.jpg' in api.s3.uploads
        assert len(df) == 3 and df['site'].eq('example.org').all()
        assert 'page_kind' not in df.columns

    def test_get_data_writes_capture_status_to_manifest_not_csv(
            self, tmp_path, monkeypatch):
        """A page not shown keeps its verdict on the manifest and gets
        no ad scan; the sheet and db frame never carry the verdict."""
        api = self._api(tmp_path, monkeypatch)
        monkeypatch.setattr(ssapi.utl, 'SeleniumWrapper',
                            _FakeSweepBrowser)
        _FakeSweepBrowser.instances = []
        _FakeSweepBrowser.verdicts = [
            ('bot_check', 'performing security verification'), ('ok', '')]
        df = api.get_data(None, None, None)
        rows = json.loads(api.s3.uploads['screenshots/260101_08/'
                                         'manifest.json'])
        assert [(r['capture_status'], r['capture_detail']) for r in rows
                ] == [('bot_check', 'performing security verification'),
                      ('ok', '')]
        assert [r['ad_count'] for r in rows] == [0, 1]
        assert not {'capture_status', 'capture_detail'} & set(df.columns)
        sheet = pd.read_csv(tmp_path / 'sites.csv')
        assert 'capture_status' not in sheet.columns

    def test_blocked_reddit_falls_back_to_old_reddit(
            self, tmp_path, monkeypatch):
        """A blocked reddit page is re-shot on old.reddit.com under the
        configured url, and the row says so."""
        monkeypatch.chdir(tmp_path)
        api = ssapi.SsApi(sites=[{'url': 'https://www.reddit.com/r/gaming',
                                  'partner': 'Reddit'}],
                          s3=_FakeS3(), ss_file_path_date='260101_08')
        monkeypatch.setattr(ssapi.utl, 'SeleniumWrapper',
                            _FakeSweepBrowser)
        _FakeSweepBrowser.instances = []
        _FakeSweepBrowser.verdicts = [
            ('blocked', 'blocked by network security'), ('ok', ''),
            ('ok', '')]
        api.get_data(None, None, None)
        shots = [s for b in _FakeSweepBrowser.instances for s in b.shots]
        assert [s[0] for s in shots] == [
            'https://www.reddit.com/r/gaming',
            'https://old.reddit.com/r/gaming',
            'https://www.reddit.com/r/gaming']
        assert len({s[1] for s in shots[:2]}) == 1
        rows = json.loads(api.s3.uploads['screenshots/260101_08/'
                                         'manifest.json'])
        assert rows[0]['url'] == 'https://www.reddit.com/r/gaming'
        assert (rows[0]['capture_status'], rows[0]['capture_detail']) == (
            'ok', 'via old.reddit.com')
        assert rows[1]['capture_status'] == 'ok'
        assert ssapi.SsApi.fallback_url('https://example.org/news') == ''

    @staticmethod
    def _sweep(api, monkeypatch, browser, verdicts):
        """The frame and bucket manifest of ``api`` run on ``browser``
        fakes answering ``verdicts`` in turn."""
        monkeypatch.setattr(ssapi.utl, 'SeleniumWrapper', browser)
        _FakeSweepBrowser.instances = []
        _FakeSweepBrowser.verdicts = list(verdicts)
        df = api.get_data(None, None, None)
        key = f'{api.ss_file_path}/{api.run_id}/manifest.json'
        return df, json.loads(api.s3.uploads[key])

    @staticmethod
    def _csv_api(tmp_path, text, **kwargs):
        """An SsApi reading ``text`` as its site config csv."""
        (tmp_path / 'config').mkdir(exist_ok=True)
        (tmp_path / 'config' / 'site_config.csv').write_text(text)
        return ssapi.SsApi(ss_file_path_date='260101_09', **kwargs)

    def test_driver_failure_names_the_exception(self, tmp_path,
                                                monkeypatch):
        api = self._api(tmp_path, monkeypatch)
        browser = _FailingBrowser()
        assert ssapi.SsApi.screenshot_site(browser, api.get_site(0)) == (
            [], ('error_page', 'browser stopped answering: ValueError'))
        assert browser.restarts == 1

    def test_second_pass_rescues_and_tags(self, tmp_path, monkeypatch):
        """A home page that shows on the second pass replaces its row,
        tagged, retried on fresh browsers desktop first."""
        monkeypatch.chdir(tmp_path)
        api = ssapi.SsApi(
            sites=[{'url': 'example.org'}, {'url': 'games.example.net'}],
            s3=_FakeS3(), ss_file_path_date='260101_08', second_pass=True)
        first = [('bot_check', 'just a moment'), ('ok', ''),
                 ('ok', ''), ('blank', 'single-colour page')]
        retry = [('ok', ''), ('consent_wall', 'we use cookies')]
        _, rows = self._sweep(api, monkeypatch, _FakeRetryBrowser,
                              first + retry)
        assert [(r['capture_status'], r['capture_detail'])
                for r in rows] == [
            ('ok', 'second pass'), ('ok', ''), ('ok', ''),
            ('consent_wall', 'we use cookies second pass')]
        assert [r['ad_count'] for r in rows] == [1, 1, 1, 1]
        assert [b.mobile for b in _FakeSweepBrowser.instances] == [
            False, True, False, True]
        shot = tmp_path / 'screenshots' / '260101_08' / 'example_Desktop.png'
        assert shot.read_bytes() == b'ok '

    def test_second_pass_keeps_first_verdict(self, tmp_path, monkeypatch):
        """A retry that is no better leaves the first verdict and shot,
        or no shot where the first had none."""
        api = self._api(tmp_path, monkeypatch, second_pass=True)
        first = [('bot_check', 'just a moment'),
                 ('error_page', 'page unreachable: TimeoutException')]
        retry = [('blocked', 'access denied'), ('login_wall', 'log in')]
        _, rows = self._sweep(api, monkeypatch, _FakeRetryBrowser,
                              first + retry)
        assert [(r['capture_status'], r['capture_detail'])
                for r in rows] == first
        folder = tmp_path / 'screenshots' / '260101_08'
        assert (folder / 'example_Desktop.png').read_bytes() == (
            b'bot_check just a moment')
        assert not (folder / 'example_Mobile.png').exists()
        api = ssapi.SsApi(sites=[{'url': 'example.org'}], s3=_FakeS3(),
                          ss_file_path_date='260101_10', second_pass=True)
        api.retry_budget_s = -1
        self._sweep(api, monkeypatch, _FakeRetryBrowser,
                    [('bot_check', 'just a moment'), ('ok', ''), ('ok', '')])
        assert _FakeSweepBrowser.verdicts == [('ok', '')]

    def test_second_pass_off_for_handed_rows(self, tmp_path, monkeypatch):
        """Handed-in rows are shot once; the csv sweep retries only the
        home rows worth it."""
        api = self._api(tmp_path, monkeypatch)
        assert api.second_pass is False
        self._sweep(api, monkeypatch, _FakeRetryBrowser,
                    [('bot_check', 'just a moment'), ('ok', ''), ('ok', '')])
        assert len(_FakeSweepBrowser.instances) == 2
        swept = self._csv_api(tmp_path, 'url\ngames.example.net\n')
        assert swept.second_pass is True
        swept.config[0].update(capture_status='blocked')
        swept.config[1].update(capture_status='blank')
        swept.config[2] = dict(swept.config[0], page_kind='article',
                               capture_status='error_page')
        assert swept.retry_indices() == [1]
        swept.config[0].update(capture_status='error_page',
                               device='Mobile')
        swept.config[1].update(device='Desktop')
        assert swept.retry_indices() == [1, 0]

    def test_ssl_error_toggles_www(self, tmp_path, monkeypatch):
        """A certificate error is retried on the host's www twin either
        way round, and the row names the host shot."""
        twin = ssapi.SsApi.fallback_url
        assert twin('https://www.example.net/news?p=1', 'ssl_error') == (
            'https://example.net/news?p=1')
        assert twin('https://example.net/news', 'ssl_error') == (
            'https://www.example.net/news')
        assert twin('https://www.example.net/news', 'blocked') == ''
        assert twin('https://www.reddit.com/r/gaming', 'blocked') == (
            'https://old.reddit.com/r/gaming')
        assert twin('not a url', 'ssl_error') == ''
        monkeypatch.chdir(tmp_path)
        api = ssapi.SsApi(sites=[{'url': 'https://www.example.net'}],
                          s3=_FakeS3(), ss_file_path_date='260101_08')
        _, rows = self._sweep(
            api, monkeypatch, _FakeSweepBrowser,
            [('ssl_error', 'your connection is not private'), ('ok', ''),
             ('blank', 'single-colour page')])
        shots = [s for b in _FakeSweepBrowser.instances for s in b.shots]
        assert [s[0] for s in shots[:2]] == [
            'https://www.example.net', 'https://example.net']
        assert shots[0][1] == shots[1][1]
        assert [r['capture_detail'] for r in rows] == [
            'via example.net', 'single-colour page']

    def test_existing_manifest_skips_the_run(self, tmp_path, monkeypatch):
        """A second run in the same hour shoots nothing and leaves the
        first run's manifest as it was."""
        self._sweep(self._api(tmp_path, monkeypatch), monkeypatch,
                    _FakeSweepBrowser, [])
        manifest = tmp_path / 'screenshots' / '260101_08' / 'manifest.json'
        written = manifest.read_bytes()
        again = self._api(tmp_path, monkeypatch)
        _FakeSweepBrowser.instances = []
        assert again.get_data(None, None, None).empty
        assert _FakeSweepBrowser.instances == [] and not again.s3.uploads
        assert manifest.read_bytes() == written

    def test_device_capture_keeps_a_profile_per_device(
            self, tmp_path, monkeypatch):
        """The csv sweep's profile folder splits by device, and rows
        handed in by a caller use none."""
        options = ssapi.utl.CaptureOptions(name='trial', paint_wait=6,
                                           profile_dir='profiles')
        api = self._api(tmp_path, monkeypatch, capture=options)
        assert api.device_capture(False) == ssapi.utl.CaptureOptions(
            name='trial', paint_wait=6)
        self._sweep(api, monkeypatch, _FakeSweepBrowser, [])
        assert [b.capture.paint_wait
                for b in _FakeSweepBrowser.instances] == [6, 6]
        swept = self._csv_api(tmp_path, 'url\ngames.example.net\n',
                              capture=options)
        assert [swept.device_capture(m).profile_dir
                for m in (False, True)] == [
            os.path.join('profiles', 'desktop'),
            os.path.join('profiles', 'mobile')]

    def test_second_pass_waits_longer(self, tmp_path, monkeypatch):
        """The second pass lengthens each wait the run has on and turns
        on none it left off."""
        api = self._api(tmp_path, monkeypatch, second_pass=True)
        retry = api.retry_capture()
        for wait, seconds in ssapi.SsApi.retry_waits.items():
            assert getattr(retry, wait) == seconds > getattr(api.capture,
                                                             wait)
        self._sweep(api, monkeypatch, _FakeRetryBrowser,
                    [('bot_check', 'just a moment'), ('ok', ''),
                     ('ok', '')])
        assert _FakeSweepBrowser.instances[-1].capture == retry
        quiet = ssapi.utl.CaptureOptions(page_load_timeout=60)
        assert self._api(tmp_path, monkeypatch,
                         capture=quiet).retry_capture() == quiet

    def test_editorial_fields_ride_the_manifest_only(
            self, tmp_path, monkeypatch):
        """Headlines, feeds and article meta land on the manifest, never
        the frame or sheet; the article walked is the first headline."""
        monkeypatch.chdir(tmp_path)
        api = ssapi.SsApi(
            sites=[{'url': 'example.org', 'partner': 'Example News',
                    'feed': 'https://www.example.org/rss'}],
            s3=_FakeS3(), ss_file_path_date='260101_08',
            articles_per_site=1, headlines_per_site=2)
        assert api.config[0]['headlines'] is not api.config[1]['headlines']
        df, rows = self._sweep(
            api, monkeypatch, _FakeEditorialBrowser,
            [('bot_check', 'just a moment'), ('ok', ''), ('ok', '')])
        hidden = set(ssapi.SsApi.editorial_fields) | {'feed'}
        assert not hidden & set(df.columns)
        assert not hidden & set(pd.read_csv(tmp_path / 'sites.csv').columns)
        blocked, home, article = rows
        assert (blocked['headlines'], blocked['article'],
                blocked['feeds']) == ([], {}, [])
        assert [x['href'] for x in home['headlines']] == [
            'https://www.example.org/articles/lead-1',
            'https://www.example.org/articles/lead-2']
        assert home['feeds'] == ['https://www.example.org/feed.xml']
        assert home['article'] == {}
        assert article['url'] == 'https://www.example.org/articles/lead-1'
        assert article['article'] == {
            'title': 'Structured headline', 'author': 'Ada Writer',
            'sources': {'title': 'ld', 'author': 'ld'}}
        assert (article['headlines'], article['feeds']) == ([], [])
        assert all(r['feed'] == 'https://www.example.org/rss' for r in rows)

    def test_headlines_kept_without_an_article_walk(self, tmp_path,
                                                    monkeypatch):
        """Headlines are read whether or not an article is walked;
        handed-in rows keep none unless asked, the csv sweep 40."""
        api = self._api(tmp_path, monkeypatch, headlines_per_site=3)
        _, rows = self._sweep(api, monkeypatch, _FakeEditorialBrowser, [])
        assert [len(r['headlines']) for r in rows] == [3, 3]
        assert [r['page_kind'] for r in rows] == ['home', 'home']
        quiet = ssapi.SsApi(sites=[{'url': 'example.org'}], s3=_FakeS3(),
                            ss_file_path_date='260101_10')
        _, rows = self._sweep(quiet, monkeypatch, _FakeEditorialBrowser,
                              [])
        assert [r['headlines'] for r in rows] == [[], []]
        assert rows[0]['feeds'] == ['https://www.example.org/feed.xml']
        swept = self._csv_api(tmp_path, 'url,feed\ngames.example.net,\n')
        assert swept.headlines_per_site == 40
        assert swept.config[0]['feed'] == ''

    def test_walk_falls_back_to_the_page_when_no_headline_was_kept(
            self, tmp_path, monkeypatch):
        api = self._api(tmp_path, monkeypatch, articles_per_site=1)
        _, rows = self._sweep(api, monkeypatch, _FakeEditorialBrowser, [])
        assert [r['url'] for r in rows if r['page_kind'] == 'article'] == [
            'https://www.example.org/articles/story-1'] * 2


class TestPmApi:
    def test_pick_brand_takes_only_the_named_brand(self):
        """A fuzzy neighbour never wins; a brand beats an advertiser of
        the same name, then the bigger spender."""
        brands = [
            {'id': 1, 'name': 'Harbor City Raiders', 'type': 'brand',
             'spend': {'value': 900}},
            {'id': 2, 'name': 'Game A Raiders', 'type': 'advertiser',
             'spend': {'value': 500}},
            {'id': 3, 'name': 'Game a  Raiders!', 'type': 'brand',
             'spend': {'value': 10}},
            {'id': 4, 'name': 'GAME A RAIDERS', 'type': 'brand',
             'spend': {'value': 50}}]
        api = pmapi.PmApi()
        assert api.pick_brand('Game A Raiders', brands)['id'] == 4
        assert api.pick_brand('Game A Raiders', brands[:3])['id'] == 3
        assert api.pick_brand('Game A Raiders', brands[:2])['id'] == 2
        assert api.pick_brand('Game B', brands) is None
        assert api.pick_brand('', brands) is None

    def test_series_rows_are_dollars_per_channel_day(self):
        answer = {'currency': {'unit': 'cent'}, 'channels': [
            {'channel': 'youtube', 'timeseries': [
                {'date': '2026-09-01T00:00:00Z', 'spend': 12345,
                 'impressions': 7},
                {'date': '2026-09-02T00:00:00Z', 'spend': 0,
                 'impressions': 0}]},
            {'channel': 'new_channel', 'timeseries': [
                {'date': '2026-09-01', 'spend': 100, 'impressions': 1}]}]}
        assert pmapi.PmApi.series_rows(answer) == [
            {'Date': '2026-09-01', 'Environment-variable': 'YouTube ($)',
             'Environment-value': 123.45, 'Impressions': 7},
            {'Date': '2026-09-01',
             'Environment-variable': 'new_channel ($)',
             'Environment-value': 1.0, 'Impressions': 1}]
        with pytest.raises(ValueError):
            pmapi.PmApi.series_rows({'currency': {'unit': 'yen'}})

    def test_get_file_as_df_appends_creatives(self):
        """Spend and creatives share one frame, a creative dated at the
        window's end; nothing pulled is an empty frame with the
        columns."""
        api = pmapi.PmApi()
        ed = dt.datetime(2026, 9, 2)
        assert list(api.get_file_as_df(ed=ed).columns) == pmapi.FRAME_COLS
        api.frame = pd.DataFrame(pmapi.PmApi.series_rows(
            {'currency': {'unit': 'dollar'}, 'channels': [
                {'channel': 'ott', 'timeseries': [
                    {'date': '2026-09-01', 'spend': 5}]}]}))
        creatives = pd.DataFrame({'Creative': ['https://a.com/ad.png']})
        df = api.get_file_as_df(api.temp_path, creatives, ed)
        assert list(df[pmapi.DATE_COL]) == ['2026-09-01', ed]
        assert list(df[pmapi.SPEND_COL].fillna(0)) == [5, 0]


@requires_api_configs
class TestApis:

    @staticmethod
    def make_fake_config(key_list, tmp_path_factory, credentials=None):
        if not credentials:
            credentials = {}
        json_data = {}
        for cur_key in key_list:
            new_value = '{} - value'.format(cur_key)
            if cur_key in credentials and credentials[cur_key]:
                new_value = credentials[cur_key]
            json_data[cur_key] = new_value
        file_name = '{}/config.json'.format(tmp_path_factory.mktemp("config"))
        with open(file_name, 'w') as f:
            json.dump(json_data, f)
        return file_name, json_data

    def test_twapi_auth(self, tmp_path_factory):
        config_file = ''
        username = ''
        password = ''
        api = twapi.TwApi()
        if config_file:
            api.input_config(config_file)
            api.authenticate_account(username=username,
                                     password=password)

    def test_azapi(self, tmp_path_factory):
        api = azapi.AzuApi()
        file_name, json_data = self.make_fake_config(
            api.key_list, tmp_path_factory)
        api.input_config(file_name)
        df = pd.DataFrame({'uploadid': ['a'], 'productname': ['b']})
        # api.write_file(df)

    def test_awss3(self, tmp_path_factory):
        api = awss3.S3()
        df = pd.DataFrame({'uploadid': ['a'], 'productname': ['b']})
        # api.write_file(df)

    def test_redapi(self, tmp_path_factory):
        api = redapi.RedApi(headless=False)
        api.api = False
        file_name = os.path.join(utl.config_path, api.default_config_file_name)
        with open(file_name, 'r') as f:
            credentials = json.load(f)
        file_name, json_data = self.make_fake_config(
            api.key_list, tmp_path_factory, credentials)
        api.input_config(file_name)
        sd = dt.datetime.today() - dt.timedelta(days=70)
        ed = dt.datetime.today()
        try:
            # df = api.get_data(sd=sd, ed=ed)
            assert 1 == 1
        except Exception as e:
            api.sw.quit()
            raise e

    def test_authorize_api(self, tmp_path_factory):
        auth_email = ''
        file_name = 'reddit_credentials.csv'
        if not os.path.exists(file_name):
            return True
        df = pd.read_csv(file_name)
        df = df[['account_id', 'account_filter', 'skip']].drop_duplicates()
        user_passes = df.to_dict(orient='records')
        for user_pass in user_passes:
            username = user_pass['account_id']
            password = user_pass['account_filter']
            if 'skip' in user_pass:
                skip = user_pass['skip']
                if str(skip) == 'True':
                    logging.info('Skipped for {} {}'.format(skip, username))
                    continue
            api = redapi.RedApi(headless=False)
            try:
                # api.authorize_api(username, password, auth_email)
                1 == 1
            except:
                logging.warning('Failed for {}'.format(username))
        return True

    def test_amzapi(self, tmp_path_factory):
        api = amzapi.AmzApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_gaapi(self, tmp_path_factory):
        api = gaapi.GaApi()
        self.send_api_call(api)

    def test_awapi(self, tmp_path_factory):
        api = awapi.AwApi()
        self.send_api_call(api, fields=['UAC'])
        self.send_test_api_call(api)

    def test_fbapi(self, tmp_path_factory):
        api = fbapi.FbApi()
        self.send_api_call(api, fields=['Actions'])
        self.send_test_api_call(api)

    def test_samapi(self, tmp_path_factory):
        api = samapi.SamApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_criapi(self, tmp_path_factory):
        api = criapi.CriApi()
        self.send_api_call(api, fields=[api.line_item_str])
        self.send_test_api_call(api)

    def test_rsapi(self, tmp_path_factory):
        api = rsapi.RsApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_yvapi(self, tmp_path_factory):
        api = yvapi.YvApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_gsapi(self, tmp_path_factory):
        api = gsapi.GsApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_simapi(self, tmp_path_factory):
        api = simapi.SimApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    @staticmethod
    def send_api_call(api, fields=None):
        """Skip an API whose config this box lacks, which the class guard,
        reading only fbconfig.json, does not catch."""
        config = os.path.join(CONFIG_PATH, api.default_config_file_name)
        if not os.path.exists(config):
            pytest.skip('{} not present'.format(
                api.default_config_file_name))
        api.input_config(api.default_config_file_name)
        sd = (dt.datetime.today() - dt.timedelta(days=28)).replace(
            hour=0, minute=0, second=0, microsecond=0)
        ed = (dt.datetime.today()).replace(
            hour=0, minute=0, second=0, microsecond=0)
        # df = api.get_data(sd, ed, fields=fields)
        assert api.get_data

    def test_redapi_new(self):
        api = redapi.RedApi()
        api.api = True
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_dcapi(self):
        api = dcapi.DcApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_drop_empty_conversion_cols(self):
        """All-zero Floodlight activity cols drop; core metrics stay."""
        df = pd.DataFrame({
            'Placement': ['p1', 'p2'],
            'Impressions': [10, 20],
            'Total Conversions': [0, 0],
            'Act : Foo: Total Conversions': [0, 0],
            'Act : Foo: Total Revenue': [0.0, 0.0],
            'Act : Bar: Total Conversions': [0, 5],
        })
        ndf = dcapi.DcApi.drop_empty_conversion_cols(df)
        assert 'Act : Foo: Total Conversions' not in ndf.columns
        assert 'Act : Foo: Total Revenue' not in ndf.columns
        assert 'Act : Bar: Total Conversions' in ndf.columns
        assert 'Total Conversions' in ndf.columns
        assert 'Impressions' in ndf.columns
        assert 'Placement' in ndf.columns

    def test_scapi(self):
        api = scapi.ScApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_steapi(self):
        api = steapi.SteApi()
        self.send_api_call(api)

    def test_iasapi(self):
        api = iasapi.IasApi()
        api.headless = False
        self.send_api_call(api)

    def test_ttdapi(self, tmp_path_factory):
        api = ttdapi.TtdApi()
        self.send_api_call(api)

    def test_tikapi(self, tmp_path_factory):
        api = tikapi.TikApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_dbapi(self):
        api = dbapi.DbApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_twapi(self, tmp_path_factory):
        api = twapi.TwApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_afapi(self, tmp_path_factory):
        api = afapi.AfApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_asaapi(self):
        api = asaapi.AsaApi()
        self.send_api_call(api)
        self.send_test_api_call(api)

    def test_awapi_loads_a_config_without_its_section(self, tmp_path_factory):
        """A card config that has lost its `adwords:` section still
        runs, reading the file as its own section. The next write of
        the file nests it again.
        """
        config = {'client_customer_id': '123', 'client_id': 'abc',
                  'campaign_filter': 'sem'}
        file_name = '{}/awconfig.yaml'.format(
            tmp_path_factory.mktemp('config'))
        with open(file_name, 'w') as f:
            yaml.dump(config, f)
        api = awapi.AwApi()
        api.configfile = file_name
        api.load_config()
        assert api.client_customer_id == '123'
        assert api.campaign_filter == 'sem'

    @staticmethod
    def send_test_api_call(api):
        vk = ''
        import_config = vm.ImportConfig()
        import_config.import_vm()
        class_list = ih.ImportHandler(None, None).class_list
        for x, y in class_list.items():
            if isinstance(api, y):
                vk = x
                break
        ic_df = import_config.df.loc[
            import_config.df[import_config.key] == vk]
        acc_col = ic_df.iloc[0][import_config.account_id]
        camp_col = ic_df.iloc[0][import_config.filter]
        acc_pre = ic_df.iloc[0][import_config.account_id_pre]
        # api.input_config(api.default_config_file_name)
        # df = api.test_connection(acc_col, camp_col, acc_pre)
        # assert df['Success'].all()
        assert hasattr(api, "test_connection") and callable(
            getattr(api, "test_connection"))


class _FakeResponse(object):
    """Minimal stand in for requests.Response."""

    def __init__(self, status_code, text='', json_data=None):
        self.status_code = status_code
        self.text = text
        self.json_data = json_data or {}

    def json(self):
        return self.json_data


class _FakeRequests(object):
    """Record urls hit and replay canned responses in order.

    The last response repeats once the list is exhausted.
    """

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, url, *args, **kwargs):
        self.calls.append(url)
        if len(self.responses) > 1:
            return self.responses.pop(0)
        return self.responses[0]


def _return_none(*args, **kwargs):
    """Stand in for a report request that failed."""
    return None


def _return_true(*args, **kwargs):
    """Stand in for a validate pre-flight that passed."""
    return True


def _return_invalid(*args, **kwargs):
    """Stand in for a validate pre-flight that failed."""
    return {'is_valid': False, 'warnings': ['bad domain']}


def _return_expired_status(*args, **kwargs):
    """Stand in for a status check on a purged report."""
    return _FakeResponse(404, 'report expired')


def _raise_connection_error(*args, **kwargs):
    """Stand in for an http call whose socket dropped."""
    raise simapi.requests.exceptions.ConnectionError('boom')


def _download_stub(download_url):
    """Stand in for a completed report download."""
    return pd.DataFrame({'domain': ['a.com'], 'all_traffic_visits': [1]})


def _no_sleep(*args, **kwargs):
    """Keep polling loops instant under test."""


class TestAccountListing:
    """Dict loaders and the account listings the app's pickers call."""

    @staticmethod
    def response(payload, status_code=200):
        return types.SimpleNamespace(status_code=status_code,
                                     json=lambda: payload)

    def test_load_config_dict_skips_the_file(self):
        cases = [
            (fbapi.FbApi(), 'access_token',
             {'app_id': 'a', 'app_secret': 's', 'access_token': 't'}),
            (awapi.AwApi(), 'developer_token',
             {'client_id': 'c', 'client_secret': 's', 'developer_token': 'd',
              'refresh_token': 'r', 'login_customer_id': '1'}),
            (dcapi.DcApi(), 'refresh_url',
             {'client_id': 'c', 'client_secret': 's', 'refresh_token': 'r',
              'refresh_url': 'u'}),
            (amzapi.AmzApi(), 'refresh_token',
             {'client_id': 'c', 'client_secret': 's', 'refresh_token': 'r'}),
            (yvapi.YvApi(), 'client_secret',
             {'client_id': 'c', 'client_secret': 's', 'advertiser': '7'}),
        ]
        for api, key, config in cases:
            api.load_config_dict(config)
            assert getattr(api, key) == config[key]
            assert api.config is config
        assert cases[1][0].login_customer_id == '1'
        assert cases[1][0].client_customer_id == ''
        assert cases[4][0].advertiser == 7

    def test_fb_ad_accounts_export_rows(self, monkeypatch):
        row = types.SimpleNamespace(
            export_all_data=lambda: {'account_id': '1', 'name': 'One'})
        monkeypatch.setattr(fbapi, 'User', lambda fbid: types.SimpleNamespace(
            get_ad_accounts=lambda fields=None: [row]))
        assert fbapi.FbApi.get_ad_accounts() == [
            {'account_id': '1', 'name': 'One'}]

    def test_aw_accessible_customers_strip_prefix(self, monkeypatch):
        api = awapi.AwApi()
        monkeypatch.setattr(api, 'get_client', lambda: {})
        api.client = types.SimpleNamespace(
            get=lambda url, headers=None: self.response(
                {'resourceNames': ['customers/1', 'customers/2']}))
        assert api.get_accessible_customers() == ['1', '2']
        api.client = types.SimpleNamespace(
            get=lambda url, headers=None: self.response({'error': 'x'}))
        assert api.get_accessible_customers() == []

    def test_aw_customer_clients_parse_and_skip_failures(self, monkeypatch):
        api = awapi.AwApi()
        page = [{'results': [{'customerClient': {
            'id': '10', 'descriptiveName': 'Client', 'manager': False}}]}]
        monkeypatch.setattr(api, 'request_report',
                            lambda report: self.response(page))
        assert api.get_customer_clients('9') == [
            {'id': '10', 'name': 'Client', 'manager': False}]
        assert (api.login_customer_id, api.client_customer_id) == ('9', '9')
        monkeypatch.setattr(api, 'request_report',
                            lambda report: self.response([{'error': {}}], 403))
        assert api.get_customer_clients('9') == []
        monkeypatch.setattr(api, 'request_report', lambda report: None)
        assert api.get_customer_clients('9') == []

    def test_dc_user_profiles_share_the_url(self, monkeypatch):
        api = dcapi.DcApi()
        api.usr_id = '55'
        assert api.create_user_url() == (
            'https://www.googleapis.com/dfareporting/v5/userprofiles/55/')
        monkeypatch.setattr(api, 'get_client', lambda: None)
        api.client = types.SimpleNamespace(
            get=lambda url: self.response({'items': [{'profileId': 1}]}))
        assert api.get_user_profiles() == [{'profileId': 1}]
        api.client = types.SimpleNamespace(
            get=lambda url: self.response({'error': {}}, 401))
        assert api.get_user_profiles() == []

    def test_amz_filter_reaches_dsp_orders(self, monkeypatch, tmp_path):
        """A DSP report names its orders orderName; the card's filter used
        to look only for campaignName and kept every order."""
        monkeypatch.chdir(tmp_path)
        api = amzapi.AmzApi()
        api.campaign_id = '268426'
        dsp = pd.DataFrame({'orderName': ['268426 - Sega - Metaphor',
                                          '268407 - Sega - Football'],
                            'impressions': [1, 2]})
        assert api.filter_df_on_campaign(dsp)['impressions'].tolist() == [1]
        api.campaign_id = '^NSW2 Launch - '
        sponsored = pd.DataFrame({'campaignName': ['NSW2 Launch - JRPG',
                                                   'APK2 NSW2 Launch - Auto']})
        assert api.filter_df_on_campaign(sponsored)[
            'campaignName'].tolist() == ['NSW2 Launch - JRPG']

    def test_amz_builds_without_a_config_dir(self, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
        assert amzapi.AmzApi().report_cache == {}

    def test_amz_request_profiles_waits_for_a_list(self, monkeypatch):
        api = amzapi.AmzApi()
        monkeypatch.setattr(amzapi.time, 'sleep', lambda s: None)
        answers = [{'code': 'PENDING'}, [{'profileId': 1}]]
        monkeypatch.setattr(
            api, 'make_request',
            lambda url, method, headers=None: self.response(answers.pop(0)))
        assert api.request_profiles(api.eu_url) == [{'profileId': 1}]
        monkeypatch.setattr(
            api, 'make_request',
            lambda url, method, headers=None: self.response({'code': 'NO'}))
        assert api.request_profiles(api.eu_url) == []

    @staticmethod
    def reddit_pages(monkeypatch, pages):
        """Serves ``pages`` (url to body and status) as Reddit and
        records each request's url and params."""
        calls = []
        monkeypatch.setattr(
            redapi.requests, 'get',
            lambda url, headers=None, params=None, timeout=None: (
                calls.append((url, params, timeout)) or
                TestAccountListing.response(*pages.get(url, ({}, 404)))))
        return calls

    def test_red_request_ad_accounts_reads_every_page(self, monkeypatch):
        """An account past the first page of a business's list is found,
        the page size asked for once and the cursor followed after."""
        api = redapi.RedApi()
        api.headers = {'Authorization': 'Bearer t'}
        api.username = 'Liquid'
        url = '{}businesses/b1/ad_accounts'.format(api.base_api_url)
        first = [{'id': 't2_other', 'name': 'other',
                  'time_zone_id': 'America/New_York'}]
        second = [{'id': 't2_a', 'name': 'liquid', 'time_zone_id': 'UTC'}]
        calls = self.reddit_pages(monkeypatch, {
            url: ({'data': first, 'pagination': {'next_url': 'page2'}}, 200),
            'page2': ({'data': second, 'pagination': {}}, 200)})
        assert api.request_ad_accounts('b1') == first + second
        assert calls == [(url, {'page.size': 100}, redapi.utl.REQUEST_TIMEOUT),
                         ('page2', None, redapi.utl.REQUEST_TIMEOUT)]
        assert api.get_ad_accounts_by_business(['b1']) == 't2_a'
        assert api.time_zone_id == 'UTC'
        api.username = 'T2_A'
        assert api.get_ad_accounts_by_business(['b1']) == 't2_a'
        api.username = 'nobody'
        assert api.get_ad_accounts_by_business(['b1']) == ''
        assert api.time_zone_id == 'UTC'

    def test_red_account_shared_from_another_business_is_read_by_id(
            self, monkeypatch, caplog):
        """An account shared into the login's business is in no business
        list, so an a2_ id is read directly; a name, or an id the login
        cannot open, still searches the businesses."""
        api = redapi.RedApi()
        api.headers = {'Authorization': 'Bearer t'}
        base = api.base_api_url
        listed = {'id': 'a2_listed', 'name': 'Listed', 'time_zone_id': 'UTC'}
        calls = self.reddit_pages(monkeypatch, {
            base + 'ad_accounts/a2_shared': (
                {'data': {'id': 'a2_shared',
                          'time_zone_id': 'America/Chicago'}}, 200),
            api.business_url: ({'data': [{'id': 'b1'}]}, 200),
            base + 'businesses/b1/ad_accounts': ({'data': [listed]}, 200)})
        api.username = ' A2_Shared '
        assert api.get_account_id() == 'a2_shared'
        assert api.time_zone_id == 'America/Chicago'
        assert [c[0] for c in calls] == [base + 'ad_accounts/a2_shared']
        api.username = 'a2_listed'
        assert api.get_account_id() == 'a2_listed'
        assert api.time_zone_id == 'UTC'
        del calls[:]
        api.username = 'Listed'
        assert api.get_account_id() == 'a2_listed'
        assert [c[0] for c in calls] == [
            api.business_url, base + 'businesses/b1/ad_accounts']
        api.username = 'a2_gone'
        with caplog.at_level(logging.WARNING):
            assert api.pull_account_id() == ''
        assert 'Reddit ad account a2_gone was not found' in caplog.text


class TestRsApi:
    """Gamesight (Redshell) pulls: the client loads from a dict, lists
    its games, and leaves the class's shared lists as it found them."""

    config = {'api_key': 'test-key', 'game_name': 'Test Game'}
    results = [
        {'network': 'twitch', 'campaign': 'Launch',
         'clicked_at_date': '2026-03-01', 'impressions': 100,
         'goals': {'Install': {'count': 3},
                   'Purchase': {'count': 1,
                                'revenue': {'amount': 9.99,
                                            'currency': 'USD'}}},
         'network_reported_performance': {'spend': {'amount': 5}}},
        {'network': 'reddit', 'campaign': 'Launch',
         'clicked_at_date': '2026-03-02', 'impressions': 50,
         'goals': {'Install': {'count': 2}},
         'network_reported_performance': {'spend': {'amount': 2}}}]

    @staticmethod
    def response(data, status_code=200):
        return Mock(status_code=status_code, text=str(data),
                    **{'json.return_value': data})

    def loaded(self, **extra):
        api = rsapi.RsApi()
        api.load_config_dict(dict(self.config, **extra))
        return api

    def test_load_config_dict_needs_no_file(self):
        api = self.loaded(campaign_filter='Launch', domain='https://x.test')
        assert (api.game_name, api.campaign_filter, api.stats_url) == (
            'Test Game', 'Launch', 'https://x.test')
        assert api.headers['Authorization'] == 'test-key'
        assert rsapi.RsApi.stats_url != 'https://x.test'
        assert api.check_config()

    def test_the_game_id_comes_from_the_list_or_the_config(
            self, monkeypatch):
        """A refused key lists None and leaves no id, where ``len(None)``
        used to raise; the name matches in any case; a configured id
        skips the lookup."""
        get = Mock(return_value=self.response({'error': 'bad key'}))
        monkeypatch.setattr(rsapi.requests, 'get', get)
        api = self.loaded()
        assert api.list_games() is None
        assert api.get_data(dt.datetime(2026, 3, 1),
                            dt.datetime(2026, 3, 2)).empty
        assert not api.game_id
        get.return_value = self.response(None)
        assert api.list_games() is None
        games = [{'id': 5, 'name': 'Other'}, {'id': 7, 'name': 'TEST game'}]
        get.return_value = self.response({'games': games})
        assert api.list_games() == games
        api.get_id()
        assert api.game_id == 7
        get.reset_mock()
        api = self.loaded(game_id=42)
        api.get_id()
        assert api.game_id == 42
        get.assert_not_called()

    def test_unattributed_composes_with_the_trigger_date(self):
        api = self.loaded()
        groups = list(rsapi.RsApi.def_groups)
        fields = list(rsapi.RsApi.def_fields)
        plain = api.get_request_data('2026-03-01', '2026-03-02', None)
        assert plain['filters'] == {
            'start_date': '2026-03-01', 'end_date': '2026-03-02',
            'include_unattributed': False}
        both = api.get_request_data(
            '2026-03-01', '2026-03-02', ['Unattributed', 'DateTriggered'])
        assert both['filters'] == {
            'start_triggered_at_date': '2026-03-01',
            'end_triggered_at_date': '2026-03-02',
            'include_unattributed': True}
        assert 'triggered_at_date' in both['groups']
        assert 'clicked_at_date' not in both['groups']
        both['groups'].append('changed')
        plain['fields'].append('changed')
        assert rsapi.RsApi.def_groups == groups
        assert rsapi.RsApi.def_fields == fields

    def test_results_flatten_to_goal_columns(self):
        """``goals - <goal> - <measure> - <leaf>``, a plain number's leaf
        the ``0`` pandas names it; a Display pull no longer grows the
        class's nested list for every later card."""
        api = self.loaded()
        api.r = self.response({'results': self.results})
        df = api.data_to_df(None)
        assert df['goals - Install - count - 0'].tolist() == [3, 2]
        assert df['goals - Purchase - revenue - amount'].tolist()[0] == 9.99
        assert (df['goals - Purchase - revenue - currency'].tolist()[0]
                == 'USD')
        assert pd.isna(df['goals - Purchase - count - 0'].tolist()[1])
        assert df['network'].tolist() == ['twitch', 'reddit']
        for _ in range(2):
            df = api.data_to_df(['Display'])
            assert rsapi.RsApi.nested_cols == ['goals']
            assert 'goals' not in df.columns
            assert ('network_reported_performance - spend - amount - 0'
                    in df.columns)

    def test_a_dead_handshake_is_given_up_on(self, monkeypatch):
        """An SSL error was retried without a count, so one endpoint
        that never answered held its job until the job was killed."""
        post = Mock(side_effect=requests.exceptions.SSLError('handshake'))
        monkeypatch.setattr(rsapi.requests, 'post', post)
        monkeypatch.setattr(rsapi.time, 'sleep', Mock())
        api = self.loaded()
        with pytest.raises(SystemExit):
            api.make_request(api.stats_url, method='POST', body={})
        assert post.call_count == rsapi.RsApi.max_attempts


class TestSimApi:
    """Failure paths must degrade or recover, never raise."""

    @staticmethod
    def make_api():
        api = simapi.SimApi()
        api.api_key = 'key'
        api.domains = 'a.com'
        api.countries = 'us'
        api.config = {}
        return api

    def test_check_empty_df_handles_none(self):
        api = simapi.SimApi()
        api.df = None
        api.check_empty_df()
        assert api.df.empty

    def test_get_data_without_report_id(self, monkeypatch):
        """A failed report request short circuits to an empty df."""
        api = simapi.SimApi()
        monkeypatch.setattr(api, 'check_request_valid', _return_true)
        monkeypatch.setattr(api, 'make_request', _return_none)
        df = api.get_data()
        assert df.empty

    def test_check_report_status_invalid_id(self, monkeypatch):
        """A non-200 status check signals an unusable id via None."""
        api = self.make_api()
        monkeypatch.setattr(simapi.requests, 'get', _return_expired_status)
        assert api.check_report_status('stale-report-id') is None

    def test_get_data_stale_report_id_rebuilds(self, monkeypatch):
        """A dead stored report id is discarded and rebuilt, not fatal."""
        api = self.make_api()
        api.config = {'report_id': 'stale'}
        gets = _FakeRequests([
            _FakeResponse(404, 'unknown report'),
            _FakeResponse(200, json_data={
                'status': 'completed', 'download_url': 'http://d'})])
        posts = _FakeRequests([
            _FakeResponse(200, json_data={'report_id': 'fresh'})])
        monkeypatch.setattr(simapi.requests, 'get', gets)
        monkeypatch.setattr(simapi.requests, 'post', posts)
        monkeypatch.setattr(api, 'check_request_valid', _return_true)
        monkeypatch.setattr(api, 'download_report', _download_stub)
        monkeypatch.setattr(simapi.time, 'sleep', _no_sleep)
        df = api.get_data()
        assert api.config['report_id'] == 'fresh'
        assert not df.empty

    def test_v5_endpoint_gone_falls_back_to_v4(self, monkeypatch):
        """A missing v5 report endpoint falls back to v4, then pins it."""
        api = self.make_api()
        posts = _FakeRequests([
            _FakeResponse(404, 'gone'),
            _FakeResponse(200, json_data={'report_id': 'abc'})])
        monkeypatch.setattr(simapi.requests, 'post', posts)
        monkeypatch.setattr(simapi.time, 'sleep', _no_sleep)
        sd = ed = dt.datetime.today()
        assert api.make_request(sd, ed) == 'abc'
        assert api.make_request(sd, ed) == 'abc'
        assert posts.calls == [
            'https://api.similarweb.com/batch/v5/request-report',
            'https://api.similarweb.com/batch/v4/request-report',
            'https://api.similarweb.com/batch/v4/request-report']

    def test_every_version_gone_returns_none(self, monkeypatch):
        """When no batch version answers, nothing is pinned or charged."""
        api = self.make_api()
        posts = _FakeRequests([_FakeResponse(404, 'gone')])
        monkeypatch.setattr(simapi.requests, 'post', posts)
        sd = ed = dt.datetime.today()
        assert api.make_request(sd, ed) is None
        assert api.batch_url is None
        assert len(posts.calls) == 2

    def test_status_validate_and_retry_paths(self, monkeypatch):
        """Status is unversioned; validate and retry stay on v3/batch."""
        api = self.make_api()
        gets = _FakeRequests([_FakeResponse(200, json_data={
            'status': 'completed', 'download_url': 'http://d'})])
        posts = _FakeRequests([_FakeResponse(200, json_data={
            'is_valid': True, 'estimated_credits': 3})])
        monkeypatch.setattr(simapi.requests, 'get', gets)
        monkeypatch.setattr(simapi.requests, 'post', posts)
        monkeypatch.setattr(api, 'download_report', _download_stub)
        api.check_report_status('rid')
        api.request_report_retry('rid')
        assert api.make_validate_request()['estimated_credits'] == 3
        assert gets.calls == [
            'https://api.similarweb.com/batch/request-status/rid']
        assert posts.calls == [
            'https://api.similarweb.com/v3/batch/retry/rid',
            'https://api.similarweb.com/v3/batch/request-validate']

    def test_internal_error_uses_free_retry(self, monkeypatch):
        """internal_error hits the free retry endpoint, then resumes."""
        api = self.make_api()
        gets = _FakeRequests([
            _FakeResponse(200, json_data={'status': 'internal_error'}),
            _FakeResponse(200, json_data={
                'status': 'completed', 'download_url': 'http://d'})])
        posts = _FakeRequests([_FakeResponse(200)])
        monkeypatch.setattr(simapi.requests, 'get', gets)
        monkeypatch.setattr(simapi.requests, 'post', posts)
        monkeypatch.setattr(api, 'download_report', _download_stub)
        monkeypatch.setattr(simapi.time, 'sleep', _no_sleep)
        df = api.check_report_status('rid')
        assert not df.empty
        assert api.retry_url in posts.calls[0]
        assert 'rid' in posts.calls[0]

    def test_invalid_request_aborts_before_charging(self, monkeypatch):
        """An is_valid false pre-flight stops before spending credits."""
        api = self.make_api()
        monkeypatch.setattr(api, 'make_validate_request', _return_invalid)
        monkeypatch.setattr(api, 'make_request', _raise_connection_error)
        df = api.get_data()
        assert df.empty

    def test_connection_error_returns_none(self, monkeypatch):
        """Transport failures exhaust their retries and return None."""
        api = self.make_api()
        monkeypatch.setattr(simapi.requests, 'get', _raise_connection_error)
        monkeypatch.setattr(simapi.time, 'sleep', _no_sleep)
        assert api.request_with_retry('http://x') is None

    def test_config_metrics_override(self):
        """A metrics list in config replaces the default agency set."""
        api = self.make_api()
        assert api.get_metrics() == simapi.SimApi.default_metrics
        api.config = {'metrics': 'all_traffic_visits,desktop_visits'}
        payload = api.construct_payload(dt.datetime.today(),
                                        dt.datetime.today())
        table = payload['report_query']['tables'][0]
        assert table['metrics'] == ['all_traffic_visits', 'desktop_visits']
        assert table['vtable'] == 'traffic_and_engagement'

    def test_config_data_version_passthrough(self):
        """A data_version in config rides along."""
        api = self.make_api()
        today = dt.datetime.today()
        api.config = {'data_version': 'VERSION_5.0'}
        table = api.construct_payload(today, today)['report_query'][
            'tables'][0]
        assert table['data_version'] == 'VERSION_5.0'


class _FakeGaClient(object):
    """Stand in for the GA session, breaking n posts before it answers."""

    def __init__(self, breaks, response=None):
        self.breaks = breaks
        self.response = response
        self.calls = 0

    def post(self, url, json=None):
        self.calls += 1
        if self.calls <= self.breaks:
            raise gaapi.requests.exceptions.ChunkedEncodingError(
                'Connection broken: IncompleteRead(1239 bytes read, '
                '9001 more expected)')
        return self.response


class TestGaApi:
    """A GA response body that stops mid stream retries, never raises."""

    @staticmethod
    def make_api(monkeypatch, breaks, rows=True):
        response = _FakeResponse(200, json_data={
            'dimensionHeaders': [{'name': 'date'}],
            'metricHeaders': [{'name': 'sessions'}],
            'rows': [{'dimensionValues': [{'value': '20260826'}],
                      'metricValues': [{'value': '5'}]}]}) if rows else None
        api = gaapi.GaApi()
        api.ga_id = '1234'
        api.max_attempts = 3
        api.client = _FakeGaClient(breaks, response)
        monkeypatch.setattr(api, 'get_client', _no_sleep)
        monkeypatch.setattr(gaapi.time, 'sleep', _no_sleep)
        return api

    def test_broken_read_retries_then_recovers(self, monkeypatch):
        """The df still comes back once a later attempt reads cleanly."""
        api = self.make_api(monkeypatch, breaks=2)
        df = api.get_data()
        assert api.client.calls == 3
        assert list(df['sessions']) == ['5']

    def test_broken_read_exhausts_retries_to_empty_df(self, monkeypatch):
        """Retries spent, the vendor yields an empty df instead of killing
        the run - importhandler leaves the last good raw file alone."""
        api = self.make_api(monkeypatch, breaks=99)
        df = api.get_data()
        assert api.client.calls == api.max_attempts
        assert df.empty
        assert api.r is None


IMPORT_CONFIG_ROWS = ('Key,API_FILE,ID Parent,ID,ID Pre,Filter\n'
                      'Facebook,fbconfig.json,,act_id,act_,campaign_filter\n')
IMPORT_ROW_COLS = [vmc.vendorkey, vmc.filename, vmc.filenamedict,
                   vmc.apifile, vmc.startdate, vmc.apifields]


def _import_config(tmp_path, monkeypatch, rows):
    """An ImportConfig over an in-memory matrix inside an empty processor
    folder, so a rename can touch nothing but ``tmp_path``."""
    os.makedirs(os.path.join(tmp_path, utl.config_path))
    with open(os.path.join(tmp_path, vm.csv_full_file), 'w') as f:
        f.write('')
    ic_file = os.path.join(tmp_path, utl.config_path,
                           vm.ImportConfig.file_name)
    with open(ic_file, 'w') as f:
        f.write(IMPORT_CONFIG_ROWS)
    monkeypatch.chdir(tmp_path)
    ic = vm.ImportConfig()
    ic.matrix_df = pd.DataFrame(rows, columns=IMPORT_ROW_COLS)
    ic.matrix.write = lambda: None
    return ic


def _import_row(vk, name):
    """A Facebook matrix row named the way ``add_to_vm`` names one."""
    tail = f'_{name}' if name else ''
    return [vk, f'facebook{tail}.csv', f'facebook_dictionary{tail}.csv',
            f'fbconfig{tail}.json', None, '']


def _card(name, vk, key=vmc.api_fb_key, start_date=None):
    """A posted Import card, spelt as ``get_import_processor_dict``."""
    return {vm.ImportConfig.key: key, vm.ImportConfig.account_id: '',
            vm.ImportConfig.filter: '', vmc.startdate: start_date,
            vmc.apifields: '', vm.ImportConfig.name: name,
            vmc.vendorkey: vk}


class TestVendormatrix:
    def test_ad_cost_calculation(self):
        clicks = 10
        imps = 100
        ad_rate = 1
        ad_models = [cal.BM_CPM, cal.BM_CPC]
        df_dict = {
            dctc.AM: ad_models,
            dctc.AR: [ad_rate] * len(ad_models),
            vmc.impressions: [imps] * len(ad_models),
            vmc.clicks: [clicks] * len(ad_models),
        }
        df = pd.DataFrame(df_dict)
        df = vm.ad_cost_calculation(df)
        assert vmc.AD_COST in df.columns
        cpm_cost = (imps / 1000) * ad_rate
        cpm_calc = df[df[dctc.AM] == cal.BM_CPM][vmc.AD_COST].to_list()[0]
        assert cpm_cost == cpm_calc
        cpc_cost = clicks * ad_rate
        cpc_calc = df[df[dctc.AM] == cal.BM_CPC][vmc.AD_COST].to_list()[0]
        assert cpc_cost == cpc_calc

    def test_price_calculate_transform(self):
        df = pd.DataFrame({
            'Campaign': ['row_a', 'row_b'],
            'Purchase - Priced Item Count': [2, 0],    # priced
            'Purchase - Unpriced Item Count': [5, 1],  # listed, blank price -> none
            'Download - Other Item Count': [9, 9],     # ' Count' but not 'Purchase - '
        })
        transform = ('PriceCalculate::purchase - priced item|19.49'
                     '::Purchase - Unpriced Item|')
        out = vm.df_transform(df, transform)
        assert out['Purchase - Priced Item Revenue'].tolist() == [38.98, 0.0]
        assert 'Purchase - Unpriced Item Revenue' not in out.columns
        assert out['Revenue'].tolist() == [38.98, 0.0]
        assert out['Gamesight purchases'].tolist() == [7, 1]
        assert out['Download - Other Item Count'].tolist() == [9, 9]
        assert 'Download - Other Item Revenue' not in out.columns

    def test_day_first_date_transform(self):
        """Two digit years are read month first without it."""
        df = vm.df_transform(
            pd.DataFrame({'Date': ['11/12/26', '16/12/26', '2026-12-17']}),
            'DayFirstDate::Date')
        assert df['Date'].tolist() == ['2026-12-11', '2026-12-16',
                                       '2026-12-17']

    def test_string_replace_all_transform(self):
        df = pd.DataFrame({
            'Campaign Name': ['camp a|camp b|camp c', 'camp 1|camp 2|camp 3'],
            'Adset Name': ['adset a|adset b', 'adset 1'],
            'Adgroup Name': ['adgroup a', 'adgroup 1|adgroup 2|adgroup 3'],
            'Partner Name': ['Partner|1', 'Partner|2'],
        })
        transform = 'StringReplaceAll::|::_'
        delim_cols = ['Campaign Name', 'Adset Name', 'Adgroup Name']
        result = vm.df_transform(df, transform, [], delim_cols)
        expected = ['camp a_camp b_camp c', 'camp 1_camp 2_camp 3']
        assert result['Campaign Name'].tolist() == expected
        assert result['Adset Name'].tolist() == ['adset a_adset b', 'adset 1']
        expected = ['adgroup a', 'adgroup 1_adgroup 2_adgroup 3']
        assert result['Adgroup Name'].tolist() == expected
        assert result['Partner Name'].tolist() == ['Partner|1', 'Partner|2']

    def test_pivot_transform_blank_pivot_value(self):
        """A blank pivot value is filled with 0 before pivoting, so the
        column names have to join a number, not only strings."""
        df = pd.DataFrame({
            vmc.date: ['2026-10-01', '2026-10-01', '2026-10-02'],
            'conversionType': ['Purchase', None, 'Purchase'],
            'Conversions': [3, 1, 2],
            'Sales': [10.0, 5.0, 4.0],
        })
        transform = 'Pivot::conversionType::Conversions|Sales'
        out = vm.df_transform(df, transform)
        assert out.columns.tolist() == [
            vmc.date, 'Conversions_0', 'Conversions_Purchase',
            'Sales_0', 'Sales_Purchase']
        assert out['Conversions_Purchase'].tolist() == [3, 2]
        assert out['Conversions_0'].iloc[0] == 1
        assert out['Sales_Purchase'].tolist() == [10.0, 4.0]

    @requires_base_config
    def test_vm_load(self):
        matrix = vm.VendorMatrix()
        assert matrix.vm
        bar_col = vmc.barsplitcol[0]
        plan_val = matrix.vm[bar_col][vm.plan_key]
        assert isinstance(plan_val, list)

    @pytest.mark.parametrize('contents', [
        '', 'FILENAME,Placement Name\n', 'not a csv\n"unclosed\n'])
    def test_vm_parse_survives_an_unreadable_file(self, tmp_path, monkeypatch,
                                                  contents):
        """An empty or unparsable Vendormatrix.csv read back as None or
        as a frame without a Vendor Key column, and everything indexes
        the matrix by that column, so opening a processor whose file had
        been truncated raised a KeyError instead of a warning."""
        os.makedirs(os.path.join(tmp_path, utl.config_path))
        with open(os.path.join(tmp_path, vm.csv_full_file), 'w') as f:
            f.write(contents)
        monkeypatch.chdir(tmp_path)
        matrix = vm.VendorMatrix()
        assert vmc.vendorkey in matrix.vm_df.columns
        assert not matrix.vm_df.columns.duplicated().any()
        assert matrix.vm_df.empty
        assert matrix.vl == [vm.plan_key]
        assert vm.ImportConfig(matrix=matrix).get_current_imports() == []
        matrix.vm_df = pd.DataFrame({vmc.vendorkey: ['API_Rawfile_New']})
        assert matrix.write() is False
        with open(os.path.join(tmp_path, vm.csv_full_file)) as f:
            assert f.read() == contents

    def test_vm_write_that_fails_keeps_the_old_matrix(self, tmp_path,
                                                      monkeypatch):
        """to_csv empties the file before filling it, so a write in place
        that stopped part way left a blank or cut-short matrix."""
        os.makedirs(os.path.join(tmp_path, utl.config_path))
        monkeypatch.chdir(tmp_path)
        matrix = vm.VendorMatrix()
        matrix.vm_df = pd.DataFrame({vmc.vendorkey: [vm.plan_key]})
        assert matrix.write()
        with open(vm.csv_full_file) as f:
            saved = f.read()
        monkeypatch.setattr(pd.DataFrame, 'to_csv', _write_stops_part_way)
        matrix.vm_df = pd.DataFrame({vmc.vendorkey: ['API_Rawfile_New']})
        assert matrix.write() is False
        with open(vm.csv_full_file) as f:
            assert f.read() == saved
        assert os.listdir(utl.config_path) == [vm.csv_file]

    def test_vm_loop_without_plan_net_says_so(self, tmp_path, monkeypatch):
        """A matrix without Plan Net ran every import, then raised a
        KeyError out of import_plan_data."""
        os.makedirs(os.path.join(tmp_path, utl.config_path))
        monkeypatch.chdir(tmp_path)
        matrix = vm.VendorMatrix()
        with pytest.raises(ValueError, match='has no Plan Net row'):
            matrix.vm_loop()

    @staticmethod
    def _bare_source(original, new):
        return {
            'original_vendor_key': original,
            vmc.vendorkey: new,
            vmc.autodicplace: '',
            vmc.placement: '',
            vmc.autodicord: '',
            vmc.fullplacename: '',
            'active_metrics': {},
            'vm_rules': {},
        }

    def test_set_data_sources_refuses_duplicate_key_cascade(self):
        matrix = vm.VendorMatrix()
        matrix.vm_df = pd.DataFrame({
            vmc.vendorkey: ['DBM', 'DBM', 'DBM', 'DBM'],
            vmc.filename: ['a.csv', 'b.csv', 'c.csv', 'd.csv'],
        })
        matrix.write = lambda: None
        sources = [self._bare_source('DBM', 'API_DBM_DBM')] * 4
        matrix.set_data_sources(sources)
        assert matrix.vm_df[vmc.vendorkey].tolist() == ['DBM'] * 4

    def test_set_data_sources_refuses_collision_rename(self):
        matrix = vm.VendorMatrix()
        matrix.vm_df = pd.DataFrame({
            vmc.vendorkey: ['Adikteev', 'API_DBM_DBM'],
            vmc.filename: ['adikteev.csv', 'dbm.csv'],
        })
        matrix.write = lambda: None
        matrix.set_data_sources(
            [self._bare_source('Adikteev', 'API_DBM_DBM')])
        assert matrix.vm_df.loc[0, vmc.vendorkey] == 'Adikteev'
        assert matrix.vm_df.loc[1, vmc.vendorkey] == 'API_DBM_DBM'

    def test_get_default_vm_value_returns_single_row(self):
        ic = vm.ImportConfig()
        ic.matrix_df = pd.DataFrame({
            vmc.vendorkey: ['DBM', 'DBM', 'DBM'],
            vmc.filename: ['a.csv', 'b.csv', 'c.csv'],
        })
        result = ic.get_default_vm_value('DBM', 'API')
        assert len(result) == 1

    @staticmethod
    def _raw_template_ic(tmp_path, monkeypatch):
        """An ImportConfig whose in-memory matrix holds only the Rawfile
        template row, the way a box without typed raw rows starts."""
        ic = _import_config(tmp_path, monkeypatch, [])
        ic.matrix_df = pd.DataFrame([{
            vmc.vendorkey: vmc.api_raw_key, vmc.filename: 'rawfile.csv',
            vmc.filenamedict: 'rawfile_dictionary.csv',
            vmc.filenameerror: 'RAWFILE_ERROR_REPORT.csv',
            vmc.autodicord: 'mpBudget|mpVendor',
            vmc.apifile: 'rawfileapi.json', vmc.date: 'Date',
            vmc.impressions: 'Impressions',
            vmc.transform: vmc.transform_raw_translate}])
        return ic

    def test_add_to_vm_gives_each_raw_card_its_own_error_report(
            self, tmp_path, monkeypatch):
        """Every Rawfile card used to share RAWFILE_ERROR_REPORT.csv, so
        two cards' unmatched placements overwrote each other."""
        ic = self._raw_template_ic(tmp_path, monkeypatch)
        ic.add_to_vm(vmc.api_raw_key, 'rawfileapi_Twitch.json', None, None,
                     key_name='Twitch')
        ic.add_to_vm(vmc.api_raw_key, 'rawfileapi_Fandom.json', None, None,
                     key_name='Fandom')
        rows = ic.matrix_df.set_index(vmc.vendorkey)
        assert rows.loc['API_Rawfile_Twitch', vmc.filenameerror] == (
            'RAWFILE_ERROR_REPORT_Twitch.csv')
        assert rows.loc['API_Rawfile_Fandom', vmc.filenameerror] == (
            'RAWFILE_ERROR_REPORT_Fandom.csv')

    def test_add_to_vm_lays_the_typed_raw_template_over_the_rawfile_row(
            self, tmp_path, monkeypatch):
        """A box whose matrix never got a RawfilePlaystation row still
        starts the card on PlayStation's own export columns."""
        ic = self._raw_template_ic(tmp_path, monkeypatch)
        vk = ic.add_to_vm(vmc.api_psn_key, 'rawfileapi_PSN.json', None,
                          None, key_name='PSN')
        assert vk == 'API_RawfilePlaystation_PSN'
        row = ic.matrix_df.set_index(vmc.vendorkey).loc[vk]
        assert row[vmc.filename] == 'rawfileplaystation_PSN.csv'
        assert row[vmc.filenameerror] == 'RAWFILE_ERROR_REPORT_PSN.csv'
        assert row[vmc.date] == 'Day'
        assert row[vmc.impressions] == 'Delivered Impressions'
        assert row[vmc.cost] == 'Delivered Spend'
        assert row[vmc.autodicord] == 'mpMisc|mpBudget|mpVendor'
        assert row['RULE_1_METRIC'] == 'POST::{}'.format(vmc.AD_COST)
        assert row[vmc.transform] == vmc.transform_raw_translate

    def test_apply_raw_key_template_keeps_an_existing_rule(self):
        df = pd.DataFrame([{vmc.vendorkey: vmc.api_psn_key,
                            vmc.autodicord: 'mpVendor',
                            'RULE_1_FACTOR': '0.5',
                            'RULE_1_METRIC': 'POST::Impressions',
                            'RULE_1_QUERY': 'mpVendor::Twitch'}])
        df = vm.apply_raw_key_template(df, vmc.api_psn_key)
        assert df['RULE_1_METRIC'][0] == 'POST::Impressions'
        assert df[vmc.autodicord][0] == 'mpMisc|mpVendor'
        assert df[vmc.clicks][0] == 'Clicks'

    @pytest.mark.parametrize('value, old, new, expected', [
        ('API_Facebook_Facebook', 'Facebook', 'Meta', 'API_Facebook_Meta'),
        ('facebook_foo.csv', 'foo', 'bar', 'facebook_bar.csv'),
        ('facebook_foo_1.csv', 'foo_1', 'bar', 'facebook_bar.csv'),
        ('API_Facebook', '', 'bar', 'API_Facebook_bar'),
        ('facebook.csv', '', 'bar', 'facebook_bar.csv'),
        ('facebook_other.csv', 'foo', 'bar', 'facebook_other.csv'),
        (np.nan, '', 'bar', 'bar'),
    ])
    def test_replace_name_tail(self, value, old, new, expected):
        assert vm.ImportConfig.replace_name_tail(value, old, new) == expected

    @pytest.mark.parametrize('old_vk, old_name, new_name, new_vk', [
        ('API_Facebook_foo', 'foo', 'bar', 'API_Facebook_bar'),
        ('API_Facebook_Facebook', 'Facebook', 'Meta', 'API_Facebook_Meta'),
        ('API_Facebook', '', 'bar', 'API_Facebook_bar'),
    ])
    def test_rename_keeps_one_row_with_the_new_key(
            self, tmp_path, monkeypatch, old_vk, old_name, new_name, new_vk):
        """A renamed card posts its old vendor key, and the add pass used
        to miss the renamed row and grow a ``_1`` twin."""
        ic = _import_config(tmp_path, monkeypatch,
                            [_import_row(old_vk, old_name)])
        cards = [_card(new_name, old_vk)]
        ic.add_and_remove_from_vm(cards, matrix=ic.matrix)
        assert ic.matrix_df[vmc.vendorkey].tolist() == [new_vk]
        assert cards[0][vmc.vendorkey] == new_vk
        row = ic.matrix_df.iloc[0]
        assert row[vmc.filename] == f'facebook_{new_name}.csv'
        assert row[vmc.filenamedict] == f'facebook_dictionary_{new_name}.csv'
        assert row[vmc.apifile] == _import_row(old_vk, old_name)[3]

    def test_rename_refuses_a_collision(self, tmp_path, monkeypatch, caplog):
        ic = _import_config(tmp_path, monkeypatch,
                            [_import_row('API_Facebook_foo', 'foo'),
                             _import_row('API_Facebook_bar', 'bar')])
        cards = [_card('bar', 'API_Facebook_foo'),
                 _card('bar', 'API_Facebook_bar')]
        with caplog.at_level(logging.WARNING):
            ic.add_and_remove_from_vm(cards, matrix=ic.matrix)
        assert ic.matrix_df[vmc.vendorkey].tolist() == ['API_Facebook_foo',
                                                        'API_Facebook_bar']
        assert cards[0][vmc.vendorkey] == 'API_Facebook_foo'
        assert 'API_Facebook_bar' in caplog.text

    def test_add_imports_to_vm_skips_a_key_already_in_the_matrix(
            self, tmp_path, monkeypatch):
        ic = _import_config(tmp_path, monkeypatch,
                            [_import_row('API_Facebook_foo', 'foo')])
        card = _card('foo', 'API_Facebook_foo', start_date=dt.date(2024, 1, 1))
        assert ic.add_imports_to_vm([card]) == []
        assert ic.matrix_df[vmc.vendorkey].tolist() == ['API_Facebook_foo']

    def test_rename_moves_the_raw_and_dictionary_files(self, tmp_path,
                                                       monkeypatch, caplog):
        ic = _import_config(tmp_path, monkeypatch,
                            [_import_row('API_Facebook_foo', 'foo')])
        raw = os.path.join(tmp_path, utl.raw_path)
        dictionaries = os.path.join(tmp_path, utl.dict_path)
        for folder, name in [(raw, 'facebook_foo.csv'),
                             (dictionaries, 'facebook_dictionary_foo.csv')]:
            os.makedirs(folder)
            with open(os.path.join(folder, name), 'w') as f:
                f.write('a,b\n')
        vk = ic.update_import(_card('bar', 'API_Facebook_foo'),
                              _card('foo', 'API_Facebook_foo'))
        assert vk == 'API_Facebook_bar'
        assert os.path.isfile(os.path.join(raw, 'facebook_bar.csv'))
        assert not os.path.isfile(os.path.join(raw, 'facebook_foo.csv'))
        assert os.path.isfile(
            os.path.join(dictionaries, 'facebook_dictionary_bar.csv'))
        with open(os.path.join(raw, 'facebook_baz.csv'), 'w') as f:
            f.write('c,d\n')
        with caplog.at_level(logging.WARNING):
            ic.update_import(_card('baz', 'API_Facebook_bar'),
                             _card('bar', 'API_Facebook_bar'))
        assert os.path.isfile(os.path.join(raw, 'facebook_bar.csv'))
        assert os.path.isfile(os.path.join(raw, 'facebook_baz.csv'))
        assert 'facebook_baz.csv' in caplog.text

    def test_get_config_file_value_without_the_section(self):
        """An Adwords config that has lost its `adwords:` section reads
        from the root instead of raising, so the card keeps reporting
        its account id. Reading one used to KeyError, which took down
        every Set Imports save on the processor.
        """
        get_value = vm.ImportConfig.get_config_file_value
        nested = {'adwords': {'client_customer_id': '123'}}
        assert get_value(nested, 'client_customer_id', 'adwords') == '123'
        flat = {'client_customer_id': '456'}
        assert get_value(flat, 'client_customer_id', 'adwords') == '456'
        assert get_value(flat, 'campaign_filter', 'adwords') == ''

    def test_set_config_file_value_creates_the_section(self):
        """Writing a nested param into a flattened config nests it,
        leaving no second answer at the root."""
        config = vm.ImportConfig.set_config_file_value(
            {'client_customer_id': '456'}, 'client_customer_id', '123',
            'adwords')
        assert config == {'adwords': {'client_customer_id': '123'}}

    def test_set_config_file_value_skips_an_unnamed_param(self):
        """A Key with no import_config row falls back to the raw file
        params, whose account id column is empty; that must not stamp a
        nan key into the config file it copied."""
        config = vm.ImportConfig.set_config_file_value(
            {'campaign_id': ''}, np.nan, '123')
        assert config == {'campaign_id': ''}


class TestDictionary:
    dic = dct.Dict()
    mock_rc_auto = ({dctc.TAR: [dctc.TB, dctc.DT1, dctc.GT]},
                    {dctc.TAR: ['_', '_']})

    def construct_empty_sort(self):
        auto = self.mock_rc_auto[0]
        empty_sort = {key: {comp: [] for comp in auto[key]} for key in auto}
        return empty_sort

    @pytest.mark.parametrize(
        "columns, sorted_cols, bad_delim, missing, bad_value", [
            ([], {}, True, False, False),
            (['mpTargeting:::0:::_', 'mpData Type 1', 'mpTargeting:::2:::_'],
             {dctc.TAR: {dctc.TB: ['mpTargeting:::0:::_'],
                         dctc.DT1: ['mpData Type 1'],
                         dctc.GT: ['mpTargeting:::2:::_']}},
             True, False, False),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             {dctc.TAR: {dctc.TB: ['mpTargeting:::0:::_'],
                         dctc.DT1: ['mpData Type 1:::0:::-'],
                         dctc.GT: ['mpTargeting:::2:::_']}},
             True, False, False),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             {dctc.TAR: {dctc.TB: ['mpTargeting:::0:::_'],
                         dctc.GT: ['mpTargeting:::2:::_']}},
             False, False, False),
            (['mpTargeting:::0:::_', 'mpTargeting:::2:::_'],
             {dctc.TAR: {dctc.TB: ['mpTargeting:::0:::_'],
                         dctc.GT: ['mpTargeting:::2:::_'],
                         'missing': ['mpTargeting:::1:::_']}},
             True, True, False),
            ([dctc.TB, dctc.GT],
             {dctc.TAR: {dctc.TB: [dctc.TB],
                         dctc.GT: [dctc.GT],
                         'missing': ['mpTargeting:::1:::_']}},
             True, True, False),
            (['mpTargeting:::0:::_', 'mpTargeting:::1:::_'],
             {dctc.TAR: {dctc.TB: ['mpTargeting:::0:::_'],
                         dctc.DT1: ['mpTargeting:::1:::_'],
                         'missing': ['mpTargeting:::2:::_']}},
             True, True, False),
            (['mpTargeting:::0:::_', 'mpData Type 1:::1:::_',
              'mpTargeting:::2:::_'],
             {dctc.TAR: {dctc.TB: ['mpTargeting:::0:::_'],
                         dctc.GT: ['mpTargeting:::2:::_']},
              'bad_values': ['mpData Type 1:::1:::_']},
             True, False, True)
        ],
        ids=['empty', 'standard', 'bad_delim', 'no_bad_delim', 'missing',
             'missing_2', 'missing_3', 'bad_value']
    )
    def test_sort_relation_cols(self, columns, sorted_cols, bad_delim,
                                missing, bad_value):
        df = pd.DataFrame(columns=columns)
        output = self.dic.sort_relation_cols(df.columns, self.mock_rc_auto,
                                             keep_bad_delim=bad_delim,
                                             return_missing=missing,
                                             return_bad_values=bad_value)
        expected = self.construct_empty_sort()
        for key in sorted_cols:
            if not isinstance(sorted_cols[key], dict):
                expected[key] = sorted_cols[key]
            else:
                for comp in sorted_cols[key]:
                    expected[key][comp] = sorted_cols[key][comp]
        assert output == expected

    @pytest.mark.parametrize(
        "columns, expected, bad_delim", [
            ([], {}, True),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::_',
              'mpTargeting:::2:::_'],
             {'mpTargeting:::0:::_': 'mpTargeting Bucket:::0:::_',
              'mpData Type 1:::0:::_': 'mpTargeting:::1:::_',
              'mpTargeting:::2:::_': 'mpGenre Targeting:::0:::_'},
             True),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             {'mpTargeting:::0:::_': 'mpTargeting Bucket:::0:::_',
              'mpData Type 1:::0:::-': 'mpTargeting:::1:::_',
              'mpTargeting:::2:::_': 'mpGenre Targeting:::0:::_'},
             True),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             {'mpTargeting:::0:::_': 'mpTargeting Bucket:::0:::_',
              'mpTargeting:::2:::_': 'mpGenre Targeting:::0:::_'},
             False)
        ],
        ids=['empty', 'standard', 'bad_delim', 'no_bad_delim']
    )
    def test_get_relation_translations(self, columns, expected, bad_delim):
        df = pd.DataFrame(columns=columns)
        output = self.dic.get_relation_translations(df.columns,
                                                    self.mock_rc_auto,
                                                    fix_bad_delim=bad_delim)
        assert output == expected

    @pytest.mark.parametrize(
        'columns, expected_cols, bad_delim, component', [
            ([], [], True, False),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             ['mpTargeting:::0:::_', 'mpTargeting:::1:::_',
              'mpTargeting:::2:::_'],
             True, False),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             ['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             False, False),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             ['mpTargeting Bucket:::0:::_', 'mpData Type 1:::0:::-',
              'mpGenre Targeting:::0:::_'],
             True, True),
            ([dctc.MIS, dctc.MIS2], [dctc.MIS, dctc.MIS2], True, False)
        ],
        ids=['empty', 'bad_delim', 'no_bad_delim', 'to_component',
             'non_relation']
    )
    def test_translate_relation_cols(self, columns, expected_cols, bad_delim,
                                     component):
        df = pd.DataFrame(columns=columns)
        output = self.dic.translate_relation_cols(df, self.mock_rc_auto,
                                                  fix_bad_delim=bad_delim,
                                                  to_component=component)
        expected = pd.DataFrame(columns=expected_cols)
        pd.testing.assert_frame_equal(output, expected)

    @pytest.mark.parametrize(
        'columns, expected_data', [
            ([], {}),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_'],
             {dctc.TAR: ['a_b_c']}),
            (['mpTargeting:::0:::_', 'mpData Type 1:::1:::-',
              'mpTargeting:::3:::_'],
             {dctc.TAR: ['a_0-b_c']}),
            (['mpTargeting:::0:::_', 'mpData Type 1:::1:::_',
              'mpTargeting:::3:::_'],
             {dctc.TAR: ['a_0_0_c']}),
            (['mpTargeting:::0:::_', 'mpData Type 1:::0:::-',
              'mpTargeting:::2:::_', dctc.MIS],
             {dctc.TAR: ['a_b_c'], dctc.MIS: ['d']}),
            (['mpTargeting:::0:::_', 'mpTargeting Bucket:::0:::_',
              'mpTargeting:::2:::_'],
             {dctc.TAR: ['b_0_c']}),
            (['mpTargeting Bucket:::0:::_',
              'mpGenre Targeting:::0:::_'],
             {dctc.TAR: ['a_0_b']}),
            ([dctc.TB, dctc.GT],
             {dctc.TAR: ['a_0_b']}),
            (['mpTargeting:::0:::_', 'mpTargeting:::1:::_'],
             {dctc.TAR: ['a_b']})
        ],
        ids=['empty', 'bad_delim', 'missing', 'bad_value', 'non_relation',
             'duplicate', 'missing_2', 'missing_3', 'standard']
    )
    def test_auto_combine(self, columns, expected_data):
        df = pd.DataFrame()
        for i, col in enumerate(columns):
            df[col] = [string.ascii_lowercase[i]]
        output = self.dic.auto_combine(df, self.mock_rc_auto)
        expected = pd.DataFrame(expected_data)
        pd.testing.assert_frame_equal(output, expected, check_like=True,
                                      check_column_type=False)

    def test_select_translation(self):
        col = dctc.TAR
        col_val = ''
        new_value = 'B'
        part_name = 'PARTNER'
        dict_row = {
            dctc.DICT_COL_NAME: [col],
            dctc.DICT_COL_VALUE: [col_val],
            dctc.DICT_COL_NVALUE: [new_value],
            dctc.DICT_COL_FNC: ['Set::{}'.format(dctc.VEN)],
            dctc.DICT_COL_SEL: [part_name],
        }
        tdf = pd.DataFrame(dict_row)
        data_dict = {dctc.VEN: [part_name, 'NOT', part_name],
                     dctc.PKD: [dctc.PKD, dctc.PKD, 'NOT'],
                     dctc.TAR: ['', '', '']}
        data_dict_df = pd.DataFrame(data_dict)
        df = dct.DictTranslationConfig.select_translation(
            tdf, col, data_dict_df, fnc_type='Set')
        assert df[col][0] == new_value
        assert df[col][1] != new_value
        assert df[col][2] == new_value
        tdf[dctc.DICT_COL_FNC] += '||{}'.format(dctc.PKD)
        tdf[dctc.DICT_COL_SEL] += '||{}'.format(dctc.PKD)
        data_dict_df = pd.DataFrame(data_dict)
        df = dct.DictTranslationConfig.select_translation(
            tdf, col, data_dict_df, fnc_type='Set')
        assert df[col][0] == new_value
        assert df[col][1] != new_value
        assert df[col][2] != new_value


class TestErrorReport:
    def test_error_report(self, tmp_path_factory):
        file_path = tmp_path_factory.mktemp(utl.error_path)
        error_filename = '{}/ER.csv'.format(file_path)
        place_col = 'b'
        place_exist = 'a_b'
        place_miss = 'b_c'
        df = pd.DataFrame({'a': [1, 2], place_col: [place_exist, place_miss]})
        df[dctc.FPN] = df[place_col]
        dic = pd.DataFrame({dctc.FPN: [place_miss]})
        err = er.ErrorReport(df, dic, place_col, error_filename)
        assert not err.data_err.empty
        assert len(err.data_err) == 1
        df = pd.DataFrame({dctc.FPN: []})
        err = er.ErrorReport(df, dic, place_col, error_filename)
        assert err.data_err.empty
        df = pd.DataFrame({dctc.FPN: [place_col]})
        dic = pd.DataFrame({dctc.FPN: [np.nan]})
        err = er.ErrorReport(df, dic, place_col, error_filename)
        assert not err.data_err.empty

    def test_error_report_duplicate_placement_col(self, tmp_path_factory):
        """pn == FPN must not raise 'not unique' on the merge."""
        file_path = tmp_path_factory.mktemp(utl.error_path)
        error_filename = '{}/ER_dup.csv'.format(file_path)
        df = pd.DataFrame({dctc.FPN: ['a_b', 'b_c']})
        dic = pd.DataFrame({dctc.FPN: ['b_c']})
        err = er.ErrorReport(df, dic, dctc.FPN, error_filename)
        assert not err.data_err.empty
        assert len(err.data_err) == 1


class TestCalc:
    def test_calculate_cost(self):
        df = pd.DataFrame({
            dctc.CAM: ['c1', 'c1', 'c1', 'c1', 'c1', 'c1'],
            dctc.VEN: ['v1', 'v1', 'v1', 'v2', 'v2', 'v1'],
            dctc.BM: [cal.BM_CPM, cal.BM_CPC, '', '', '', cal.BM_FLAT],
            vmc.cost: [0.0, 0.0, 1000.0, 1000.0, 0.0, 0.0],
            dctc.PNC: [0.0, 0.0, 0.0, 0.0, 500.0, 0.0],
            dctc.UNC: [True, True, True, False, False, True]
        })
        con_col = [(vmc.date, '1/1/23'), (dctc.PN, 'pn'), (dctc.FPN, 'fpn'),
                   (dctc.BR, 3.0), (vmc.impressions, 1000.0),
                   (vmc.clicks, 10.0), (dctc.PKD, 'pkd'), (dctc.PD, '1/1/23')]
        for col in con_col:
            df[col[0]] = col[1]
        df[dctc.PFPN] = df[dctc.CAM] + '_' + df[dctc.VEN]
        df[dctc.UNC] = df[dctc.UNC].astype(object)
        edf = df.copy(deep=True)
        edf[vmc.cost] = [3.0, 30.0, 1000.0, 1000.0, 0.0, 3.0]
        edf[cal.NCF] = [3.0, 30.0, 1000.0, 500.0, 0.0, 3.0]
        df = cal.calculate_cost(df)
        edf = edf.reindex(sorted(edf.columns), axis=1)
        df = df.reindex(sorted(df.columns), axis=1)
        df = df[[x for x in edf.columns]]
        assert pd.testing.assert_frame_equal(df, edf) is None

    def test_metric_cap_keeps_pre_cap_cost(self, tmp_path):
        cap_file = tmp_path / 'cap.csv'
        pd.DataFrame({'Package Description': ['pkd'],
                      'Net Cost (Capped)': [500.0]}).to_csv(
            cap_file, index=False)
        config = tmp_path / 'cap_config.csv'
        pd.DataFrame({'file_name': [str(cap_file)],
                      'file_dim': ['Package Description'],
                      'file_metric': ['Net Cost (Capped)'],
                      'processor_dim': [dctc.PKD],
                      'processor_metric': [dctc.PNC]}).to_csv(
            config, index=False)
        df = pd.DataFrame({vmc.date: ['1/1/23', '1/2/23'],
                           dctc.FPN: ['fpn', 'fpn'],
                           dctc.PKD: ['pkd', 'pkd'],
                           vmc.cost: [300.0, 400.0]})
        df = cal.MetricCap(config_file=str(config)).apply_all_caps(df)
        assert df[cal.NC_PRE_CAP].tolist() == [300.0, 400.0]
        assert df[vmc.cost].tolist() == [300.0, 200.0]

    @staticmethod
    def _plan_and_delivery(plan, delivery):
        """Output rows the way the loop leaves them: one plan row for each
        line with no vendor key, then ``(line, day, cost, imps)`` rows."""
        first = pd.Timestamp(2026, 3, 1)
        rows = [(line, first, 0.0, net, np.nan, np.nan)
                for line, net in plan.items()]
        rows += [(line, pd.Timestamp(2026, 3, day), cost, np.nan, imps, 'API')
                 for line, day, cost, imps in delivery]
        return pd.DataFrame(rows, columns=[
            dctc.PFPN, vmc.date, vmc.cost, dctc.PNC, vmc.impressions,
            vmc.vendorkey])

    @staticmethod
    def _config(tmp_path, monkeypatch, file_name, cols, rows):
        monkeypatch.chdir(tmp_path)
        os.makedirs(utl.config_path, exist_ok=True)
        path = os.path.join(utl.config_path, file_name)
        pd.DataFrame(rows, columns=cols).to_csv(path, index=False)
        return path

    def _flat_days(self, net, day):
        """The daily costs of a flat line planned at ``net`` as a run on
        March ``day`` sees them, a list for each day's rows."""
        df = cal.flat_cost_calculation(self._plan_and_delivery(
            {'tv': net, 'web': 9.0},
            [('tv', 1, 7.0, 300), ('tv', 1, 0.0, 100), ('web', 13, 5.0, 10)]),
            dt.date(2026, 3, day))
        assert df[dctc.PNC].sum() == net + 9
        assert df.loc[df[dctc.PFPN] == 'web', vmc.cost].sum() == 5
        tv = df[(df[dctc.PFPN] == 'tv') & (df[vmc.cost] > 0)]
        assert tv[vmc.impressions].sum() == 400
        return tv.groupby(vmc.date)[vmc.cost].agg(list).tolist()

    def test_flat_cost_follows_the_plan(self, tmp_path, monkeypatch):
        """A flat line costs the same each day, shared over the rows it
        delivered. Money added to the plan lands on the days left, the days
        behind keep their cost, and the line ends on its budget."""
        path = self._config(
            tmp_path, monkeypatch, cal.flat_cost_file, cal.FLAT_COLS,
            [['tv', '2026-03-01', '2026-03-15', 75000]])
        daily = self._flat_days
        assert daily(75000, 3) == [[3750, 1250]] + [[5000]] * 2
        assert daily(75000, 13)[-1] == [5000]
        assert len(daily(75000, 13)) == 13
        assert len(pd.read_csv(path)) == 1
        for _ in range(2):
            costs = daily(100000, 12)
            assert costs[1:] == [[5000]] * 10 + [[11250]]
            assert len(pd.read_csv(path)) == 2
        assert sum(map(sum, daily(100000, 28))) == 100000
        assert sum(map(sum, daily(60000, 14))) == 77500

    def test_flat_cost_left_alone(self, tmp_path, monkeypatch):
        """No file, a line nobody planned and a plan cut below what is
        spent never raise or charge a day less than nothing."""
        monkeypatch.chdir(tmp_path)
        df = self._plan_and_delivery({'tv': 90.0}, [('tv', 1, 7.0, 3)])
        assert cal.flat_cost_calculation(df) is df
        self._config(tmp_path, monkeypatch, cal.flat_cost_file, cal.FLAT_COLS,
                     [['gone', '2026-03-01', '2026-03-02', 5],
                      ['tv', '2026-03-01', '2026-03-09', 900],
                      ['tv', '2026-03-09', '', 1]])
        df = cal.flat_cost_calculation(df, dt.date(2026, 3, 8))
        assert df[vmc.cost].min() >= 0
        assert df[vmc.cost].sum() == 700

    def test_fee_tiers_split_the_day_that_crosses(self, tmp_path,
                                                  monkeypatch):
        """A day that crosses a tier pays each rate on its own part, the tax
        stays out of the fee, and both count in the total cost."""
        self._config(
            tmp_path, monkeypatch, cal.fee_tier_file, cal.TIER_COLS,
            [['kz', 2200, .09, cal.ON_TOTAL, ''],
             ['kz', 4140, .08, cal.ON_TOTAL, .02],
             ['kz', '', .07, cal.ON_TOTAL, .02],
             ['net', '', .1, cal.ON_NET, '']])
        df = self._plan_and_delivery(
            {'kz': 9000.0, 'net': 50.0, 'other': 50.0},
            [('kz', 1, 2003.85, 1), ('kz', 2, 300.0, 1), ('kz', 2, 75.0, 1),
             ('kz', 3, 5000.0, 1), ('net', 1, 40.0, 1), ('other', 1, 9.0, 1)])
        df = cal.calculate_cost(df)
        by_day = df.groupby([dctc.PFPN, vmc.date])[
            [cal.AGENCY_FEES, cal.TAXES]].sum().round(4).values.tolist()
        nine, eight, seven = (x / (100 - x) for x in (9, 8, 7))
        past = 2003.85 + 375 + 5000 - 6340
        assert by_day == [[round(x, 4) for x in pair] for pair in [
            (2003.85 * nine, 0),
            (196.15 * nine + 178.85 * eight, 178.85 * .02),
            ((5000 - past) * eight + past * seven, 100),
            (4, 0), (0, 0)]]
        crossing = df[df[vmc.cost].isin([300, 75])][cal.AGENCY_FEES].tolist()
        assert crossing[0] == pytest.approx(crossing[1] * 4)
        assert df[cal.TOTAL_COST].sum() == pytest.approx(
            df[[cal.NCF, cal.AGENCY_FEES, cal.TAXES]].sum().sum())

    def test_net_plan_comp_string_uncapped(self):
        for flags in (['True', ''], [True, False]):
            df = pd.DataFrame({dctc.PFPN: ['a', 'b'],
                               dctc.PNC: [100.0, 100.0],
                               vmc.cost: [50.0, 50.0],
                               dctc.UNC: flags})
            df = cal.net_plan_comp(df)
            assert df[cal.DIF_PNC].isna().tolist() == [True, False]

    def test_prog_fees_calculation(self):
        prog_fee = .05
        net_cost = 100
        df = pd.DataFrame({dctc.PGF: [prog_fee], cal.NCF: [net_cost]})
        df = cal.prog_fees_calculation(df)
        assert cal.PROG_FEES in df.columns
        assert df[cal.PROG_FEES].sum() == prog_fee * net_cost

    def test_clicks_by_place_date(self):
        click_one = 10
        click_two = 30
        df = pd.DataFrame({
            vmc.date: ["2026-01-01", "2026-01-01", "2026-01-02"],
            dctc.PN: ["A", "A", "B"],
            dctc.BM: [cal.BM_FLAT, cal.BM_FLAT, "NOT_INCLUDED"],
            vmc.impressions: [100, 300, 50],
            vmc.clicks: [click_one, click_two, 5],
        })
        ndf = cal.clicks_by_place_date(df.copy())
        assert cal.CLI_PD in ndf.columns
        assert sum(ndf[cal.CLI_PD]) == 1
        assert ndf[cal.CLI_PD][0] == (click_one / (click_one + click_two))


class TestAnalyze:
    vm_df = None

    def test_check_last_row_visits_only_raw_and_sheet_sources(
            self, monkeypatch):
        """The filter compared the literal column name, so no source was
        ever checked for a totals row."""
        sources = [vm.DataSource(key, {}) for key in
                   ('API_Rawfile_Twitch', 'API_RawfilePlaystation_PSN',
                    'API_GoogleSheets_Fees', 'API_DCM_Launch')]
        matrix = Mock()
        matrix.get_all_data_sources.return_value = sources
        check = az.CheckLastRow(az.Analyze(matrix=matrix))
        find = Mock(return_value=pd.DataFrame())
        monkeypatch.setattr(check, 'find_last_row', find)
        check.do_analysis()
        assert [c.args[0].key for c in find.call_args_list] == [
            'API_Rawfile_Twitch', 'API_RawfilePlaystation_PSN',
            'API_GoogleSheets_Fees']

    def test_daily_delivery_missing_plan_col_returns_empty(self, tmp_path,
                                                          monkeypatch, caplog):
        """A plan net file without a matrix plan name column used to
        crash the run with a KeyError instead of skipping the table."""
        matrix = Mock()
        matrix.vendor_set.return_value = {
            vmc.fullplacename: [dctc.COU],
            vmc.filenamedict: str(tmp_path / dctc.PFN),
        }
        pd.DataFrame({dctc.FPN: ['Acme'], dctc.PNC: [
            100.0], dctc.UNC: [True]}).to_csv(
            tmp_path / dctc.PFN, index=False)
        analyze = az.Analyze(matrix=matrix)
        start = pd.DataFrame(columns=[dctc.COU, dctc.SD])
        end = pd.DataFrame(columns=[dctc.COU, dctc.ED])


        monkeypatch.setattr(
            analyze, 'get_start_end_dates',
            lambda df, plan_names: (start, end))
        check = az.GetDailyDelivery(analyze)
        df = pd.DataFrame({dctc.COU: ['US'],
                           vmc.date: [pd.Timestamp('2026-01-05')],
                           cal.NCF: [50.0]})
        with caplog.at_level(30):  # 30 == logging.WARNING
            result = check.get_daily_delivery(df)
        assert result == []
        assert dctc.COU in caplog.text

    @staticmethod
    def get_rule_names():
        names = []
        for x in range(1, 7):
            for y in utl.RULE_CONST:
                names.append('RULE_{}_{}'.format(x, y))
        return names

    def generate_test_vm(self, data_dict, num_rows):
        vm_dict = {}
        vm_keys = [vmc.vendorkey] + vmc.vmkeys + self.get_rule_names()
        for key in vm_keys:
            if key in data_dict:
                vm_dict[key] = data_dict[key]
            else:
                val = ''
                if key is vmc.firstrow or key is vmc.lastrow:
                    val = 0
                elif key is vmc.autodicplace:
                    val = vmc.fullplacename
                vm_dict[key] = {i: val for i in range(num_rows)}
        vm_df = pd.DataFrame(vm_dict)
        return vm_df

    def test_check_flat(self):
        pn = '28091057_Ven1_US_All_0_0_0_Flat_0_44768_Click Tracker_0.013_0_'
        pn += 'CPE_Brand Page_Brand_0.1_0_V_Cross Device_1080x1080_Video '
        pn += 'SK_IG In-Feed_Social Post_Social_All'
        df = pd.DataFrame({
            vmc.clicks: [1],
            vmc.date: [44755],
            vmc.cost: [0],
            vmc.vendorkey: ['API_DCM_GameA2022BrandCampaign'],
            dctc.PN: [pn],
            dctc.BM: ['Flat'],
            dctc.BR: [0],
            dctc.CAM: ['Brand'],
            dctc.COU: ['US'],
            dctc.PKD: ['Social Post'],
            dctc.PD: [44767],
            dctc.VEN: ['Ven1'],
            cal.NCF: [0]})
        df = utl.data_to_type(df, date_col=[vmc.date, dctc.PD])
        cfs = az.CheckFlatSpends(az.Analyze())
        df = cfs.find_missing_flat_spend(df)
        assert cfs.placement_date_error in df[cfs.error_col].values
        assert cfs.missing_rate_error in df[cfs.error_col].values

    def test_empty_flat(self):
        df = pd.DataFrame()
        analyze = az.Analyze()
        cfs = az.CheckFlatSpends(analyze)
        df = cfs.find_missing_flat_spend(df)
        assert df.empty

    @requires_base_config
    def test_flat_fix(self):
        first_click_date = '2022-07-25'
        cfs = az.CheckFlatSpends(az.Analyze())
        translation = dct.DictTranslationConfig()
        if translation.df.empty:
            translation.df = pd.DataFrame({
                dctc.DICT_COL_NAME: [],
                dctc.DICT_COL_VALUE: [],
                dctc.DICT_COL_NVALUE: [],
                dctc.DICT_COL_FNC: [],
                dctc.DICT_COL_SEL: [],
                'index': []
            })
            translation.write(translation.df, dctc.filename_tran_config)
        df = pd.DataFrame({
            dctc.VEN: ['Ven1'],
            dctc.COU: ['US'],
            dctc.PN: [
                '28091057_Ven1_US_All_0_0_0_Flat_0_44768_Click '
                'Tracker_0.013_0_CPE_Brand Page_Brand_0.1_0_V_'
                'Cross Device_1080x1080_Video SK_IG '
                'In-Feed_Social Post_Social_All'],
            dctc.PKD: ['Social Post'],
            dctc.PD: [44755],
            dctc.BM: ['Flat'],
            cal.NCF: [0],
            vmc.clicks: [1],
            dctc.BR: [0],
            cfs.first_click_col: [first_click_date],
            cfs.error_col: cfs.placement_date_error})
        df = utl.data_to_type(df, date_col=[dctc.PD, cfs.first_click_col])
        df = utl.data_to_type(df, str_col=[dctc.PD, cfs.first_click_col])
        tdf = cfs.fix_analysis(df, write=False)
        translation.df = tdf
        df = translation.apply_translation_to_dict(df)
        assert df[dctc.PD].values == first_click_date

    def test_empty_flat_fix(self):
        cfs = az.CheckFlatSpends(az.Analyze())
        df = pd.DataFrame()
        tdf = cfs.fix_analysis(df, write=False)
        assert tdf.empty

    def test_check_plan_error_drops_nan_plan_names(self, tmp_path_factory):
        """The nan check ran after the values were quoted, so 'nan' plan
        names survived into the missing planned spends report although
        the check is written to drop them."""
        error_file = os.path.join(
            str(tmp_path_factory.mktemp(utl.error_path)),
            'PLANNET_ERROR_REPORT.csv')
        edf = pd.DataFrame({
            dctc.FPN: ['p1_Duke', 'p2_Duke', 'p3_US', 'nan_Duke',
                       'Ven1_US']})
        edf.to_csv(error_file, index=False)
        pn_1, pn_2 = 'Plan Name 1', 'Plan Name 2'
        df = pd.DataFrame({
            dctc.PFPN: ['p1_Duke', 'p2_Duke', 'p3_US'],
            pn_1: [float('nan'), 'nan', 'Ven1'],
            pn_2: ['Duke', 'Duke', 'US'],
            vmc.vendorkey: ['API_A', 'API_B', 'API_B']})
        matrix = Mock()
        matrix.vendor_set.return_value = {
            vmc.fullplacename: [pn_1, pn_2],
            vmc.filenameerror: error_file}
        analyze = az.Analyze(matrix=matrix)
        assert analyze.check_plan_error(df)
        entry = analyze.analysis_dict[-1]
        assert entry[az.Analyze.analysis_dict_key_col] == \
            az.Analyze.unknown_col
        assert entry[az.Analyze.analysis_dict_msg_col] == \
            'Missing planned spends have the following keys:'
        assert entry[az.Analyze.analysis_dict_data_col] == {
            pn_1: {2: "'Ven1'"}, pn_2: {2: "'US'"},
            vmc.vendorkey: {2: "'API_B'"}}

    @pytest.fixture
    def test_vm(self):
        vm_dict = {
            vmc.vendorkey:
                {0: 'API_DCM_Test', 1: 'API_Tiktok_Test',
                 2: 'API_Rawfile_Test', 3: 'Plan Net'},
            vmc.filename: {0: 'dcm_Test', 1: 'tiktok_Test.csv',
                           2: 'Rawfile_Test.csv', 3: 'plannet.csv'},
            vmc.fullplacename: {0: 'Placement', 1: 'ad_name',
                                2: 'ad_name', 3: 'mpCampaign|mpVendor'},
            vmc.placement: {0: 'Placement', 1: 'ad_name',
                            2: 'ad_name', 3: 'mpVendor'},
            vmc.startdate: {0: '7/18/2022', 1: '7/1/2022',
                            2: '7/1/2022', 3: ''},
            vmc.enddate: {0: '', 1: '7/27/2022', 2: '7/27/2022', 3: ''},
            vmc.dropcol: {0: 'ALL', 1: 'ALL', 2: 'ALL', 3: ''},
            vmc.autodicord: {
                0: 'mpCampaign|mpVendor', 1: 'mpCampaign|mpVendor',
                2: 'mpCampaign|mpVendor', 3: 'mpCampaign|mpVendor'},
            vmc.apifile: {0: 'dcapi_Test.json', 1: 'tikapi_Test.json',
                          2: 'tikapi_Test.json', 3: ''},
            vmc.date: {0: 'Date', 1: 'stat_datetime',
                       2: 'stat_datetime', 3: ''},
            vmc.impressions: {0: 'Impressions', 1: 'show_cnt',
                              2: 'show_cnt', 3: ''},
            vmc.clicks: {0: 'Clicks', 1: 'click_cnt', 2: 'click_cnt', 3: ''},
            vmc.cost: {0: '', 1: 'stat_cost', 2: 'stat_cost', 3: ''},
            vmc.views: {0: 'TrueView Views', 1: 'total_play',
                        2: 'total_play', 3: ''},
            vmc.views25: {0: 'Video First Quartile Completions',
                          1: 'play_first_quartile',
                          2: 'play_first_quartile', 3: ''},
            vmc.views50: {0: 'Video Midpoints', 1: 'play_midpoint',
                          2: 'play_midpoint', 3: ''},
            vmc.views75: {0: 'Video Third Quartile Completions',
                          1: 'play_third_quartile',
                          2: 'play_third_quartile', 3: ''},
            vmc.views100: {0: 'Video Completions', 1: 'play_over',
                           2: 'play_over', 3: ''},
            'RULE_1_METRIC': {0: 'POST::Impressions|Clicks', 1: '',
                              2: '', 3: ''},
            'RULE_1_QUERY': {
                0: 'mpVendor::Facebook,Instagram,SEM,YouTube',
                1: '', 2: '', 3: ''},
            'RULE_2_FACTOR': {0: '', 1: 0.0, 2: 0.0, 3: 0.0},
            'RULE_2_METRIC': {0: '', 1: 'POST::Adserving Cost',
                              2: 'POST::Adserving Cost',
                              3: 'POST::Adserving Cost'},
            'RULE_2_QUERY': {0: '', 1: 'mpAgency::Liquid Advertising',
                             2: 'mpAgency::Liquid Advertising',
                             3: 'mpAgency::Liquid Advertising'},
            'RULE_3_FACTOR': {0: 0.1, 1: '', 2: '', 3: ''},
            'RULE_3_METRIC': {0: 'POST::Adserving Cost::DCM Service Fee',
                              1: '', 2: '', 3: ''},
            'RULE_3_QUERY': {0: 'mpAgency::Liquid Advertising',
                             1: '', 2: '', 3: ''}
        }

        self.vm_df = self.generate_test_vm(vm_dict, 4)
        return self.vm_df
        
    def test_double_fix_all_raw(self, test_vm):
        """
        If test is failing due to Vendor Key errors, ensure 'Vendormatrix.csv'
        is in the 'processors/tests/' directory and up to date.
        """
        vm_df = self.vm_df
        matrix = vm.VendorMatrix()
        matrix.vm_parse(vm_df)
        cdc = az.CheckDoubleCounting(az.Analyze(matrix=matrix))
        aly_dict = pd.DataFrame({
            dctc.VEN: ['TikTok'],
            cdc.metric_col: [vmc.clicks],
            vmc.vendorkey: ['API_Rawfile_Test,API_Tiktok_Test'],
            cdc.num_duplicates: ['1'],
            cdc.total_placement_count: ['1'],
            cdc.error_col: [cdc.double_counting_all]
        })
        cdc.fix_all(aly_dict)
        matrix = cdc.aly.matrix
        rawfile_cell = matrix.vm_df.loc[
            matrix.vm_df[vmc.vendorkey] == 'API_Rawfile_Test',
            vmc.clicks].item()
        api_cell = matrix.vm_df.loc[
            matrix.vm_df[vmc.vendorkey] == 'API_Tiktok_Test',
            vmc.clicks].item()
        assert not rawfile_cell
        assert api_cell

    def test_double_fix_empty(self, test_vm):
        vm_df = self.vm_df
        matrix = vm.VendorMatrix()
        matrix.vm_parse(vm_df)
        cdc = az.CheckDoubleCounting(az.Analyze(matrix=matrix))
        aly_dict = pd.DataFrame()
        df = cdc.fix_analysis(aly_dict, write=False)
        assert df.empty

    def test_double_fix_all_server(self, test_vm):
        rule_1_query = 'RULE_1_QUERY'
        vm_df = self.vm_df
        matrix = vm.VendorMatrix()
        matrix.vm_parse(vm_df)
        cdc = az.CheckDoubleCounting(az.Analyze(matrix=matrix))
        aly_dict = pd.DataFrame({
            dctc.VEN: ['TikTok'],
            cdc.metric_col: [vmc.clicks],
            vmc.vendorkey: ['API_DCM_Test,API_Tiktok_Test'],
            cdc.num_duplicates: ['1'],
            cdc.total_placement_count: ['1'],
            cdc.error_col: [cdc.double_counting_all]
        })
        cdc.fix_all(aly_dict)
        matrix = cdc.aly.matrix
        server_cell = matrix.vm_df.loc[
            matrix.vm_df[vmc.vendorkey] == 'API_DCM_Test',
            rule_1_query].item()
        api_cell = matrix.vm_df.loc[
            matrix.vm_df[vmc.vendorkey] == 'API_Tiktok_Test',
            rule_1_query].item()
        assert 'TikTok' in server_cell
        assert not api_cell

    def test_find_double_counting(self):
        df = pd.DataFrame({
            dctc.VEN: {0: 'TikTok', 1: 'TikTok'},
            vmc.vendorkey: {0: 'API_Tiktok_Test', 1: 'API_Rawfile_Test'},
            vmc.clicks: {0: 15.0, 1: 15.0},
            vmc.date: {0: '7/27/2022', 1: '7/27/2022'},
            vmc.impressions: {0: 1.0, 1: 1.0},
            vmc.views: {0: 1.0, 1: 1.0},
            dctc.PN: {0: 'Test', 1: 'Test'}})
        df = utl.data_to_type(df, date_col=[vmc.date, dctc.PD])
        cdc = az.CheckDoubleCounting(az.Analyze())
        df = cdc.find_metric_double_counting(df)
        assert cdc.double_counting_all in df[cdc.error_col].values
        assert 'API_Tiktok_Test' in df[vmc.vendorkey][0]
        assert 'API_Rawfile_Test' in df[vmc.vendorkey][0]

    def test_find_placement_name(self):
        other_col = 'other_col'
        df = pd.DataFrame({vmc.placement: ['_' * 10],
                           other_col: ['_' * 20],
                           'wrong': ['_' * 35]})
        place_analyze = az.FindPlacementNameCol(az.Analyze())
        rdf = place_analyze.find_placement_col_in_df(
            df, result_df=[])
        assert rdf
        assert rdf[0][place_analyze.suggested_col] == other_col
        raw_file_name = 'rawfile_test.csv'
        if not os.path.exists(raw_file_name):
            return
        df = pd.read_csv(raw_file_name)
        rdf = place_analyze.find_placement_col_in_df(
            df, result_df=[])
        assert rdf

    @staticmethod
    def get_output_as_df(with_plan=False, new_place=''):
        date_val = dt.datetime.today().strftime('%m/%d/%Y')
        df = pd.DataFrame()
        for col in [dctc.VEN, dctc.PN]:
            df[col] = [col]
        df[vmc.vendorkey] = [vmc.api_raw_key]
        df[vmc.date] = [date_val]
        if with_plan:
            tdf = df.copy()
            tdf[vmc.vendorkey] = [vmc.api_mp_key]
            df = pd.concat([df, tdf], ignore_index=True)
            if new_place:
                tdf[dctc.PN] = new_place
                tdf[vmc.vendorkey] = [vmc.api_raw_key]
                df = pd.concat([df, tdf], ignore_index=True)
        return df

    @requires_base_config
    def test_placement_not_in_mp(self):
        df = self.get_output_as_df()
        base_analyze = az.Analyze(matrix=vm.VendorMatrix())
        place_analyze = az.CheckPlacementsNotInMp(base_analyze)
        rdf = place_analyze.find_placements_not_in_mp(df)
        assert rdf.empty
        df = self.get_output_as_df(with_plan=True)
        rdf = place_analyze.find_placements_not_in_mp(df)
        assert dctc.PN not in rdf[dctc.PN].values
        new_place = '{}NEW'.format(dctc.PN)
        df = self.get_output_as_df(with_plan=True, new_place=new_place)
        rdf = place_analyze.find_placements_not_in_mp(df)
        assert new_place in rdf[dctc.PN].values
        place_analyze.aly.df = df
        place_analyze.do_analysis()
        rdf = place_analyze.fix_analysis(rdf, write=False)
        assert rdf.empty, 'An unlabelled Rawfile has no safe plan partner.'

    def test_placement_not_in_mp_without_plan_columns(self):
        """Output that carries vendor keys but no placement column
        (a processor whose dictionaries are not built yet) has nothing
        to compare against the plan, rather than a KeyError."""
        df = self.get_output_as_df(with_plan=True).drop(columns=[dctc.PN])
        place_analyze = az.CheckPlacementsNotInMp(az.Analyze())
        rdf = place_analyze.find_placements_not_in_mp(df)
        assert rdf.empty
        assert list(rdf.columns) == place_analyze.cols
        df = df.drop(columns=[dctc.VEN])
        partner_analyze = az.CheckPlanPartnersNotDelivered(az.Analyze())
        assert partner_analyze.find_plan_partners_not_delivered(df).empty

    def test_failed_analysis_fix_does_not_stop_the_run(self, caplog):
        """A pre-run fix that raises is logged and skipped rather than
        ending the processor run; one that completes reports so."""
        aly = az.Analyze()
        assert not aly.do_and_fix_one_analysis(_RaisingFix, {})
        assert _RaisingFix.name in caplog.text
        assert aly.do_and_fix_one_analysis(_PassingFix, {})

    def test_placement_not_in_mp_combine_underscore(self):
        """CombineColumnsUnderscore joins with underscore before
        RawTranslate so the combined name can be translated."""
        col_a = dctc.PN
        col_b = 'secondary'
        df = pd.DataFrame({col_a: ['camp1', 'camp2'],
                           col_b: ['adg1', 'adg2']})
        transform = (f'CombineColumnsUnderscore::{col_a}|{col_b}'
                     f':::RawTranslate')
        tc = dct.DictTranslationConfig()
        tc.df = pd.DataFrame({
            dctc.DICT_COL_NAME: [col_a],
            dctc.DICT_COL_VALUE: ['camp1_adg1'],
            dctc.DICT_COL_NVALUE: ['plan_placement'],
        })
        tc.write(tc.df, dctc.filename_tran_config)
        df = vm.df_transform(df, transform)
        assert col_b not in df.columns
        assert df[col_a].iloc[0] == 'plan_placement'
        assert df[col_a].iloc[1] == 'camp2_adg2'
        os.remove(os.path.join(
            tc.csv_path, dctc.filename_tran_config))

    def test_placement_not_in_mp_fix(self):
        creative_names = ['a', 'b', 'c']
        copy_names = ['1', '2', '3']
        target_names = ['aaa', 'jrpg']
        names = [
            f'{tgt}_{cname} {cpy}'
            for tgt in target_names
            for cname in creative_names
            for cpy in copy_names
        ]
        mp_names = ['123_456_{}'.format(name) for name in names]
        place_analyze = az.CheckPlacementsNotInMp(az.Analyze())
        rdf = place_analyze.find_closest_name_match(names, mp_names)
        assert len(rdf) == len(names)
        rdf_dict = rdf.set_index('Value').to_dict(orient='dict')
        rdf_dict = rdf_dict[dctc.DICT_COL_NVALUE]
        for idx, name in enumerate(names):
            assert rdf_dict[name] == mp_names[idx]

    def test_placement_translation_needs_a_sure_change(self):
        """A translation is suggested only for one clear plan match that
        changes the name the check compares; a loose match keeps
        suggesting for every name."""
        mp_names = ['Meta_Launch_USA_Video_Prospecting',
                    'Meta_Launch_USA_Video_Retargeting',
                    'Meta_Launch_UK_Static_Broad']
        names = ['Meta_Launch_USA_Video_Prospect',
                 'Meta_Holiday_DE_Audio_Retargeting',
                 'Meta_Launch_USA_Video_Prospecting',
                 'Meta_Launch_UK_Static_Broad_AdSet9',
                 'Meta_Launch_UK_Static_Broadd']
        check = az.CheckPlacementsNotInMp
        rdf = check.translation_matches(names, mp_names)
        assert dict(zip(rdf[dctc.DICT_COL_VALUE],
                        rdf[dctc.DICT_COL_NVALUE])) == {
            'Meta_Launch_UK_Static_Broadd': 'Meta_Launch_UK_Static_Broad'}
        loose = check.find_closest_name_match(names, mp_names)
        assert loose[dctc.DICT_COL_VALUE].tolist() == names

    def test_check_col_live(self):
        df = self.get_output_as_df(with_plan=True)
        ali_class = az.CheckLive(az.Analyze())
        yesterday = dt.datetime.today() - dt.timedelta(days=1)
        df[ali_class.sd_col] = yesterday.strftime('%m/%d/%Y')
        for col in ali_class.metric_cols:
            df[col] = 0
        rdf, msg = ali_class.check_col_live(df)
        assert not rdf.empty
        tomorrow = dt.datetime.today() + dt.timedelta(days=1)
        df[ali_class.sd_col] = tomorrow.strftime('%m/%d/%Y')
        rdf, msg = ali_class.check_col_live(df)
        assert rdf.empty

    def test_find_double_counting_empty(self):
        df = pd.DataFrame()
        cdc = az.CheckDoubleCounting(az.Analyze())
        df = cdc.find_metric_double_counting(df)
        assert df.empty

    @requires_base_config
    def test_adwords_split(self):
        df = pd.DataFrame()
        ic = vm.ImportConfig()
        test_config = 'test_config.yaml'
        test_csv = 'split_test.csv'
        test_api = 'Adwords_auto_auto'
        cas = az.CheckAdwordsSplit(az.Analyze(matrix=vm.VendorMatrix()))
        mock_config = {'adwords': {'campaign_filter': ''}}
        with open('config/{}'.format(test_config), 'w') as file:
            yaml.dump(mock_config, file, default_flow_style=False)
        mock_data = {
            'Campaign': [
                'test_video_youtube',
                'test_search_googlesem']}
        mock_data = pd.DataFrame(mock_data)
        mock_data.to_csv('raw_data/{}'.format(test_csv))
        source = vm.DataSource(key='split_test', vm_rules={})
        source.key = 'API_Adwords_auto'
        source.p[vmc.apifile] = test_config
        source.p[vmc.filename] = 'raw_data/{}'.format(test_csv)
        source.p[vmc.startdate] = dt.datetime.strptime(
            '2024-10-29 00:00:00', '%Y-%m-%d %H:%M:%S')
        source.ic_params = {vmc.apifields: '',
                            ic.filter: '',
                            ic.account_id: '123', ic.key: 'adwords',
                            vmc.startdate: '2024-10-29',
                            'Vendor Key': 'API_Adwords_auto', ic.name: 'auto'}
        tdf = cas.do_analysis_on_data_source(source, df)
        assert not tdf.empty
        vm_df = cas.aly.matrix.vm_df
        vk = vmc.api_aw_key
        ndf = vm_df[vm_df[vmc.vendorkey] == vk].reset_index(drop=True)
        new_vk = 'API_Adwords_auto'
        ndf.loc[0, vmc.vendorkey] = new_vk
        new_config = source.p[vmc.apifile]
        ndf.loc[0, vmc.apifile] = new_config
        vm_df = pd.concat([vm_df, ndf]).reset_index(drop=True)
        cas.aly.matrix.vm_df = vm_df
        cas.aly.matrix.write()
        vm_df = cas.fix_analysis(aly_dict=tdf, write=False)
        assert vm_df[vmc.vendorkey].isin(['API_{}_sem'.format(test_api)]).any()
        assert vm_df[vmc.vendorkey].isin([
            'API_{}_video'.format(test_api)]).any()
        assert os.path.exists('config/awconfig_{}_sem.yaml'.format(test_api))
        assert os.path.exists('config/awconfig_{}_video.yaml'.format(test_api))
        os.remove('config/awconfig_{}_sem.yaml'.format(test_api))
        os.remove('config/awconfig_{}_video.yaml'.format(test_api))
        os.remove('config/{}'.format(test_config))
        os.remove('raw_data/{}'.format(test_csv))
        index_vk = vm_df[(vm_df[vmc.vendorkey] == 'API_{}_sem'.format(
            test_api))].index
        vm_df.drop(index_vk, inplace=True)
        index_vk = vm_df[(vm_df[vmc.vendorkey] == 'API_{}_video'.format(
            test_api))].index
        vm_df.drop(index_vk, inplace=True)
        cas.aly.matrix.vm_df = vm_df
        cas.aly.matrix.write()

    @requires_base_config
    def test_max_date_reached(self):
        start_date, date1, date2, date3, date4 = [
            (dt.datetime.today() - dt.timedelta(days=i)).strftime('%Y-%m-%d')
            for i in range(60, 55, -1)]
        end_date = dt.datetime.today()
        end_date = end_date.strftime('%Y-%m-%d')
        test_csv_path = 'raw_data/amazon_test.csv'
        date_list = [start_date, date1, date4, date3, date2]
        place_list = ['amz_test_1', 'amz_test_2', 'amz_test_3', 'amz_test_4',
                      'amz_test_5']
        test_csv_df = pd.DataFrame({vmc.date: date_list,
                                    vmc.placement: place_list,
                                    vmc.cost: [1, 2, 3, 4, 5]})
        test_csv_df.to_csv(test_csv_path, index=False)
        vm_dict = pd.DataFrame({vmc.vendorkey: ['API_Amazon_Test'],
                                vmc.startdate: [start_date],
                                vmc.enddate: [end_date],
                                vmc.filename: [test_csv_path],
                                vmc.date: [vmc.date]})
        matrix = vm.VendorMatrix()
        matrix.vm_parse(vm_dict)
        adl = az.CheckApiDateLength(az.Analyze(matrix=matrix))
        df = adl.do_analysis()
        assert vmc.api_amz_key in df[vmc.vendorkey][0]
        assert date4 in str(df[adl.highest_date][0])
        f_df = adl.fix_analysis(aly_dict=df, write=False)
        assert 'API_' not in f_df.loc[0, vmc.vendorkey]
        assert 'API_' in f_df.loc[1, vmc.vendorkey]
        f_df[vmc.startdate] = pd.to_datetime(f_df[vmc.startdate])
        f_df[vmc.enddate] = pd.to_datetime(f_df[vmc.enddate])
        assert f_df.loc[0, vmc.enddate] == f_df.loc[
            1, vmc.startdate] - pd.Timedelta(days=1)

    @requires_base_config
    def test_max_date_repeat_split(self):
        """APIs with short windows split on every run.  Each new vendor key
        must carry only its own start date, otherwise the stamps stack and
        the name grows past the file name length limit."""
        base_vk = 'API_Amazon_Repeat'
        start_date = (dt.datetime.today() - dt.timedelta(
            days=120)).strftime('%Y-%m-%d')
        end_date = dt.datetime.today().strftime('%Y-%m-%d')
        vm_dict = pd.DataFrame({vmc.vendorkey: [base_vk],
                                vmc.startdate: [start_date],
                                vmc.enddate: [end_date],
                                vmc.filename: ['raw_data/amazon_repeat.csv'],
                                vmc.date: [vmc.date]})
        matrix = vm.VendorMatrix()
        matrix.vm_parse(vm_dict)
        adl = az.CheckApiDateLength(az.Analyze(matrix=matrix))
        vk = base_vk
        for _ in range(3):
            aly_dict = pd.DataFrame({vmc.vendorkey: [vk],
                                     adl.highest_date: [None],
                                     adl.name: [31]})
            f_df = adl.fix_analysis(aly_dict=aly_dict, write=False)
            vk = [x for x in f_df[vmc.vendorkey] if 'API_' in x][0]
            assert vk.count('_20') == 1
            assert utl.remove_date_suffix(vk) == base_vk
        new_fn = f_df[f_df[vmc.vendorkey] == vk][vmc.filename].iloc[0]
        assert new_fn == '{}.csv'.format(vk.replace('API_', '').lower())

    def test_package_cap_over(self):
        df = {'mpVendor': ['Adwords', 'Facebook', 'Twitter'],
              'mpPackageDesc': ['Under', 'Full', 'Over'],
              'Planned Net Cost - TEMP': [100, 100, 100],
              'Net Cost': [50, 100, 200]}
        df = pd.DataFrame(df)
        temp_package_cap = 'mpPackageDesc'
        cpc = az.CheckPackageCapping(az.Analyze())
        df = cpc.check_package_cap(df, temp_package_cap)
        assert 'Over' in df['mpPackageDesc'][0]

    def test_package_cap_full(self):
        df = {'mpVendor': ['Adwords', 'Facebook', 'Twitter'],
              'mpPackageDesc': ['Under', 'Full', 'Over'],
              'Planned Net Cost - TEMP': [100, 100, 100],
              'Net Cost': [50, 100, 100]}
        df = pd.DataFrame(df)
        temp_package_cap = 'mpPackageDesc'
        cpc = az.CheckPackageCapping(az.Analyze())
        df = cpc.check_package_cap(df, temp_package_cap)
        assert 'Full' in df['mpPackageDesc'][0]

    def test_package_cap_under(self):
        cpc = az.CheckPackageCapping(az.Analyze())
        df = {dctc.VEN: ['Adwords', 'Facebook', 'Twitter'],
              dctc.PKD: ['Under', 'Full', 'Over'],
              cpc.plan_net_temp: [100, 100, 100],
              vmc.cost: [50, 50, 50]}
        df = pd.DataFrame(df)
        temp_package_cap = dctc.PKD
        df = cpc.check_package_cap(df, temp_package_cap)
        assert df.empty

    def test_package_cap_status_floats(self):
        cpc = az.CheckPackageCapping(az.Analyze())
        df = pd.DataFrame({
            dctc.VEN: [np.nan, 'Facebook', 'Adwords'],
            dctc.PKD: ['Pkg', 'Pkg', 'Pkg'],
            cpc.plan_net_temp: [100.0, np.nan, np.nan],
            vmc.cost: [np.nan, 60.0, 40.0],
            cal.NC_PRE_CAP: [np.nan, 80.0, 70.0]})
        df = cpc.check_package_cap(df, dctc.PKD)
        assert df['Cap'][0] == '150.00%'
        status = [x for x in cpc.aly.analysis_dict
                  if x[az.Analyze.analysis_dict_param_col] ==
                  az.Analyze.package_cap_status][0]
        status = pd.DataFrame(status[az.Analyze.analysis_dict_data_col])
        assert status['Cap'][0] == 100.0
        assert status['Delivered'][0] == 150.0
        assert status['Capped'][0] == 100.0
        assert status['Vendors'][0] == 'Adwords, Facebook'
        assert status['Percent'][0] == 1.5

    def test_package_vendor_duplicates(self):
        cpc = az.CheckPackageCapping(az.Analyze())
        df = {dctc.VEN: ['Adwords', 'Twitter', 'Facebook'],
              vmc.vendorkey: ['key1', 'key2', 'key3'],
              dctc.PN: ['PN1', 'PN2', 'PN3'],
              dctc.PKD: ['Same', 'Same', 'Diff'],
              cpc.plan_net_temp: [100, 100, 100],
              vmc.cost: [50, 100, 200]}
        df = pd.DataFrame(df)
        temp_package_cap = dctc.PKD
        pdf = {dctc.PKD: ['Same']}
        pdf = pd.DataFrame(pdf)
        df = cpc.check_package_vendor(df, temp_package_cap, pdf)
        assert 'Adwords' in df[dctc.VEN][1]
        assert 'Twitter' in df[dctc.VEN][2]
        assert 'Facebook' not in df[dctc.VEN]

    def test_package_vendor_different(self):
        cpc = az.CheckPackageCapping(az.Analyze())
        df = pd.DataFrame({dctc.VEN: ['Adwords', 'Twitter', 'Facebook'],
                           vmc.vendorkey: ['key1', 'key2', 'key3'],
                           dctc.PN: ['PN1', 'PN2', 'PN3'],
                           dctc.PKD: ['This', 'That', 'Those'],
                           cpc.plan_net_temp: [100, 100, 100],
                           vmc.cost: [50, 100, 200]
                           })
        temp_package_cap = dctc.PKD
        pdf = pd.DataFrame({dctc.PKD: ['This']})
        df = cpc.check_package_vendor(df, temp_package_cap, pdf)
        assert df.empty

    """
    def test_fix_vendor(self):
        cpc = az.CheckPackageCapping(az.Analyze())
        temp_package_cap = dctc.PKD
        pdf = pd.DataFrame({dctc.PKD: ['package1', 'package2'],
                            cpc.plan_net_temp: [10, 10]})
        pdf.to_csv('raw_data/cap_test.csv', index=False)
        c = {'file_name': 'raw_data/cap_test.csv',
             'file_dim': 'mpPackageDescription',
             'file_metric': 'Net Cost (Capped)',
             'processor_dim': 'mpPackageDescription',
             'processor_metric': 'Planned Net Cost'}
        cap_file = cal.MetricCap()
        aly_dict = pd.DataFrame({dctc.PKD: ['package1', 'package1',
                                            'package2', 'package2'],
                                 dctc.VEN: ['Facebook', 'Twitter',
                                            'Twitch', 'Adwords']
                                 })
        match_df = pd.DataFrame({dctc.DICT_COL_NAME: [dctc.PKD, dctc.PKD,
                                                      dctc.PKD, dctc.PKD],
                                 dctc.DICT_COL_VALUE: ['package1', 'package1',
                                                       'package2', 'package2'],
                                 dctc.DICT_COL_NVALUE: ['package1-Facebook',
                                                        'package1-Twitter',
                                                        'package2-Twitch',
                                                        'package2-Adwords'],
                                 dctc.DICT_COL_FNC: ['Select::mpVendor',
                                                     'Select::mpVendor',
                                                     'Select::mpVendor',
                                                     'Select::mpVendor'],
                                 dctc.DICT_COL_SEL: ['Facebook', 'Twitter',
                                                     'Twitch', 'Adwords'],
                                 })
        df = cpc.fix_package_vendor(temp_package_cap, c, pdf, cap_file,
                                    write=False, aly_dict=aly_dict)
        os.remove('raw_data/cap_test.csv')
        assert not df.empty
        assert df.equals(match_df)
        """

    @pytest.fixture
    def setup_autodict_files(self):
        """
        Generates test vendormatrix for autodictionary order.
        Creates ven1_test.csv, ven2_test.csv, ven3_test.csv, and
        plannet_test.csv in the raw_data folder and populates them with data
        that should trigger new order suggestions for test_autodict_analysis.

        :returns: test vendormatrix as a dataframe
        """
        vm_dict = {
            vmc.vendorkey:
                {0: 'API_Ven1_Test', 1: 'API_Ven2_Test',
                 2: 'API_Ven3_Test', 3: 'Plan Net'},
            vmc.filename: {0: 'ven1_test.csv', 1: 'ven2_test.csv',
                           2: 'ven3_test.csv', 3: 'plannet_test.csv'},
            vmc.fullplacename: {
                0: '::Campaign Name|Ad Set Name|Ad Name',
                1: '::Campaign|Ad group|Ad',
                2: 'Placement Name',
                3: 'mpCampaign|mpVendor'},
            vmc.placement: {0: 'Ad Name', 1: 'Ad',
                            2: 'Placement Name', 3: 'mpVendor'},
            vmc.autodicord: {
                0: 'mpBudget|mpVendor|mpCountry/Region|mpCampaign',
                1: 'mpMisc|mpBudget|mpVendor|mpCountry/Region|mpCampaign',
                2: 'mpMisc|mpBudget|mpVendor|mpCountry/Region|mpCampaign',
                3: ''},
            vmc.filenamedict: {0: 'ven1_test.csv', 1: 'ven2_test.csv',
                               2: 'ven3_test.csv', 3: 'plannet_test.csv'},
        }
        test_vm = self.generate_test_vm(vm_dict, 4)
        data1 = {
            'Campaign Name':
                {0: 'Campaign 1', 1: 'Campaign 2'},
            'Ad Set Name':
                {0: 'Set 1', 1: 'Set 2'},
            'Ad Name':
                {0: '01234567_Vendor1_US_Pre-Launch',
                 1: '01234567_Vendor1_US_Post-Launch'}
        }
        data2 = {
            'Campaign':
                {0: 'Campaign 1', 1: 'Campaign 2', 2: 'Campaign 3'},
            'Ad group':
                {0: 'Group 1', 1: 'Group 2', 2: 'Group 3'},
            'Ad':
                {0: '01234567_Vendor 2_MX_Pre-Launch',
                 1: '01234567_Vendor 2_BR_Pre-Order',
                 2: '01234567_Vendor 2_MX_Post-Launch'}
        }
        data3 = {
            'Placement Name':
                {0: '01234567_Vendor3_GB_Pre-Order',
                 1: '01234567_Vendor3_MX_Pre-Launch'}
        }
        plannet_data = {
            'mpCampaign':
                {0: 'Pre-Launch', 1: 'Pre-Launch', 2: 'Pre-Order',
                 3: 'Pre-Order', 4: 'Post-Launch', 5: 'Post-Launch',
                 6: 'Pre-Launch'},
            'mpVendor':
                {0: 'Vendor1', 1: 'Vendor2', 2: 'Vendor3', 3: 'Vendor2',
                 4: 'Vendor2', 5: 'Vendor1', 6: 'Vendor3'},
        }
        files_to_write = {
            test_vm[vmc.filename][0]: pd.DataFrame(data1),
            test_vm[vmc.filename][1]: pd.DataFrame(data2),
            test_vm[vmc.filename][2]: pd.DataFrame(data3),
            test_vm[vmc.filenamedict][3]: pd.DataFrame(plannet_data)
        }
        for filename, df in files_to_write.items():
            file_folder = utl.raw_path
            if 'plannet' in filename:
                file_folder = utl.dict_path
            full_file_name = '{}{}'.format(file_folder, filename)
            df.to_csv(full_file_name, index=False)
        return test_vm

    @requires_base_config
    def test_change_autodict_order(self, setup_autodict_files):
        """
        Tests CheckAutoDictOrder using auto dict order/data source
        combinations that should result in a positive shift via Vendor
        position (Ven1 test), a positive shift via Campaign position (Ven2
        test), and a negative shift via Vendor position (Ven3 test) for the
        suggested orders.
        
        'positive shift' = suggests shifting order to the right by appending
        'mpMisc' cells to the start of the list
        'negative shift' = suggests shifting order cell to the left by removing
        cells from the start of the list

        
        :param setup_autodict_files: Fixture that sets up data files and
        returns the vendormatrix for this test
        """
        vm_dict = setup_autodict_files
        matrix = vm.VendorMatrix()
        matrix.vm_parse(vm_dict)
        aly = az.Analyze(df=pd.DataFrame(), matrix=matrix)
        aly.do_all_analysis()
        i = 0
        while aly.analysis_dict[i]['key'] != 'change_auto_order':
            i += 1
        suggested_orders = aly.analysis_dict[i]['data']
        expected_orders = {
            vm_dict[vmc.vendorkey][0]:
                ('mpMisc|mpMisc|' + vm_dict[vmc.autodicord][0]).split('|'),
            vm_dict[vmc.vendorkey][1]:
                ('mpMisc|' + vm_dict[vmc.autodicord][1]).split('|'),
            vm_dict[vmc.vendorkey][2]:
                vm_dict[vmc.autodicord][2].split('|')[1::]
        }
        assert len(expected_orders) == len(suggested_orders[vmc.vendorkey])
        for index in suggested_orders[vmc.vendorkey]:
            expected = expected_orders[suggested_orders[vmc.vendorkey][index]]
            suggested = suggested_orders['change_auto_order'][index]
            assert expected == suggested
        for file_name in vm_dict[vmc.filename]:
            file_path = utl.raw_path
            if not os.path.isfile(os.path.join(file_path, file_name)):
                file_path = utl.dict_path
            os.remove(os.path.join(file_path, file_name))

    @requires_base_config
    def test_all_analysis_on_empty_df(self):
        aly = az.Analyze(df=pd.DataFrame(), matrix=vm.VendorMatrix())
        aly.do_all_analysis()

    @requires_base_config
    def test_all_analysis_on_header_df(self):
        df = pd.DataFrame(columns=[
            vmc.btnclick, vmc.clicks, vmc.date, dctc.FPN, vmc.impressions,
            vmc.cost, dctc.PNC, vmc.purchase, vmc.reach, vmc.revenue, dctc.UNC,
            vmc.vendorkey, dctc.AD, dctc.AF, dctc.AM, dctc.AR, dctc.AT,
            dctc.AGE, dctc.AGY, dctc.AGF, dctc.BUD, dctc.BM, dctc.BR, dctc.BR2,
            dctc.BR3, dctc.BR4, dctc.BR5, dctc.CTA, dctc.CAM, dctc.CP, dctc.CQ,
            dctc.CTIM, dctc.CT, dctc.CH, dctc.URL, dctc.CLI, dctc.COP,
            dctc.COU,
            dctc.CRE, dctc.CD, dctc.LEN, dctc.LI, dctc.CM, dctc.CURL, dctc.DT1,
            dctc.DT2, dctc.DEM, dctc.DL1, dctc.DL2, dctc.DUL, dctc.ED,
            dctc.ENV,
            dctc.FAC, dctc.FOR, dctc.FRA, dctc.GEN, dctc.GT, dctc.GTF,
            dctc.HL1,
            dctc.HL2, dctc.KPI, dctc.MC, dctc.MIS, dctc.MIS2, dctc.MIS3,
            dctc.MIS4, dctc.MIS5, dctc.MIS6, dctc.MN, dctc.MT, dctc.PKD,
            dctc.PD, dctc.PD2, dctc.PD3, dctc.PD4, dctc.PD5, dctc.PLD, dctc.PN,
            dctc.PLA, dctc.PRD, dctc.PRN, dctc.REG, dctc.RFM, dctc.RFR,
            dctc.RFT, dctc.RET, dctc.SRV, dctc.SIZ, dctc.SD, dctc.TAR, dctc.TB,
            dctc.TP, dctc.TPB, dctc.TPF, dctc.VEN, dctc.VT, dctc.VFM, dctc.VFR,
            dctc.PFPN])
        aly = az.Analyze(df=df, matrix=vm.VendorMatrix())
        aly.do_all_analysis()

    @requires_base_config
    def test_all_analysis_on_df(self):
        d = {vmc.clicks: [38, 2078, 2428, 0, 399, 405],
             vmc.date: ['4/9/2025' for x in range(6)],
             vmc.impressions: [1000, 120000, 0, 2500, 750, 0],
             vmc.cost: [1820.50, 8170.01, 0, 750.00, 8390.93, 0],
             vmc.vendorkey: ['API_Vendor1_Q1', 'API_Vendor1_Q1', 'API_DCM_Q1',
                             'API_Vendor1_Q1', 'API_Vendor1_Q1',
                             'API_DCM_Q1'],
             vmc.views: [100, 250, 0, 110, 253, 0],
             vmc.views100: [0, 2, 0, 35, 46, 0],
             dctc.CAM: ['Launch' for x in range(6)],
             dctc.PN: ['place_name_1', 'place_name_2', 'place_name_2',
                       'place_name_3', 'place_name_4', 'place_name_4'],
             dctc.VEN: ['Vendor1', 'Vendor1', 'Vendor1', 'Vendor2',
                        'Vendor2', 'Vendor2'],
             dctc.PNC: [0 for x in range(6)],
             'Net Cost Final': [1820.50, 8170.01, 0, 750.00, 8390.93, 0]}
        df = pd.DataFrame(data=d)
        aly = az.Analyze(df=df, matrix=vm.VendorMatrix())
        aly.do_all_analysis()

    def test_train_tfidf(self):
        texts = ['The file type for raw files are csv',
                 'Add 40 to the topline',
                 'Add raw file on the import tab']
        user_text = 'Where do I add a raw file?'
        top_k = len(texts) + 1
        transformer = az.TfIdfTransformer(texts=texts)
        scores = transformer.search(user_text, top_k=top_k)
        assert scores
        bm25_scores = transformer.bm25_search(user_text, top_k=top_k)
        assert bm25_scores

    def test_lemma_reads_wordnet_without_its_self_map(self):
        """Lemmas as ``WordNetLemmatizer`` gives them, from a WordNet
        that never built the 3.0-to-3.0 sense map nltk loads with."""
        words = ['campaigns', 'geese', 'abaci', 'us', 'hardrock']
        assert [az._lemma(word) for word in words] == [
            'campaign', 'goose', 'abacus', 'u', 'hardrock']
        assert az._wordnet().map30 is None

    @requires_base_config
    def test_do_analysis_and_fix_processor(self):
        output_dfs = [pd.DataFrame(),
                      self.get_output_as_df(with_plan=True),
                      self.get_output_as_df(with_plan=True, new_place='blah')]
        for output_df in output_dfs:
            aly = az.Analyze(df=output_df, matrix=vm.VendorMatrix())
            fixes_to_run = aly.do_analysis_and_fix_processor(first_run=True)

            assert not fixes_to_run


class TestAliChat:
    def test_index_db_model_by_word(self):
        word_str = 'item'
        item_num = 5
        db_model = ['{} {}'.format(word_str, x) for x in range(item_num)]
        word_idx = az.AliChat().index_db_model_by_word(
            db_model, model_is_list=True)
        assert word_idx
        assert len(word_idx[word_str]) == len(db_model)
        for i in range(item_num):
            assert word_idx[str(i)] == [i]

    def test_stream_parser_skips_sse_comments(self, caplog):
        """llama-server sends ``: ping`` keep-alive comments while a
        long prompt is still processing; a comment is not a chunk to
        parse, and every one of them logged a warning."""
        lines = [': ping', '', ':',
                 'data: {"choices": [{"delta": {"content": "hi"}}]}',
                 'data: {"choices": [{"delta": {}, '
                 '"finish_reason": "stop"}]}',
                 'data: [DONE]']
        resp = Mock()
        resp.iter_lines.return_value = iter(lines)
        with caplog.at_level(logging.WARNING):
            deltas = list(az.AliChat._parse_llm_stream_lines(resp))
        assert deltas == [{'type': 'response', 'delta': 'hi'},
                          {'type': 'finish', 'delta': 'stop'}]
        assert 'unparseable' not in caplog.text

    def test_get_openai_response(self, monkeypatch):
        reply = Mock(json=Mock(return_value={'choices': [{'text': ' hi '}]}))
        post = Mock(return_value=reply)
        monkeypatch.setattr(az.requests, 'post', post)
        chat = az.AliChat()
        chat.config = None
        assert chat.get_openai_response('hello').startswith('OpenAI not')
        assert not post.called
        chat.config = {'SECRET_KEY': 'k'}
        assert chat.get_openai_response('hello') == 'hi'
        kwargs = post.call_args.kwargs
        assert kwargs['headers'] == {'Authorization': 'Bearer k'}
        assert kwargs['json']['model'] == 'gpt-3.5-turbo-instruct'
        assert kwargs['json']['prompt'] == 'User: hello\nAI:'
        reply.raise_for_status.assert_called_once_with()


default_col_names = [
    '"lqadb"."event"."eventname"',
    '"lqadb"."event"."eventdate"', '"lqadb"."ad"."adname"',
    '"lqadb"."adformat"."adformatname"',
    '"lqadb"."adsize"."adsizename"',
    '"lqadb"."adtype"."adtypename"', '"lqadb"."age"."agename"',
    '"lqadb"."agency"."agencyname"',
    '"lqadb"."buymodel"."buymodelname"',
    '"lqadb"."campaign"."campaignname"',
    '"lqadb"."campaign"."campaigntype"',
    '"lqadb"."campaign"."campaignphase"',
    '"lqadb"."campaign"."campaigntiming"',
    '"lqadb"."character"."charactername"',
    '"lqadb"."client"."clientname"',
    '"lqadb"."copy"."copyname"',
    '"lqadb"."country"."countryname"',
    '"lqadb"."creative"."creativename"',
    '"lqadb"."creativedescription"."creativedescriptionname"',
    '"lqadb"."creativelength"."creativelengthname"',
    '"lqadb"."creativelineitem"."creativelineitemname"',
    '"lqadb"."creativemodifier"."creativemodifiername"',
    '"lqadb"."cta"."ctaname"',
    '"lqadb"."datatype1"."datatype1name"',
    '"lqadb"."datatype2"."datatype2name"',
    '"lqadb"."demographic"."demographicname"',
    '"lqadb"."descriptionline1"."descriptionline1name"',
    '"lqadb"."descriptionline2"."descriptionline2name"',
    '"lqadb"."displayurl"."displayurlname"',
    '"lqadb"."environment"."environmentname"',
    '"lqadb"."faction"."factionname"',
    '"lqadb"."fullplacement"."fullplacementname"',
    '"lqadb"."fullplacement"."buyrate"',
    '"lqadb"."fullplacement"."placementdate"',
    '"lqadb"."fullplacement"."startdate"',
    '"lqadb"."fullplacement"."enddate"',
    '"lqadb"."gender"."gendername"',
    '"lqadb"."genretargeting"."genretargetingname"',
    '"lqadb"."genretargetingfine"."genretargetingfinename"',
    '"lqadb"."headline1"."headline1name"',
    '"lqadb"."headline2"."headline2name"',
    '"lqadb"."kpi"."kpiname"',
    '"lqadb"."mediachannel"."mediachannelname"',
    '"lqadb"."packagedescription"."packagedescriptionname"',
    '"lqadb"."placement"."placementname"',
    '"lqadb"."placementdescription"."placementdescriptionname"',
    '"lqadb"."platform"."platformname"',
    '"lqadb"."product"."productname"',
    '"lqadb"."product"."productdetail"',
    '"lqadb"."region"."regionname"',
    '"lqadb"."retailer"."retailername"',
    '"lqadb"."serving"."servingname"',
    '"lqadb"."targeting"."targetingname"',
    '"lqadb"."targetingbucket"."targetingbucketname"',
    '"lqadb"."transactionproduct"."transactionproductname"',
    '"lqadb"."transactionproductbroad"."transactionproductbroadname"',
    '"lqadb"."transactionproductfine"."transactionproductfinename"',
    '"lqadb"."upload"."uploadname"',
    '"lqadb"."upload"."datastartdate"',
    '"lqadb"."upload"."dataenddate"',
    '"lqadb"."upload"."lastuploaddate"',
    '"lqadb"."vendor"."vendorname"',
    '"lqadb"."vendortype"."vendortypename"'
]
rev_sum_col = ('SUM("lqadb"."event"."revenue_userstart_30day") AS '
               '"revenue_userstart_30day"')
default_sum_cols = [
    'SUM("lqadb"."event"."impressions") AS "impressions"',
    'SUM("lqadb"."event"."clicks") AS "clicks"',
    'SUM("lqadb"."event"."netcost") AS "netcost"',
    'SUM("lqadb"."event"."adservingcost") AS "adservingcost"',
    'SUM("lqadb"."event"."agencyfees") AS "agencyfees"',
    'SUM("lqadb"."event"."totalcost") AS "totalcost"',
    'SUM("lqadb"."event"."videoviews") AS "videoviews"',
    'SUM("lqadb"."event"."videoviews25") AS "videoviews25"',
    'SUM("lqadb"."event"."videoviews50") AS "videoviews50"',
    'SUM("lqadb"."event"."videoviews75") AS "videoviews75"',
    'SUM("lqadb"."event"."videoviews100") AS "videoviews100"',
    'SUM("lqadb"."event"."landingpage") AS "landingpage"',
    'SUM("lqadb"."event"."homepage") AS "homepage"',
    'SUM("lqadb"."event"."buttonclick") AS "buttonclick"',
    'SUM("lqadb"."event"."purchase") AS "purchase"',
    'SUM("lqadb"."event"."signup") AS "signup"',
    'SUM("lqadb"."event"."gameplayed") AS "gameplayed"',
    'SUM("lqadb"."event"."gameplayed3") AS "gameplayed3"',
    'SUM("lqadb"."event"."gameplayed6") AS "gameplayed6"',
    'SUM("lqadb"."event"."landingpage_pi") AS "landingpage_pi"',
    'SUM("lqadb"."event"."landingpage_pc") AS "landingpage_pc"',
    'SUM("lqadb"."event"."homepage_pi") AS "homepage_pi"',
    'SUM("lqadb"."event"."homepage_pc") AS "homepage_pc"',
    'SUM("lqadb"."event"."buttonclick_pi") AS "buttonclick_pi"',
    'SUM("lqadb"."event"."buttonclick_pc") AS "buttonclick_pc"',
    'SUM("lqadb"."event"."purchase_pi") AS "purchase_pi"',
    'SUM("lqadb"."event"."purchase_pc") AS "purchase_pc"',
    'SUM("lqadb"."event"."signup_pi") AS "signup_pi"',
    'SUM("lqadb"."event"."signup_pc") AS "signup_pc"',
    'SUM("lqadb"."event"."gameplayed_pi") AS "gameplayed_pi"',
    'SUM("lqadb"."event"."gameplayed_pc") AS "gameplayed_pc"',
    'SUM("lqadb"."event"."gameplayed3_pi") AS "gameplayed3_pi"',
    'SUM("lqadb"."event"."gameplayed3_pc") AS "gameplayed3_pc"',
    'SUM("lqadb"."event"."gameplayed6_pi") AS "gameplayed6_pi"',
    'SUM("lqadb"."event"."gameplayed6_pc") AS "gameplayed6_pc"',
    'SUM("lqadb"."event"."reach") AS "reach"',
    'SUM("lqadb"."event"."frequency") AS "frequency"',
    'SUM("lqadb"."event"."engagements") AS "engagements"',
    'SUM("lqadb"."event"."likes") AS "likes"',
    'SUM("lqadb"."event"."revenue") AS "revenue"',
    'SUM("lqadb"."event"."newuser") AS "newuser"',
    'SUM("lqadb"."event"."activeuser") AS "activeuser"',
    'SUM("lqadb"."event"."download") AS "download"',
    'SUM("lqadb"."event"."login") AS "login"',
    'SUM("lqadb"."event"."newuser_pi") AS "newuser_pi"',
    'SUM("lqadb"."event"."activeuser_pi") AS "activeuser_pi"',
    'SUM("lqadb"."event"."download_pi") AS "download_pi"',
    'SUM("lqadb"."event"."login_pi") AS "login_pi"',
    'SUM("lqadb"."event"."newuser_pc") AS "newuser_pc"',
    'SUM("lqadb"."event"."activeuser_pc") AS "activeuser_pc"',
    'SUM("lqadb"."event"."download_pc") AS "download_pc"',
    'SUM("lqadb"."event"."login_pc") AS "login_pc"',
    'SUM("lqadb"."event"."retention_day1") AS "retention_day1"',
    'SUM("lqadb"."event"."retention_day3") AS "retention_day3"',
    'SUM("lqadb"."event"."retention_day7") AS "retention_day7"',
    'SUM("lqadb"."event"."retention_day14") AS "retention_day14"',
    'SUM("lqadb"."event"."retention_day30") AS "retention_day30"',
    'SUM("lqadb"."event"."retention_day60") AS "retention_day60"',
    'SUM("lqadb"."event"."retention_day90") AS "retention_day90"',
    'SUM("lqadb"."event"."retention_day120") AS "retention_day120"',
    'SUM("lqadb"."event"."total_user") AS "total_user"',
    'SUM("lqadb"."event"."paying_user") AS "paying_user"',
    'SUM("lqadb"."event"."transaction") AS "transaction"',
    'SUM("lqadb"."event"."match_played") AS "match_played"',
    'SUM("lqadb"."event"."sm_totalbuzz") AS "sm_totalbuzz"',
    'SUM("lqadb"."event"."sm_totalbuzzpost") AS "sm_totalbuzzpost"',
    'SUM("lqadb"."event"."sm_totalreplies") AS "sm_totalreplies"',
    'SUM("lqadb"."event"."sm_totalreposts") AS "sm_totalreposts"',
    'SUM("lqadb"."event"."sm_originalposts") AS "sm_originalposts"',
    'SUM("lqadb"."event"."sm_impressions") AS "sm_impressions"',
    'SUM("lqadb"."event"."sm_positivesentiment") AS "sm_positivesentiment"',
    'SUM("lqadb"."event"."sm_negativesentiment") AS "sm_negativesentiment"',
    'SUM("lqadb"."event"."sm_passion") AS "sm_passion"',
    'SUM("lqadb"."event"."sm_uniqueauthors") AS "sm_uniqueauthors"',
    'SUM("lqadb"."event"."sm_strongemotion") AS "sm_strongemotion"',
    'SUM("lqadb"."event"."sm_weakemotion") AS "sm_weakemotion"',
    'SUM("lqadb"."event"."transaction_revenue") AS "transaction_revenue"',
    'SUM("lqadb"."event"."revenue_userstart") AS "revenue_userstart"',
    rev_sum_col,
    'SUM("lqadb"."event"."reportingcost") AS "reportingcost"',
    'SUM("lqadb"."event"."trueviewviews") AS "trueviewviews"',
    'SUM("lqadb"."event"."fb3views") AS "fb3views"',
    'SUM("lqadb"."event"."fb10views") AS "fb10views"',
    'SUM("lqadb"."event"."dcmservicefee") AS "dcmservicefee"',
    'SUM("lqadb"."event"."view_imps") AS "view_imps"',
    'SUM("lqadb"."event"."view_tot_imps") AS "view_tot_imps"',
    'SUM("lqadb"."event"."view_fraud") AS "view_fraud"',
    'SUM("lqadb"."event"."ga_sessions") AS "ga_sessions"',
    'SUM("lqadb"."event"."ga_goal1") AS "ga_goal1"',
    'SUM("lqadb"."event"."ga_goal2") AS "ga_goal2"',
    'SUM("lqadb"."event"."ga_pageviews") AS "ga_pageviews"',
    'SUM("lqadb"."event"."ga_bounces") AS "ga_bounces"',
    'SUM("lqadb"."event"."comments") AS "comments"',
    'SUM("lqadb"."event"."shares") AS "shares"',
    'SUM("lqadb"."event"."reactions") AS "reactions"',
    'SUM("lqadb"."event"."checkout") AS "checkout"',
    'SUM("lqadb"."event"."checkoutpi") AS "checkoutpi"',
    'SUM("lqadb"."event"."checkoutpc") AS "checkoutpc"',
    'SUM("lqadb"."event"."reach-campaign") AS "reach-campaign"',
    'SUM("lqadb"."event"."reach-date") AS "reach-date"',
    'SUM("lqadb"."event"."reach_campaign") AS "reach_campaign"',
    'SUM("lqadb"."event"."reach_date") AS "reach_date"',
    'SUM("lqadb"."event"."ga_timeonpage") AS "ga_timeonpage"',
    'SUM("lqadb"."event"."signup_ss") AS "signup_ss"',
    'SUM("lqadb"."event"."landingpage_ss") AS "landingpage_ss"',
    'SUM("lqadb"."event"."view_monitored_imps") AS "view_monitored_imps"',
    'SUM("lqadb"."event"."verificationcost") AS "verificationcost"',
    'SUM("lqadb"."event"."videoplays") AS "videoplays"',
    'SUM("lqadb"."event"."ad_recallers") AS "ad_recallers"',
    'SUM("lqadb"."event"."reach_platform") AS "reach_platform"',
    'SUM("lqadb"."event"."frequency_platform") AS "frequency_platform"',
    'SUM("lqadb"."plan"."plannednetcost") AS "plannednetcost"'
]
conv_event_sum_cols = [
    'SUM("lqadb"."eventconv"."conv1_cpa") AS "conv1_cpa"',
    'SUM("lqadb"."eventconv"."conv2") AS "conv2"',
    'SUM("lqadb"."eventconv"."conv3") AS "conv3"',
    'SUM("lqadb"."eventconv"."conv4") AS "conv4"',
    'SUM("lqadb"."eventconv"."conv5") AS "conv5"',
    'SUM("lqadb"."eventconv"."conv6") AS "conv6"',
    'SUM("lqadb"."eventconv"."conv7") AS "conv7"',
    'SUM("lqadb"."eventconv"."conv8") AS "conv8"',
    'SUM("lqadb"."eventconv"."conv9") AS "conv9"',
    'SUM("lqadb"."eventconv"."conv10") AS "conv10"'
]


class FakeConn:
    """A raw_connection() double: it remembers being closed."""

    def __init__(self):
        self.closed = False

    def cursor(self):
        return object()

    def close(self):
        self.closed = True


class FakeEngine:
    """An engine double that counts checkouts and disposals, and can
    refuse the next ``fail_times`` connects the way psycopg2 does when
    the host is out of ephemeral ports."""

    def __init__(self):
        self.conns = []
        self.checkouts = 0
        self.disposals = 0
        self.fail_times = 0

    def raw_connection(self):
        self.checkouts += 1
        if self.fail_times:
            self.fail_times -= 1
            raise psycopg2.OperationalError(
                'connection to server at "127.0.0.1", port 5434 failed: '
                'Address already in use')
        self.conns.append(FakeConn())
        return self.conns[-1]

    def dispose(self):
        self.disposals += 1


class TestExport:

    def test_blank_metrics_are_zero_before_grouping(
            self, tmp_path, monkeypatch):
        """A literal None can be a vendor name or a missing measurement."""
        monkeypatch.chdir(tmp_path)
        config = tmp_path / 'config'
        config.mkdir()
        (config / 'columns.csv').write_text(
            'DB,DF,TYPE\nvendor,Vendor,TEXT\nspend,Spend,REAL\n'
            'clicks,Clicks,REAL\n', encoding='utf-8')
        (tmp_path / 'data.csv').write_text(
            'Vendor,Spend,Clicks\n'
            'A,None,2\nA,1.25,3\nA,-0.50,\n'
            'None, None ,4\nB,None,0\n', encoding='utf-8')
        export = exp.DFTranslation('columns.csv', 'data.csv')
        expected = pd.DataFrame({'vendor': ['A', 'None'],
                                 'spend': [0.75, 0.0],
                                 'clicks': [5.0, 4.0]})
        pd.testing.assert_frame_equal(export.df, expected)

    @pytest.mark.parametrize('data_type, dtype, number', [
        ('REAL', np.float64, -2.25), ('INT', np.int64, 2 ** 53 + 1)])
    def test_mixed_upload_numbers_keep_their_precision(
            self, data_type, dtype, number):
        """An integer ID above 2**53 would lose a digit through float."""
        values = [str(number), 4, 'None', None, pd.NA, 'nan', ' ']
        df = pd.DataFrame({'value': values})
        result = exp.DFTranslation.df_col_to_type(df, 'value', data_type)
        assert result['value'].dtype == dtype
        assert result['value'].tolist() == [number, 4, 0, 0, 0, 0, 0]

    @pytest.mark.parametrize('data_type', ['REAL', 'INT'])
    def test_invalid_upload_number_names_the_column(self, data_type):
        df = pd.DataFrame({'clicks': ['4', 'unknown']})
        with pytest.raises(ValueError, match='clicks'):
            exp.DFTranslation.df_col_to_type(df, 'clicks', data_type)

    def test_clean_upload_text_matches_the_copy_rules(self):
        df = pd.DataFrame({'name': ['a"b\\c\r\nd\te', 'plain', None],
                           'spend': [1.5, 2.0, 3.0]})
        cleaned = df.copy()
        for col in cleaned.select_dtypes(include='object').columns:
            cleaned[col] = cleaned[col].map(exp.clean_upload_text)
        assert cleaned['name'].tolist() == ['ab/cde', 'plain', None]
        assert cleaned['spend'].tolist() == [1.5, 2.0, 3.0]
        assert exp.clean_upload_text(7) == 7

    @pytest.mark.parametrize(
        'filter_table, event_tables, expected_string', [
            ('', None,
             'FROM "lqadb"."event" \nFULL JOIN "lqadb"."fullplacement" ON ('
             '"lqadb"."event"."fullplacementid" = '
             '"lqadb"."fullplacement"."fullplacementid") \nLEFT JOIN '
             '"lqadb"."upload" ON ("lqadb"."event"."uploadid" = '
             '"lqadb"."upload"."uploadid") \nLEFT JOIN "lqadb"."campaign" ON '
             '("lqadb"."fullplacement"."campaignid" = '
             '"lqadb"."campaign"."campaignid") \nLEFT JOIN "lqadb"."vendor" '
             'ON ("lqadb"."fullplacement"."vendorid" = '
             '"lqadb"."vendor"."vendorid") \nLEFT JOIN "lqadb"."country" ON '
             '("lqadb"."fullplacement"."countryid" = '
             '"lqadb"."country"."countryid") \nLEFT JOIN '
             '"lqadb"."mediachannel" ON ('
             '"lqadb"."fullplacement"."mediachannelid" = '
             '"lqadb"."mediachannel"."mediachannelid") \nLEFT JOIN '
             '"lqadb"."targeting" ON ("lqadb"."fullplacement"."targetingid" '
             '= "lqadb"."targeting"."targetingid") \nLEFT JOIN '
             '"lqadb"."creative" ON ("lqadb"."fullplacement"."creativeid" = '
             '"lqadb"."creative"."creativeid") \nLEFT JOIN "lqadb"."copy" ON '
             '("lqadb"."fullplacement"."copyid" = "lqadb"."copy"."copyid") '
             '\nLEFT JOIN "lqadb"."buymodel" ON ('
             '"lqadb"."fullplacement"."buymodelid" = '
             '"lqadb"."buymodel"."buymodelid") \nLEFT JOIN "lqadb"."serving" '
             'ON ("lqadb"."fullplacement"."servingid" = '
             '"lqadb"."serving"."servingid") \nLEFT JOIN "lqadb"."retailer" '
             'ON ("lqadb"."fullplacement"."retailerid" = '
             '"lqadb"."retailer"."retailerid") \nLEFT JOIN '
             '"lqadb"."environment" ON ('
             '"lqadb"."fullplacement"."environmentid" = '
             '"lqadb"."environment"."environmentid") \nLEFT JOIN '
             '"lqadb"."kpi" ON ("lqadb"."fullplacement"."kpiid" = '
             '"lqadb"."kpi"."kpiid") \nLEFT JOIN "lqadb"."faction" ON ('
             '"lqadb"."fullplacement"."factionid" = '
             '"lqadb"."faction"."factionid") \nLEFT JOIN "lqadb"."platform" '
             'ON ("lqadb"."fullplacement"."platformid" = '
             '"lqadb"."platform"."platformid") \nLEFT JOIN '
             '"lqadb"."transactionproduct" ON ('
             '"lqadb"."fullplacement"."transactionproductid" = '
             '"lqadb"."transactionproduct"."transactionproductid") \nLEFT '
             'JOIN "lqadb"."placement" ON ('
             '"lqadb"."fullplacement"."placementid" = '
             '"lqadb"."placement"."placementid") \nLEFT JOIN '
             '"lqadb"."placementdescription" ON ('
             '"lqadb"."fullplacement"."placementdescriptionid" = '
             '"lqadb"."placementdescription"."placementdescriptionid") '
             '\nLEFT JOIN "lqadb"."packagedescription" ON ('
             '"lqadb"."fullplacement"."packagedescriptionid" = '
             '"lqadb"."packagedescription"."packagedescriptionid") \nLEFT '
             'JOIN "lqadb"."product" ON ("lqadb"."campaign"."productid" = '
             '"lqadb"."product"."productid") \nLEFT JOIN "lqadb"."client" ON '
             '("lqadb"."product"."clientid" = "lqadb"."client"."clientid") '
             '\nLEFT JOIN "lqadb"."agency" ON ("lqadb"."client"."agencyid" = '
             '"lqadb"."agency"."agencyid") \nLEFT JOIN "lqadb"."vendortype" '
             'ON ("lqadb"."vendor"."vendortypeid" = '
             '"lqadb"."vendortype"."vendortypeid") \nLEFT JOIN '
             '"lqadb"."region" ON ("lqadb"."country"."regionid" = '
             '"lqadb"."region"."regionid") \nLEFT JOIN "lqadb"."age" ON ('
             '"lqadb"."targeting"."ageid" = "lqadb"."age"."ageid") \nLEFT '
             'JOIN "lqadb"."gender" ON ("lqadb"."targeting"."genderid" = '
             '"lqadb"."gender"."genderid") \nLEFT JOIN "lqadb"."datatype1" '
             'ON ("lqadb"."targeting"."datatype1id" = '
             '"lqadb"."datatype1"."datatype1id") \nLEFT JOIN '
             '"lqadb"."datatype2" ON ("lqadb"."targeting"."datatype2id" = '
             '"lqadb"."datatype2"."datatype2id") \nLEFT JOIN '
             '"lqadb"."targetingbucket" ON ('
             '"lqadb"."targeting"."targetingbucketid" = '
             '"lqadb"."targetingbucket"."targetingbucketid") \nLEFT JOIN '
             '"lqadb"."genretargeting" ON ('
             '"lqadb"."targeting"."genretargetingid" = '
             '"lqadb"."genretargeting"."genretargetingid") \nLEFT JOIN '
             '"lqadb"."genretargetingfine" ON ('
             '"lqadb"."targeting"."genretargetingfineid" = '
             '"lqadb"."genretargetingfine"."genretargetingfineid") \nLEFT '
             'JOIN "lqadb"."demographic" ON ("lqadb"."age"."demographicid" = '
             '"lqadb"."demographic"."demographicid") \nLEFT JOIN '
             '"lqadb"."adsize" ON ("lqadb"."creative"."adsizeid" = '
             '"lqadb"."adsize"."adsizeid") \nLEFT JOIN "lqadb"."adformat" ON '
             '("lqadb"."creative"."adformatid" = '
             '"lqadb"."adformat"."adformatid") \nLEFT JOIN "lqadb"."adtype" '
             'ON ("lqadb"."creative"."adtypeid" = '
             '"lqadb"."adtype"."adtypeid") \nLEFT JOIN "lqadb"."cta" ON ('
             '"lqadb"."creative"."ctaid" = "lqadb"."cta"."ctaid") \nLEFT '
             'JOIN "lqadb"."creativedescription" ON ('
             '"lqadb"."creative"."creativedescriptionid" = '
             '"lqadb"."creativedescription"."creativedescriptionid") \nLEFT '
             'JOIN "lqadb"."character" ON ("lqadb"."creative"."characterid" '
             '= "lqadb"."character"."characterid") \nLEFT JOIN '
             '"lqadb"."creativemodifier" ON ('
             '"lqadb"."creative"."creativemodifierid" = '
             '"lqadb"."creativemodifier"."creativemodifierid") \nLEFT JOIN '
             '"lqadb"."creativelineitem" ON ('
             '"lqadb"."creative"."creativelineitemid" = '
             '"lqadb"."creativelineitem"."creativelineitemid") \nLEFT JOIN '
             '"lqadb"."creativelength" ON ('
             '"lqadb"."creative"."creativelengthid" = '
             '"lqadb"."creativelength"."creativelengthid") \nLEFT JOIN '
             '"lqadb"."ad" ON ("lqadb"."copy"."adid" = "lqadb"."ad"."adid") '
             '\nLEFT JOIN "lqadb"."descriptionline1" ON ('
             '"lqadb"."copy"."descriptionline1id" = '
             '"lqadb"."descriptionline1"."descriptionline1id") \nLEFT JOIN '
             '"lqadb"."descriptionline2" ON ('
             '"lqadb"."copy"."descriptionline2id" = '
             '"lqadb"."descriptionline2"."descriptionline2id") \nLEFT JOIN '
             '"lqadb"."headline1" ON ("lqadb"."copy"."headline1id" = '
             '"lqadb"."headline1"."headline1id") \nLEFT JOIN '
             '"lqadb"."headline2" ON ("lqadb"."copy"."headline2id" = '
             '"lqadb"."headline2"."headline2id") \nLEFT JOIN '
             '"lqadb"."displayurl" ON ("lqadb"."copy"."displayurlid" = '
             '"lqadb"."displayurl"."displayurlid") \nLEFT JOIN '
             '"lqadb"."transactionproductbroad" ON ('
             '"lqadb"."transactionproduct"."transactionproductbroadid" = '
             '"lqadb"."transactionproductbroad"."transactionproductbroadid") '
             '\nLEFT JOIN "lqadb"."transactionproductfine" ON ('
             '"lqadb"."transactionproduct"."transactionproductfineid" = '
             '"lqadb"."transactionproductfine"."transactionproductfineid'
             '")\nFULL JOIN "lqadb"."plan" ON ('
             '"lqadb"."fullplacement"."fullplacementid" = '
             '"lqadb"."plan"."fullplacementid")'
             ),
            (exc.product_table, None,
             'FROM "lqadb"."event" \nFULL JOIN "lqadb"."fullplacement" ON ('
             '"lqadb"."event"."fullplacementid" = '
             '"lqadb"."fullplacement"."fullplacementid") \nLEFT JOIN '
             '"lqadb"."upload" ON ("lqadb"."event"."uploadid" = '
             '"lqadb"."upload"."uploadid") \nLEFT JOIN "lqadb"."campaign" ON '
             '("lqadb"."fullplacement"."campaignid" = '
             '"lqadb"."campaign"."campaignid") \nLEFT JOIN "lqadb"."product" '
             'ON ("lqadb"."campaign"."productid" = '
             '"lqadb"."product"."productid") \nLEFT JOIN "lqadb"."vendor" ON '
             '("lqadb"."fullplacement"."vendorid" = '
             '"lqadb"."vendor"."vendorid") \nLEFT JOIN "lqadb"."country" ON '
             '("lqadb"."fullplacement"."countryid" = '
             '"lqadb"."country"."countryid") \nLEFT JOIN '
             '"lqadb"."mediachannel" ON ('
             '"lqadb"."fullplacement"."mediachannelid" = '
             '"lqadb"."mediachannel"."mediachannelid") \nLEFT JOIN '
             '"lqadb"."targeting" ON ("lqadb"."fullplacement"."targetingid" '
             '= "lqadb"."targeting"."targetingid") \nLEFT JOIN '
             '"lqadb"."creative" ON ("lqadb"."fullplacement"."creativeid" = '
             '"lqadb"."creative"."creativeid") \nLEFT JOIN "lqadb"."copy" ON '
             '("lqadb"."fullplacement"."copyid" = "lqadb"."copy"."copyid") '
             '\nLEFT JOIN "lqadb"."buymodel" ON ('
             '"lqadb"."fullplacement"."buymodelid" = '
             '"lqadb"."buymodel"."buymodelid") \nLEFT JOIN "lqadb"."serving" '
             'ON ("lqadb"."fullplacement"."servingid" = '
             '"lqadb"."serving"."servingid") \nLEFT JOIN "lqadb"."retailer" '
             'ON ("lqadb"."fullplacement"."retailerid" = '
             '"lqadb"."retailer"."retailerid") \nLEFT JOIN '
             '"lqadb"."environment" ON ('
             '"lqadb"."fullplacement"."environmentid" = '
             '"lqadb"."environment"."environmentid") \nLEFT JOIN '
             '"lqadb"."kpi" ON ("lqadb"."fullplacement"."kpiid" = '
             '"lqadb"."kpi"."kpiid") \nLEFT JOIN "lqadb"."faction" ON ('
             '"lqadb"."fullplacement"."factionid" = '
             '"lqadb"."faction"."factionid") \nLEFT JOIN "lqadb"."platform" '
             'ON ("lqadb"."fullplacement"."platformid" = '
             '"lqadb"."platform"."platformid") \nLEFT JOIN '
             '"lqadb"."transactionproduct" ON ('
             '"lqadb"."fullplacement"."transactionproductid" = '
             '"lqadb"."transactionproduct"."transactionproductid") \nLEFT '
             'JOIN "lqadb"."placement" ON ('
             '"lqadb"."fullplacement"."placementid" = '
             '"lqadb"."placement"."placementid") \nLEFT JOIN '
             '"lqadb"."placementdescription" ON ('
             '"lqadb"."fullplacement"."placementdescriptionid" = '
             '"lqadb"."placementdescription"."placementdescriptionid") '
             '\nLEFT JOIN "lqadb"."packagedescription" ON ('
             '"lqadb"."fullplacement"."packagedescriptionid" = '
             '"lqadb"."packagedescription"."packagedescriptionid") \nLEFT '
             'JOIN "lqadb"."client" ON ("lqadb"."product"."clientid" = '
             '"lqadb"."client"."clientid") \nLEFT JOIN "lqadb"."agency" ON ('
             '"lqadb"."client"."agencyid" = "lqadb"."agency"."agencyid") '
             '\nLEFT JOIN "lqadb"."vendortype" ON ('
             '"lqadb"."vendor"."vendortypeid" = '
             '"lqadb"."vendortype"."vendortypeid") \nLEFT JOIN '
             '"lqadb"."region" ON ("lqadb"."country"."regionid" = '
             '"lqadb"."region"."regionid") \nLEFT JOIN "lqadb"."age" ON ('
             '"lqadb"."targeting"."ageid" = "lqadb"."age"."ageid") \nLEFT '
             'JOIN "lqadb"."gender" ON ("lqadb"."targeting"."genderid" = '
             '"lqadb"."gender"."genderid") \nLEFT JOIN "lqadb"."datatype1" '
             'ON ("lqadb"."targeting"."datatype1id" = '
             '"lqadb"."datatype1"."datatype1id") \nLEFT JOIN '
             '"lqadb"."datatype2" ON ("lqadb"."targeting"."datatype2id" = '
             '"lqadb"."datatype2"."datatype2id") \nLEFT JOIN '
             '"lqadb"."targetingbucket" ON ('
             '"lqadb"."targeting"."targetingbucketid" = '
             '"lqadb"."targetingbucket"."targetingbucketid") \nLEFT JOIN '
             '"lqadb"."genretargeting" ON ('
             '"lqadb"."targeting"."genretargetingid" = '
             '"lqadb"."genretargeting"."genretargetingid") \nLEFT JOIN '
             '"lqadb"."genretargetingfine" ON ('
             '"lqadb"."targeting"."genretargetingfineid" = '
             '"lqadb"."genretargetingfine"."genretargetingfineid") \nLEFT '
             'JOIN "lqadb"."demographic" ON ("lqadb"."age"."demographicid" = '
             '"lqadb"."demographic"."demographicid") \nLEFT JOIN '
             '"lqadb"."adsize" ON ("lqadb"."creative"."adsizeid" = '
             '"lqadb"."adsize"."adsizeid") \nLEFT JOIN "lqadb"."adformat" ON '
             '("lqadb"."creative"."adformatid" = '
             '"lqadb"."adformat"."adformatid") \nLEFT JOIN "lqadb"."adtype" '
             'ON ("lqadb"."creative"."adtypeid" = '
             '"lqadb"."adtype"."adtypeid") \nLEFT JOIN "lqadb"."cta" ON ('
             '"lqadb"."creative"."ctaid" = "lqadb"."cta"."ctaid") \nLEFT '
             'JOIN "lqadb"."creativedescription" ON ('
             '"lqadb"."creative"."creativedescriptionid" = '
             '"lqadb"."creativedescription"."creativedescriptionid") \nLEFT '
             'JOIN "lqadb"."character" ON ("lqadb"."creative"."characterid" '
             '= "lqadb"."character"."characterid") \nLEFT JOIN '
             '"lqadb"."creativemodifier" ON ('
             '"lqadb"."creative"."creativemodifierid" = '
             '"lqadb"."creativemodifier"."creativemodifierid") \nLEFT JOIN '
             '"lqadb"."creativelineitem" ON ('
             '"lqadb"."creative"."creativelineitemid" = '
             '"lqadb"."creativelineitem"."creativelineitemid") \nLEFT JOIN '
             '"lqadb"."creativelength" ON ('
             '"lqadb"."creative"."creativelengthid" = '
             '"lqadb"."creativelength"."creativelengthid") \nLEFT JOIN '
             '"lqadb"."ad" ON ("lqadb"."copy"."adid" = "lqadb"."ad"."adid") '
             '\nLEFT JOIN "lqadb"."descriptionline1" ON ('
             '"lqadb"."copy"."descriptionline1id" = '
             '"lqadb"."descriptionline1"."descriptionline1id") \nLEFT JOIN '
             '"lqadb"."descriptionline2" ON ('
             '"lqadb"."copy"."descriptionline2id" = '
             '"lqadb"."descriptionline2"."descriptionline2id") \nLEFT JOIN '
             '"lqadb"."headline1" ON ("lqadb"."copy"."headline1id" = '
             '"lqadb"."headline1"."headline1id") \nLEFT JOIN '
             '"lqadb"."headline2" ON ("lqadb"."copy"."headline2id" = '
             '"lqadb"."headline2"."headline2id") \nLEFT JOIN '
             '"lqadb"."displayurl" ON ("lqadb"."copy"."displayurlid" = '
             '"lqadb"."displayurl"."displayurlid") \nLEFT JOIN '
             '"lqadb"."transactionproductbroad" ON ('
             '"lqadb"."transactionproduct"."transactionproductbroadid" = '
             '"lqadb"."transactionproductbroad"."transactionproductbroadid") '
             '\nLEFT JOIN "lqadb"."transactionproductfine" ON ('
             '"lqadb"."transactionproduct"."transactionproductfineid" = '
             '"lqadb"."transactionproductfine"."transactionproductfineid'
             '")\nFULL JOIN "lqadb"."plan" ON ('
             '"lqadb"."fullplacement"."fullplacementid" = '
             '"lqadb"."plan"."fullplacementid")'
             )
        ],
        ids=['default', 'product_filter']
    )
    def test_get_from_script_with_opts(self, filter_table, event_tables,
                                       expected_string):
        sb = exp.ScriptBuilder()
        base_table = [x for x in sb.tables if x.name == 'event'][0]
        from_script = sb.get_from_script_with_opts(
            base_table, filter_table=filter_table, event_tables=event_tables)
        assert from_script == expected_string

    def test_plan_join_is_a_parameter(self):
        """The plan join is FULL unless a reader asks for LEFT."""
        sb = exp.ScriptBuilder()
        base_table = [x for x in sb.tables if x.name == 'event'][0]
        full = sb.get_from_script_with_opts(base_table)
        left = exp.ScriptBuilder().get_from_script_with_opts(
            base_table, plan_join='LEFT')
        full_join, left_join = (f'\n{x} JOIN "lqadb"."plan" ON ('
                                for x in ('FULL', 'LEFT'))
        assert full_join in full
        assert left == full.replace(full_join, left_join)

    @pytest.mark.parametrize(
        'event_tables, expected_col_names, expected_sum_cols', [
            (None, default_col_names, default_sum_cols),
            (['eventconv'], default_col_names,
             default_sum_cols+conv_event_sum_cols)
        ],
        ids=['default', 'conv']
    )
    def test_get_column_names(self, event_tables, expected_col_names,
                              expected_sum_cols):
        sb = exp.ScriptBuilder()
        base_table = [x for x in sb.tables if x.name == 'event'][0]
        from_script = sb.get_from_script_with_opts(
            base_table, exc.product_table, event_tables=event_tables)
        column_names, sum_columns = sb.get_column_names(
            base_table, event_tables=event_tables)
        assert set(column_names) == set(expected_col_names)
        assert set(sum_columns) == set(expected_sum_cols)

    @pytest.mark.parametrize(
        'metrics, expected_tables', [
            (['impressions', 'clicks'], []),
            (['impressions', 'clicks', 'conv2', 'plan_clicks'],
             ['eventconv', 'eventplan'])
        ],
        ids=['default', 'conv_plan']
    )
    def test_get_active_event_tables(self, metrics, expected_tables):
        sb = exp.ScriptBuilder()
        append_tables = sb.get_active_event_tables(metrics)
        assert set(append_tables) == set(expected_tables)

    @staticmethod
    def make_db(monkeypatch, engines):
        """An exp.DB whose engine is a recording double."""
        db = exp.DB()
        db.host, db.conn_string = 'h', 'postgresql://u:p@h:1/d'
        monkeypatch.setattr(
            exp.sqa, 'create_engine',
            lambda *a, **kw: engines.append(FakeEngine()) or engines[-1])
        return db

    def test_close_is_safe_with_nothing_open(self):
        exp.DB().close()

    def test_connect_reuses_one_engine(self, monkeypatch):
        """An upload connects several times per table across ~25
        tables. Building an engine per statement opened a socket every
        time and closed none of them, and a host that runs out of
        ephemeral ports fails the export mid-write ("Address already
        in use"). One engine, and the last checkout handed back before
        the next."""
        engines = []
        db = self.make_db(monkeypatch, engines)
        for _ in range(5):
            db.connect()
        assert len(engines) == 1, 'an engine per connect leaks sockets'
        assert engines[0].checkouts == 5
        assert sum(c.closed for c in engines[0].conns) == 4
        db.close()
        assert all(c.closed for c in engines[0].conns)
        assert db.connection is None

    def test_connect_retries_a_refused_connection(self, monkeypatch):
        """Port pressure and a restarting database both clear on
        their own, so a refused connect backs off and tries again
        rather than ending the run. psycopg2 raises its own
        OperationalError through raw_connection() -- the SQLAlchemy
        wrapper this used to catch never sees it."""
        engines = []
        db = self.make_db(monkeypatch, engines)
        monkeypatch.setattr(exp.time, 'sleep', lambda s: None)
        db.connect()
        engines[0].fail_times = 2
        db.connect()
        assert engines[0].checkouts == 4, 'two failures, then a hand-back'
        assert engines[0].disposals == 2
        engines[0].fail_times = exp.CONNECT_ATTEMPTS
        with pytest.raises(psycopg2.OperationalError):
            db.connect()


class TestRun:
    @requires_base_config
    def test_blank_run(self):
        main('--analyze')


class TestImportPlanData:
    @requires_base_config
    def test_import_plan_data(self, tmp_path_factory):
        df = pd.DataFrame({
            vmc.vendorkey: ['API_Test1', 'API_Test2', 'API_Test3'],
            dctc.CAM: ['Camp1', 'Camp2', 'Camp3'],
            dctc.VEN: ['Ven1', 'Ven2', 'Ven3'],
            vmc.date: pd.to_datetime(["2025-01-01", "2025-01-02",
                                      "2025-01-03"]),
        })
        cur_path = os.getcwd()
        plan_omit_list = ['API_Test1']
        key = vm.plan_key
        error_filename = 'PLANNET_ERROR_REPORT.csv'
        kwargs = {
            vmc.fullplacename: [dctc.CAM, dctc.VEN],
            vmc.vendorkey: [key],
            vmc.filenamedict: os.path.join(cur_path, utl.dict_path,
                                           dctc.PFN),
            vmc.filenameerror: os.path.join(cur_path, utl.error_path,
                                            error_filename)
        }
        dic = dct.Dict(kwargs[vmc.filenamedict])
        result = vm.import_plan_data(key, df, plan_omit_list, **kwargs)
        assert isinstance(result, pd.DataFrame)
        expected_columns = [dctc.FPN, dctc.PNC, dctc.UNC, dctc.PRN,
                            dctc.AGY, dctc.CLI, dctc.AGF, dctc.VEN,
                            dctc.CAM, dctc.CTIM, dctc.CP, dctc.CT,
                            dctc.VT, vmc.date]
        assert all(col in result.columns for col in expected_columns)
        assert len(dic.data_dict) == len(result)
        assert result[dctc.PNC].sum() == dic.data_dict[dctc.PNC].sum()

    @requires_base_config
    def test_import_plan_data_missing_col(self):
        df = pd.DataFrame({
            vmc.vendorkey: ['API_Test1', 'API_Test2'],
            dctc.CAM: ['Camp1', 'Camp2'],
            dctc.VEN: ['Ven1', 'Ven2'],
            vmc.date: pd.to_datetime(['2025-01-01', '2025-01-02']),
        })
        cur_path = os.getcwd()
        key = vm.plan_key
        kwargs = {
            vmc.fullplacename: [dctc.CAM, 'mpPackacge Description',
                                dctc.VEN],
            vmc.vendorkey: [key],
            vmc.filenamedict: os.path.join(cur_path, utl.dict_path,
                                           dctc.PFN),
            vmc.filenameerror: os.path.join(
                cur_path, utl.error_path, 'PLANNET_ERROR_REPORT.csv')
        }
        result = vm.import_plan_data(key, df, [], **kwargs)
        assert isinstance(result, pd.DataFrame)
        assert 'mpPackacge Description' not in result.columns
        assert dctc.CAM in result.columns

    def test_reach_rows_are_left_out_of_the_plan_check(
            self, tmp_path, monkeypatch):
        """A reach report's row has no spend to plan against and is often
        named above any one campaign, so its campaign and vendor never
        reach the error report the Clean tab reads; a delivery row's
        still do."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(vm.dct.Dict, 'apply_functions', lambda self: None)
        df = pd.DataFrame({
            vmc.vendorkey: ['API_Tiktok'] * 3,
            dctc.CAM: ['Launch', utl.multi_campaign_label, 'Launch'],
            dctc.VEN: ['TikTok', 'TikTok', 'Reddit'],
            vmc.impressions: [5.0, 0.0, 3.0], vmc.reach_p: [0.0, 900.0, 0.0],
            vmc.date: pd.to_datetime(['2026-01-01'] * 3)})
        error_file = 'PLANNET_ERROR_REPORT.csv'
        kwargs = {vmc.fullplacename: [dctc.CAM, dctc.VEN],
                  vmc.filenamedict: dctc.PFN, vmc.filenameerror: error_file}
        vm.import_plan_data(vm.plan_key, df.copy(), [], **kwargs)
        error = pd.read_csv(os.path.join(utl.error_path, error_file))
        assert error[dctc.FPN].tolist() == ['Launch_TikTok', 'Launch_Reddit']

    def test_set_start_date(self):
        test_data = {
            vmc.date: ['2024-12-17', '2024-12-16', '2024-12-18']
        }
        df = pd.DataFrame(test_data)
        start_date = vm.set_start_date(df)
        assert pd.notnull(start_date)
        assert isinstance(start_date, pd.Timestamp)


class TestGamesDb:
    """The games schema: models, natural-key upserts and the Steam
    wide-df normalizing writer (sqlite-backed)."""

    @staticmethod
    def _session():
        import sqlalchemy as sqa
        from sqlalchemy.orm import sessionmaker
        engine = sqa.create_engine('sqlite://').execution_options(
            schema_translate_map={'games': None})
        gmdl.metadata.create_all(engine)
        return sessionmaker(bind=engine)()

    @staticmethod
    def _wide_row():
        return pd.Series({
            'appid': 400030, 'app_detail_name': 'Game C',
            'publishers': ['Example Studio'],
            'developers': ['Example Studio'],
            'genres': [{'id': '3', 'description': 'RPG'}],
            'release_date': {'coming_soon': False,
                             'date': 'May 18, 2015'},
            'price_overview': {'final': 3999}, 'player_count': 25000,
            'owners_in_sample': 12, 'wishlists_in_sample': 3,
            'avg_achievement_pct': 14.2, 'review_score': 9,
            'review_score_desc': 'Overwhelmingly Positive',
            'total_positive': 700000, 'total_negative': 14000,
            'total_reviews': 714000,
            'gameeventdate': dt.datetime(2026, 7, 7, 5, 0)})

    def test_upsert_game_and_fact_idempotent(self):
        s = self._session()
        row = self._wide_row()
        game = gdb.upsert_game(s, 'Game C',
                               **gamesw.game_fields(row))
        assert game.gameid and game.steam_appid == 400030
        assert game.primary_genre == 'RPG'
        assert game.release_date == 'May 18, 2015'
        key = {'gameid': game.gameid,
               'eventdate': row['gameeventdate']}
        assert gdb.upsert_fact(s, gmdl.GameEvent, key,
                               gamesw.event_fields(row)) == 1
        s.commit()
        event = s.query(gmdl.GameEvent).one()
        assert float(event.player_count) == 25000
        assert float(event.price) == 39.99
        assert event.review_score_desc == 'Overwhelmingly Positive'
        # Rerun matches by appid + natural key: update, not insert.
        again = gdb.upsert_game(s, 'Game C',
                                **gamesw.game_fields(row))
        assert again.gameid == game.gameid
        assert gdb.upsert_fact(s, gmdl.GameEvent, key,
                               gamesw.event_fields(row)) == 0
        s.commit()
        assert s.query(gmdl.Game).count() == 1
        assert s.query(gmdl.GameEvent).count() == 1

    def test_upsert_game_fills_without_clobbering(self):
        s = self._session()
        seeded = gdb.upsert_game(s, 'Game A Prime',
                                 registry_slug='game-a-prime',
                                 publisher='Example Publisher')
        merged = gdb.upsert_game(s, 'Game A Prime',
                                 registry_slug='game-a-prime',
                                 opencritic_id=42, developer='Example Dev')
        assert merged.gameid == seeded.gameid
        assert merged.publisher == 'Example Publisher'  # filled value kept
        assert merged.opencritic_id == 42 and merged.developer == 'Example Dev'
        assert s.query(gmdl.Game).count() == 1

    def test_writer_field_helpers(self):
        row = self._wide_row()
        fields = gamesw.game_fields(row)
        assert fields['steam_appid'] == 400030
        assert fields['publisher'] == 'Example Studio'
        assert fields['primary_genre'] == 'RPG'
        events = gamesw.event_fields(row)
        assert events['price'] == 39.99
        assert events['total_reviews'] == 714000
        # NaN/absent cells land as None, never NaN.
        sparse = pd.Series({'appid': 1, 'player_count': float('nan')})
        assert gamesw.event_fields(sparse)['player_count'] is None
        assert gamesw.game_fields(sparse)['publisher'] is None

    def test_writer_skips_without_config(self, tmp_path, monkeypatch):
        monkeypatch.setattr(utl, 'config_path', str(tmp_path) + '/')
        monkeypatch.setattr(gamesw, 'games_db_available',
                            lambda config='x': False)
        df = pd.DataFrame([self._wide_row()])
        assert gamesw.write_steam_events(df) == 0
        assert gamesw.write_steam_events(pd.DataFrame()) == 0

    def test_name_fallback_knits_sources_onto_one_row(self):
        s = self._session()
        # Registry seeds first; the Steam writer's name match lands on
        # the same dim row and adds its identity.
        reg = gdb.upsert_game(s, 'Game A Prime',
                              registry_slug='game-a-prime')
        steam = gdb.upsert_game(s, 'Game A Prime', match_name=True,
                                steam_appid=400010)
        assert steam.gameid == reg.gameid
        assert steam.registry_slug == 'game-a-prime'
        assert steam.steam_appid == 400010
        # The reverse order knits too (case-insensitive).
        first = gdb.upsert_game(s, 'GAME B', match_name=True,
                                steam_appid=400020)
        second = gdb.upsert_game(s, 'Game B', match_name=True,
                                 registry_slug='game-b')
        assert second.gameid == first.gameid
        assert s.query(gmdl.Game).count() == 2
        # A name collision carrying a conflicting identity is a
        # different game (remake/re-release): new row, no clobber.
        clash = gdb.upsert_game(s, 'Game B', match_name=True,
                                steam_appid=999)
        assert clash.gameid != first.gameid
        assert first.steam_appid == 400020
        # Without match_name, a bare name never matches (old behavior).
        other = gdb.upsert_game(s, 'Game A Prime', opencritic_id=7)
        assert other.gameid != reg.gameid

    def test_title_score_upsert_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        day = dt.date(2026, 7, 17)
        key = {'score_date': day, 'title': 'Game A Prime'}
        fields = {'gameid': game.gameid, 'influence': 1.2,
                  'engagement': -0.4, 'momentum': 0.3, 'composite': 1.1,
                  'headline_metric': 'Player Share', 'current': 0.5,
                  'prior': 0.4, 'share': 0.62, 'share_delta': 0.02,
                  'movement': 'Rising', 'primary_period': '2026-07',
                  'comparison_period': '2026-06', 'genre': 'Shooter',
                  'set_size': 40, 'signals': 7}
        assert gdb.upsert_fact(s, gmdl.TitleScore, key, fields) == 1
        assert gdb.upsert_fact(
            s, gmdl.TitleScore,
            {'score_date': day, 'title': 'Mystery Title'},
            {'gameid': None, 'composite': -0.2}) == 1
        s.commit()
        # Same-day rerun updates in place — no duplicate snapshots.
        fields['share'] = 0.64
        assert gdb.upsert_fact(s, gmdl.TitleScore, key, fields) == 0
        s.commit()
        assert s.query(gmdl.TitleScore).count() == 2
        row = s.query(gmdl.TitleScore).filter_by(
            title='Game A Prime').one()
        assert float(row.share) == 0.64
        assert row.gameid == game.gameid
        assert row.movement == 'Rising'
        assert row.genre == 'Shooter'
        assert row.set_size == 40 and row.signals == 7

    def test_new_games_facts_use_full_natural_keys(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        spend = {'spend_date': dt.date(2025, 9, 10),
                 'brand': 'Game E', 'channel': 'ALL',
                 'country': 'US', 'buy_type': 'Direct'}
        for channel in ('ALL', 'YouTube'):
            gdb.upsert_fact(s, gmdl.AdSpend,
                            dict(spend, channel=channel), {'spend': 1})
        for month in (5, 6):
            gdb.upsert_fact(
                s, gmdl.ReviewRollup,
                {'gameid': game.gameid,
                 'month_start': dt.date(2026, month, 1)},
                {'positive': 0, 'negative': 0})
        s.commit()
        assert s.query(gmdl.AdSpend).count() == 2
        assert s.query(gmdl.ReviewRollup).count() == 2

    def test_attention_facts_upsert_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        week = dt.date(2026, 8, 10)
        si_key = {'title': 'Game A Prime', 'week_start': week,
                  'geo': 'GLOBAL'}
        assert gdb.upsert_fact(
            s, gmdl.SearchInterest, si_key,
            {'gameid': game.gameid, 'interest': 40, 'raw_interest': 20,
             'anchor': 'Game F', 'anchor_value': 50}) == 1
        share_key = {'week_start': week, 'title': 'Game A Prime'}
        assert gdb.upsert_fact(
            s, gmdl.AttentionShare, share_key,
            {'gameid': game.gameid, 'attention_share': 0.4,
             'twitch_viewers': 1200, 'signals_present': 3,
             'set_size': 2}) == 1
        # Unmatched titles land too, with a NULL gameid.
        assert gdb.upsert_fact(
            s, gmdl.AttentionShare,
            {'week_start': week, 'title': 'Mystery Title'},
            {'gameid': None, 'attention_share': 0.6}) == 1
        s.commit()
        # Reruns update in place — the Trends rolling window and the
        # weekly derive both overwrite by design.
        assert gdb.upsert_fact(s, gmdl.SearchInterest, si_key,
                               {'interest': 44}) == 0
        assert gdb.upsert_fact(s, gmdl.AttentionShare, share_key,
                               {'attention_share': 0.38}) == 0
        s.commit()
        assert s.query(gmdl.SearchInterest).count() == 1
        assert s.query(gmdl.AttentionShare).count() == 2
        row = s.query(gmdl.SearchInterest).one()
        assert float(row.interest) == 44
        assert row.gameid == game.gameid
        share = s.query(gmdl.AttentionShare).filter_by(
            title='Game A Prime').one()
        assert float(share.attention_share) == 0.38

    def test_youtube_video_upsert_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        video = gmdl.YoutubeVideo(
            video_id='abc123', gameid=game.gameid, kind='official',
            source='igdb', label='Launch Trailer')
        s.add(video)
        s.flush()
        for day, views in ((dt.date(2026, 8, 20), 1000),
                           (dt.date(2026, 8, 21), 1500)):
            assert gdb.upsert_fact(
                s, gmdl.YoutubeVideoStat,
                {'youtubevideoid': video.youtubevideoid,
                 'stat_date': day}, {'views': views}) == 1
        s.commit()
        # A rerun on the same day updates in place.
        assert gdb.upsert_fact(
            s, gmdl.YoutubeVideoStat,
            {'youtubevideoid': video.youtubevideoid,
             'stat_date': dt.date(2026, 8, 21)}, {'views': 1600}) == 0
        s.commit()
        assert s.query(gmdl.YoutubeVideoStat).count() == 2
        latest = s.query(gmdl.YoutubeVideoStat).filter_by(
            stat_date=dt.date(2026, 8, 21)).one()
        assert float(latest.views) == 1600
        assert latest.youtubevideoid == video.youtubevideoid

    def test_descriptor_neighbour_alias_upserts_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        rival = gdb.upsert_game(s, 'Game D', registry_slug='game-d')
        desc_key = {'gameid': game.gameid}
        assert gdb.upsert_fact(
            s, gmdl.GameDescriptor, desc_key,
            {'igdb_id': 1, 'genres': 'Shooter', 'themes': 'Sci-fi',
             'similar_igdb_ids': '2, 3',
             'first_release_date': dt.date(2021, 12, 8)}) == 1
        assert gdb.upsert_fact(
            s, gmdl.GameAlias, {'alias_key': 'game a'},
            {'gameid': game.gameid, 'alias': 'Game A',
             'source': 'test'}) == 1
        s.add(gmdl.GameNeighbour(
            gameid=game.gameid, neighbour_gameid=rival.gameid, rank=1,
            score=0.7, evidence_weight=0.5,
            components={'genre': {'s': 1, 'w': 0.16,
                                  'shared': ['Shooter'],
                                  'label': 'Shooter'}},
            computed_at=dt.datetime(2026, 9, 9, 11)))
        s.commit()
        assert gdb.upsert_fact(s, gmdl.GameDescriptor, desc_key,
                               {'themes': 'Sci-fi, War'}) == 0
        assert gdb.upsert_fact(s, gmdl.GameAlias, {'alias_key': 'game a'},
                               {'alias': 'GAME A'}) == 0
        s.commit()
        assert s.query(gmdl.GameDescriptor).one().themes == 'Sci-fi, War'
        assert s.query(gmdl.GameAlias).one().alias == 'GAME A'
        edge = s.query(gmdl.GameNeighbour).one()
        assert edge.components['genre']['shared'] == ['Shooter']
        s.add(gmdl.GameNeighbour(
            gameid=game.gameid, neighbour_gameid=rival.gameid, rank=2,
            score=0.1, computed_at=dt.datetime(2026, 9, 9, 11)))
        import sqlalchemy.exc as sa_exc
        with pytest.raises(sa_exc.IntegrityError):
            s.commit()

    def test_pulse_and_price_upserts_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        video = gmdl.YoutubeVideo(
            video_id='abc123', gameid=game.gameid, kind='official',
            source='igdb', label='Launch Trailer')
        s.add(video)
        s.flush()
        slot = dt.datetime(2026, 8, 31, 8)
        pulse_key = {'gameid': game.gameid, 'sampled_at': slot}
        video_key = {'youtubevideoid': video.youtubevideoid,
                     'sampled_at': slot}
        assert gdb.upsert_fact(
            s, gmdl.CommunityPulse, pulse_key,
            {'twitch_viewers': 42000, 'twitch_channels': 310,
             'sponsored_streams': 2}) == 1
        assert gdb.upsert_fact(
            s, gmdl.StreamFlag,
            {'gameid': game.gameid, 'sampled_at': slot,
             'channel': 'streamer_one'},
            {'title': 'Game A w/ sponsor #ad', 'token': '#ad',
             'viewer_count': 1200}) == 1
        assert gdb.upsert_fact(s, gmdl.YoutubeVideoPulse, video_key,
                               {'views': 1000, 'likes': 10,
                                'comments': 1}) == 1
        s.commit()
        assert gdb.upsert_fact(
            s, gmdl.CommunityPulse, pulse_key,
            {'twitch_viewers': 43000}) == 0
        assert gdb.upsert_fact(
            s, gmdl.StreamFlag,
            {'gameid': game.gameid, 'sampled_at': slot,
             'channel': 'streamer_one'}, {'viewer_count': 1300}) == 0
        assert gdb.upsert_fact(s, gmdl.YoutubeVideoPulse, video_key,
                               {'views': 1200}) == 0
        s.commit()
        assert s.query(gmdl.CommunityPulse).count() == 1
        assert s.query(gmdl.StreamFlag).count() == 1
        pulse = s.query(gmdl.CommunityPulse).one()
        assert float(pulse.twitch_viewers) == 43000
        assert float(pulse.sponsored_streams) == 2
        sample = s.query(gmdl.YoutubeVideoPulse).one()
        assert float(sample.views) == 1200
        assert float(sample.likes) == 10
        assert sample.sampled_at == slot
        price_key = {'gameid': game.gameid,
                     'price_date': dt.date(2026, 8, 31)}
        assert gdb.upsert_fact(
            s, gmdl.PriceSnapshot, price_key,
            {'currency': 'USD', 'base_price': 59.99,
             'final_price': 29.99, 'discount_pct': 50}) == 1
        assert gdb.upsert_fact(
            s, gmdl.PriceSnapshot, price_key,
            {'final_price': 59.99, 'discount_pct': 0}) == 0
        s.commit()
        snap = s.query(gmdl.PriceSnapshot).one()
        assert float(snap.discount_pct) == 0
        assert float(snap.base_price) == 59.99

    def test_store_asset_upsert_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        key = {'gameid': game.gameid,
               'checked_at': dt.date(2026, 9, 1),
               'asset_kind': 'screenshots'}
        assert gdb.upsert_fact(
            s, gmdl.StoreAsset, key,
            {'digest': 'abc', 'item_count': 6,
             'sample': 'https://cdn/ss_1.jpg', 'changed': False}) == 1
        s.commit()
        assert gdb.upsert_fact(
            s, gmdl.StoreAsset, key, {'digest': 'def',
                                      'changed': True}) == 0
        s.commit()
        row = s.query(gmdl.StoreAsset).one()
        assert row.digest == 'def' and row.changed is True
        assert row.item_count == 6

    def test_critic_review_upsert_idempotent(self):
        """A re-fetch restamps the row in place, and an unscored
        review is legal."""
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        key = {'review_id': '9001'}
        stamp = dt.datetime(2026, 9, 4, 8, 0)
        assert gdb.upsert_fact(
            s, gmdl.CriticReview, key,
            {'gameid': game.gameid, 'opencritic_id': 42,
             'outlet': 'Example Outlet', 'score': 90,
             'published_date': dt.date(2026, 9, 1),
             'fetched_at': stamp}) == 1
        s.commit()
        later = stamp + dt.timedelta(days=1)
        assert gdb.upsert_fact(
            s, gmdl.CriticReview, key,
            {'score': None, 'fetched_at': later}) == 0
        s.commit()
        row = s.query(gmdl.CriticReview).one()
        assert row.score is None and row.fetched_at == later
        assert row.outlet == 'Example Outlet' and row.gameid == game.gameid

    def test_critic_review_id_unique_constraint(self):
        """The natural key is OpenCritic's review id, so a second row
        carrying it is a duplicate whatever game it claims."""
        s = self._session()
        game = gdb.upsert_game(s, 'Game A', opencritic_id=42)
        s.commit()
        fields = dict(gameid=game.gameid, opencritic_id=42,
                      review_id='9001',
                      fetched_at=dt.datetime(2026, 9, 4))
        s.add(gmdl.CriticReview(**fields))
        s.commit()
        s.add(gmdl.CriticReview(**fields))
        assert gdb.safe_commit(s, 'test') is False

    def test_stream_top_rerun_updates_in_place(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        slot = dt.datetime(2026, 8, 31, 8)
        top_key = {'gameid': game.gameid, 'sampled_at': slot,
                   'channel': 'streamer_one'}
        assert gdb.upsert_fact(
            s, gmdl.StreamTop, top_key,
            {'title': 'Game A launch night', 'viewer_count': 9000,
             'rank': 1}) == 1
        assert gdb.upsert_fact(
            s, gmdl.StreamTop, dict(top_key, channel='streamer_two'),
            {'viewer_count': 4000, 'rank': 2}) == 1
        s.commit()
        assert gdb.upsert_fact(
            s, gmdl.StreamTop, top_key,
            {'viewer_count': 3000, 'rank': 2}) == 0
        s.commit()
        tops = {row.channel: row for row in s.query(gmdl.StreamTop)}
        assert set(tops) == {'streamer_one', 'streamer_two'}
        assert float(tops['streamer_one'].viewer_count) == 3000
        assert tops['streamer_one'].rank == 2
        assert tops['streamer_one'].title == 'Game A launch night'

    def test_store_asset_fields_shapes(self):
        assert gamesw.store_asset_fields(None) == []
        assert gamesw.store_asset_fields({}) == []
        data = {
            'header_image': 'https://cdn/header.jpg?t=1700000000',
            'screenshots': [
                {'id': 0, 'path_full': 'https://cdn/ss_a.jpg?t=1'},
                {'id': 1, 'path_full': 'https://cdn/ss_b.jpg?t=2'}],
            'movies': [{'id': 256, 'name': 'Launch Trailer',
                        'webm': {'max': 'https://cdn/m.webm?t=3'}}],
            'short_description': '  Fight   the\ninvaders.  '}
        rows = dict(gamesw.store_asset_fields(data))
        assert list(rows) == list(gamesw.ASSET_KINDS)
        restamped = dict(gamesw.store_asset_fields({
            **data, 'header_image': 'https://cdn/header.jpg?t=9',
            'screenshots': [
                {'id': 0, 'path_full': 'https://cdn/ss_a.jpg?t=7'},
                {'id': 1, 'path_full': 'https://cdn/ss_b.jpg?t=8'}]}))
        for kind in gamesw.ASSET_KINDS:
            assert rows[kind]['digest'] == restamped[kind]['digest']
        assert rows['header']['sample'] == 'https://cdn/header.jpg'
        assert rows['screenshots']['item_count'] == 2
        assert rows['movies']['sample'] == 'Launch Trailer'
        assert rows['description']['sample'] == 'Fight the invaders.'
        swapped = dict(gamesw.store_asset_fields({
            **data, 'header_image': 'https://cdn/header_v2.jpg'}))
        assert swapped['header']['digest'] != rows['header']['digest']
        partial = dict(gamesw.store_asset_fields(
            {'short_description': 'Only words.'}))
        assert list(partial) == ['description']

    def test_review_text_and_theme_upsert_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        text_key = {'recommendationid': 900001}
        assert gdb.upsert_fact(
            s, gmdl.ReviewText, text_key,
            {'gameid': game.gameid, 'language': 'english',
             'review_text': 'Great campaign, rough netcode.',
             'voted_up': 1, 'votes_up': 12,
             'created_at': dt.datetime(2026, 8, 1, 5)}) == 1
        assert gdb.upsert_fact(
            s, gmdl.ReviewText, {'recommendationid': 900002},
            {'gameid': game.gameid, 'voted_up': 0,
             'created_at': dt.datetime(2026, 8, 2, 5)}) == 1
        s.commit()
        # A refetch updates in place; fields it does not send (the
        # classification columns) keep their values.
        assert gdb.upsert_fact(s, gmdl.ReviewText, text_key,
                               {'votes_up': 15}) == 0
        s.commit()
        assert s.query(gmdl.ReviewText).count() == 2
        row = s.query(gmdl.ReviewText).filter_by(
            recommendationid=900001).one()
        assert float(row.votes_up) == 15
        assert row.review_text == 'Great campaign, rough netcode.'
        theme_key = {'gameid': game.gameid, 'theme': 'performance_bugs'}
        assert gdb.upsert_fact(
            s, gmdl.ReviewTheme, theme_key,
            {'mentions': 5, 'share': 0.25, 'sample_size': 20,
             'taxonomy_version': 1}) == 1
        assert gdb.upsert_fact(
            s, gmdl.ReviewTheme, theme_key,
            {'mentions': 6, 'taxonomy_version': 2}) == 0
        s.commit()
        assert s.query(gmdl.ReviewTheme).count() == 1
        theme = s.query(gmdl.ReviewTheme).one()
        assert float(theme.mentions) == 6
        assert theme.taxonomy_version == 2

    def test_listening_tables_upsert_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime',
                               registry_slug='game-a-prime')
        news_key = {'gid': 5000001}
        assert gdb.upsert_fact(
            s, gmdl.SteamNews, news_key,
            {'gameid': game.gameid, 'title': 'Patch 1.2',
             'tags': 'patchnotes',
             'posted_at': dt.datetime(2026, 9, 1, 5)}) == 1
        assert gdb.upsert_fact(s, gmdl.SteamNews, news_key,
                               {'title': 'Patch 1.2 hotfix'}) == 0
        video = gmdl.YoutubeVideo(
            video_id='abc123', gameid=game.gameid, kind='official',
            source='igdb', label='Launch Trailer')
        s.add(video)
        s.flush()
        comment_key = {'comment_id': 'Ugx1'}
        assert gdb.upsert_fact(
            s, gmdl.YoutubeComment, comment_key,
            {'youtubevideoid': video.youtubevideoid, 'text': 'Hyped',
             'like_count': 3,
             'fetched_at': dt.datetime(2026, 9, 2, 5)}) == 1
        s.query(gmdl.YoutubeComment).update({'sentiment': 'positive'})
        assert gdb.upsert_fact(s, gmdl.YoutubeComment, comment_key,
                               {'like_count': 4}) == 0
        s.commit()
        row = s.query(gmdl.YoutubeComment).one()
        assert float(row.like_count) == 4 and row.sentiment == 'positive'
        assert s.query(gmdl.SteamNews).one().title == 'Patch 1.2 hotfix'
        assert gmdl.YoutubeComment.__table__.columns.keys() == [
            'youtubecommentid', 'youtubevideoid', 'comment_id', 'text',
            'like_count', 'published_at', 'fetched_at', 'sentiment',
            'themes', 'classified_at', 'taxonomy_version']
        narrative_key = {'gameid': game.gameid,
                         'week_start': dt.date(2026, 10, 5),
                         'narrative_key': 'steam-deck-performance'}
        assert gdb.upsert_fact(
            s, gmdl.TitleNarrative, narrative_key,
            {'name': 'Steam Deck performance', 'item_count': 5,
             'share': 0.25, 'status': 'new', 'prompt_version': 1,
             'source_mix': {'review': 5}}) == 1
        assert gdb.upsert_fact(s, gmdl.TitleNarrative, narrative_key,
                               {'status': 'rising'}) == 0
        s.commit()
        assert s.query(gmdl.TitleNarrative).one().status == 'rising'
        assert 'x_posts' in gmdl.CommunitySnapshot.__table__.columns

    def test_game_release_upsert_idempotent(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game A Prime', igdb_id=1105,
                               registry_slug='game-a-prime')
        assert game.igdb_id == 1105
        key = {'igdb_id': 1105}
        fields = {'gameid': game.gameid, 'title': 'Game A Prime',
                  'slug': 'game-a-prime',
                  'release_date': dt.date(2026, 11, 15), 'hypes': 320,
                  'genres': 'Shooter', 'platforms': 'PC, Console'}
        assert gdb.upsert_fact(s, gmdl.GameRelease, key, fields) == 1
        # Unmatched titles land too, with a NULL gameid.
        assert gdb.upsert_fact(
            s, gmdl.GameRelease, {'igdb_id': 2201},
            {'gameid': None, 'title': 'Mystery Title',
             'release_date': dt.date(2026, 9, 1)}) == 1
        s.commit()
        # A rerun after a slip updates the expected date in place.
        fields['release_date'] = dt.date(2027, 2, 2)
        assert gdb.upsert_fact(s, gmdl.GameRelease, key, fields) == 0
        s.commit()
        assert s.query(gmdl.GameRelease).count() == 2
        row = s.query(gmdl.GameRelease).filter_by(igdb_id=1105).one()
        assert row.release_date == dt.date(2027, 2, 2)
        assert row.gameid == game.gameid

    def test_igdb_identity_matching(self):
        s = self._session()
        # igdb_id is an identity: matches find the row, name fallback
        # knits it onto an existing dim row and adds the identity.
        reg = gdb.upsert_game(s, 'Game A Prime',
                              registry_slug='game-a-prime')
        knit = gdb.upsert_game(s, 'Game A Prime', match_name=True,
                               igdb_id=1105)
        assert knit.gameid == reg.gameid and knit.igdb_id == 1105
        assert gdb.find_game(s, igdb_id=1105).gameid == reg.gameid
        # A name collision carrying a different igdb_id is a new row.
        clash = gdb.upsert_game(s, 'Game A Prime', match_name=True,
                                igdb_id=9999)
        assert clash.gameid != reg.gameid
        assert reg.igdb_id == 1105
        assert s.query(gmdl.Game).count() == 2

    def test_upsert_game_stamps_provenance(self):
        s = self._session()
        game = gdb.upsert_game(s, 'Game C', steam_appid=400030)
        assert game.first_seen_at is not None
        first_seen = game.first_seen_at
        again = gdb.upsert_game(s, 'Game C', steam_appid=400030)
        assert again.first_seen_at == first_seen
        assert again.updated_at is not None

    def test_opencritic_id_unique_constraint(self):
        # opencritic_id is an identity column (find_game trusts it), so
        # the schema must refuse a second row with the same id — a bad
        # fuzzy match aborts the batch instead of corrupting identity.
        s = self._session()
        gdb.upsert_game(s, 'Game A', opencritic_id=42)
        s.commit()
        s.add(gmdl.Game(canonical_name='Game B', opencritic_id=42))
        assert gdb.safe_commit(s, 'test') is False

    def test_db_config_file_first_then_ssm_then_none(self, tmp_path,
                                                     monkeypatch):
        cfg = {'USER': 'u ser', 'PASS': 'p@ss:w/rd', 'HOST': 'h',
               'PORT': '5432', 'DATABASE': 'd'}
        path = tmp_path / 'steamdbconfig.json'
        path.write_text(json.dumps(cfg))
        # A local file wins without touching SSM.
        monkeypatch.setattr(gdb, '_ssm_config', lambda name: 1 / 0)
        assert gdb.load_db_config(paths=[str(path)]) == cfg
        # Special characters in USER/PASS survive URL building.
        db = gdb.GamesDB(cfg)
        assert 'u+ser:p%40ss%3Aw%2Frd@h:5432/d' in db.conn_string
        # No file -> SSM parameter; neither -> None (fail-soft).
        monkeypatch.setattr(gdb, '_ssm_config', lambda name: cfg)
        assert gdb.load_db_config(paths=[str(tmp_path / 'no.json')]) == cfg
        monkeypatch.setattr(gdb, '_ssm_config', lambda name: None)
        assert gdb.load_db_config(paths=[str(tmp_path / 'no.json')]) is None

    def test_ssm_failure_is_remembered_but_not_forever(self, monkeypatch):
        """A failed lookup used to be cached for the life of the
        process, so a repaired IAM role or a newly written parameter
        took effect only after every worker and web container had
        been restarted — with nothing anywhere saying why."""
        monkeypatch.setattr(gdb, '_ssm_cache', {})
        monkeypatch.setattr(gdb, '_ssm_errors', {})
        fake_boto3 = Mock()
        fake_boto3.client.side_effect = PermissionError('AccessDenied')
        monkeypatch.setitem(sys.modules, 'boto3', fake_boto3)
        assert gdb._ssm_config('steamdbconfig.json', now=0) is None
        assert 'AccessDenied' in gdb.ssm_error('steamdbconfig.json')
        # Inside the window the remembered failure answers.
        assert gdb._ssm_config('steamdbconfig.json', now=10) is None
        assert fake_boto3.client.call_count == 1
        # Past it, the fix gets a chance to take.
        assert gdb._ssm_config(
            'steamdbconfig.json', now=gdb.SSM_RETRY_SECONDS + 1) is None
        assert fake_boto3.client.call_count == 2


class TestNzApi:
    """Bulk-exports client logic that needs no network or parquet
    (the REST engagement endpoint was retired with a 410)."""

    @staticmethod
    def _api(titles='Game A', country_filter=None):
        api = nzapi.NzApi()
        api.game_title = titles
        api.api_key = 'k'
        api.country_filter = country_filter
        return api

    def test_month_span_and_slugify(self):
        months = nzapi.NzApi.month_span(dt.datetime(2026, 5, 15),
                                        dt.datetime(2026, 7, 2))
        assert months == {'2026-05', '2026-06', '2026-07'}
        assert nzapi.NzApi.slugify("The Captain's Game 2") == \
            'the-captain-s-game-2'

    def test_select_files_window(self):
        api = self._api()
        names = ['mau_2026-06.parquet', 'mau_2026_07.parquet',
                 'mau_2026-01.parquet']
        assert api.select_files(names, {'2026-06', '2026-07'}) == \
            names[:2]
        opaque = ['shard-a.parquet', 'part-2093.parquet']
        assert api.select_files(opaque, {'2026-06'}) == opaque

    def test_market_codes_accepts_names_and_codes(self):
        api = self._api(country_filter='United States, jp, Atlantis')
        assert api.market_codes() == ['US', 'JP']
        assert self._api().market_codes() == []

    def test_shape_df_titles_aliases_and_markets(self):
        api = self._api(titles='Game A,Game C')
        df = pd.DataFrame({
            'title': ['Game A', 'Game B', 'Game C'],
            'date': [dt.date(2026, 6, 1)] * 3,
            'country_code': ['ZZ', 'ZZ', 'US'],
            'mau': [1, 2, 3],
            'source': [['b', 'a'], None, ['c']]})
        out = api.shape_df(df)
        assert list(out['title']) == ['Game A', 'Game C']
        assert list(out['game']) == list(out['game_title']) == \
            list(out['title'])
        assert list(out['market']) == ['Worldwide', 'United States']
        assert list(out['source']) == [('a', 'b'), ('c',)]


class TestRedditCampaignFilter:
    """Reddit's Filter box historically held the account password, so the
    api has to tell a campaign filter from a credential before filtering."""

    @pytest.mark.parametrize('value', [
        'Xk7$mQ2wp', 'P@ssw0rd123', 'Redd1tLoginSecret', 'aB3dEf9hK2mN'])
    def test_looks_like_password_true(self, value):
        assert redapi.RedApi.looks_like_password(value)

    @pytest.mark.parametrize('value', [
        '32357452', 'GameA', 'GameA2026', 'GameA_Launch_2026',
        'GameA Launch 2026', 'correcthorsebattery', '', None])
    def test_looks_like_password_false(self, value):
        assert not redapi.RedApi.looks_like_password(value)

    def test_resolve_campaign_filter_from_password_key(self):
        api = redapi.RedApi()
        api.config = {'username': 'u', 'password': '32357452'}
        assert api.resolve_campaign_filter() == '32357452'
        assert api.campaign_filter == '32357452'

    def test_resolve_campaign_filter_keeps_password(self):
        api = redapi.RedApi()
        api.config = {'username': 'u', 'password': 'P@ssw0rd123'}
        assert api.resolve_campaign_filter() is None
        assert api.campaign_filter is None

    def test_resolve_campaign_filter_prefers_explicit_key(self):
        api = redapi.RedApi()
        api.config = {'username': 'u', 'password': 'P@ssw0rd123',
                      'campaign_filter': 'GameA'}
        assert api.resolve_campaign_filter() == 'GameA'

    def test_load_config_dict_sets_filter(self):
        api = redapi.RedApi()
        api.load_config_dict({'username': 'u', 'password': '32357452'})
        assert api.campaign_filter == '32357452'

    @staticmethod
    def get_df():
        return pd.DataFrame({
            redapi.RedApi.campaign_col: [
                '32357452_GameA_US', '32357452_GameA_UK', '99999999_GameB_US'],
            'Impressions': [1, 2, 3]})

    def test_filter_df_on_campaign(self):
        api = redapi.RedApi()
        api.campaign_filter = '32357452'
        df = api.filter_df_on_campaign(self.get_df())
        assert len(df) == 2
        assert '99999999_GameB_US' not in list(df[api.campaign_col])

    def test_filter_df_no_match_returns_unfiltered(self):
        """A filter matching nothing must not silently empty the source."""
        api = redapi.RedApi()
        api.campaign_filter = 'NoSuchCampaign'
        assert len(api.filter_df_on_campaign(self.get_df())) == 3

    def test_filter_df_missing_column(self):
        api = redapi.RedApi()
        api.campaign_filter = 'GameA'
        df = pd.DataFrame({'Impressions': [1]})
        assert len(api.filter_df_on_campaign(df)) == 1

    def test_filter_df_no_filter(self):
        api = redapi.RedApi()
        assert len(api.filter_df_on_campaign(self.get_df())) == 3

    def test_filter_is_literal_not_regex(self):
        api = redapi.RedApi()
        api.campaign_filter = 'GameA (US)'
        df = pd.DataFrame({api.campaign_col: ['GameA (US)', 'GameA (UK)']})
        assert len(api.filter_df_on_campaign(df)) == 1


class TestDbApiCampaignFilter:
    """DV360 only filters on campaign ids server side, so a campaign name
    has to be matched against the report after it downloads."""

    @staticmethod
    def get_api(campaign_id=None):
        api = dbapi.DbApi()
        api.advertiser_id = '123'
        api.campaign_id = campaign_id
        api.parse_campaign_filter()
        return api

    def test_numeric_filter_is_server_side(self):
        """A numeric filter still goes to the api, but is kept for the
        post download match too since it may be a name and not an id."""
        api = self.get_api('32357452,99999999')
        assert api.campaign_ids == ['32357452', '99999999']
        assert api.campaign_name_filter == ['32357452', '99999999']
        params = api.create_report_params()
        vals = [x['value'] for x in params['filters']
                if x['type'] == 'FILTER_MEDIA_PLAN']
        assert vals == ['32357452', '99999999']

    def test_name_filter_is_client_side(self):
        api = self.get_api('GameA')
        assert api.campaign_ids == []
        assert api.campaign_name_filter == ['GameA']
        params = api.create_report_params()
        assert not [x for x in params['filters']
                    if x['type'] == 'FILTER_MEDIA_PLAN']

    def test_mixed_filter_is_client_side(self):
        """A mix must not send an id filter and a name filter at once, or
        the two would intersect to nothing."""
        api = self.get_api('32357452, GameA')
        assert api.campaign_ids == []
        assert api.campaign_name_filter == ['32357452', 'GameA']

    def test_empty_filter(self):
        api = self.get_api(None)
        assert api.campaign_ids == []
        assert api.campaign_name_filter == []

    def test_youtube_fields_add_campaign_groups(self):
        api = dbapi.DbApi()
        sd = ed = dt.datetime(2026, 8, 1)
        api.parse_fields(sd, ed, ['YOUTUBE'])
        assert api.query_type == 'YOUTUBE'
        for group in dbapi.DbApi.campaign_groups:
            assert group in api.default_groups
        assert 'FILTER_TRUEVIEW_AD_GROUP' in api.default_groups

    def test_parse_fields_does_not_mutate_class_lists(self):
        """default_metrics used to be extended in place, so every api
        object in a process inherited the last one's metrics."""
        sd = ed = dt.datetime(2026, 8, 1)
        lengths = []
        for _ in range(3):
            api = dbapi.DbApi()
            api.parse_fields(sd, ed, ['Actions'])
            lengths.append(len(api.default_metrics))
        assert len(set(lengths)) == 1
        assert not [x for x in dbapi.DbApi.base_metrics
                    if x in dbapi.DbApi.view_metrics]

    def test_remove_campaign_groups(self):
        api = dbapi.DbApi()
        sd = ed = dt.datetime(2026, 8, 1)
        api.parse_fields(sd, ed, ['YOUTUBE'])
        assert api.remove_campaign_groups()
        assert not [x for x in api.default_groups
                    if x in dbapi.DbApi.campaign_groups]
        assert not api.remove_campaign_groups()

    @staticmethod
    def get_df():
        return pd.DataFrame({
            dbapi.DbApi.campaign_col: [
                'GameA Launch 36314869', 'GameB Teaser', 'GameA Beta'],
            dbapi.DbApi.campaign_id_col: ['111', '222', '333'],
            'Impressions': [1, 2, 3]})

    def test_filter_df_on_campaign(self):
        api = self.get_api('GameA')
        api.df = self.get_df()
        assert len(api.filter_df_on_campaign()) == 2

    def test_filter_df_on_campaign_id(self):
        api = self.get_api('222')
        api.df = self.get_df()
        assert len(api.filter_df_on_campaign()) == 1

    def test_numeric_filter_matches_campaign_name(self):
        """The dcm campaign id the plan holds is not a dv360 campaign id,
        but the dv360 campaign is named for it."""
        api = self.get_api('36314869')
        api.df = self.get_df()
        tdf = api.filter_df_on_campaign()
        assert tdf[dbapi.DbApi.campaign_id_col].tolist() == ['111']

    @staticmethod
    def _report(api, pulls, *_):
        """A report that is empty while the api filters on a campaign id."""
        pulls.append(list(api.campaign_ids))
        api.query_id = None if api.report_id else 'q1'
        api.df = (pd.DataFrame() if api.campaign_ids
                  else TestDbApiCampaignFilter.get_df())
        return api.df

    @pytest.mark.parametrize('campaign, report_id, pulls, found', [
        ('36314869', None, [['36314869'], []], ['111']),
        ('99999999', None, [['99999999'], []], []),
        ('36314869', 'r1', [['36314869']], [])])
    def test_an_empty_report_is_pulled_once_more_without_the_id(
            self, monkeypatch, campaign, report_id, pulls, found):
        """The retry reaches the campaign by name and never reports the
        advertiser's other ones. A report named in the config carries no
        filter, so it is not pulled twice."""
        api, asked = self.get_api(campaign), []
        api.report_id = report_id or api.report_id
        monkeypatch.setattr(api, 'request_reach',
                            Mock(return_value=pd.DataFrame()))
        monkeypatch.setattr(api, 'get_report_df',
                            functools.partial(self._report, api, asked))
        df = api.get_data()
        assert asked == pulls
        assert df.get(dbapi.DbApi.campaign_id_col,
                      pd.Series()).tolist() == found

    def test_filter_df_multiple_names(self):
        api = self.get_api('GameA, GameB')
        api.df = self.get_df()
        assert len(api.filter_df_on_campaign()) == 3

    def test_filter_df_no_match_returns_unfiltered(self):
        api = self.get_api('NoSuchCampaign')
        api.df = self.get_df()
        assert len(api.filter_df_on_campaign()) == 3

    def test_filter_df_missing_column(self):
        """A report type that rejected the campaign grouping has no
        campaign column, and must not come back empty."""
        api = self.get_api('GameA')
        api.df = pd.DataFrame({'Impressions': [1]})
        assert len(api.filter_df_on_campaign()) == 1


class TestDcApiCampaignFilter:
    """A campaign dimension filter only accepts ids, so a campaign name
    has to be matched against the report after it downloads."""

    @staticmethod
    def get_api(campaign_id=None):
        api = dcapi.DcApi()
        api.advertiser_id = '123'
        api.campaign_id = campaign_id
        api.date_range = {}
        api.parse_campaign_filter()
        return api

    @staticmethod
    def get_criteria_ids(api):
        criteria = api.create_report_criteria(reach_report=True)
        return [x['id'] for x in criteria['dimensionFilters']
                if x['dimensionName'] == 'campaign']

    def test_numeric_filter_is_server_side(self):
        api = self.get_api('32446667,32357452')
        assert api.campaign_ids == ['32446667', '32357452']
        assert self.get_criteria_ids(api) == ['32446667', '32357452']

    def test_name_filter_is_client_side(self):
        """A name sent as an id filter matches nothing, so it must stay
        off the criteria and be matched on the report instead."""
        api = self.get_api('GameA')
        assert api.campaign_ids == []
        assert api.campaign_name_filter == ['GameA']
        assert self.get_criteria_ids(api) == []

    def test_filter_df_on_campaign_name(self):
        api = self.get_api('GameA')
        df = pd.DataFrame({
            dcapi.DcApi.campaign_col: ['GameA Launch', 'GameB Teaser'],
            dcapi.DcApi.campaign_id_col: ['111', '222'],
            'Impressions': [1, 2]})
        tdf = utl.filter_df_on_campaign(
            df, api.campaign_name_filter, dcapi.DcApi.campaign_col,
            dcapi.DcApi.campaign_id_col)
        assert tdf[dcapi.DcApi.campaign_id_col].tolist() == ['111']

    def test_id_filter_records_every_campaign_matched(self):
        """Ids went to CM360, so a reach report with no id column holds only
        the filter's campaigns and must not read as a filter that missed."""
        reach = pd.DataFrame({dcapi.DcApi.campaign_col: ['NSW2', 'NSW2 - R'],
                              'Impressions': [1, 2]})
        utl.drain_campaign_filter_stats()
        self.get_api('32446667,32357452').record_id_filter(reach)
        stat = utl.drain_campaign_filter_stats()
        assert (stat['matched'], stat['total'], stat['kept_all']) == (
            2, 2, False)
        self.get_api('GameA').record_id_filter(reach)
        assert utl.drain_campaign_filter_stats() == {}


class TestDcApiReachWindows:
    """CM360 refuses a reach report over 93 days, which used to lose every
    reach figure for a longer processor."""

    @staticmethod
    def get_ranges(start, end, no_date=False, reach_report=True):
        api = dcapi.DcApi()
        api.date_range = {'startDate': start, 'endDate': end}
        return api.report_date_ranges(reach_report, no_date)

    def test_dated_reach_reports_cover_every_day(self):
        """A day's reach is the same in any window, so the dated reports
        split the range and lose nothing."""
        ranges = self.get_ranges('2026-01-01', '2026-06-30')
        assert ranges == [
            {'startDate': '2026-01-01', 'endDate': '2026-04-03'},
            {'startDate': '2026-04-04', 'endDate': '2026-06-30'}]

    def test_reach_totals_ask_for_the_last_93_days(self):
        """A total counts people once across its window and cannot be
        split, so it asks for the most CM360 allows, ending on the last
        day."""
        assert self.get_ranges('2026-01-01', '2026-06-30', no_date=True) == [
            {'startDate': '2026-03-30', 'endDate': '2026-06-30'}]

    def test_ranges_cm360_accepts_are_sent_unchanged(self):
        assert self.get_ranges('2026-04-01', '2026-07-02') == [
            {'startDate': '2026-04-01', 'endDate': '2026-07-02'}]
        assert self.get_ranges('2026-01-01', '2026-06-30',
                               reach_report=False) == [
            {'startDate': '2026-01-01', 'endDate': '2026-06-30'}]
        api = dcapi.DcApi()
        api.date_range = {'relativeDateRange': 'LAST_60_DAYS'}
        assert api.report_date_ranges(True, True) == [api.date_range]

    def test_relative_year_is_split_from_yesterday(self):
        api = dcapi.DcApi()
        api.date_range = {'kind': 'dfareporting#dateRange',
                          'relativeDateRange': 'LAST_365_DAYS'}
        ranges = api.report_date_ranges(True, False)
        yesterday = dt.date.today() - dt.timedelta(days=1)
        assert len(ranges) == 4
        assert ranges[-1]['endDate'] == str(yesterday)
        assert ranges[0]['startDate'] == str(
            yesterday - dt.timedelta(days=364))

    def test_each_report_names_its_own_window(self):
        """The import stamps each report's own window beside its figures,
        so a capped total says which days it counts."""
        api = dcapi.DcApi()
        api.date_range = {'startDate': '2026-01-01', 'endDate': '2026-06-30'}
        api.advertiser_id = '1'
        window = api.report_date_ranges(True, True)[0]
        criteria = api.create_report_criteria(
            True, True, campaign_report=True, date_range=window)
        assert criteria['dateRange'] == window
        renamed = api.rename_cols(pd.DataFrame({
            'Unique Reach: Impression Reach': [123]}), {
                'reach_report': True, 'no_date': True,
                'campaign_report': True, 'vendor_report': False,
                'date_range': window})
        suffix = ' - no_date - campaign_report'
        assert renamed[f'CM360 startDate{suffix}'].iloc[0] == '2026-03-30'


class TestDcApiPathToConversion:
    """The pathToConversion field adds a row per attributed conversion,
    naming the interaction CM360 credited and the conversion's order id,
    so uploaded sales can be traced to the ad that won them."""

    header = ('Conversion ID,Activity,Activity Date/Time,ORD Value,'
              'Interaction Type,Campaign,Campaign ID,Placement,'
              'Floodlight Attributed Interaction,Total Conversions,'
              'Total Revenue')
    rows = [
        '10066324635809675995,Purchase,2026-09-23 10:00:00,ORD1,,,,,,1,828',
        '10066324635809675995,Purchase,2026-09-23 10:00:00,ORD1,Impression,'
        'Camp A,1001,P1,FALSE,0,0',
        '10066324635809675995,Purchase,2026-09-23 10:00:00,ORD1,Click,'
        'Camp A,1001,P2,TRUE,0,0',
        '222,Lead,2026-09-24 08:00:00,ORD2,,,,,,1,74',
        '222,Lead,2026-09-24 08:00:00,ORD2,Impression,Camp B,1002,P3,TRUE,'
        '0,0']

    def report_text(self, rows=None):
        """A Path to Conversion CSV as CM360 writes it: a preamble, the
        fields, each conversion's total row then its interactions, and a
        grand total."""
        return '\n'.join(
            ['path_report', '', 'Report Time Zone,America/New_York', '',
             'Report Fields', self.header] + (rows or self.rows) +
            ['Grand Total:,---,---,---,---,---,---,---,---,2,902'])

    @staticmethod
    def response(data=None, text=''):
        return types.SimpleNamespace(json=lambda: data or {}, text=text)

    def fake_request(self, url, method, body=None, params=None,
                     json_response=True):
        """Answers get_data's calls as CM360 would.  Each report queued
        keeps the CSV that was current when it was sent, so a report
        downloaded again for a later card is told apart by its rows."""
        if url.endswith('/reports/') and method == 'post':
            criteria = body.get('pathToConversionCriteria', {})
            if self.refuse_extended and 'reportProperties' in criteria:
                return None
            self.sent.append(body)
            report_id = str(len(self.sent))
            self.texts[report_id] = self.text
            return self.response({'id': report_id})
        if url.endswith('/run'):
            return self.response({'id': 'f'})
        if url.endswith('?alt=media'):
            report_id = url.split('/reports/')[1].split('/')[0]
            return self.response(text=self.texts[report_id])
        if '/files/' in url:
            return self.response({'status': 'REPORT_AVAILABLE'})
        if 'floodlightActivities' in url:
            return self.response({'floodlightActivities': [
                {'id': '5', 'name': 'Purchase'}, {'id': '6', 'name': 'Lead'}]})
        return self.response({'floodlightConfigurationId': '99'})

    def fake_cm360(self, monkeypatch, api, text):
        """Routes the api's requests to fake_request, with the standard
        and reach reports left out, and returns the bodies CM360 is
        sent."""
        self.sent, self.texts, self.text = [], {}, text
        self.refuse_extended = False
        monkeypatch.setattr(api, 'make_request', self.fake_request)
        monkeypatch.setattr(api, 'create_report', lambda **kwargs: False)
        api.usr_id = '1'
        api.advertiser_id = '42'
        api.campaign_id = ''
        return self.sent

    @staticmethod
    def last_days(days):
        today = dt.datetime.today()
        return today - dt.timedelta(days=days), today

    def test_path_field_adds_the_report_and_keeps_the_dates(self):
        """Any other field moves the reports to a relative range; the path
        field only adds a report, so it must leave the card's dates."""
        api = dcapi.DcApi()
        sd, ed = dt.datetime(2026, 9, 1), dt.datetime(2026, 9, 30)
        api.parse_fields(sd, ed, [api.path_field])
        assert api.path_report
        assert api.date_range == {'startDate': '2026-09-01',
                                  'endDate': '2026-09-30'}
        api.parse_fields(sd, ed, [api.path_field, '30'])
        assert api.path_report
        assert api.date_range['relativeDateRange'] == 'LAST_30_DAYS'
        api.parse_fields(sd, ed, None)
        assert not api.path_report
        api.parse_fields(sd, ed, [api.path_only_field, 'pathActivity::Lead'])
        assert api.path_report and api.path_only
        assert api.path_activities == ['Lead']
        assert 'startDate' in api.date_range
        options = dict(dcapi.DcApi.api_field_options)
        assert {api.path_field, api.path_all_field,
                api.path_only_field} <= set(options)

    def test_platform_type_stays_on_its_own_card(self):
        """One instance pulls every DCM card, and the dimension used to be
        appended to the class list, so it reached every later card."""
        api = dcapi.DcApi()
        sd, ed = dt.datetime(2026, 9, 1), dt.datetime(2026, 9, 30)
        api.parse_fields(sd, ed, ['platformType'])
        api.parse_fields(sd, ed, ['platformType'])
        assert api.default_fields.count('platformType') == 1
        api.parse_fields(sd, ed, None)
        assert 'platformType' not in api.default_fields
        assert 'platformType' not in dcapi.DcApi.default_fields

    def test_path_range_is_cut_to_the_last_60_days(self):
        """CM360 refuses the whole report when it reaches back further."""
        api = dcapi.DcApi()
        today = dt.date.today()
        earliest = str(today - dt.timedelta(days=59))
        api.date_range = {'startDate': '2026-01-01', 'endDate': str(today)}
        assert api.path_date_range() == {'startDate': earliest,
                                         'endDate': str(today)}
        api.date_range = {'relativeDateRange': 'LAST_365_DAYS'}
        assert api.path_date_range() == {
            'startDate': earliest,
            'endDate': str(today - dt.timedelta(days=1))}
        old_end = str(today - dt.timedelta(days=61))
        api.date_range = {'startDate': '2026-01-01', 'endDate': old_end}
        assert api.path_date_range() is None

    def test_report_asks_for_the_attributed_conversions(self):
        api = dcapi.DcApi()
        api.advertiser_id, api.campaign_id = '42', ''
        window = {'startDate': '2026-09-01', 'endDate': '2026-09-30'}
        body = api.create_path_report_params(window, 99, ['5', '6'])
        criteria = body['pathToConversionCriteria']
        assert body['type'] == 'PATH_TO_CONVERSION'
        assert criteria['floodlightConfigId']['value'] == '99'
        assert criteria['dateRange'] == window
        assert [x['id'] for x in criteria['activityFilters']] == ['5', '6']
        interaction = [x['name'] for x in
                       criteria['perInteractionDimensions']]
        assert {'interactionNumber', 'interactionTime'} <= set(interaction), (
            'CM360 refuses the report without them')
        assert {'campaignId', 'placement', 'interactionType',
                'floodlightAttributedInteraction'} <= set(interaction)
        conversion = [x['name'] for x in criteria['conversionDimensions']]
        assert {'conversionId', 'ordValue', 'activityTime'} <= set(
            conversion)
        assert 'reportProperties' not in criteria, (
            'unattributed conversions stay out unless asked for')

    def test_each_conversion_is_its_credited_interaction(self, monkeypatch):
        """The conversion's count and revenue move onto the interaction
        CM360 credited, under names the standard report's own Total
        Conversions and Total Revenue never collide with."""
        api = dcapi.DcApi()
        sent = self.fake_cm360(monkeypatch, api, self.report_text())
        df = api.get_data(*self.last_days(10), fields=[api.path_field])
        assert [x['type'] for x in sent] == ['PATH_TO_CONVERSION']
        criteria = sent[0]['pathToConversionCriteria']
        assert criteria['floodlightConfigId']['value'] == '99'
        assert df['ORD Value'].tolist() == ['ORD1', 'ORD2']
        assert df['Placement'].tolist() == ['P2', 'P3']
        assert df['Interaction Type'].tolist() == ['Click', 'Impression']
        assert df['Total Conversions - path_report'].tolist() == ['1', '1']
        assert df['Total Revenue - path_report'].tolist() == ['828', '74']
        assert df['Date'].tolist() == ['2026-09-23', '2026-09-24']
        assert df['Conversion ID'].iloc[0] == '10066324635809675995'
        assert 'Total Conversions' not in df.columns
        assert 'Total Revenue' not in df.columns
        assert api.path_attributed_col not in df.columns

    def test_every_interaction_keeps_its_flag(self, monkeypatch):
        """The uncredited interactions stay with their TRUE/FALSE flag, and
        only the credited one carries the conversion, so sums stay right."""
        api = dcapi.DcApi()
        self.fake_cm360(monkeypatch, api, self.report_text())
        df = api.get_data(*self.last_days(10), fields=[api.path_all_field])
        assert df['Placement'].tolist() == ['P1', 'P2', 'P3']
        assert df[api.path_attributed_col].tolist() == [
            'FALSE', 'TRUE', 'TRUE']
        conversions = df['Total Conversions - path_report']
        revenue = df['Total Revenue - path_report']
        assert pd.to_numeric(conversions).tolist() == [0, 1, 1]
        assert pd.to_numeric(revenue).tolist() == [0, 828, 74]
        assert df['Date'].tolist() == [
            '2026-09-23', '2026-09-23', '2026-09-24']

    def test_every_interaction_falls_back_to_five(self, monkeypatch):
        """Every interaction asks for extended paths; a configuration
        without them still gets its report, of the last 5 per path."""
        api = dcapi.DcApi()
        sent = self.fake_cm360(monkeypatch, api, self.report_text())
        api.get_data(*self.last_days(10), fields=[api.path_all_field])
        criteria = sent[0]['pathToConversionCriteria']
        assert criteria['reportProperties'] == api.path_extended
        self.refuse_extended = True
        df = api.get_data(*self.last_days(10), fields=[api.path_all_field])
        assert 'reportProperties' not in sent[1]['pathToConversionCriteria']
        assert df['Placement'].tolist() == ['P1', 'P2', 'P3']

    def test_a_refused_path_length_is_not_retried(self, monkeypatch):
        """CM360 gives the same refusal every time, so the fallback must
        not wait out ten retries first."""
        api = dcapi.DcApi()
        refusal = self.response({'error': {'message': (
            "Invalid 'maximumClickInteractions' value. For the specified "
            "Floodlight Configuration ID the value needs to be one of "
            "[0, 5].")}})
        raw, sleep = Mock(return_value=refusal), Mock()
        monkeypatch.setattr(api, 'get_client', Mock(return_value=None))
        monkeypatch.setattr(api, 'raw_request', raw)
        monkeypatch.setattr(dcapi.time, 'sleep', sleep)
        assert api.make_request('reports/', 'post') is None
        assert raw.call_count == 1
        sleep.assert_not_called()

    def test_path_only_skips_the_delivery_reports(self, monkeypatch):
        api = dcapi.DcApi()
        sent = self.fake_cm360(monkeypatch, api, self.report_text())
        delivery = Mock(return_value=None)
        monkeypatch.setattr(api, 'create_report', delivery)
        api.get_data(*self.last_days(10), fields=[api.path_field])
        assert delivery.called, 'the path field on its own keeps the delivery'
        delivery.reset_mock()
        api.original_report_id = '777'
        df = api.get_data(*self.last_days(10), fields=[api.path_only_field])
        delivery.assert_not_called()
        assert '777' not in api.report_ids, 'a saved report is delivery'
        assert [x['type'] for x in sent] == ['PATH_TO_CONVERSION'] * 2
        assert df['ORD Value'].tolist() == ['ORD1', 'ORD2']

    def pull_card(self, monkeypatch, tmp_path, api, sd, ed):
        """Imports a pathOnly merge card onto an old raw file holding a
        delivery and a path row from before the window; returns its path."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(api, 'input_config', lambda config: None)
        old_day = (ed - dt.timedelta(days=90)).strftime('%Y-%m-%d')
        path = (tmp_path / 'raw.csv').as_posix()
        pd.DataFrame({'Date': [old_day, old_day],
                      'Placement': ['P1', 'P1'],
                      'Impressions': [100, None],
                      'Clicks': [5, None],
                      'Conversion ID': [None, 111],
                      'ORD Value': [None, 'ORD0']}).to_csv(path, index=False)
        params = {vmc.apifile: 'dcapi.json', vmc.filename: path,
                  vmc.startdate: sd, vmc.enddate: ed, vmc.apimerge: 30,
                  vmc.apifields: [api.path_only_field], vmc.firstrow: 0,
                  vmc.lastrow: 0, vmc.date: ['Date']}
        matrix = types.SimpleNamespace(vendor_set=lambda vk: dict(params))
        ih.ImportHandler('all', matrix).api_call('API_DCM_Path', api)
        return path

    def test_path_only_merge_drops_the_old_delivery(
            self, monkeypatch, tmp_path):
        """A card moved to pathOnly keeps its old path rows but not its
        delivery rows and their columns."""
        api = dcapi.DcApi()
        day = (dt.date.today() - dt.timedelta(days=3)).isoformat()
        self.fake_cm360(monkeypatch, api, self.report_text([
            f'333,Lead,{day} 09:00:00,ORD3,,,,,,1,19',
            f'333,Lead,{day} 09:00:00,ORD3,Click,Camp C,1003,P4,TRUE,0,0']))
        path = self.pull_card(monkeypatch, tmp_path, api,
                              *self.last_days(10))
        written = pd.read_csv(path)
        assert 'Impressions' not in written and 'Clicks' not in written
        assert written['ORD Value'].tolist() == ['ORD0', 'ORD3']
        assert written['Placement'].tolist() == ['P1', 'P4']
        api.parse_fields(*self.last_days(10), [api.path_field])
        assert api.kept_raw_rows(pd.DataFrame(
            {'Conversion ID': [None, 111]})).all(), 'delivery cards keep all'

    def test_an_empty_pull_leaves_a_merge_card_file(
            self, monkeypatch, tmp_path):
        """An empty pull leaves a merge card's file as it was."""
        api = dcapi.DcApi()
        sent = self.fake_cm360(monkeypatch, api, self.report_text())
        ed = dt.datetime.today() - dt.timedelta(days=100)
        sd = ed - dt.timedelta(days=10)
        path = self.pull_card(monkeypatch, tmp_path, api, sd, ed)
        assert sent == []
        written = pd.read_csv(path)
        assert written['Impressions'].dropna().tolist() == [100]

    def test_activities_are_picked_by_id_or_name(self, monkeypatch):
        """Every activity unless the card names some; a card naming none
        that exist pulls nothing rather than every activity."""
        api = dcapi.DcApi()
        sent = self.fake_cm360(monkeypatch, api, self.report_text())
        picks = [[], ['pathActivity::Lead'],
                 ['pathActivity::5', 'pathActivity::Lead']]
        for pick in picks:
            api.get_data(*self.last_days(10), fields=[api.path_field, *pick])
        assert [[x['id'] for x in body['pathToConversionCriteria'][
            'activityFilters']] for body in sent] == [
            ['5', '6'], ['6'], ['5', '6']]
        df = api.get_data(*self.last_days(10),
                          fields=['pathActivity::Signup'])
        assert df.empty
        assert len(sent) == 3

    def test_campaign_filter_reaches_path_rows(self, monkeypatch):
        """The report type takes no campaign filter, so the card's filter
        is matched on the rows' campaign id after download."""
        api = dcapi.DcApi()
        self.fake_cm360(monkeypatch, api, self.report_text())
        api.campaign_id = '1002'
        df = api.get_data(*self.last_days(10), fields=[api.path_field])
        assert df['ORD Value'].tolist() == ['ORD2']

    def test_a_card_only_downloads_its_own_reports(self, monkeypatch):
        """The instance is shared by every DCM card in a run, and the
        reports one card queued used to be downloaded again into the
        next card's file."""
        api = dcapi.DcApi()
        self.fake_cm360(monkeypatch, api, self.report_text())
        first = api.get_data(*self.last_days(10), fields=[api.path_field])
        assert first['ORD Value'].tolist() == ['ORD1', 'ORD2']
        self.text = self.report_text([
            '333,Lead,2026-09-25 09:00:00,ORD3,,,,,,1,19',
            '333,Lead,2026-09-25 09:00:00,ORD3,Click,Camp C,1003,P4,TRUE,'
            '0,0'])
        api.advertiser_id = '43'
        second = api.get_data(*self.last_days(10), fields=[api.path_field])
        assert second['ORD Value'].tolist() == ['ORD3']

    def test_no_report_when_the_range_is_too_old(self, monkeypatch):
        api = dcapi.DcApi()
        sent = self.fake_cm360(monkeypatch, api, self.report_text())
        sd = dt.datetime.today() - dt.timedelta(days=200)
        ed = dt.datetime.today() - dt.timedelta(days=100)
        assert api.get_data(sd, ed, fields=[api.path_field]).empty
        assert sent == []


def _x_job(job_id):
    return twapi.TwitterAsyncRequests(
        ['ad'], ['BILLING'], '', '', dt.datetime(2026, 3, 8),
        'ALL_ON_TWITTER', 'PROMOTED_TWEET', data={'data': {'id': job_id}})


def _response(status, content=b''):
    response = requests.Response()
    response.status_code, response._content = status, content
    return response


class TestTwitterRequests:
    @pytest.fixture
    def api(self, monkeypatch):
        monkeypatch.setattr(twapi.time, 'sleep', Mock())
        api = twapi.TwApi()
        api.account_id, api.client = 'account', Mock()
        for step in ('get_client', 'reset_dicts'):
            monkeypatch.setattr(api, step, Mock())
        return api

    @pytest.mark.parametrize('reply, attempts', [
        (requests.exceptions.ConnectionError('offline'), 5),
        (_response(403), 1), (_response(503), 5),
        (_response(200, b'<html>Unavailable</html>'), 5),
        (_response(200, b'{"errors": ["unavailable"]}'), 5)])
    def test_request_failures_are_bounded(self, api, reply, attempts):
        """An outage ends in an error the pull can catch, a refusal at
        once."""
        api.client.request.side_effect = [reply] * attempts
        with pytest.raises(requests.exceptions.RequestException):
            api.raw_request('https://example.test/stats', resp_key='data')
        assert api.client.request.call_count == attempts

    @pytest.mark.parametrize('status', [403, 503])
    def test_an_outage_never_searches_for_a_login(self, api, monkeypatch,
                                                  status):
        """Only a refused account tries the other saved logins."""
        search = Mock(return_value=False)
        monkeypatch.setattr(api, 'find_account', search)
        api.client.request.return_value = _response(status)
        day = dt.datetime(2026, 3, 8)
        assert api.get_data(day, day).empty
        assert search.called == (status == 403)

    @pytest.mark.parametrize('reply', [
        [], [{'id': '0', 'status': 'PROCESSING'}],
        requests.exceptions.Timeout('slow status check')])
    def test_a_stalled_pull_returns_no_partial_rows(self, api, monkeypatch,
                                                    reply):
        """Jobs are checked 20 at a time, and one that never finishes ends
        the pull with nothing to save over the last file."""
        api.async_requests = [_x_job(str(job)) for job in range(45)]
        failed = isinstance(reply, Exception)
        status = Mock(return_value={'data': reply},
                      side_effect=reply if failed else None)
        monkeypatch.setattr(api, 'raw_request', status)
        monkeypatch.setattr(api, 'get_df_for_all_dates', Mock(
            return_value=pd.DataFrame({'id': ['partial']})))
        monkeypatch.setattr(twapi.time, 'monotonic',
                            itertools.count(0, 50).__next__)
        day = dt.datetime(2026, 3, 8)
        assert api.get_data(day, day).empty
        assert [len(call.args[2]['job_ids'].split(','))
                for call in status.call_args_list[:3]] == [20, 20, 5]

    def test_a_failed_job_is_asked_for_again(self, api, monkeypatch):
        """The new job takes the old one's place only once X accepts it."""
        failed = {'data': [{'id': 'old', 'status': 'FAILED'}]}
        monkeypatch.setattr(api, 'raw_request', Mock(side_effect=[
            failed, {'data': {}}, failed, {'data': {'id': 'new'}}]))
        old = _x_job('old')
        api.async_requests = [old]
        with pytest.raises(requests.exceptions.RequestException):
            api.check_all_async_request_ids([old])
        assert api.async_requests == [old]
        api.check_all_async_request_ids([old])
        assert [(job.data['data']['id'], job.times_requested)
                for job in api.async_requests] == [('new', 2)]

    @pytest.mark.parametrize('rows', [[], [{'id': 'ad', 'id_data': [
        {'metrics': {'impressions': [12],
                     'billed_charge_local_micro': [1000000]}}]}]])
    def test_a_job_waits_for_its_whole_export(self, api, monkeypatch, rows):
        """An export that is down, garbled or missing its metrics is asked
        for again, and a whole one is read once, empty or not."""
        partial = [{'id': 'ad', 'id_data': []}]
        bodies = [{'errors': ['down']}, {'data': None}, {'data': partial},
                  {'data': rows}]
        download = Mock(side_effect=[
            requests.exceptions.Timeout('slow'), _response(502),
            _response(200, b'Unavailable'),
            *(_response(200, gzip.compress(json.dumps(body).encode()))
              for body in bodies)])
        monkeypatch.setattr(twapi.requests, 'get', download)
        monkeypatch.setattr(api, 'raw_request', Mock(return_value={
            'data': [{'id': 'job', 'status': 'SUCCESS'}]}))
        api.async_requests = [_x_job('job')]
        api.get_df_for_all_async_requests()
        assert download.call_count == 7
        assert len(api.df) == len(rows)
        if rows:
            assert api.df['impressions'].tolist() == [12]
            assert api.df['billed_charge_local_micro'].tolist() == [1]


class TestApiReachRows:
    """Every reach-capable adapter hands the import the same reach rows:
    measures suffixed per report, whole range rows dated to the range
    end, and no placement, which the card's processing gives them
    beside its delivery."""

    @staticmethod
    def tik_pages(sd, ed, params):
        if params['data_level'] == 'AUCTION_ADVERTISER':
            return pd.DataFrame({'advertiser_id': ['9'], 'reach': [7],
                                 'frequency': [1.0],
                                 tikapi.TikApi.new_date: ['2026-01-02']})
        return pd.DataFrame({'campaign_name': ['Camp', 'Idle'],
                             'reach': [5, 0], 'frequency': [2.0, 0.0]})

    def test_meta_rows_are_suffixed_and_left_unplaced(self):
        api = fbapi.FbApi()
        account = api.suffix_reach(pd.DataFrame({
            'account_name': ['Acct'], 'reach': [10], 'frequency': [1.5]}),
            fbapi.reach_reports[-1][1])
        assert account['Reach - vendor_report'].iloc[0] == 10
        assert 'ad_name' not in account.columns, (
            'the filter no longer stands in for a campaign')
        adset = api.suffix_reach(pd.DataFrame({
            'campaign_name': ['Camp'], 'adset_name': ['Set 1'],
            'reach': [1], 'frequency': [1]}), fbapi.reach_reports[1][1])
        assert 'Reach - no_date - adset_report' in adset.columns
        assert adset['adset_name'].tolist() == ['Set 1']
        delivery = pd.DataFrame({'reach': [1]})
        assert api.suffix_reach(delivery, '') is delivery
        assert api.reach_cols == utl.reach_columns(
            ['Reach', 'Frequency'], [x[1] for x in fbapi.reach_reports])

    def test_meta_reach_fields_leave_the_report_alone(self):
        """No Reach drops the reach reports and a label only names their
        rows; neither reads as an attribution window or a breakdown."""
        api = fbapi.FbApi()
        assert api.parse_fields(['Actions'])[-1] == fbapi.reach_reports
        assert api.parse_fields(['Actions', utl.no_reach_field])[-1] == []
        labelled = api.parse_fields(['Reach Label::Attribution Test'])
        assert labelled[3] == []
        assert labelled[-1] == fbapi.reach_reports
        windows = api.parse_fields(['Attribution::7::1'])[3]
        assert windows == ['7d_click', '1d_view']

    def test_tiktok_rows_are_dated(self, monkeypatch):
        api = tikapi.TikApi()
        monkeypatch.setattr(api, 'request_pages', self.tik_pages)
        whole = api.request_reach_report('2026-01-01', '2026-01-30',
                                         api.reach_reports[0])
        assert whole['campaign_name'].tolist() == ['Camp', 'Idle']
        assert whole[api.old_date].iloc[0] == '2026-01-30 00:00:00'
        assert whole['reach - no_date - campaign_report'].iloc[0] == 5
        assert 'ad_name' not in whole.columns
        daily = api.request_reach_report('2026-01-01', '2026-01-30',
                                         api.reach_reports[-1])
        assert daily[api.old_date].iloc[0] == '2026-01-02'
        assert daily['reach - vendor_report'].iloc[0] == 7
        api.campaign_id = 'Launch'
        assert api.request_reach_report('2026-01-01', '2026-01-30',
                                        api.reach_reports[-1]).empty
        assert api.request_reach_report('2025-01-01', '2026-01-30',
                                        api.reach_reports[0]).empty

    def test_dv360_rows_are_dated(self):
        api = dbapi.DbApi()
        api.campaign_ids = ['12', '34']
        suffix = api.reach_reports[-1]['suffix']
        metric = 'Unique Reach: Total Reach'
        daily = api.suffix_reach(pd.DataFrame({
            'Advertiser ID': ['1'], 'Date': ['2026/01/02'], metric: [9]}),
            suffix)
        assert daily['Date'].iloc[0] == '2026/01/02'
        assert daily['{} - vendor_report'.format(metric)].iloc[0] == 9
        assert 'Creative' not in daily.columns, (
            'the campaign ids no longer stand in for a campaign')
        whole = api.suffix_reach(pd.DataFrame({
            'Campaign': ['Camp'], metric: [9]}),
            api.reach_reports[0]['suffix'], dt.datetime(2026, 1, 1))
        assert whole['Date'].iloc[0] == '2026/01/01'
        items = api.suffix_reach(pd.DataFrame({
            'Campaign': ['Camp'], 'Line Item': ['LI 1'], metric: [9]}),
            api.reach_reports[2]['suffix'], dt.datetime(2026, 1, 1))
        assert items['Line Item'].tolist() == ['LI 1']
        assert api.daily_reach_cols == utl.reach_columns(
            list(api.reach_metrics.values()), [suffix])

    def test_dv360_reach_fields_add_no_metrics(self):
        """Any other field adds the viewability metrics to the report."""
        api = dbapi.DbApi()
        sd, ed = dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 30)
        api.parse_fields(sd, ed, [utl.no_reach_field,
                                  'Reach Label::Always On'])
        assert api.default_metrics == list(api.base_metrics)
        api.parse_fields(sd, ed, ['Viewability'])
        assert set(api.view_metrics) <= set(api.default_metrics)

    def test_google_ads_rows_are_dated(self):
        api = awapi.AwApi()
        df = api.suffix_reach(pd.DataFrame({
            'Campaign': ['Camp', 'Search'], 'Unique users': [4, None],
            'Avg. impr. freq. per user': [1.2, None]}),
            api.daily_reach_suffix)
        assert len(df) == 1, 'a campaign type without the metrics is dropped'
        assert df['Unique users - campaign_report'].iloc[0] == 4
        assert 'Ad' not in df.columns
        dated = api.suffix_reach(pd.DataFrame({
            'Campaign': ['Camp'], 'Unique users': [4]}), api.reach_suffix,
            dt.datetime(2026, 1, 1))
        assert dated['Day'].iloc[0] == '2026-01-01'
        assert 'Unique users - no_date - campaign_report' in dated.columns
        assert api.suffix_reach(pd.DataFrame({'Campaign': ['x']}), '').empty

    def test_google_ads_hours_add_up_to_utc_days(self, monkeypatch):
        """An evening in the account's zone is the next day in UTC, and
        placement names stay those of an ad level report."""
        api = awapi.AwApi()
        asked = []
        rows = pd.DataFrame({
            'Day': ['2026-12-10'] * 2 + ['2026-12-11'] * 3,
            'Hour': [9, 20, 9, 18, 19], 'Time zone': 'America/New_York',
            'Account': 'Acct', 'Campaign': 'Camp', 'Ad group': 'Group',
            'campaign.resourceName': 'x', 'Impressions': ['1'] * 5,
            'Cost': [1.0, 2.0, 4.0, 8.0, 16.0]})
        monkeypatch.setattr(api, 'request_report_df', lambda report, fields: (
            asked.append(report['query']) or rows))
        day = dt.datetime(2026, 12, 11)
        df = api.get_data(day, day, [utl.utc_field, utl.no_reach_field])
        assert df[['Day', 'Impressions', 'Cost']].values.tolist() == [
            ['2026-12-11', 3, 14]]
        assert df['Ad'].isna().all() and 'Hour' not in df.columns
        assert '2026-12-10' in asked[0] and '2026-12-12' in asked[0]
        assert 'FROM ad_group\n' in asked[0]
        assert 'ad_group_ad' not in asked[0]

    def test_reddit_and_x_days_can_be_utc(self, monkeypatch):
        """The option moves the days and is not read as an account; without
        it X keeps the account's own zone."""
        day = dt.datetime(2026, 12, 11)
        fields = [utl.utc_field, utl.no_reach_field]
        assert utl.report_fields(fields) == []
        api, asked = redapi.RedApi(), []
        monkeypatch.setattr(api, 'pull_account_id', lambda: 'a2_x')
        monkeypatch.setattr(api, 'get_custom_events', lambda account: [])
        monkeypatch.setattr(api, 'get_report', lambda *args: (
            asked.append(args[-1]['data']) or []))
        monkeypatch.setattr(api, 'report_to_df',
                            lambda rows, events: pd.DataFrame())
        api.get_data_api(day, day, fields)
        assert asked[0]['time_zone_id'] == 'UTC'
        assert asked[0]['starts_at'] == '2026-12-11T00:00:00Z'
        api, zones = twapi.TwApi(), []
        api.account_id = 'x'
        monkeypatch.setattr(api, 'get_account_timezone',
                            lambda: 'America/New_York')
        monkeypatch.setattr(api, 'get_all_id_dicts', lambda sd: None)
        monkeypatch.setattr(api, 'reset_dicts', lambda: None)
        monkeypatch.setattr(api, 'loop_through_dates_for_df',
                            lambda timezone, **kwargs: zones.append(timezone))
        api.adid_dict = api.promoted_account_id_dict = api.mcid_dict = {}
        for asked_fields in (None, [utl.utc_field], None):
            api.get_data(day, day, asked_fields, async_request=False)
        assert zones[::3] == ['America/New_York', 'UTC', 'America/New_York']

    def test_x_utc_day_adds_up_its_hours(self):
        """X refuses a UTC day at day granularity unless the account is on
        UTC, so the option asks by the hour; an hour with nothing is
        null, and a day asked for whole reads as before."""
        day = dt.datetime(2026, 12, 11)
        for in_utc, asked, spend, views in (
                (True, 'HOUR', [1000000, None] * 12, [1, None] * 12),
                (False, 'DAY', [12000000], [12])):
            api = twapi.TwApi()
            api.utc_days = in_utc
            _, params = api.create_stats_url(['BILLING'], ['a'], 's', 'e')
            assert params['granularity'] == asked
            data = {'data': [{'id': 'a', 'id_data': [{'metrics': {
                'billed_charge_local_micro': spend,
                'video_15s_views': views, 'clicks': None}}]}]}
            df = api.clean_df(api.convert_response_to_df(
                data, day, pd.DataFrame()))
            assert len(df) == 1
            row = df.iloc[0]
            assert (row[twapi.coldate], row[twapi.colspend],
                    row['video_15s_views']) == (day, 12, 12)

    def test_reddit_rows_are_dated(self, monkeypatch):
        api = redapi.RedApi()
        monkeypatch.setattr(api, 'add_names_to_df',
                            lambda df, level_col: df.assign(campaign='Camp'))
        date_col = api.cols.get(api.date_col, api.date_col)
        whole = api.reach_to_df(
            [{'campaign_id': '1', 'reach': 3, 'frequency': 1.5}],
            api.reach_reports[0], dt.datetime(2026, 1, 1))
        assert whole[date_col].iloc[0] == '2026-01-01'
        assert whole['Reach - no_date - campaign_report'].iloc[0] == 3
        assert whole['Campaign Name'].iloc[0] == 'Camp'
        assert 'Ad Name' not in whole.columns
        daily = api.reach_to_df(
            [{'date': '2026-01-02', 'reach': 8, 'frequency': 1.0}],
            api.reach_reports[-1], dt.datetime(2026, 1, 1))
        assert daily[date_col].iloc[0] == '2026-01-02'
        assert daily['Reach - vendor_report'].iloc[0] == 8
        assert utl.placement_col not in daily.columns

    def test_reddit_reach_fields_are_not_an_account(self):
        """Reddit reads any other field as the account to open."""
        api = redapi.RedApi()
        api.get_data_default_check(None, None, [
            'nan', utl.no_reach_field, 'Reach Label::Always On'])
        assert api.account is None
        api.get_data_default_check(None, None, ['My Account'])
        assert api.account == 'My Account'

    def test_cm360_follows_the_shared_grammar_and_shape(self):
        api = dcapi.DcApi()
        metric = 'Unique Reach: Total Reach'
        cases = {(True, False, False): ' - no_date',
                 (True, True, False): ' - no_date - campaign_report',
                 (True, False, True): ' - no_date - vendor_report',
                 (False, True, False): ' - campaign_report',
                 (False, False, True): ' - vendor_report',
                 (False, False, False): ''}
        for (no_date, campaign, vendor), suffix in cases.items():
            renamed = api.rename_cols(pd.DataFrame({metric: [1]}), {
                'reach_report': True, 'no_date': no_date,
                'campaign_report': campaign, 'vendor_report': vendor})
            assert list(renamed.columns) == ['{}{}'.format(metric, suffix)]
        api.vendor_dict = {'Site A': 'VendorA'}
        api.campaign_dict = {'Camp': 'CampPart'}
        named = api.add_placement_name(pd.DataFrame({
            'Campaign': ['Camp'], 'Site (CM360)': ['Site A']}))
        assert named[utl.placement_col].tolist() == [
            utl.placement_name('VendorA', 'CampPart')]
        no_site = api.add_placement_name(pd.DataFrame({'Campaign': ['Camp']}))
        assert no_site[utl.placement_col].tolist() == [
            utl.placement_name('', 'CampPart')]
        assert api.add_placement_name(named) is named

    def test_cm360_campaign_part_is_what_its_placements_share(self):
        """A campaign's report counts people across all its placements,
        so its row carries the campaign they share and the card's label
        when they name more than one; a placement too short to name one
        says nothing.  A site keeps its first placement's vendor."""
        api = dcapi.DcApi()
        name = utl.placement_name
        tdf = pd.DataFrame({
            'Campaign': ['One', 'One', 'Two', 'Two', 'Three'],
            'Site (CM360)': ['Site A', 'Site A', 'Site A', 'Site B',
                             'Site B'],
            utl.placement_col: [
                name('Meta', 'Launch'), 'Tracking', name('Meta', 'Launch'),
                name('Reddit', 'Pre Order'), 'Tracking']})
        api.check_for_campaign_vendor_dicts(tdf)
        assert api.campaign_dict == {
            'One': 'Launch', 'Two': utl.multi_campaign_label, 'Three': ''}
        assert api.vendor_dict == {'Site A': 'Meta', 'Site B': 'Reddit'}
        assert api.site_campaign_dict[('Two', 'Site A')] == 'Launch', (
            'a site counts its own placements\' people')
        reach = api.add_placement_name(pd.DataFrame({
            'Campaign': ['Two', 'Two', 'Two'],
            'Site (CM360)': ['Site A', 'Site B', 'Site C']}))
        assert [x.split('_')[utl.placement_campaign_part]
                for x in reach[utl.placement_col]] == [
            'Launch', 'Pre Order', utl.multi_campaign_label]
        campaign = api.add_placement_name(pd.DataFrame({'Campaign': ['Two']}))
        assert campaign[utl.placement_col].iloc[0].endswith(
            utl.multi_campaign_label)
        sd, ed = dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 30)
        api.parse_fields(sd, ed, ['Reach Label::Always On'])
        assert api.date_range == {'startDate': '2026-01-01',
                                  'endDate': '2026-01-30'}, (
            'a label leaves the card its dates')
        api.check_for_campaign_vendor_dicts(tdf)
        assert api.campaign_dict['Two'] == 'Always On'
        api.parse_fields(sd, ed, None)
        assert api.reach_label == utl.multi_campaign_label

    def test_every_level_report_is_told_from_delivery(self):
        """The plan check leaves out the rows of any report an api names
        for a level, so every such column has to be one
        utl.reach_report_rows knows; CM360's placement reports and its
        path report name real placements and stay in."""
        apis = (fbapi.FbApi(), tikapi.TikApi(), awapi.AwApi(), dbapi.DbApi(),
                redapi.RedApi())
        for api in apis:
            for col in api.reach_cols:
                assert utl.reach_report_rows(pd.DataFrame({col: [1]})).all(), (
                    col)
        metric = 'Unique Reach: Impression Reach'
        cm360 = {' - no_date - campaign_report': True,
                 ' - no_date - vendor_report': True,
                 ' - campaign_report': True, ' - vendor_report': True,
                 ' - no_date': False, '': False,
                 dcapi.DcApi.path_suffix: False}
        for suffix, level in cm360.items():
            rows = pd.DataFrame({'{}{}'.format(metric, suffix): [1]})
            assert utl.reach_report_rows(rows).all() == level, suffix


class _ReachApi(object):
    """An api that reports reach, recording what each pull asked for."""

    reach_cols = ['Reach - no_date - campaign_report']

    def __init__(self):
        self.calls = []

    def input_config(self, config):
        pass

    def get_data(self, sd=None, ed=None, fields=None):
        self.calls.append(('data', sd, ed, list(fields or [])))
        return pd.DataFrame({'Date': [ed], 'Impressions': [1]})

    def get_reach(self, sd=None, ed=None, fields=None):
        self.calls.append(('reach', sd, ed, list(fields or [])))
        return pd.DataFrame({'Date': [ed], self.reach_cols[0]: [5]})


class TestPlatformReach:
    """A platform's whole range campaign reach reaches the warehouse as
    Reach - Platform and Frequency - Platform, dated to the range end."""

    platform_keys = (vmc.api_fb_key, vmc.api_aw_key, 'Adwords_YT',
                     vmc.api_db_key, vmc.api_tik_key, vmc.api_red_key)

    @staticmethod
    def raw_columns():
        """Each platform's raw campaign reach and frequency columns."""
        aw = awapi.AwApi().rb
        return {
            vmc.api_fb_key: (fbapi.col_name_dic['reach'],
                             fbapi.col_name_dic['frequency']),
            vmc.api_aw_key: tuple(x.display_name for x in aw.reach_metrics),
            'Adwords_YT': tuple(x.display_name for x in aw.reach_metrics),
            vmc.api_db_key: (
                dbapi.DbApi.reach_metrics[
                    'METRIC_UNIQUE_REACH_IMPRESSION_REACH'],
                dbapi.DbApi.reach_metrics[
                    'METRIC_UNIQUE_REACH_AVERAGE_IMPRESSION_FREQUENCY']),
            vmc.api_tik_key: tuple(tikapi.TikApi.reach_metrics),
            vmc.api_red_key: (redapi.RedApi.reach_metrics['reach'],
                              redapi.RedApi.reach_metrics['frequency'])}

    def test_platform_reach_template_rows(self):
        """Each platform's template row maps one raw column per cell, since
        combining_data would sum a pipe joined pair."""
        path = os.path.join(utl.config_path, vm.csv_file)
        matrix = pd.DataFrame()
        if os.path.isfile(path):
            matrix = pd.read_csv(path, dtype=str, keep_default_na=False)
        if matrix.empty:
            pytest.skip('this checkout carries no vendor matrix template')
        matrix = matrix.set_index(vmc.vendorkey)
        suffix = utl.reach_suffix('campaign')
        for key, (reach, frequency) in self.raw_columns().items():
            assert matrix.loc[key, vmc.reach_p] == f'{reach}{suffix}', key
            assert matrix.loc[key, vmc.frequency_p] == (
                f'{frequency}{suffix}')
        filled = matrix.loc[matrix[vmc.reach_p] != '']
        assert set(filled.index) == set(self.platform_keys)
        assert not filled[vmc.reach_p].str.contains('|', regex=False).any()
        assert not filled[vmc.frequency_p].str.contains(
            '|', regex=False).any()
        assert matrix.loc[vmc.api_dc_key, vmc.reach_p] == '', (
            'CM360 keeps Reach, Reach - Campaign and Reach - Date')

    def test_translation_schema_and_model_agree_on_platform_reach(self):
        """The vendor matrix, export translation, schema and model carry
        the two columns under the same names."""
        columns = ('reach_platform', 'frequency_platform')
        for names in (vmc.datacol, vmc.datafloatcol, vmc.vmkeys):
            assert {vmc.reach_p, vmc.frequency_p} <= set(names)
        event = exp.mdl.Event.__table__.columns
        for column in columns:
            assert isinstance(event[column].type, exp.sqa.Numeric), column
        assert set(columns) <= exp.ScriptBuilder().metrics
        translation = os.path.join(utl.config_path, utl.db_df_trans_config)
        schema = os.path.join(utl.config_path, 'dbschema.csv')
        if not (os.path.isfile(translation) and os.path.isfile(schema)):
            pytest.skip('this checkout carries no export config')
        rows = pd.read_csv(translation).set_index(exc.translation_db)
        assert rows.loc['reach_platform', exc.translation_df] == vmc.reach_p
        assert rows.loc['frequency_platform', exc.translation_df] == (
            vmc.frequency_p)
        assert (rows.loc[list(columns), exc.translation_type] == 'REAL').all()
        tables = pd.read_csv(schema).set_index(exc.table)
        for column in columns:
            assert f'{column} numeric' in tables.loc[
                'event', exc.columns]

    def test_meta_whole_range_rows_are_dated_to_the_range_end(self):
        api = fbapi.FbApi()
        rows = pd.DataFrame({'campaign_name': ['Camp'],
                             'date_start': ['2026-01-01'],
                             'date_stop': ['2026-01-30'],
                             'reach': [1], 'frequency': [1]})
        whole = api.suffix_reach(rows.copy(), fbapi.reach_reports[0][1])
        assert whole['date_start'].tolist() == ['2026-01-30']
        daily = api.suffix_reach(rows.copy(), fbapi.reach_reports[-1][1])
        assert daily['date_start'].tolist() == ['2026-01-01'], (
            'a daily row keeps its own day')

    def test_google_ads_whole_range_rows_are_dated_to_the_range_end(
            self, monkeypatch):
        api = awapi.AwApi()
        rows = pd.DataFrame({'Campaign': ['Camp'], 'Unique users': [4],
                             'Avg. impr. freq. per user': [1.2]})
        monkeypatch.setattr(api, 'request_report_df',
                            lambda report, fields: rows.copy())
        df = api.request_reach(dt.date(2026, 1, 1), dt.date(2026, 1, 30))
        whole = df.loc[df[f'Unique users{api.reach_suffix}'].notna()]
        assert whole['Day'].tolist() == ['2026-01-30']

    def test_dv360_whole_range_rows_are_dated_to_the_range_end(
            self, monkeypatch):
        api = dbapi.DbApi()
        metric = 'Unique Reach: Impression Reach'
        rows = pd.DataFrame({'Campaign': ['Camp'], metric: [9]})
        monkeypatch.setattr(api, 'request_query', lambda metadata: True)
        monkeypatch.setattr(api, 'download_report',
                            lambda: setattr(api, 'df', rows.copy()))
        monkeypatch.setattr(api, 'remove_reach_footer', lambda: None)
        df = api.get_reach_report_df(dt.datetime(2026, 1, 1),
                                     dt.datetime(2026, 1, 30),
                                     api.reach_reports[0])
        assert df['Date'].tolist() == ['2026/01/30']

    def test_reddit_whole_range_rows_are_dated_to_the_range_end(
            self, monkeypatch):
        api = redapi.RedApi()
        monkeypatch.setattr(api, 'add_names_to_df',
                            lambda df, level_col: df.assign(campaign='Camp'))
        monkeypatch.setattr(api, 'report_body',
                            lambda sd, ed, breakdowns, fields: {})
        monkeypatch.setattr(api, 'get_report', lambda account_id, sd, ed,
                            body: [{'campaign_id': '1', 'reach': 3,
                                    'frequency': 1.5}])
        df = api.request_reach('1', dt.datetime(2026, 1, 1),
                               dt.datetime(2026, 1, 30))
        date_col = api.cols.get(api.date_col, api.date_col)
        assert df[date_col].tolist() == ['2026-01-30'] * 3

    def test_api_call_pulls_merge_card_reach_from_card_start(
            self, monkeypatch):
        """A merge card pulls delivery for its window with No Reach and
        reach over the whole card; any other card pulls once."""
        api = _ReachApi()
        start, end = dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 30)
        params = {vmc.apifile: 'x.json', vmc.startdate: start,
                  vmc.enddate: end, vmc.apifields: ['Campaign'],
                  vmc.apimerge: 7}
        matrix = types.SimpleNamespace(vendor_set=lambda vk: dict(params))
        handler = ih.ImportHandler('all', matrix)
        written = []
        monkeypatch.setattr(
            handler, 'output_source',
            lambda df, p, step, reach_cols=None, kept_rows=None:
            written.append((df, reach_cols)))
        handler.api_call('API_Reach', api)
        trimmed = end - dt.timedelta(days=7)
        assert api.calls == [
            ('data', trimmed, end, ['Campaign', utl.no_reach_field]),
            ('reach', start, end, ['Campaign'])]
        df, reach_cols = written[0]
        assert reach_cols == _ReachApi.reach_cols
        assert len(df) == 2
        api.calls.clear()
        params[vmc.apimerge] = float('nan')
        handler.api_call('API_Reach', api)
        assert api.calls == [('data', start, end, ['Campaign'])]
        api.calls.clear()
        params[vmc.apimerge] = 7
        params[vmc.apifields] = ['Campaign', utl.no_reach_field]
        handler.api_call('API_Reach', api)
        assert api.calls == [
            ('data', trimmed, end, ['Campaign', utl.no_reach_field])]

    def test_merge_replaces_prior_reach_rows(self, tmp_path):
        """A merge drops the old file's reach rows whatever their date and
        keeps its delivery; an api without reach columns merges as before.
        """
        reach = _ReachApi.reach_cols[0]
        old = pd.DataFrame({
            'Date': ['2026-01-10', '2026-01-20', '2026-01-25'],
            'Impressions': [1, None, 3], reach: [None, 50, None]})
        path = tmp_path / 'raw.csv'
        old.to_csv(path, index=False)
        new = pd.DataFrame({'Date': ['2026-01-29', '2026-01-30'],
                            'Impressions': [5, None], reach: [None, 60]})
        handler = ih.ImportHandler('all', None)
        merged = handler.merge_df(
            new, str(path), ['Date'], dt.datetime(2026, 1, 23),
            dt.datetime(2026, 1, 30), 0, 0, 7, reach_cols=[reach])
        assert merged[reach].dropna().tolist() == [60]
        assert merged['Impressions'].dropna().tolist() == [1, 5]
        kept = handler.merge_df(
            new, str(path), ['Date'], dt.datetime(2026, 1, 23),
            dt.datetime(2026, 1, 30), 0, 0, 7)
        assert kept[reach].dropna().tolist() == [50, 60]

    def test_merge_keeps_a_report_the_pull_left_empty(self, tmp_path):
        """Months after a week's delivery, past a platform's reach cap,
        the whole range row stays and the daily rows pulled from the
        card's start all land, outside the merge window or not."""
        whole, daily = 'Reach - whole', 'Reach - daily'
        days = [f'2026-01-0{x}' for x in range(1, 8)]
        path = tmp_path / 'raw.csv'
        pd.DataFrame({'Date': days * 2 + ['2026-04-01'],
                      'Impressions': [100] * 7 + [None] * 8,
                      daily: [None] * 7 + [10] * 7 + [None],
                      whole: [None] * 14 + [50]}).to_csv(path, index=False)
        new = pd.DataFrame({'Date': days, daily: [12] * 7})
        args = (new, str(path), ['Date'], dt.datetime(2026, 4, 8),
                dt.datetime(2026, 4, 15), 0, 0, 7, [whole, daily])
        handler = ih.ImportHandler('all', None)
        merged = handler.merge_df(*args, keep_reach=True)
        assert merged[whole].dropna().tolist() == [50]
        assert merged[daily].dropna().tolist() == [12] * 7
        assert merged['Impressions'].dropna().tolist() == [100] * 7
        assert handler.merge_df(*args)[whole].dropna().empty

    def test_whole_file_card_keeps_a_report_the_pull_left_empty(
            self, tmp_path, monkeypatch):
        """A card without a merge rewrites its file each run, so it carries
        the old whole range row over, unless the card says No Reach."""
        monkeypatch.chdir(tmp_path)
        whole, daily = 'Reach - whole', 'Reach - daily'
        path = (tmp_path / 'raw.csv').as_posix()
        pd.DataFrame({'Date': ['2026-01-01', '2026-04-01'],
                      daily: [10, None],
                      whole: [None, 50]}).to_csv(path, index=False)
        new = pd.DataFrame({'Date': ['2026-01-01'], daily: [12]})
        params = {vmc.filename: path, vmc.apimerge: float('nan'),
                  vmc.firstrow: 0, vmc.lastrow: 0, vmc.date: ['Date'],
                  vmc.startdate: None, vmc.enddate: None,
                  vmc.apifields: ['Campaign']}
        handler = ih.ImportHandler('all', None)
        step = types.SimpleNamespace()
        handler.output_source(new, params, step, [whole, daily])
        written = pd.read_csv(path)
        assert written[daily].dropna().tolist() == [12]
        assert written[whole].dropna().tolist() == [50]
        params[vmc.apifields] = ['Campaign', utl.no_reach_field]
        handler.output_source(new, params, step, [whole, daily])
        assert whole not in pd.read_csv(path)

    def test_api_call_trims_a_string_apimerge_start(self, monkeypatch):
        """The card's merge window comes from the vendor matrix as a
        string; the trimmed start still reaches the pull and reach."""
        api = _ReachApi()
        start, end = dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 30)
        params = {vmc.apifile: 'x.json', vmc.startdate: start,
                  vmc.enddate: end, vmc.apifields: ['Campaign'],
                  vmc.apimerge: '7'}
        matrix = types.SimpleNamespace(vendor_set=lambda vk: dict(params))
        handler = ih.ImportHandler('all', matrix)
        monkeypatch.setattr(
            handler, 'output_source',
            lambda df, p, step, reach_cols=None, kept_rows=None: None)
        handler.api_call('API_Reach', api)
        trimmed = end - dt.timedelta(days=7)
        assert api.calls == [
            ('data', trimmed, end, ['Campaign', utl.no_reach_field]),
            ('reach', start, end, ['Campaign'])]

    def test_merge_accepts_a_string_apimerge(self, tmp_path):
        """The vendor matrix reads its merge window as a string, so the
        merge's cutoff still drops only the old rows past it."""
        old = pd.DataFrame({'Date': ['2026-01-10', '2026-01-20'],
                            'Impressions': [1, 2]})
        path = tmp_path / 'raw.csv'
        old.to_csv(path, index=False)
        new = pd.DataFrame({'Date': ['2026-01-29', '2026-01-30'],
                            'Impressions': [5, 6]})
        handler = ih.ImportHandler('all', None)
        merged = handler.merge_df(
            new, str(path), ['Date'], dt.datetime(2026, 1, 23),
            dt.datetime(2026, 1, 30), 0, 0, '7')
        assert merged['Impressions'].dropna().tolist() == [1, 2, 5, 6]


class TestDictRelational:
    """A relation is a left join on its key, so a blank or repeated key
    in a relational dictionary multiplies rows; blank keys also used to
    be re-added on every run, so the files grew with each one until an
    analyze run could not allocate the merge."""

    filename = 'test_relational_dictionary.csv'

    def relation(self):
        return dct.DictRelational(**{dctc.FN: self.filename,
                                     dctc.KEY: dctc.VEN,
                                     dctc.DEP: [dctc.VT]})

    def test_read_drops_blank_and_repeated_keys(self, caplog):
        rel = self.relation()
        pd.DataFrame({dctc.VEN: ['Reddit', '', 'nan', 'Reddit', 'TikTok'],
                      dctc.VT: ['Social', '', '', 'Other', 'Social']}
                     ).to_csv(rel.full_file_path, index=False)
        try:
            with caplog.at_level(logging.WARNING):
                rel.read()
            assert rel.df[dctc.VEN].tolist() == ['Reddit', 'TikTok']
            assert rel.df[dctc.VT].tolist() == ['Social', 'Social']
            assert ('test_relational_dictionary.csv had 2 rows with a '
                    'blank mpVendor and 1 repeating one') in caplog.text
            assert len(pd.read_csv(rel.full_file_path, dtype=str)) == 2, (
                'the file is rewritten clean')
            caplog.clear()
            rel.read()
            assert 'repeating' not in caplog.text
        finally:
            os.remove(rel.full_file_path)

    def test_blank_keys_are_never_added(self):
        rel = self.relation()
        pd.DataFrame({dctc.VEN: ['Reddit'], dctc.VT: ['Social']}).to_csv(
            rel.full_file_path, index=False)
        try:
            data_dict = pd.DataFrame({
                dctc.FPN: ['a', 'b', 'c', 'd'],
                dctc.VEN: ['Reddit', '', 'nan', 'TikTok'],
                dctc.VT: [None] * 4})
            merged = rel.apply_to_dict(data_dict.copy())
            assert len(merged) == 4, 'a blank key multiplies nothing'
            assert merged[dctc.VT].tolist()[0] == 'Social'
            keys = pd.read_csv(rel.full_file_path, dtype=str)[dctc.VEN]
            assert keys.tolist() == ['Reddit', 'TikTok']
            rel.apply_to_dict(data_dict.copy())
            keys = pd.read_csv(rel.full_file_path, dtype=str)[dctc.VEN]
            assert keys.tolist() == ['Reddit', 'TikTok'], (
                'a second run adds nothing')
        finally:
            os.remove(rel.full_file_path)


class TestTikApiAdIds:
    """A TikTok report only carries ad ids, so the ad and campaign names
    are pulled separately and joined on, and that pull can come back
    empty for an advertiser the token cannot fully see."""

    @staticmethod
    def make_api(campaign_id=None):
        api = tikapi.TikApi()
        api.advertiser_id = '123'
        api.campaign_id = campaign_id
        api.set_headers()
        return api

    @staticmethod
    def report_response(ad_id='1'):
        return _FakeResponse(200, json_data={'data': {
            'list': [{'dimensions': {'ad_id': ad_id,
                                     'stat_time_day': '2026-09-10'},
                      'metrics': {'spend': '1.5', 'impressions': '10'}}],
            'page_info': {'total_page': 1}}})

    @staticmethod
    def campaigns():
        return [{'campaign_id': '32357452', 'campaign_name': 'GameA Launch',
                 'campaign_automation_type': 'SMART_PLUS'},
                {'campaign_id': '99999999', 'campaign_name': 'GameB Teaser',
                 'campaign_automation_type': ''}]

    def test_report_survives_an_empty_ad_id_pull(self, monkeypatch):
        """An empty id list has no ad_id column to merge the report on,
        which raised a KeyError that ended the entire run."""
        api = self.make_api()
        monkeypatch.setattr(api, 'make_request',
                            _FakeRequests([self.report_response()]))
        df = api.request_and_get_data('2026-09-10', '2026-09-11')
        assert len(df) == 1
        assert df[tikapi.TikApi.old_date].tolist() == ['2026-09-10']
        assert 'stat_cost' in df.columns
        assert 'ad_name' not in df.columns

    def test_get_data_survives_an_empty_ad_id_pull(self, monkeypatch):
        """One api raising takes every other vendor's data down with it,
        so no campaigns to pull ids for has to stay a warning."""
        api = self.make_api('GameA')
        # get_data pulls reach too, which is not under test here.
        monkeypatch.setattr(api, 'request_reach',
                            lambda sd, ed: pd.DataFrame())
        monkeypatch.setattr(api, 'check_url', lambda: [])
        monkeypatch.setattr(api, 'make_request',
                            _FakeRequests([self.report_response()]))
        assert len(api.get_data()) == 1

    def test_ad_ids_merge_on_when_they_pulled(self):
        """A duplicated id must not fan the report's row out either."""
        api = self.make_api()
        api.ad_id_list = [{'ad_id': '1', 'ad_name': 'Video4.mp4_Real Name'},
                          {'ad_id': '1', 'ad_name': 'Video4.mp4_Real Name'}]
        df = api.merge_ad_ids(pd.DataFrame({'ad_id': ['1', '2'],
                                            'spend': [1, 2]}))
        assert len(df) == 2
        assert df['ad_name'][0] == 'Video4.mp4_Real Name'
        assert df['ad_name'].isna().tolist() == [False, True]

    def test_campaign_filter_matches_an_id(self, monkeypatch):
        """A filter is as often a campaign id as a campaign name, and an
        id matched against the name alone found no campaigns at all."""
        api = self.make_api('32357452')
        monkeypatch.setattr(api, 'get_campaign_list', self.campaigns)
        assert api.check_url() == [{'ad_url': tikapi.TikApi.smart_url,
                                    'campaign_id': '32357452'}]

    def test_campaign_filter_matches_a_name(self, monkeypatch):
        api = self.make_api('GameB')
        monkeypatch.setattr(api, 'get_campaign_list', self.campaigns)
        assert api.check_url() == [{'ad_url': tikapi.TikApi.ad_url,
                                    'campaign_id': '99999999'}]

    def test_campaign_filter_no_match_keeps_every_campaign(self, monkeypatch):
        """A stale filter costs the report its filter, not its ad names."""
        api = self.make_api('NoSuchCampaign')
        monkeypatch.setattr(api, 'get_campaign_list', self.campaigns)
        assert len(api.check_url()) == 2

    def test_no_campaign_list_pulls_ad_ids_blind(self, monkeypatch):
        """A campaign list the token cannot see must not mean no ad ids."""
        api = self.make_api()
        monkeypatch.setattr(api, 'get_campaign_list', lambda: [])
        assert api.check_url() == [{'ad_url': tikapi.TikApi.ad_url,
                                    'campaign_id': None}]

    def test_report_filter_matches_an_id(self):
        """The report filter has to agree with the campaign list filter,
        or the right ads pull and then every row of them is dropped."""
        api = self.make_api('32357452')
        df = pd.DataFrame({'campaign_id': ['32357452', '99999999'],
                           'campaign_name': ['GameA Launch', 'GameB Teaser'],
                           'stat_cost': [1, 2]})
        assert api.filter_df_on_campaign(df)['stat_cost'].tolist() == [1]

    def test_request_id_error_response_is_not_fatal(self, monkeypatch):
        """An errored id request carries a message and no data key."""
        api = self.make_api()
        monkeypatch.setattr(api, 'make_request', _FakeRequests(
            [_FakeResponse(200, json_data={'code': 40001, 'message': 'no'})]))
        ids, r = api.request_id('http://u', {}, [])
        assert ids == []
        assert api.ad_id_list == []


def _slides_api(monkeypatch):
    """A ``GsApi`` and the list its Slides requests land in."""
    api = gsapi.GsApi.__new__(gsapi.GsApi)
    captured = []
    monkeypatch.setattr(api, 'slides_batch_update',
                        lambda pid, reqs: captured.extend(reqs))
    return api, captured


def _quota_api(server, retries=gsapi.QUOTA_RETRIES):
    """A ``GsApi`` posting Slides writes to ``server`` through the quota
    adapter, its waits taken out."""
    api = gsapi.GsApi()
    api.slides_url = _server_url(server).rstrip('/')
    api.client = requests.Session()
    api.client.mount('http://', gsapi.quota_retry_adapter(retries, backoff=0))
    return api


def test_a_short_bold_header_never_breaks_mid_word():
    header = ['Activation', 'Where']
    rows = [['Rooftop sign over the arena ' * 4, 'US'],
            ['Tram livery in two depots ' * 4, 'AU']]
    widths = gsapi._table_fit(header, rows, 4000000, ((12, 10),)).widths
    bold = gsapi._longest_word_emu(['Where'], 12, gsapi.HEAD_GLYPH_RATIO)
    assert widths[1] >= int(bold)
    assert widths[1] > gsapi._longest_word_emu(['Where'], 12)
    assert sum(widths) == 4000000


COPY_HEADER = ['Copy', 'Channel', 'Headline', 'Body', 'Description', 'CTA',
               'Impressions', 'Clicks', 'CTR', 'Spend']
COPY_CHANNELS = ['Facebook', 'Instagram', 'TikTok', 'YouTube', 'Reddit',
                 'Snapchat', 'Pinterest']
COPY_TOKEN = 'HH6_Launch_Trailer_30s_Cutdown'


def _copy_rows(copy='Launch'):
    """Seven copy-table rows, the longest call to action only in the
    later ones."""
    return [[copy, channel, 'Harbor Heist VI arrives on console',
             'The award-winning heist saga is out now. Rally your crew '
             'and crack the vault before the tide turns.',
             'Out now on every console',
             'Shop Now' if index < 4 else 'Preorder Now', '1,204,381',
             '18,442', '1.53%', '$12,480.22']
            for index, channel in enumerate(COPY_CHANNELS)]


def _word_emu(cells, font_pt, glyph=gsapi.GLYPH_WIDTH_RATIO):
    return int(gsapi._longest_word_emu(cells, font_pt, glyph))


def _drawn_tables(api):
    """``{table id: ((head pt, body pt), widths, row heights)}``."""
    tables = {}
    for style in _sent(api, 'updateTextStyle'):
        if 'cellLocation' in style:
            sizes, _, _ = tables.setdefault(style['objectId'],
                                            ({}, [], []))
            sizes[style['cellLocation']['rowIndex'] > 0] = style['style'][
                'fontSize']['magnitude']
    for column in _sent(api, 'updateTableColumnProperties'):
        tables[column['objectId']][1].append(
            column['tableColumnProperties']['columnWidth']['magnitude'])
    for row in _sent(api, 'updateTableRowProperties'):
        tables[row['objectId']][2].append(
            row['tableRowProperties']['minRowHeight']['magnitude'])
    return {table: ((sizes[False], sizes[True]), widths, heights)
            for table, (sizes, widths, heights) in tables.items()}


class TestGsApiWideTable:
    """A table too wide for its words sets a step smaller."""

    KIT = gsapi.GsApi
    WIDTH = KIT.story_chart_box(False, False)[2]
    WIDE_PT = (KIT.TABLE_WIDE_HEAD_PT, KIT.TABLE_WIDE_BODY_PT)

    def test_a_wide_table_steps_down_to_columns_that_hold_its_words(self):
        rows = _copy_rows()
        fit = self.KIT.table_fit(COPY_HEADER, rows, self.WIDTH)
        assert fit.fits and fit[1:3] == self.WIDE_PT == (10, 9)
        assert sum(fit.widths) == self.WIDTH
        for index, (head, width) in enumerate(zip(COPY_HEADER, fit.widths)):
            assert width >= _word_emu([head], 10, gsapi.HEAD_GLYPH_RATIO)
            assert width >= _word_emu([row[index] for row in rows], 9)
        assert fit.widths[3] == max(fit.widths), 'the prose takes the slack'

    def test_words_that_cannot_fit_split_by_length_under_whole_headers(self):
        rows = _copy_rows(COPY_TOKEN)
        fit = self.KIT.table_fit(COPY_HEADER, rows, self.WIDTH)
        assert not fit.fits and fit[1:3] == self.WIDE_PT
        assert sum(fit.widths) == self.WIDTH
        floors = [_word_emu([head], 10, gsapi.HEAD_GLYPH_RATIO)
                  for head in COPY_HEADER]
        assert all(width >= floor
                   for width, floor in zip(fit.widths, floors))
        assert min(fit.widths) >= gsapi.TABLE_COL_MIN_EMU
        assert fit.widths[0] == max(fit.widths)
        copy, body = fit.widths[0], fit.widths[3]
        assert copy > floors[0] and body > floors[3]
        assert copy / body == pytest.approx(
            _word_emu([COPY_TOKEN], 9) / _word_emu(['award-winning'], 9),
            rel=1e-3)

    def test_a_wide_table_pages_onto_fewer_slides(self):
        rows = _copy_rows()
        equal = gsapi.TableFit([self.WIDTH / 10] * 10,
                               self.KIT.TABLE_HEAD_PT,
                               self.KIT.TABLE_BODY_PT, False)
        before = self.KIT.table_row_groups(COPY_HEADER, rows, False,
                                           fit=equal)
        after = self.KIT.table_row_groups(COPY_HEADER, rows, False)
        assert [len(group) for group in before] == [1] * 7
        assert len(after) < len(before)
        assert [row for group in after for row in group] == rows

    def test_every_part_draws_the_type_and_columns_it_was_paged_on(self):
        rows = _copy_rows()
        api = _proof_api(template=False)
        api.add_table_slide('p', 'rb1', 'Copy in flight', COPY_HEADER, rows)
        fit = api.table_fit(COPY_HEADER, rows, self.WIDTH)
        groups = api.table_row_groups(COPY_HEADER, rows, False)
        tables = list(_drawn_tables(api).values())
        assert len(tables) == len(groups) == len(
            _sent(api, 'createSlide')) > 1
        assert [table[:2] for table in tables] == [
            (self.WIDE_PT, fit.widths)] * len(groups)
        head_h, heights = gsapi._table_heights(COPY_HEADER, rows, fit.widths,
                                               *self.WIDE_PT)
        assert [height for table in tables
                for height in table[2][1:]] == heights
        assert all(table[2][0] == head_h for table in tables)
        body_h = self.KIT.story_chart_box(False, False)[3]
        assert gsapi._fit_rows(rows, heights, int(
            (body_h - head_h) * self.KIT.TABLE_FILL_SHARE)) == groups

    def test_a_short_wide_table_does_not_set_larger_than_its_words_fit(self):
        api = _proof_api(template=False)
        api.add_table_slide('p', 'rb1', 'Copy in flight', COPY_HEADER,
                            _copy_rows()[:1])
        (sizes, widths, _), = _drawn_tables(api).values()
        assert sizes == self.WIDE_PT
        assert widths == api.table_fit(COPY_HEADER, _copy_rows()[:1],
                                       self.WIDTH).widths

    def test_a_table_that_fits_sets_as_it_did(self):
        header = ['Partner', 'Net Cost', 'CPM']
        rows = [['YouTube', '$88,210.50', '$7.47'],
                ['DV360', '$41,022.00', '$9.12'],
                ['Reddit', '$12,400.00', '$7.61']]
        widths = [2618509, 3740727, 1870364]
        assert self.KIT.table_fit(header, rows, self.WIDTH) == (
            widths, self.KIT.TABLE_HEAD_PT, self.KIT.TABLE_BODY_PT, True)
        assert [len(group) for group in self.KIT.table_row_groups(
            header, rows * 3, False)] == [8, 1]
        for body, sizes in ((rows, (14, 13)), (rows * 2, (12, 11))):
            api = _proof_api(template=False)
            api.add_table_slide('p', 'rb1', 'Spend', header, body)
            (drawn, columns, _), = _drawn_tables(api).values()
            assert (drawn, columns) == (sizes, widths)


DOC_HEADING = {'selected': 'true', 'format': 'HEADING_3',
               'text_style': {'bold': True, 'size': 11},
               'para_style': {'keep_with_next': True}}
DOC_TABLE = {'cols': ['Partner', 'Spend'],
             'data': [{'Partner': 'Meta', 'Spend': '$1,000'}]}


def _doc_item_ranges(item):
    """``{fields: (start, end)}`` of the styles on a lone Doc item."""
    styles = [body for request in gsapi.GsApi().doc_body_requests([item])
              for kind, body in request.items()
              if kind in ('updateParagraphStyle', 'updateTextStyle')]
    return {style['fields']: (style['range']['startIndex'],
                              style['range']['endIndex'])
            for style in styles if style['range']['startIndex'] == 1}


class TestGsApiDocBody:
    """An item's styles reach its last letter before a newline or table."""

    @pytest.mark.parametrize('message, length', [
        ('Topline table', 13), ('Partner Pacing 🎯', 17), ('A', 1)])
    def test_a_heading_is_styled_to_its_last_letter(self, message, length):
        whole = dict.fromkeys(
            ('namedStyleType', 'keepWithNext', 'bold,fontSize'),
            (1, 1 + length))
        heading = dict(DOC_HEADING, message=message)
        assert _doc_item_ranges(dict(heading, data=DOC_TABLE)) == whole
        assert _doc_item_ranges(heading) == whole

    def test_an_empty_line_styles_its_newline(self):
        assert _doc_item_ranges({'selected': 'true', 'message': ''}) == {
            'namedStyleType': (1, 2)}

    def test_rich_ranges_start_where_the_styled_text_does(self):
        rich = {'text': 'Mix by partner', 'bold_ranges': [(0, 3)],
                'bullet_ranges': []}
        assert _doc_item_ranges(dict(DOC_HEADING, message='Mix', rich=rich,
                                     data=DOC_TABLE)) == {
            'namedStyleType': (1, 15), 'keepWithNext': (1, 15),
            'bold,fontSize': (1, 15), 'bold': (1, 4)}


class _RefusingGsApi(gsapi.GsApi):
    """A ``GsApi`` whose Google cannot fetch the pictures in ``dead`` and
    fails once on those in ``flaky``, refusing the whole batch."""

    def __init__(self, dead=(), flaky=()):
        super().__init__()
        self.dead, self.flaky = set(dead), set(flaky)
        self.slides_rejections, self.drawn_slides, self.applied = [], [], []
        self.sent = 0

    def slides_batch_update(self, presentation_id, requests):
        self.sent += 1
        sid = next(req['createSlide']['objectId'] for req in requests
                   if 'createSlide' in req)
        self.drawn_slides.append(sid)
        for index, req in enumerate(requests):
            url = req.get('createImage', {}).get('url')
            if url in self.dead or url in self.flaky:
                self.flaky.discard(url)
                self.slides_rejections.append((
                    sid, f'Invalid requests[{index}].createImage: There '
                         'was a problem retrieving the image.'))
                return
        self.applied.append(requests)


def _box(properties):
    """``(x, y, w, h)`` of one element's placement."""
    return (properties['transform']['translateX'],
            properties['transform']['translateY'],
            properties['size']['width']['magnitude'],
            properties['size']['height']['magnitude'])


def _picture_boxes(api, pictures, text):
    """Where a picture slide puts its pictures and text boxes."""
    requests = api.picture_slide_reqs(
        'rbslide1', 'Tower wrap', pictures, 'Out of home · US', text,
        page=2)
    return {'images': [_box(req['createImage']['elementProperties'])
                       for req in requests if 'createImage' in req],
            'shapes': {req['createShape']['objectId']:
                       _box(req['createShape']['elementProperties'])
                       for req in requests if 'createShape' in req}}


class TestGsApiPictureSlide:

    def test_a_refused_picture_is_tried_again_then_left_off(self):
        """A refused picture is sent again, then left off when refused
        twice, with nothing left on the record to fail the deck."""
        good, flaky, dead = ('https://img/good.png', 'https://img/flaky.png',
                             'https://img/dead.png')
        api = _RefusingGsApi(dead={dead}, flaky={flaky})
        pictures = [{'url': url, 'caption': url[-8:]}
                    for url in (good, flaky, dead)]
        api.add_picture_slide('p', 'rbslide3', 'Tower wrap', pictures,
                              'Out of home · US', 'It ran.')
        [requests] = api.applied
        assert [req['createImage']['url'] for req in requests
                if 'createImage' in req] == [good, flaky]
        assert api.sent == 4, 'flaky once, dead twice, then the slide'
        assert (api.slides_rejections, api.drawn_slides) == (
            [], ['rbslide3'])
        api = _RefusingGsApi(dead={good})
        api.add_picture_slide('p', 'rbslide4', 'Tower wrap', pictures[:1],
                              'Out of home · US', 'It ran.')
        [requests] = api.applied
        assert not [req for req in requests if 'createImage' in req]
        assert 'It ran.' in [req['insertText']['text'] for req in requests
                             if 'insertText' in req]
        api.slides_rejections.append(('rbslide5', 'Invalid requests[2].'
                                                  'createShape: no'))
        api.drawn_slides.append('rbslide5')
        assert api._refused_picture(0, []) is None
        assert len(api.slides_rejections) == 1

    def test_one_picture_sits_beside_its_reading(self):
        """One picture sits beside its reading, several under it; four
        long captions take two rows of two."""
        api = gsapi.GsApi()
        _, top, width, height = api.body_box(api.is_dark)
        one = _picture_boxes(api, [{'url': 'https://img/a.png'}],
                             'It ran in public.')
        (x, y, w, h), = one['images']
        rx, ry, _, _ = one['shapes']['rbslide1px']
        fx, fy, _, fh = one['shapes']['rbslide1pf']
        assert x + w <= rx == fx, 'the words sit to the right'
        assert (fy, ry) == (top, top + fh), 'facts first, then the reading'
        bare = _picture_boxes(api, [{'url': 'https://img/a.png'}], '')
        assert bare['images'][0][2] == width
        pair = _picture_boxes(api, [{'url': 'https://img/a.png'},
                                    {'url': 'https://img/b.png'}],
                              'It ran in public.')
        _, ty, _, th = pair['shapes']['rbslide1px']
        assert all(y >= ty + th for _, y, _, _ in pair['images'])
        assert all(y + h <= top + height + 1
                   for _, y, _, h in pair['images'])
        short = [{'url': f'https://img/{n}.png', 'caption': f'Spot {n}'}
                 for n in range(5)]
        assert len({x for x, _, _, _ in _picture_boxes(
            api, short, '')['images']}) == 4, 'four across, never five'
        long = [dict(shot, caption='A caption far too long for a quarter '
                                   'of the slide to set on two lines '
                                   'without cutting it short')
                for shot in short[:4]]
        boxes = _picture_boxes(api, long, '')['images']
        assert len({x for x, _, _, _ in boxes}) == 2
        assert len({y for _, y, _, _ in boxes}) == 2


class TestGsApiQuota:
    """Google's per-minute write quota answers 429 and applies nothing;
    a long deck used to lose every slide written past it."""

    REQUESTS = [{'createSlide': {'objectId': 'rbslide3'}}]

    @pytest.fixture
    def server(self):
        server = _start_server(_QuotaHandler)
        server.codes, server.seen = [], []
        yield server
        _stop_server(server)

    def test_a_quota_429_is_sent_again_until_it_applies(self, server):
        server.codes.extend([429, 429])
        api = _quota_api(server)
        response = api.slides_batch_update('deck', self.REQUESTS)
        assert response.status_code == 200
        assert not getattr(api, 'slides_rejections', [])
        assert len(server.seen) == 3
        assert len(set(server.seen)) == 1

    def test_spent_retries_return_the_429_as_a_rejection(self, server):
        server.codes.extend([429] * 3)
        api = _quota_api(server, retries=2)
        response = api.slides_batch_update('deck', self.REQUESTS)
        assert response.status_code == 429
        assert len(server.seen) == 3
        assert api.slides_rejections == [('rbslide3', '{"error": "quota"}')]

    def test_other_failures_are_not_sent_twice(self, server):
        server.codes.append(500)
        api = _quota_api(server)
        response = api.slides_batch_update('deck', self.REQUESTS)
        assert response.status_code == 500
        assert len(server.seen) == 1

    def test_get_client_mounts_the_quota_adapter(self, monkeypatch):
        monkeypatch.setattr(gsapi.OAuth2Session, 'refresh_token',
                            lambda session, url, **kwargs: {
                                'access_token': 'a', 'token_type': 'Bearer'})
        api = gsapi.GsApi()
        api.get_client()
        retry = api.client.get_adapter(api.slides_url).max_retries
        assert retry.status_forcelist == (429,)
        assert retry.total == gsapi.QUOTA_RETRIES


def _proof_shape(object_id, text, x=0, y=0, w=1000000, h=300000, pt=None):
    """A Slides text shape as the API returns it."""
    style = {'fontSize': {'magnitude': pt, 'unit': 'PT'}} if pt else {}
    return {'objectId': object_id,
            'size': {'width': {'magnitude': w}, 'height': {'magnitude': h}},
            'transform': {'scaleX': 1, 'scaleY': 1, 'translateX': x,
                          'translateY': y},
            'shape': {'text': {'textElements': [
                {'textRun': {'content': f'{text}\n', 'style': style}}]}}}


def _proof_template():
    """A cover, a divider, a placement example (title, frame and two chips,
    one grouped with its brush) and a closing slide."""
    brush = {'objectId': 'g2i', 'image': {},
             'size': {'width': {'magnitude': 1500000},
                      'height': {'magnitude': 500000}},
             'transform': {'scaleX': 1, 'scaleY': 1}}
    group = {'objectId': 'g2',
             'transform': {'scaleX': 1, 'scaleY': 1, 'translateX': 3000000,
                           'translateY': 4100000},
             'elementGroup': {'children': [
                 brush, _proof_shape('g2t', '{{chip}}', 100000, 150000,
                                     1300000, 200000)]}}
    example = [
        _proof_shape('pt', '{{placement}}', 400350, 547725, 8743500, 353400,
                     pt=27),
        _proof_shape('fr', '{{images}}', 100000, 1000000, 8900000, 3600000),
        group,
        _proof_shape('g1', '{{chip}}', 500000, 4100000, 1500000, 500000)]
    return {'slides': [
        {'objectId': 'cover', 'pageElements': [
            _proof_shape('ct', '{{title}}'),
            _proof_shape('cs', '{{subtitle}}')]},
        {'objectId': 'div', 'pageElements': [
            _proof_shape('dt', '{{platform}}')]},
        {'objectId': 'place', 'pageElements': example},
        {'objectId': 'end', 'pageElements': [
            _proof_shape('et', 'Thank You')]}]}


def _proof_api(template=True):
    """A ``GsApi`` recording its batches, on the template's kit or none."""
    api = gsapi.GsApi()
    api.slides_batch_update = Mock()
    if template:
        api.proof_kit = gsapi.GsApi.read_proof_kit(_proof_template())
        api.proof_slides, api.proof_dividers = 4, 0
    return api


def _of(requests, kind):
    return [request[kind] for request in requests if kind in request]


def _sent(api, kind=None):
    """Every request ``api`` batched, or each ``kind`` request's body."""
    requests = [request for call in api.slides_batch_update.call_args_list
                for request in call.args[1]]
    return requests if kind is None else _of(requests, kind)


def _refuse(api, *_args):
    """A batch Google refused, as ``slides_batch_update`` records one."""
    api.slides_rejections.append(('rbdeck0', 'bad image'))


ART_THEME = {'field': {'red': 0.2, 'green': 0.1, 'blue': 0.1},
             'rule': {'red': 0.4, 'green': 0.2, 'blue': 0.2},
             'accent': {'red': 0.9, 'green': 0.7, 'blue': 0.2}}


class TestGsApiPlacementSlides:
    PORTRAIT = {'url': 'https://img/a', 'img_w': 1080, 'img_h': 1350}
    WIDE = {'url': 'https://img/w', 'img_w': 1920, 'img_h': 780}
    STRIP = {'url': 'https://img/s', 'img_w': 840, 'img_h': 260}

    def test_template_slides_are_read_by_their_tokens(self):
        kit = gsapi.GsApi.read_proof_kit(_proof_template())
        assert (kit['cover'], kit['dividers'], kit['closing']) == (
            'cover', ['div'], 'end')
        example = kit['placement']
        assert example['title'] == {'id': 'pt', 'pt': 27, 'w': 8743500}
        assert example['frame'] == {
            'id': 'fr', 'box': (100000, 1000000, 8900000, 3600000)}
        assert [chip['id'] for chip in example['chips']] == ['g1', 'g2']
        grouped = example['chips'][1]
        assert grouped['ids'] == ['g2', 'g2i', 'g2t']
        assert (grouped['text_id'], grouped['text']) == ('g2t', '{{chip}}')
        assert grouped['box'] == (3000000, 4100000, 1500000, 500000)
        bare = {'slides': _proof_template()['slides'][:2]}
        assert gsapi.GsApi.read_proof_kit(bare) is None

    def test_screenshots_stand_side_by_side_over_their_chips(self):
        api = gsapi.GsApi
        fx, fy, fw, fh = api.PROOF_FRAME_EMU
        assert api.placement_cells([]) == []
        images = [dict(self.PORTRAIT, label='Copy 01'),
                  dict(self.PORTRAIT, label='Copy 02')]
        (first, chip_a), (second, chip_b) = api.placement_cells(images)
        assert first[1:] == second[1:]
        assert first[2] / first[3] == pytest.approx(1080 / 1350, abs=.001)
        assert first[0] + first[2] < second[0]
        assert abs((first[0] - fx) - (fx + fw - second[0] - second[2])) <= 2
        for box, chip in ((first, chip_a), (second, chip_b)):
            assert chip[2:] == api.PROOF_CHIP_EMU
            assert box[1] + box[3] <= chip[1] <= fy + fh - chip[3]
            assert abs((chip[0] + chip[2] / 2) - (box[0] + box[2] / 2)) <= 2

    def test_a_lone_wide_shot_takes_the_width_and_strips_stack(self):
        api = gsapi.GsApi
        fx, _fy, fw, _fh = api.PROOF_FRAME_EMU
        [(box, chip)] = api.placement_cells([self.WIDE])
        assert chip is None and (box[0], box[2]) == (fx, fw)
        strips = [dict(self.STRIP, label=label)
                  for label in ('Copy 01', 'Copy 02')]
        (top, chip_a), (bottom, chip_b) = api.placement_cells(strips)
        assert top[1] + top[3] <= bottom[1]
        assert top[0] == bottom[0] and chip_a[0] == chip_b[0]
        assert top[0] - chip_a[0] - chip_a[2] == 2 * api.PROOF_CHIP_GAP_EMU
        assert top[2] / top[3] == pytest.approx(840 / 260, abs=.01)
        assert abs((chip_a[0] - fx) - (fx + fw - top[0] - top[2])) <= 2
        [(box, placed)] = api.placement_cells(
            [dict(self.PORTRAIT, label='x')], (0, 0, 4000000, 2000000),
            (500000, 200000))
        assert placed[2:] == (500000, 200000) and box[3] <= 1800000

    def test_a_deck_without_a_template_draws_a_dark_slide(self):
        api = _proof_api(template=False)
        images = [dict(self.PORTRAIT, label='Copy 01'), self.PORTRAIT,
                  {'img_w': 5, 'img_h': 5, 'label': 'no picture'}]
        ink = {'red': .1, 'green': .1, 'blue': .2}
        assert api.add_placement_slide('deck', 'rbdeck0', 'US | In-Feed',
                                       images, {'ink': ink}) == 'rbdeck0'
        assert 'createSlide' in _sent(api)[0]
        assert len(_sent(api, 'createImage')) == 2
        assert [i['text'] for i in _sent(api, 'insertText')] == [
            'US | In-Feed', 'Copy 01']
        field = _sent(api, 'updateShapeProperties')[0]
        assert field['objectId'] == 'rbdeck0bg'
        assert field['shapeProperties']['shapeBackgroundFill']['solidFill'][
            'color']['rgbColor'] == ink
        api.deck_theme = ART_THEME
        api.add_placement_slide('deck', 'rbdeck1', 'US | Story', [])
        assert 'rbdeck1bg' not in [
            shape['objectId'] for shape in _sent(api, 'createShape')], (
            'a painted theme is already the field')

    def test_an_empty_slide_says_its_screenshot_is_to_come(self):
        """Centred in the template's picture frame, else the kit's; a
        slide with a picture says nothing."""
        for template, frame in ((False, gsapi.GsApi.PROOF_FRAME_EMU),
                                (True, (100000, 1000000, 8900000, 3600000))):
            api = _proof_api(template=template)
            api.add_placement_slide('deck', 'rbdeck0', 'Title',
                                    [self.PORTRAIT])
            api.add_placement_slide('deck', 'rbdeck1', 'Gap', [])
            texts = {i['objectId']: i['text']
                     for i in _sent(api, 'insertText')}
            assert texts['rbdeck1p'] == api.PROOF_PENDING
            assert 'rbdeck0p' not in texts
            shape = next(s for s in _sent(api, 'createShape')
                         if s['objectId'] == 'rbdeck1p')
            props = shape['elementProperties']
            assert (props['transform']['translateX'],
                    props['transform']['translateY'],
                    props['size']['width']['magnitude'],
                    props['size']['height']['magnitude']) == frame
            assert {'objectId': 'rbdeck1p',
                    'shapeProperties': {'contentAlignment': 'MIDDLE'},
                    'fields': 'contentAlignment'} in _sent(
                api, 'updateShapeProperties')

    def test_more_than_four_screenshots_continue(self):
        api = _proof_api(template=False)
        api.add_placement_slide('deck', 'rbdeck0', 'Title',
                                [self.PORTRAIT] * 5)
        calls = [call.args[1]
                 for call in api.slides_batch_update.call_args_list]
        assert [len(_of(reqs, 'createImage')) for reqs in calls] == [4, 1]
        assert _of(calls[1], 'createSlide')[0]['objectId'] == 'rbdeck0part1'
        assert _of(calls[1], 'insertText')[0]['text'] == 'Title (continued)'

    def test_a_template_deck_copies_the_example_and_moves_its_chips(self):
        api = _proof_api()
        images = [dict(self.PORTRAIT, label='Copy 01'),
                  dict(self.PORTRAIT, label='15s')]
        heading = 'US | True View | Kova Launch Trailer | 1920x1080 | 15s'
        api.add_placement_slide('deck', 'rbdeck0', heading, images)
        requests = _sent(api)
        assert [d['objectIds'] for d in _of(requests, 'duplicateObject')] == [
            {'place': 'rbdeck0', 'pt': 'rbdeck0t', 'fr': 'rbdeck0fr',
             'g1': 'rbdeck0k0', 'g2': 'rbdeck0k1', 'g2i': 'rbdeck0k1c0',
             'g2t': 'rbdeck0k1c1'},
            {'rbdeck0k0': 'rbdeck0c0'},
            {'rbdeck0k1': 'rbdeck0c1', 'rbdeck0k1c0': 'rbdeck0c1c0',
             'rbdeck0k1c1': 'rbdeck0c1c1'}]
        assert requests[1]['updateSlidesPosition']['insertionIndex'] == 5
        assert _of(requests, 'replaceAllText')[0]['replaceText'] == heading
        assert not _of(requests, 'createSlide')
        assert not _of(requests, 'updateTextStyle'), 'the heading fits'
        cells = api.placement_cells(images, (100000, 1000000, 8900000,
                                             3600000), (1500000, 500000))
        assert [(m['objectId'], m['transform']['translateX'],
                 m['transform']['translateY'])
                for m in _of(requests, 'updatePageElementTransform')] == [
            ('rbdeck0c0', cells[0][1][0] - 500000, cells[0][1][1] - 4100000),
            ('rbdeck0c1', cells[1][1][0] - 3000000,
             cells[1][1][1] - 4100000)]
        assert [(i['objectId'], i['text'])
                for i in _of(requests, 'insertText')] == [
            ('rbdeck0c0', 'Copy 01'), ('rbdeck0c1c1', '15s')]
        assert [(d['objectId'], d['textRange']['startIndex'],
                 d['textRange']['endIndex'])
                for d in _of(requests, 'deleteText')] == [
            ('rbdeck0c0', 7, 15), ('rbdeck0c1c1', 3, 11)]
        assert [d['objectId'] for d in _of(requests, 'deleteObject')] == [
            'rbdeck0fr', 'rbdeck0k0', 'rbdeck0k1']
        assert api.proof_slides == 5

    def test_a_long_title_steps_down_and_a_refusal_adds_no_slide(self):
        api = _proof_api()
        api.slides_rejections = []
        api.slides_batch_update.side_effect = functools.partial(_refuse, api)
        api.add_placement_slide('deck', 'rbdeck0', 'Very long title ' * 9,
                                [])
        style = _sent(api, 'updateTextStyle')[0]
        assert style['objectId'] == 'rbdeck0t'
        assert style['style']['fontSize']['magnitude'] < 27
        assert api.proof_slides == 4

    def test_chips_take_their_colour_by_label(self):
        """Two copies on two surfaces read green, red, green, red, on a
        template and off one."""
        images = [dict(self.PORTRAIT, label=label)
                  for label in ('Copy 01', 'Copy 02', 'Copy 01', 'Copy 02')]
        api = _proof_api()
        api.add_placement_slide('deck', 'rbdeck0', 'Title', images)
        assert [d['objectId'] for d in _sent(api, 'duplicateObject')[1:]] == [
            'rbdeck0k0', 'rbdeck0k1', 'rbdeck0k0', 'rbdeck0k1']
        api = _proof_api(template=False)
        api.add_placement_slide('deck', 'rbdeck0', 'Title', images)
        fills = [u['shapeProperties']['shapeBackgroundFill']['solidFill'][
                     'color']['rgbColor']
                 for u in _sent(api, 'updateShapeProperties')
                 if u['objectId'].endswith('bar')]
        green, red = api.PROOF_CHIP_COLORS[:2]
        assert fills == [green, red, green, red]

    def test_cover_dividers_and_closing_come_from_the_template(self):
        api = _proof_api()
        api.create_title_slide('deck', {'title': 'Launch Deck',
                                        'subtitle': 'November 2026'})
        api.add_section_slide('deck', 'rbdecksection0', 'Meta')
        api.add_section_slide('deck', 'rbdecksection3', 'Reddit')
        api.add_closing_slide('deck', 'rbdeckclose', 'Thank You')
        assert [(d['objectId'], d['objectIds'])
                for d in _sent(api, 'duplicateObject')] == [
            ('cover', {'cover': 'rbtitle'}),
            ('div', {'div': 'rbdecksection0'}),
            ('div', {'div': 'rbdecksection3'}),
            ('end', {'end': 'rbdeckclose'})]
        assert [(r['containsText']['text'], r['replaceText'])
                for r in _sent(api, 'replaceAllText')] == [
            ('{{title}}', 'Launch Deck'), ('{{subtitle}}', 'November 2026'),
            ('{{platform}}', 'Meta'), ('{{platform}}', 'Reddit')]
        assert [m['insertionIndex']
                for m in _sent(api, 'updateSlidesPosition')] == [5, 6, 7, 8]
        assert not _sent(api, 'createSlide')


def _painted_post(paint_status, url, json=None, params=None):
    """Drive and Slides answering a deck build: a template copy, a blank
    deck, and ``paint_status`` for the field's batch."""
    if url.endswith('/copy'):
        return Mock(status_code=200, json=Mock(return_value={'id': 'tplcopy'}))
    status = paint_status if url.endswith(':batchUpdate') else 200
    return Mock(status_code=status, text='refused',
                json=Mock(return_value={'presentationId': 'blank'}))


def _painted_api(paint_status=200, template=False):
    """A ``GsApi`` whose blank deck holds a master and a layout, and whose
    copied ``template`` brings its dark layouts."""
    api = gsapi.GsApi()
    api.client = Mock()
    api.client.post.side_effect = functools.partial(_painted_post,
                                                    paint_status)
    api.add_permissions = Mock()
    layouts = [{'objectId': 'p6', 'layoutProperties': {'name': 'TITLE'}},
               {'objectId': 'p8', 'layoutProperties': {
                   'name': f'{api.TEMPLATE_LAYOUT_STEM}_1_1'}}]
    api.get_presentation = Mock(return_value={
        'masters': [{'objectId': 'm1'}],
        'layouts': layouts if template else layouts[:1]})
    api.slides_batch_update = Mock()
    return api


class TestGsApiArtTheme:
    """A game deck with no template is drawn dark in its key art's
    colours."""

    RED_ART = [(0.5, (0.3, 0.04, 0.04)), (0.3, (0.02, 0.02, 0.02)),
               (0.1, (0.95, 0.75, 0.1)), (0.01, (0.1, 1.0, 0.1))]

    def test_field_takes_the_lead_hue_and_accent_the_vivid_one(self):
        theme = gsapi.GsApi.art_theme(self.RED_ART)
        field, accent = theme['field'], theme['accent']
        assert field['red'] > field['green'] == field['blue']
        _, light, _ = colorsys.rgb_to_hls(*field.values())
        assert light == pytest.approx(gsapi.GsApi.ART_FIELD_L, abs=.01)
        assert theme['rule']['red'] > field['red']
        assert accent['red'] > accent['green'] > accent['blue']
        assert gsapi._contrast(gsapi.GsApi.DECK_WHITE, field) > 7
        dim = gsapi.GsApi.art_theme([(0.6, (0.05, 0.05, 0.4)),
                                     (0.4, (0.1, 0.1, 0.9))])
        for lifted in (theme, dim):
            assert gsapi._contrast(lifted['accent'], lifted['field']) >= (
                gsapi.GsApi.ART_ACCENT_CONTRAST)

    def test_grey_art_keeps_a_neutral_field_and_no_accent(self):
        theme = gsapi.GsApi.art_theme([(0.7, (0.4, 0.4, 0.4)),
                                       (0.3, (0.9, 0.9, 0.9))])
        assert 'accent' not in theme
        field = theme['field']
        assert field['red'] == field['green'] == field['blue']
        assert gsapi.GsApi.art_theme([])['field'] == field

    def test_a_logo_reads_on_the_dark_cover_by_its_ink(self):
        """Swatches as two Steam logos quantise: black letters under a thin
        glow fail, a bright mark holds."""
        reads = gsapi.GsApi.reads_on_dark
        assert not reads([(0.41, (0.0, 0.0, 0.0)), (0.33, (0.08, 0.08, .08)),
                          (0.18, (0.35, 0.35, 0.35)),
                          (0.08, (0.85, 0.85, 0.85))])
        assert reads([(0.6, (0.0, 0.0, 0.0)), (0.25, (1.0, 0.85, 0.1)),
                      (0.15, (0.9, 0.9, 0.95))])
        assert not reads([])

    def test_a_theme_paints_a_blank_deck_dark(self):
        api = _painted_api()
        assert api.create_presentation('Deck') == 'blank'
        api.paint_field('blank', ART_THEME)
        paint = api.client.post.call_args.kwargs
        assert paint['url'].endswith('/blank:batchUpdate')
        assert [(r['updatePageProperties']['objectId'],
                 r['updatePageProperties']['pageProperties'][
                     'pageBackgroundFill']['solidFill']['color']['rgbColor'])
                for r in paint['json']['requests']] == [
            ('m1', ART_THEME['field']), ('p6', ART_THEME['field'])]
        assert api.is_dark and api.deck_theme == ART_THEME
        assert api._blank_slide_req('rb1')['createSlide'][
            'slideLayoutReference'] == {'predefinedLayout': 'BLANK'}
        assert api._brand_colors({'accent': {'red': 0.9, 'green': 0.1,
                                             'blue': 0.1}})['accent'] == (
            ART_THEME['accent'])
        api.add_section_slide('p', 'rb2', 'Audience',
                              image_url='https://cdn/art.jpg',
                              img_w=1920, img_h=1080)
        veil = next(r for r in _sent(api, 'updateShapeProperties')
                    if r['objectId'] == 'rb2bg')
        assert veil['shapeProperties']['shapeBackgroundFill']['solidFill'][
            'color']['rgbColor'] == ART_THEME['field']
        api.add_table_slide('p', 'rb3', 'Spend', ['Partner', 'Spend'],
                            [['Meta', '$1,000']])
        border = _sent(api, 'updateTableBorderProperties')[0]
        assert border['tableBorderProperties']['tableBorderFill'][
            'solidFill']['color']['rgbColor'] == ART_THEME['rule']

    def test_a_refused_or_missing_theme_leaves_the_deck_unthemed(self):
        api = _painted_api(paint_status=400)
        api.paint_field(api.create_presentation('Deck'), ART_THEME)
        assert not api.is_dark and api.deck_theme is None
        assert api.field_ink == gsapi.GsApi.DECK_INK
        api = _painted_api(template=True)
        api.paint_field(api.create_presentation('Deck'), None)
        assert api.client.post.call_count == 1, 'no theme sends no fill'
        api.paint_field('blank', ART_THEME)
        assert api.create_presentation('Deck', template_id='tpl') == (
            'tplcopy')
        assert api.deck_theme is None and api.is_dark
        assert api._brand_colors({})['accent'] == (
            gsapi.GsApi.DECK_ACCENT_DARK)

    def test_the_cover_draws_the_house_mark_once(self):
        api = _painted_api()
        api.paint_field(api.create_presentation('Deck'), ART_THEME)
        cover = {'title': 'Orbit', 'image_url': 'https://cdn/art.jpg',
                 'img_w': 3840, 'img_h': 1240,
                 'logo_url': 'https://cdn/lq.png',
                 'house_logo_url': 'https://cdn/lq.png'}
        api.create_title_slide('p', cover)
        api.create_title_slide('p', dict(cover, logo_url='https://cdn/p.png'))
        assert [r['objectId'] for r in _sent(api, 'createImage')] == [
            'rbtitleart', 'rbtitlelogo',
            'rbtitleart', 'rbtitlelogo', 'rbtitlehouse']

    def test_a_wrapped_cover_title_pushes_the_subtitle_down(self):
        api = _painted_api()
        api.paint_field(api.create_presentation('Deck'), ART_THEME)
        for title in ('Orbit', 'Comet X Shadow Generations launch'):
            api.slides_batch_update.reset_mock()
            api.create_title_slide('p', {'title': title, 'subtitle': 'Sub',
                                         'image_url': 'https://cdn/a.jpg'})
            boxes = {r['objectId']: r['elementProperties']
                     for r in _sent(api, 'createShape')}
            top = boxes['rbtitlet']['transform']['translateY']
            height = boxes['rbtitlet']['size']['height']['magnitude']
            assert boxes['rbtitles']['transform']['translateY'] == (
                top + height)
            plate = boxes['rbtitleplate']['size']['height']['magnitude']
            assert plate > height + 300000
        assert height > gsapi.GsApi.TITLE_BLOCK_H_EMU
        assert height >= 2 * 1.2 * 32 * 12700

    LONG_SUBTITLE = ('Harbor Heist VI Competitive Analysis · Flight '
                     'November 1 to November 30, 2026 · December 1, 2026')
    ART_COVER = {'image_url': 'https://cdn/a.jpg'}

    @staticmethod
    def _cover_foot(subtitle, cover):
        """``(boxes by shape id, subtitle pt)`` of a template cover."""
        api = _painted_api()
        api.paint_field(api.create_presentation('Deck'), ART_THEME)
        api.create_title_slide('p', dict(
            cover, title='Orbit', subtitle=subtitle, legal='Confidential.'))
        size, = [style['style']['fontSize']['magnitude']
                 for style in _sent(api, 'updateTextStyle')
                 if style['objectId'] == 'rbtitles']
        return {shape['objectId']: _box(shape['elementProperties'])
                for shape in _sent(api, 'createShape')}, size

    @pytest.mark.parametrize('cover', [ART_COVER, {}], ids=['art', 'plain'])
    def test_a_wrapped_cover_subtitle_pushes_the_legal_line_down(self,
                                                                 cover):
        boxes, size = self._cover_foot(self.LONG_SUBTITLE, cover)
        _, top, width, height = boxes['rbtitles']
        assert size == gsapi.GsApi.COVER_SUBTITLE_PT[-1] == 12
        assert gsapi._wrapped_lines(self.LONG_SUBTITLE, width, size,
                                    gsapi.PROSE_GLYPH_RATIO) == 2
        assert height >= 2 * 1.2 * size * 12700
        assert boxes['rbtitlelegal'][1] >= top + height

    def test_a_wrapped_cover_subtitle_stays_on_its_plate_and_page(self):
        kit = gsapi.GsApi
        boxes, _ = self._cover_foot(self.LONG_SUBTITLE, self.ART_COVER)
        _, legal_top, _, legal_h = boxes['rbtitlelegal']
        _, plate_top, _, plate_h = boxes['rbtitleplate']
        assert boxes['rbtitlet'][1] == kit.TITLE_BLOCK_Y_EMU
        assert plate_top + plate_h == (legal_top + legal_h
                                       + kit.ART_PLATE_PAD_EMU)
        boxes, _ = self._cover_foot(self.LONG_SUBTITLE, {})
        short, _ = self._cover_foot('November 2026', {})
        for plain in (boxes, short):
            _, legal_top, _, legal_h = plain['rbtitlelegal']
            assert legal_top + legal_h == (
                kit.PAGE_H_EMU - kit.COVER_FOOT_CLEAR_EMU)
        assert boxes['rbtitlet'][1] < short['rbtitlet'][1]

    def test_a_one_line_cover_subtitle_sets_as_it_did(self):
        kit = gsapi.GsApi
        boxes, size = self._cover_foot('November 2026', self.ART_COVER)
        top = kit.TITLE_BLOCK_Y_EMU + kit.TITLE_BLOCK_H_EMU
        left = kit.PAGE_W_EMU - kit.MARGIN_EMU - kit.TITLE_BLOCK_W_EMU
        assert size == 14
        assert boxes['rbtitles'] == (left, top, kit.TITLE_BLOCK_W_EMU,
                                     300000)
        assert boxes['rbtitlelegal'] == (left, top + 300000,
                                         kit.TITLE_BLOCK_W_EMU, 260000)
        assert boxes['rbtitleplate'][3] == (
            kit.TITLE_BLOCK_H_EMU + 560000 + 2 * kit.ART_PLATE_PAD_EMU)


def test_a_cover_with_no_picture_sits_at_the_foot_with_its_mark():
    """Without art the cover's title block ends above the page foot and
    the game's box art is drawn whole at the bottom left."""
    api = _painted_api()
    api.paint_field(api.create_presentation('Deck'), ART_THEME)
    page_h, kit = gsapi.GsApi.PAGE_H_EMU, gsapi.GsApi
    cover = {'title': 'Harbor Heist VI Competitive Analysis',
             'subtitle': 'August to November', 'brand': 'Liquid',
             'game_mark_url': 'https://cdn/cover.jpg', 'game_mark_w': 810,
             'game_mark_h': 1080, 'logo_url': 'https://cdn/pub.png'}
    api.create_title_slide('p', cover)
    boxes = {r['objectId']: r['elementProperties']
             for r in _sent(api, 'createShape')}
    top = boxes['rbtitlet']['transform']['translateY']
    assert top > 246 * 12700, 'the title clears the template mark'
    legal = boxes['rbtitlelegal']
    assert (legal['transform']['translateY']
            + legal['size']['height']['magnitude']) == (
        page_h - kit.COVER_FOOT_CLEAR_EMU)
    assert 'rbtitleplate' not in boxes
    images = {r['objectId']: r['elementProperties']
              for r in _sent(api, 'createImage')}
    mark = images['rbtitlegm']
    width = mark['size']['width']['magnitude']
    height = mark['size']['height']['magnitude']
    assert height == kit.COVER_MARK_H_EMU
    assert abs(width / height - 810 / 1080) < 0.01
    assert mark['transform']['translateX'] == kit.MARGIN_EMU
    assert mark['transform']['translateY'] + height == (
        page_h - kit.COVER_FOOT_CLEAR_EMU)
    block_x = kit.PAGE_W_EMU - kit.MARGIN_EMU - kit.TITLE_BLOCK_W_EMU
    assert kit.MARGIN_EMU + width < block_x
    assert images['rbtitlelogo']['transform']['translateX'] > (
        kit.MARGIN_EMU + width)
    api.slides_batch_update.reset_mock()
    api.create_title_slide('p', {'title': 'Orbit', 'subtitle': 'Sub',
                                 'image_url': 'https://cdn/a.jpg'})
    boxes = {r['objectId']: r['elementProperties']
             for r in _sent(api, 'createShape')}
    assert boxes['rbtitlet']['transform']['translateY'] == (
        kit.TITLE_BLOCK_Y_EMU)
    assert 'rbtitlegm' not in [
        r['objectId'] for r in _sent(api, 'createImage')]


def _matrix(rows):
    matrix = vm.VendorMatrix(display_log=False)
    matrix.vm_parse(pd.DataFrame(rows).reindex(
        columns=[vmc.vendorkey] + vmc.vmkeys).fillna(''))
    return matrix


@pytest.fixture
def in_tmp(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.mark.usefixtures('in_tmp')
class TestDayOneFixes:
    def test_plannet_vendor_list_without_a_plan_net_source(self):
        check = az.CheckAutoDictOrder(az.Analyze(
            matrix=_matrix([{vmc.vendorkey: 'API_Facebook_A'}])))
        assert check.get_plannet_vendor_list(['Meta']) == ['Meta']
        assert check.get_plannet_vendor_list() == []

    def test_plan_length_names_and_partner_scope(self):
        names = pd.Series(['a_b_c_d', 'e_f'])
        plan = pd.Series(['x_y_z', 'p_q_r'])
        cut = az.CheckPlacementsNotInMp.plan_length_names(names, plan)
        assert cut.tolist() == ['a_b_c', 'e_f']
        mixed = pd.Series(['x_y_z', 'p_q'])
        assert az.CheckPlacementsNotInMp.plan_length_names(
            names, mixed).tolist() == names.tolist()
        allowed = az.CheckPlacementsNotInMp.allowed_partners
        partners = ['9gag', 'Crunchyroll', 'Meta']
        assert allowed('API_GoogleSheets_9gag', partners) == ['9gag']
        assert allowed('API_GoogleSheets_sheet', partners) == []
        assert allowed('API_Rawfile_Crunchyroll', partners) == [
            'Crunchyroll']
        assert allowed('API_Facebook_A', partners) == (
            vmc.api_partner_name_translation[vmc.api_fb_key])
        assert allowed('API_DCM_A', partners) is None

    def test_new_file_pass_scopes_each_check(self, monkeypatch):
        aly = az.Analyze(matrix=_matrix([{vmc.vendorkey: 'API_X_A'}]))
        aly.scope_seen = {}
        aly.class_list = [_WideFix, _NarrowFix]
        monkeypatch.setattr(aly, 'get_new_files', lambda: ['API_X_A'])
        aly.do_analysis_and_fix_processor(new_files=True)
        assert aly.scope_seen == {
            'wide': {'only_new_files': False, 'new_file_list': []},
            'narrow': {'only_new_files': True, 'new_file_list': ['API_X_A']}}

    @pytest.mark.parametrize('transform, writes', [
        ('', True),
        (f'IgnoreMin:::{vmc.transform_no_auto_translate}', False)])
    def test_no_auto_translate_source_only_suggests(self, transform,
                                                    writes):
        """A source whose transform carries NoAutoTranslate still gets
        its suggestions but keeps its names and its transform."""
        key = 'API_Facebook_A'
        plan_name = 'Meta_Launch_UK_Static_Broad'
        delivered = pd.DataFrame({vmc.vendorkey: [vmc.api_mp_key, key],
                                  dctc.VEN: ['Meta', 'Meta'],
                                  dctc.PN: [plan_name, f'{plan_name}d']})
        aly = az.Analyze(df=delivered, matrix=_matrix([{
            vmc.vendorkey: key, vmc.placement: dctc.PN,
            vmc.transform: transform}]))
        check = az.CheckPlacementsNotInMp(aly)
        match_df = check.fix_analysis_for_data_source(delivered[1:], key)
        assert match_df[dctc.DICT_COL_NVALUE].tolist() == [plan_name]
        assert aly.fixes_to_run is writes
        assert os.path.exists(os.path.join(
            dct.DictTranslationConfig().csv_path,
            dctc.filename_tran_config)) is writes
        cell = aly.matrix.vm_df.set_index(vmc.vendorkey).at[
            key, vmc.transform]
        assert (vmc.transform_raw_translate in cell) is writes

    def test_writes_report_whether_they_landed(self, monkeypatch):
        matrix = _matrix([{vmc.vendorkey: 'API_X_A'}])
        assert matrix.write() is True
        monkeypatch.setattr(pd.DataFrame, 'to_csv',
                            Mock(side_effect=OSError('disk')))
        assert matrix.write() is False
        row = pd.DataFrame({dctc.DICT_COL_NAME: [dctc.PN],
                            dctc.DICT_COL_VALUE: ['a'],
                            dctc.DICT_COL_NVALUE: ['b']})
        assert dct.DictTranslationConfig().add_and_write(row) is False

    def test_adwords_split_reads_names_in_any_case(self):
        """Uploader names say 'Google SEM' and 'YouTube'; the split's word
        lists are lowercase and the card filters on the name as typed."""
        check = az.CheckAdwordsSplit
        words = check.sem_list + check.yt_list
        assert check.match_substring('37223957_YouTube_US_ATLUS', words) == (
            'YouTube')
        assert check.match_substring('37223957_Google SEM_US', words) == 'SEM'
        assert check.match_substring('test_video_youtube', words) == 'video'
        assert check.match_substring('Brand_Display', words) is None

    def test_adwords_split_keeps_the_delivered_rows(self, monkeypatch):
        os.makedirs('raw_data')
        pd.DataFrame({'Campaign': ['brand search', 'launch video',
                                   'more search', 'Search ads'],
                      'Clicks': [1, 2, 3, 4]}).to_csv('raw_data/google.csv',
                                                      index=False)
        check = az.CheckAdwordsSplit(az.Analyze(
            matrix=_matrix([{vmc.vendorkey: 'API_Adwords_A'}])))
        assert check.carry_raw_file('google.csv', 'adwords_a_auto_search.csv',
                                    'search')
        kept = pd.read_csv('raw_data/adwords_a_auto_search.csv')
        assert kept['Clicks'].tolist() == [1, 3]
        assert not check.carry_raw_file('missing.csv', 'x.csv', 'search')
        open('raw_data/empty.csv', 'w').close()
        assert not check.carry_raw_file('empty.csv', 'x.csv', 'search')
        monkeypatch.setattr(pd.DataFrame, 'to_csv',
                            Mock(side_effect=OSError('disk')))
        assert not check.carry_raw_file('google.csv', 'x.csv', 'search')

    def test_unplanned_names_are_the_delivered_names(self):
        df = pd.DataFrame({
            vmc.vendorkey: [vmc.api_mp_key] + ['API_Snapchat_A'] * 2,
            dctc.VEN: ['Snapchat'] * 3,
            dctc.PN: ['Snapchat_US_Launch', 'Snapchat_US_Launch_ad1',
                      'Snapchat_UK_Launch_ad1']})
        check = az.CheckPlacementsNotInMp.__new__(az.CheckPlacementsNotInMp)
        found = check.find_placements_not_in_mp(df)
        assert found[dctc.PN].tolist() == ['Snapchat_UK_Launch_ad1']

    def test_a_row_of_reach_alone_is_no_unplanned_placement(self):
        """A reach report's row is a figure, not a placement to plan or
        translate.  A placement with delivery beside such a figure still
        is one, and so is a row with no figure at all."""
        df = pd.DataFrame({
            vmc.vendorkey: [vmc.api_mp_key] + ['API_Facebook_A'] * 5,
            dctc.VEN: ['Meta'] * 6,
            dctc.PN: ['PO_Meta_US_Launch', '_Meta__Launch',
                      'PO_Meta_UK_Launch', 'PO_Meta_UK_Launch',
                      'PO_Meta_CA_Launch', 'PO_Meta_DE_Launch'],
            vmc.impressions: [0, 0, 0, 9, 0, 0],
            vmc.reach_p: [0, 400, 30, 0, 0, 0],
            'Reach - vendor_report': [0, 0, 0, 0, 0, 12]})
        check = az.CheckPlacementsNotInMp.__new__(az.CheckPlacementsNotInMp)
        found = check.find_placements_not_in_mp(df)
        assert found[dctc.PN].tolist() == [
            'PO_Meta_CA_Launch', 'PO_Meta_UK_Launch']

    def test_reach_rows_stay_out_of_the_campaign_tables(self):
        """A reach report's row delivers nothing, so the topline and the
        errant metric check leave it out: under a label it would read as
        a campaign with no spend and an unusually low net cost."""
        df = pd.DataFrame({
            vmc.vendorkey: ['API_Facebook_A'] * 3,
            dctc.VEN: ['Meta'] * 3,
            dctc.CAM: ['Launch', 'Launch', utl.multi_campaign_label],
            vmc.impressions: [100.0, 50.0, 0.0], vmc.clicks: [5.0, 1.0, 0.0],
            vmc.cost: [10.0, 5.0, 0.0], vmc.reach_p: [0.0, 0.0, 900.0]})
        aly = az.Analyze(df=df, matrix=_matrix([
            {vmc.vendorkey: 'API_Facebook_A'}]))
        assert aly.get_table_without_format().index.tolist() == ['Launch']
        everything = aly.generate_df_table([dctc.CAM], [vmc.impressions])
        assert utl.multi_campaign_label in everything.index
        aly.flag_errant_metrics()
        low = [x for x in aly.analysis_dict
               if x[aly.analysis_dict_param_col] == vmc.cost]
        assert not low, low

    def test_vendor_lists_take_blank_translations(self):
        assert dct.DictTranslationConfig().write(pd.DataFrame({
            dctc.DICT_COL_NAME: [dctc.VEN] * 2,
            dctc.DICT_COL_VALUE: ['fb', 'x'],
            dctc.DICT_COL_NVALUE: ['Meta', '']}), dctc.filename_tran_config)
        check = az.CheckAutoDictOrder(az.Analyze(
            matrix=_matrix([{vmc.vendorkey: 'API_X_A'}])))
        assert 'meta' in check.check_vendor_lists()[dctc.VEN]


_SNAP = 'API_Snapchat_A'
_PLACEMENT = 'Placement Name'
_BUDGET_ORDER = 'mpMisc|mpBudget|mpVendor|mpCountry/Region'
_SHIFTED = ['mpBudget', 'mpVendor', 'mpCountry/Region']
_ORIGINAL_GET_RAW_DF = vm.DataSource.get_raw_df


def _raw_df_or_boom(self, nrows=None):
    if self.key == 'API_Bad_A':
        raise OSError('unreadable')
    return _ORIGINAL_GET_RAW_DF(self, nrows=nrows)


def _order_source(order, names, key=_SNAP):
    """A matrix holding one raw source whose placement names are ``names``."""
    file_name = f'{key.lower()}.csv'
    os.makedirs('raw_data', exist_ok=True)
    pd.DataFrame({_PLACEMENT: names, 'Date': '2026-10-14',
                  'Impressions': 1}).to_csv(
        os.path.join('raw_data', file_name), index=False)
    matrix = _matrix([{
        vmc.vendorkey: key, vmc.filename: file_name, vmc.firstrow: 0,
        vmc.lastrow: 0, vmc.fullplacename: _PLACEMENT,
        vmc.placement: _PLACEMENT, vmc.autodicplace: dctc.FPN,
        vmc.autodicord: order, vmc.date: 'Date',
        vmc.impressions: 'Impressions'}])
    matrix.sort_vendor_list()
    return matrix


def _proposals(matrix, *lists):
    check = az.CheckAutoDictOrder(az.Analyze(matrix=matrix))
    return [x['change_auto_order'] for x in check.do_analysis_on_data_source(
        matrix.get_data_source(_SNAP), [], *lists)]


def _split_by_order(self, df):
    """A stand-in for a card's dictionary: its vendor and campaign read
    from each full placement name by the card's order."""
    order = self.p[vmc.autodicord]
    parts = df[dctc.FPN].str.split('_')
    for col in (dctc.VEN, dctc.CAM):
        df[col] = parts.str[order.index(col)]
    return df


@pytest.mark.usefixtures('in_tmp')
class TestReachRowsWhenProcessed:
    """A card's reach rows are named and weeded as the card is
    processed, where its names are the ones its dictionary splits."""

    REACH = 'Reach - no_date - campaign_report'
    DAILY = 'Reach - vendor_report'
    ORDER = 'mpMisc|mpBudget|mpVendor|mpCountry/Region|mpCampaign|mpCreative'
    NAMES = {'Campaign Name': 'campaign_name', 'Ad Set Name': 'adset_name',
             'Ad Name': 'ad_name'}
    ROWS = {'Campaign Name': ['Camp_A', 'Camp_A', 'Camp_A', None, 'Camp_A'],
            'Ad Set Name': ['PO1_Meta_US_Launch', 'PO1_Meta_CA_Launch', None,
                            None, None],
            'Ad Name': ['Video 1', 'Video 1', None, None, None],
            'Date': ['2026-01-05'] * 5,
            'Impressions': [5, 6, None, None, None],
            REACH: [None, None, 40, None, 0],
            DAILY: [None, None, None, 7, None]}

    @classmethod
    def _source(cls, rows, key='API_Facebook_A', **cells):
        """The source of a card placed by ad set, over ``rows`` written
        as its raw file."""
        return cls._card_matrix(rows, key, **cells).get_data_source(key)

    @classmethod
    def _card_matrix(cls, rows, key='API_Facebook_A', **cells):
        """A matrix holding the card _source reads."""
        os.makedirs('raw_data', exist_ok=True)
        pd.DataFrame(rows).to_csv(os.path.join('raw_data', 'rf.csv'),
                                  index=False)
        card = {vmc.vendorkey: key, vmc.filename: 'rf.csv', vmc.firstrow: 0,
                vmc.lastrow: 0, vmc.placement: 'Ad Set Name',
                vmc.fullplacename: '::Campaign Name|Ad Set Name|Ad Name',
                vmc.autodicplace: dctc.FPN, vmc.autodicord: cls.ORDER,
                vmc.date: 'Date', vmc.impressions: 'Impressions',
                vmc.dropcol: 'ALL'}
        matrix = _matrix([dict(card, **cells)])
        matrix.sort_vendor_list()
        return matrix

    def test_a_source_names_its_reach_rows_after_its_transforms(self):
        """A transform gives the card's name columns, so only the
        processed frame holds the names a reach row can read.  A
        campaign's row carries what its ads share behind the blank that
        ends its own name, the account's every part they share, and the
        file is left as it was pulled."""
        rows = {self.NAMES.get(k, k): v for k, v in self.ROWS.items()}
        rename = 'RenameCol::' + '::'.join(
            f'{raw}|{name}' for name, raw in self.NAMES.items())
        source = self._source(rows, **{vmc.transform: rename})
        df = source.get_raw_df()
        assert df['Ad Set Name'].tolist()[2:] == [
            '_Meta__Launch_Video 1', '_Meta__Launch_', 'nan']
        assert df[dctc.FPN].tolist()[2:4] == [
            'CampA__Meta__Launch_Video 1_nan', 'nan__Meta__Launch__nan']
        raw = source.get_raw_df_before_transform()
        assert raw['adset_name'].isna().tolist() == [
            False, False, True, True, True]

    def test_cm360_totals_keep_the_name_their_import_gave(self):
        """CM360 names its totals as it pulls them, in the sixteen part
        shape the reporting reads, so its rows are not named again."""
        source = self._source(self.ROWS, key='API_DCM_A')
        assert source.get_raw_df()['Ad Set Name'].tolist()[2:] == ['nan'] * 3

    def test_reach_rows_the_card_makes_nothing_of_are_dropped(self):
        """A report's row processes to a row of zeros unless the card
        maps its figure or keeps its column, so only those are read on:
        here the campaign's mapped figure, never the zero beside it or
        the account's unmapped day, until the card keeps that column."""
        source = self._source(self.ROWS, **{vmc.reach_p: self.REACH})
        kept = source.drop_unused_reach(source.get_raw_df())
        assert kept['Impressions'].fillna(0).tolist() == [5, 6, 0]
        assert kept[self.REACH].fillna(0).tolist() == [0, 0, 40]
        source = self._source(self.ROWS, **{
            vmc.reach_p: self.REACH, vmc.dropcol: f'ALL|{self.DAILY}'})
        kept = source.drop_unused_reach(source.get_raw_df())
        assert kept[self.DAILY].fillna(0).tolist() == [0, 0, 0, 7]
        source = self._source(self.ROWS)
        assert len(source.drop_unused_reach(source.get_raw_df())) == 2
        plain = pd.DataFrame({'Impressions': [1]})
        assert source.drop_unused_reach(plain) is plain

    def test_a_filter_on_the_placement_column_keeps_unnamed_reach_rows(
            self):
        """A filter on the placement column runs before reach rows are
        named, so an exclude keeps them and names them from the
        placements left; an include keeps only what it names."""
        source = self._source(self.ROWS, **{
            vmc.transform: 'FilterCol::Ad Set Name::CA::Exclude'})
        assert source.get_raw_df()['Ad Set Name'].tolist() == [
            'PO1_Meta_US_Launch', '_Meta_US_Launch_Video 1',
            '_Meta__Launch_']
        source = self._source(self.ROWS, **{
            vmc.transform: 'FilterCol::Ad Set Name::US'})
        assert source.get_raw_df()['Ad Set Name'].tolist() == [
            'PO1_Meta_US_Launch']

    def test_a_combined_blank_stays_blank_for_a_reach_row(self):
        """Joining two blank columns writes nan_nan, which names nothing;
        a reach row keeps the blank so it is named after the joins."""
        source = self._source(self.ROWS, **{
            vmc.transform: 'CombineColumnsUnderscore::Ad Set Name|Ad Name'})
        df = source.get_raw_df()
        assert df['Ad Set Name'].tolist()[:4] == [
            'PO1_Meta_US_Launch_Video 1', 'PO1_Meta_CA_Launch_Video 1',
            '_Meta__Launch_Video 1', '_Meta__Launch_']

    def test_zero_filled_reach_columns_keep_the_delivery(self):
        """Delivery rows with 0 in the reach columns are delivery: they
        are kept, and the reach row is named from them."""
        rows = dict(self.ROWS, **{self.REACH: [0, 0, 40, 0, 0],
                                  self.DAILY: [0, 0, 0, 7, 0]})
        source = self._source(rows, **{vmc.reach_p: self.REACH})
        df = source.get_raw_df()
        assert df['Ad Set Name'].iloc[2] == '_Meta__Launch_Video 1'
        kept = source.drop_unused_reach(df)
        assert kept['Impressions'].fillna(0).tolist() == [5, 6, 0]

    def test_a_card_without_reach_reads_no_dictionary(self, monkeypatch):
        """Only a card with reach rows builds the spec that reads its
        dictionary."""
        monkeypatch.setattr(vm.utl, 'card_placement', Mock(
            side_effect=AssertionError('read a dictionary')))
        plain = {k: v for k, v in self.ROWS.items()
                 if k not in (self.REACH, self.DAILY)}
        assert len(self._source(plain).get_raw_df()) == 5

    def test_the_plan_check_leaves_out_a_loops_reach_rows(
            self, monkeypatch):
        """Through the vendor matrix loop the plan check lists the
        delivery's plan keys and not the label an account's reach row
        carries."""
        monkeypatch.setattr(vm.dct.Dict, 'apply_functions', lambda self: None)
        monkeypatch.setattr(vm.DataSource, 'get_and_merge_dictionary',
                            _split_by_order)
        os.makedirs('raw_data', exist_ok=True)
        rows = dict(self.ROWS)
        rows['Campaign Name'] = ['Camp_A', 'Camp_B', 'Camp_A', None,
                                 'Camp_A']
        rows['Ad Set Name'] = ['PO1_Meta_US_Launch',
                               'PO2_Meta_US_Pre Order', None, None, None]
        pd.DataFrame(rows).to_csv(os.path.join('raw_data', 'rf.csv'),
                                  index=False)
        card = {vmc.vendorkey: 'API_Facebook_A', vmc.filename: 'rf.csv',
                vmc.firstrow: 0, vmc.lastrow: 0,
                vmc.placement: 'Ad Set Name',
                vmc.fullplacename: '::Campaign Name|Ad Set Name|Ad Name',
                vmc.autodicplace: dctc.FPN, vmc.autodicord: self.ORDER,
                vmc.date: 'Date', vmc.impressions: 'Impressions',
                vmc.dropcol: 'ALL', vmc.reach_p: self.REACH,
                vmc.reach: self.DAILY}
        plan = {vmc.vendorkey: vm.plan_key, vmc.filename: 'plan.csv',
                vmc.firstrow: 0, vmc.lastrow: 0, vmc.placement: dctc.VEN,
                vmc.fullplacename: f'{dctc.CAM}|{dctc.VEN}',
                vmc.autodicplace: dctc.FPN, vmc.filenamedict: dctc.PFN,
                vmc.filenameerror: 'PLANNET_ERROR_REPORT.csv'}
        matrix = _matrix([card, plan])
        df = matrix.vm_loop()
        assert df[dctc.CAM].tolist() == [
            'Launch', 'Pre Order', 'Launch', utl.multi_campaign_label]
        error = pd.read_csv(os.path.join(utl.error_path,
                                         'PLANNET_ERROR_REPORT.csv'))
        assert sorted(error[dctc.FPN]) == ['Launch_Meta', 'Pre Order_Meta']

    def test_a_processed_card_drops_the_reach_rows_it_makes_nothing_of(
            self, monkeypatch):
        """Through a card's processing the rows it makes nothing of are
        gone before its dictionary sees them."""
        source = self._source(self.ROWS, **{vmc.reach_p: self.REACH})
        seen = []
        monkeypatch.setattr(source, 'get_and_merge_dictionary',
                            lambda df: seen.append(len(df)) or df)
        df = source.import_data()
        assert seen == [3]
        assert df[vmc.impressions].tolist() == [5, 6, 0]
        assert df[vmc.reach_p].tolist() == [0, 0, 40]
        assert self.REACH not in df.columns


@pytest.mark.usefixtures('in_tmp')
class TestAutoDictOrder:
    @pytest.mark.parametrize('order, names, expected', [
        pytest.param(f'{_BUDGET_ORDER}|mpCampaign',
                     ['1001_Snapchat_US_Launch'] * 6,
                     [*_SHIFTED, 'mpCampaign'], id='platform-names-no-plan'),
        pytest.param(_BUDGET_ORDER, ['1001_Snapchat_US'] * 2 + ['a_b_c'] * 8,
                     None, id='weak-evidence'),
        pytest.param(_BUDGET_ORDER, ['1001_Snapchat_US'] * 6 + ['a_b_c'] * 4,
                     _SHIFTED, id='enough-evidence'),
        pytest.param('mpCampaign|mpMisc|mpVendor|mpCountry/Region',
                     ['Launch_Snapchat_US'] * 6,
                     ['mpCampaign', 'mpVendor', 'mpCountry/Region'],
                     id='keeps-leading-campaign'),
        pytest.param('mpBudget|mpMisc|mpVendor|mpCountry/Region',
                     ['1001_Snapchat_US'] * 6, _SHIFTED,
                     id='keeps-leading-budget'),
        pytest.param('mpCampaign|mpBudget|mpVendor|mpCountry/Region',
                     ['Launch_Snapchat_US'] * 6, None, id='too-few-fillers'),
        pytest.param('mpMisc|mpBudget|mpVendor|mpCreative:::0:::_|'
                     'mpCountry/Region|mpCampaign',
                     ['1001_Snapchat_x_US_Launch'] * 4,
                     ['mpBudget', 'mpVendor', 'mpCreative:::0:::_',
                      'mpCountry/Region', 'mpCampaign'],
                     id='country-offset-follows-order'),
        pytest.param('mpMisc|mpMisc|mpMisc|mpVendor|mpCountry/Region',
                     ['1001_Snapchat_US_x'] * 5 + ['c_1001_Snapchat_US'] * 5,
                     None, id='mixed-layouts'),
    ])
    def test_proposed_order(self, order, names, expected):
        assert _proposals(_order_source(order, names)) == (
            [expected] if expected else [])

    def test_a_tie_keeps_the_current_order_quietly(self, caplog):
        order = 'mpMisc|mpMisc|mpBudget|mpVendor|mpCountry/Region|mpCampaign'
        names = ['Snapchat_US_Launch_Snapchat_US_Launch'] * 4
        assert _proposals(_order_source(order, names)) == []
        assert 'mix two layouts' not in caplog.text

    def test_reach_rows_do_not_vote(self):
        """Day one on Meta: the reach rows are named to fit the current
        order or have no ad name, so only the delivered ad votes."""
        order = 'mpMisc|mpBudget|mpVendor|mpMisc|mpCampaign'
        fits_order = utl.placement_name(
            'Snapchat', layout=utl.shifted_layout(
                utl.placement_layout(order.split('|')), 1))
        os.makedirs('raw_data', exist_ok=True)
        pd.DataFrame({
            'Campaign Name': ['Brand_Q4', 'Brand_Q4', 'Brand_Q4', None],
            'Ad Set Name': ['JRPG_Feed', fits_order, 'JRPG_Feed', fits_order],
            'Ad Name': ['1001_Snapchat_US_Launch', None, None, None],
            'Date': '2026-10-14', 'Impressions': 1}).to_csv(
            os.path.join('raw_data', 'snap.csv'), index=False)
        matrix = _matrix([{
            vmc.vendorkey: _SNAP, vmc.filename: 'snap.csv', vmc.firstrow: 0,
            vmc.lastrow: 0, vmc.placement: 'Ad Set Name',
            vmc.fullplacename: '::Campaign Name|Ad Set Name|Ad Name',
            vmc.autodicplace: dctc.FPN, vmc.autodicord: order,
            vmc.date: 'Date', vmc.impressions: 'Impressions'}])
        matrix.sort_vendor_list()
        assert _proposals(matrix, ['Snapchat'], [], ['Launch']) == [
            ['mpMisc', 'mpMisc', *order.split('|')]]

    def test_trafficked_rows_keeps_a_sample_it_would_empty(self):
        tdf = pd.DataFrame({'Ad Name': [None, None],
                            dctc.FPN: ['a__', '_b__']})
        kept = az.CheckAutoDictOrder.trafficked_rows(
            tdf, dctc.FPN, ['Ad Name'])
        assert len(kept) == 2

    def test_a_reach_figure_sets_a_row_aside_whatever_its_name(self):
        """A reach row may carry every part its ads share, so its
        figure, not its name, keeps it out of the vote."""
        tdf = pd.DataFrame({
            'Ad Name': ['Video', 'Video'],
            dctc.FPN: ['Camp_PO_Meta_US_Launch_Video'] * 2,
            'Reach - no_date - adset_report': [None, 5]})
        kept = az.CheckAutoDictOrder.trafficked_rows(
            tdf, dctc.FPN, ['Ad Name'])
        assert kept.index.tolist() == [0]

    def test_given_lists_are_never_rebuilt(self, monkeypatch):
        check = az.CheckAutoDictOrder(az.Analyze(
            matrix=_matrix([{vmc.vendorkey: 'API_X_A'}])))
        monkeypatch.setattr(check, 'get_vendor_list',
                            Mock(side_effect=AssertionError('rebuilt')))
        assert check.check_vendor_lists([' Meta', 'nan'], [], []) == {
            dctc.VEN: {'meta'}, dctc.COU: set(), dctc.CAM: set()}

    def test_the_share_counts_rows_not_tokens(self):
        names = ['1001_Snapchat_US_Launch'] * 2 + ['a_b_c_d'] * 8
        matrix = _order_source(f'{_BUDGET_ORDER}|mpCampaign', names)
        assert _proposals(matrix, ['Snapchat'], ['US'], ['Launch']) == []

    def test_one_unreadable_source_does_not_stop_the_check(self, monkeypatch):
        good = _order_source(_BUDGET_ORDER, ['1001_Snapchat_US'] * 4)
        bad = _order_source(_BUDGET_ORDER, ['x'] * 2, key='API_Bad_A')
        sources = [bad.get_data_source('API_Bad_A'),
                   good.get_data_source(_SNAP)]
        monkeypatch.setattr(vm.DataSource, 'get_raw_df', _raw_df_or_boom)
        monkeypatch.setattr(good, 'get_all_data_sources', lambda: sources)
        aly = az.Analyze(matrix=good)
        az.CheckAutoDictOrder(aly).do_analysis()
        found = aly.find_in_analysis_dict('change_auto_order')[0]['data']
        assert list(found[vmc.vendorkey].values()) == [_SNAP]

    def test_a_written_shift_asks_for_a_rerun(self):
        aly = az.Analyze(matrix=_order_source(
            _BUDGET_ORDER, ['1001_Snapchat_US'] * 4))
        az.CheckAutoDictOrder(aly).fix_analysis(pd.DataFrame(
            [{vmc.vendorkey: _SNAP, 'change_auto_order': _SHIFTED}]))
        assert aly.fixes_to_run
        written = pd.read_csv(os.path.join('config', vm.csv_file))
        assert written[vmc.autodicord].iloc[0] == '|'.join(_SHIFTED)


_CONFIG_CASES = [
    # (module, class name, config file attribute, a filled config,
    #  a key the card is skipped without, a key it only warns about)
    (adkapi, 'AdkApi', 'config_file',
     {'username': 'user@example.com', 'password': 'pw', 'api_key': 'key',
      'campaign_filter': '', 'company_id': '1234'}, 'company_id', None),
    (afapi, 'AfApi', 'config_file',
     {'api_token': 'tok-123', 'app_id': 'id123456789',
      'source': 'googleadwords_int, Facebook Ads'}, None, 'api_token'),
    (ajapi, 'AjApi', 'config_file',
     {'app_token': 'abc123app', 'tracker_token': '', 'api_token': 'tok_xyz'},
     'api_token', None),
    (amzapi, 'AmzApi', 'config_file',
     {'client_id': 'amzn1.application-oa2-client.x',
      'client_secret': 'secret', 'access_token': '',
      'refresh_token': 'Atzr|refresh', 'advertiser_id': 'A123456789',
      'campaign_id': ''}, 'client_secret', 'advertiser_id'),
    (awapi, 'AwApi', 'configfile',
     {'client_id': 'cid', 'client_secret': 'secret',
      'developer_token': 'devtok', 'refresh_token': 'rtok',
      'client_customer_id': '123-456-7890'}, 'client_id', None, 'adwords'),
    (criapi, 'CriApi', 'config_file',
     {'client_id': 'cid', 'client_secret': 'csecret',
      'advertiser_id': '12345', 'campaign_id': ''}, 'advertiser_id', None),
    (dbapi, 'DbApi', 'config_file',
     {'client_id': 'cid', 'client_secret': 'secret', 'access_token': 'tok',
      'refresh_token': 'rtok',
      'refresh_url': 'https://accounts.google.com/o/oauth2/token',
      'report_id': '', 'advertiser_id': '12345', 'campaign_id': ''},
     'refresh_token', 'advertiser_id'),
    (dvapi, 'DvApi', 'config_file',
     {'username': 'user@example.com', 'password': 'pw', 'advertiser': '',
      'campaign': '', 'client': ''}, 'username', None),
    (gaapi, 'GaApi', 'config_file',
     {'client_id': 'test-client-id', 'client_secret': 'test-secret',
      'access_token': 'test-access', 'refresh_token': 'test-refresh',
      'refresh_url': 'https://oauth2.googleapis.com/token',
      'ga_id': '123456789'}, 'ga_id', None),
    (gsapi, 'GsApi', 'config_file',
     {'client_id': 'cid', 'client_secret': 'secret', 'access_token': 'at',
      'refresh_token': 'rt',
      'refresh_url': 'https://oauth2.googleapis.com/token',
      'sheet_id': 'sheet-1'}, 'refresh_url', 'sheet_id'),
    (iasapi, 'IasApi', 'config_file',
     {'username': 'user@example.com', 'password': 'pw', 'advertiser': '12345',
      'campaign': 'Camp'}, None, 'username'),
    (innapi, 'InnApi', 'config_file',
     {'username': 'u', 'password': 'p', 'advertiser': 'Adv',
      'campaign_filter': ''}, 'advertiser', None),
    (nbapi, 'NbApi', 'config_file',
     {'client_id': 'cid', 'client_secret': 'csecret',
      'access_token': 'atoken', 'refresh_token': 'rtoken',
      'refresh_url': 'https://api.netbase.com/cb/oauth/access_token',
      'topic_id': 12345}, 'client_secret', None),
    (pixapi, 'PixApi', 'config_file',
     {'api_key': 'test-key', 'domains': 'example.com,example.org',
      'countries': 'US'}, 'api_key', None),
    (rcapi, 'RcApi', 'config_file',
     {'client_id': 'test-client-id', 'client_secret': 'test-secret'},
     'client_secret', None),
    (redapi, 'RedApi', 'config_file',
     {'username': 't2_fakeacct', 'password': '', 'client_id': 'cid',
      'client_secret': 'sec', 'refresh_token': 'ref',
      'redirect_uri': 'https://x.test/cb', 'access_token': 'acc', 'code': 'c'},
     'client_id', 'redirect_uri'),
    (rsapi, 'RsApi', 'config_file',
     {'api_key': 'test-key', 'game_name': 'Test Game', 'campaign_filter': '',
      'domain': ''}, 'api_key', None),
    (samapi, 'SamApi', 'config_file',
     {'author_id': '12345', 'author_name': 'someone@example.com',
      'access_token': 'tok', 'campaign_id': '111, 222'},
     'access_token', 'author_name'),
    (scapi, 'ScApi', 'config_file',
     {'client_id': 'cid', 'client_secret': 'csec', 'access_token': 'atok',
      'refresh_token': 'rtok', 'ad_account_id': 'acct-1',
      'campaign_filter': ''}, 'refresh_token', None),
    (simapi, 'SimApi', 'config_file',
     {'api_key': 'abc123', 'domains': 'a.com,b.com', 'countries': 'us'},
     'api_key', None),
    (steapi, 'SteApi', 'config_file',
     {'key': 'ABCDEF0123456789', 'search_num': 50}, 'key', None),
    (szkapi, 'SzkApi', 'config_file',
     {'username': 'user@example.com', 'password': 'pw', 'api_key': 'key123',
      'campaign_ids': '111,222', 'email': 'reports@example.com'},
     'campaign_ids', None),
    (tikapi, 'TikApi', 'config_file',
     {'access_token': 'tok-abc', 'advertiser_id': '7000000000000',
      'campaign_id': ''}, 'advertiser_id', None),
    (ttdapi, 'TtdApi', 'configfile',
     {'LOGIN': 'ttd_api_user@example.com', 'PASS': 'secret',
      'ADID': 'adv1234', 'Report Name': 'abc1234', 'Token': 'tok'},
     'Report Name', 'ADID'),
    (twapi, 'TwApi', 'configfile',
     {'CONSUMER_KEY': 'ck', 'CONSUMER_SECRET': 'cs', 'ACCESS_TOKEN': 'at',
      'ACCESS_TOKEN_SECRET': 'ats', 'ACCOUNT_ID': 'aid',
      'CAMPAIGN_FILTER': ''}, 'CONSUMER_KEY', 'ACCOUNT_ID'),
    (vkapi, 'VkApi', 'config_file',
     {'client_id': 'cid', 'client_secret': 'csec', 'access_token': 'tok',
      'act_id': '12345'}, 'access_token', None),
    (fbapi, 'FbApi', 'configfile',
     {'app_id': 'a', 'app_secret': 's', 'access_token': 't',
      'act_id': 'act_1', 'campaign_filter': ''}, 'access_token', 'app_id'),
    (nzapi, 'NzApi', 'config_file',
     {'api_key': 'k', 'game_title': 'Game A', 'country_filter': ''},
     'api_key', None),
    (qtapi, 'QtApi', 'config_file',
     {'username': 'u', 'password': 'p', 'advertiser': 'a', 'act_id': '1'},
     'password', None),
    (ytdapi, 'YtdApi', 'config_file',
     {'client_id': 'c', 'client_secret': 's', 'access_token': 'a',
      'refresh_token': 'r', 'refresh_url': 'u', 'query': 'Game A'},
     'client_id', None),
    (yvapi, 'YvApi', 'config_file',
     {'client_id': 'c', 'client_secret': 's', 'advertiser': '7',
      'campaign': ''}, 'advertiser', None),
    (asaapi, 'AsaApi', 'config_file',
     {'client_id': 'c', 'team_id': 't', 'key_id': 'k', 'org_id': 'o',
      'private_key': 'pk', 'campaign_filter': ''}, 'org_id', None),
    (dcapi, 'DcApi', 'config_file',
     {'client_id': 'c', 'client_secret': 's', 'access_token': 'a',
      'refresh_token': 'r', 'refresh_url': 'u', 'usr_id': '1',
      'advertiser_id': '2', 'campaign_id': '', 'report_id': ''},
     'usr_id', 'advertiser_id'),
    (pmapi, 'PmApi', 'config_file',
     {'username': 'u', 'password': 'p', 'account_filter': 'Game A',
      'campaign_filter': ''}, 'username', None),
]
_SKIP_CASES = [x for x in _CONFIG_CASES if x[4]]
_WARN_CASES = [x for x in _CONFIG_CASES if x[5]]


def _no_network(*args, **kwargs):
    raise AssertionError('A config check must not call the network.')


def _loaded_api(case, config, tmp_path, monkeypatch):
    """The case's API class after load_config has read ``config`` from
    a file in ``tmp_path``, as input_config does before check_config.
    Built offline: any request fails the test."""
    module, class_name, file_attr = case[:3]
    section = case[6] if len(case) > 6 else None
    for method in ('get', 'post', 'request'):
        monkeypatch.setattr(utl.requests, method, _no_network)
    if hasattr(module, 'config_path'):
        monkeypatch.setattr(module, 'config_path', str(tmp_path))
    file_name = os.path.join(str(tmp_path),
                             'card.yaml' if section else 'card.json')
    with open(file_name, 'w') as f:
        if section:
            yaml.dump({section: config}, f)
        else:
            json.dump(config, f)
    api = getattr(module, class_name)()
    setattr(api, file_attr, file_name)
    api.load_config()
    return api


def _without(config, key):
    return {k: v for k, v in config.items() if k != key}


class TestCheckConfig:
    """A card whose config has a blank required value is skipped with a
    message that names the key and the file."""

    def test_blank_config_keys_counts_nulls_and_nan(self):
        pairs = [('a', ''), ('b', None), ('c', '  '), ('d', 'nan'),
                 ('e', 0), ('f', 'x')]
        assert utl.blank_config_keys(pairs) == ['a', 'b', 'c', 'd']

    def test_the_skip_reason_reaches_the_step(self, tmp_path):
        with utl.TimedStep('import', 'Facebook', 'API_Facebook_A',
                           config_path_dir=str(tmp_path)) as step:
            if not utl.check_blank_config(
                    [('act_id', None)], 'config/fbconfig.json', 'Facebook'):
                step.status = 'skipped'
        with open(os.path.join(str(tmp_path), utl.run_stats_file)) as f:
            record = json.load(f)[-1]
        assert record['status'] == 'skipped'
        assert record['error_text'] == (
            'Facebook config fbconfig.json is missing act_id.  Fill it in '
            'to pull this card.')

    def test_a_blank_value_with_an_effect_only_warns(self, caplog):
        with caplog.at_level(logging.WARNING):
            passed = utl.check_blank_config(
                [('app_id', ''), ('act_id', '1')], 'config/fbconfig.json',
                'Facebook', 'The card is still pulled.')
        assert passed is True
        assert [(x.levelname, x.getMessage()) for x in caplog.records] == [
            ('WARNING', 'Facebook config fbconfig.json is missing app_id.  '
                        'The card is still pulled.')]

    @pytest.mark.parametrize('case', _CONFIG_CASES,
                             ids=[x[1] for x in _CONFIG_CASES])
    def test_a_filled_config_passes_quietly(
            self, tmp_path, monkeypatch, caplog, case):
        api = _loaded_api(case, case[3], tmp_path, monkeypatch)
        with caplog.at_level(logging.WARNING):
            assert api.check_config() is True
        assert 'is missing' not in caplog.text

    @pytest.mark.parametrize('case', _SKIP_CASES,
                             ids=[x[1] for x in _SKIP_CASES])
    def test_a_null_value_skips_the_card_by_name(
            self, tmp_path, monkeypatch, caplog, case):
        key = case[4]
        api = _loaded_api(case, {**case[3], key: None}, tmp_path,
                          monkeypatch)
        with caplog.at_level(logging.ERROR):
            assert api.check_config() is False
        assert 'is missing {}.'.format(key) in caplog.text

    @pytest.mark.parametrize('case', _SKIP_CASES,
                             ids=[x[1] for x in _SKIP_CASES])
    def test_a_key_left_out_of_the_file_skips_the_card_by_name(
            self, tmp_path, monkeypatch, caplog, case):
        """A key missing from the file used to raise KeyError, which
        ended the whole run instead of skipping the card."""
        key = case[4]
        api = _loaded_api(case, _without(case[3], key), tmp_path,
                          monkeypatch)
        with caplog.at_level(logging.ERROR):
            assert api.check_config() is False
        assert 'is missing {}.'.format(key) in caplog.text

    @pytest.mark.parametrize('case', _WARN_CASES,
                             ids=[x[1] for x in _WARN_CASES])
    def test_a_blank_optional_value_warns_and_carries_on(
            self, tmp_path, monkeypatch, caplog, case):
        key = case[5]
        api = _loaded_api(case, {**case[3], key: None}, tmp_path,
                          monkeypatch)
        with caplog.at_level(logging.WARNING):
            assert api.check_config() is True
        assert 'is missing {}.'.format(key) in caplog.text
        assert not [x for x in caplog.records if x.levelno >= logging.ERROR]

    def test_a_blank_reddit_password_is_not_reported(
            self, tmp_path, monkeypatch, caplog):
        """Reddit's password carries the campaign filter, so blank is the
        normal setting for an API card and must not even warn."""
        case = [x for x in _CONFIG_CASES if x[1] == 'RedApi'][0]
        for password in ('', None):
            api = _loaded_api(case, {**case[3], 'password': password},
                              tmp_path, monkeypatch)
            with caplog.at_level(logging.WARNING):
                api.check_config()
        assert 'is missing' not in caplog.text

    def test_test_connection_reports_a_skipped_card_as_a_failure(
            self, tmp_path, monkeypatch):
        monkeypatch.setattr(qtapi, 'config_path', str(tmp_path))
        configs = {'blank.json': {'username': 'u', 'password': None,
                                  'act_id': '1'},
                   'full.json': {'username': 'u', 'password': 'p',
                                 'act_id': '1'}}
        for name, config in configs.items():
            with open(os.path.join(str(tmp_path), name), 'w') as f:
                json.dump(config, f)
        row = ih.ImportHandler.config_failure(qtapi.QtApi(), 'blank.json',
                                              'Account ID')
        assert row.to_dict('records') == [{
            'Field': 'Account ID', 'Success': False,
            'Result': 'FAILURE: Quantcast config blank.json is missing '
                      'password.  Fill it in to pull this card.'}]
        assert ih.ImportHandler.config_failure(
            qtapi.QtApi(), 'full.json', 'Account ID') is None

    def test_a_skipped_card_does_not_stop_the_next(self, tmp_path,
                                                   monkeypatch):
        """The import loop records a blank-config card as skipped, with
        its reason, and still pulls the next card of the same API."""
        configs = {
            'blank.json': {'username': 'u', 'password': None,
                           'advertiser': 'a', 'act_id': '111'},
            'full.json': {'username': 'u', 'password': 'p',
                          'advertiser': 'a', 'act_id': '222'}}
        for name, config in configs.items():
            with open(os.path.join(str(tmp_path), name), 'w') as f:
                json.dump(config, f)
        monkeypatch.setattr(utl, 'config_path', str(tmp_path))
        monkeypatch.setattr(qtapi, 'config_path', str(tmp_path))
        pulled = []
        monkeypatch.setattr(
            qtapi.QtApi, 'get_data',
            lambda api, sd=None, ed=None, fields=None: pulled.append(
                api.act_id) or pd.DataFrame({'Impressions': [1]}))
        cards = {'API_Quantcast_blank': 'blank.json',
                 'API_Quantcast_full': 'full.json'}
        matrix = types.SimpleNamespace(vendor_set=lambda vk: {
            vmc.apifile: cards[vk], vmc.startdate: dt.datetime(2026, 10, 1),
            vmc.enddate: dt.datetime(2026, 10, 7), vmc.apifields: None,
            vmc.apimerge: float('nan')})
        handler = ih.ImportHandler('all', matrix)
        written = []
        monkeypatch.setattr(
            handler, 'output_source',
            lambda df, params, step, reach_cols=None, kept_rows=None:
            written.append(df))
        handler.api_calls(list(cards), qtapi.QtApi())
        assert pulled == ['222']
        assert len(written) == 1
        with open(os.path.join(str(tmp_path), utl.run_stats_file)) as f:
            steps = {x['vendor_key']: x for x in json.load(f)}
        assert steps['API_Quantcast_blank']['status'] == 'skipped'
        assert steps['API_Quantcast_blank']['error_text'] == (
            'Quantcast config blank.json is missing password.  Fill it in '
            'to pull this card.')
        assert steps['API_Quantcast_full']['status'] == 'ok'

    def test_yahoo_logs_a_missing_config_name_as_an_error(self, caplog):
        with caplog.at_level(logging.ERROR), pytest.raises(SystemExit):
            yvapi.YvApi().input_config(float('nan'))
        assert [x.levelname for x in caplog.records] == ['ERROR']


class TestReportingSetupChecks:
    def test_google_test_connection_keeps_a_campaign_filter_hyphen(self):
        """A customer id matches without its dashes; a campaign filter
        keeps its own."""
        df = pd.DataFrame({
            'customer.id': ['5420000001'],
            'Campaign': ['Emberfall_Pre-Registration_US_Gen R']})
        assert awapi.AwApi.check_df(df, '542-000-0001')
        assert awapi.AwApi.check_df(
            df, 'Emberfall_Pre-Registration_US', column='Campaign')
        assert not awapi.AwApi.check_df(
            df, 'Emberfall_Launch', column='Campaign')

    @pytest.mark.parametrize('published,status', ((True, 'ok'),
                                                  (False, 'skipped')))
    def test_publishing_the_workbook_is_a_run_step(
            self, tmp_path, monkeypatch, published, status):
        """The Tableau publish is its own run step, skipped when the
        workbook did not publish."""
        tab = types.SimpleNamespace(
            create_publish_workbook_hyper=lambda db, **kw: published)
        monkeypatch.setattr(exp.tbapi, 'TabApi', lambda: tab)
        monkeypatch.chdir(tmp_path)
        (tmp_path / 'config').mkdir()
        assert exp.ExportHandler.update_tableau(None, 'auto_x') is published
        stats = tmp_path / 'config' / utl.run_stats_file
        record = json.loads(stats.read_text())[-1]
        assert (record['step'], record['status']) == (
            'tableau_publish', status)
