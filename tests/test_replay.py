"""Browser tests for the Replay, run against checker-passing sample Recordings."""
import functools
import http.server
import json
import threading
from pathlib import Path
from urllib.parse import urlsplit

import pytest

sync_api = pytest.importorskip("playwright.sync_api")

ROOT = Path(__file__).resolve().parents[1]
RUN = "../tests/fixtures/incremental-pass.json"
DRILL = "../tests/fixtures/drill-pass.json"


@pytest.fixture(scope="module")
def base_url():
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(ROOT))
    http.server.SimpleHTTPRequestHandler.log_message = lambda *a: None
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/replay/"
    server.shutdown()


@pytest.fixture(scope="module")
def browser():
    with sync_api.sync_playwright() as p:
        try:
            b = p.chromium.launch()
        except sync_api.Error:
            b = p.chromium.launch(channel="chrome")  # local fallback: the installed Chrome
        yield b
        b.close()


@pytest.fixture
def page(browser):
    ctx = browser.new_context(viewport={"width": 1280, "height": 900})
    pg = ctx.new_page()
    errors = []
    pg.on("pageerror", lambda e: errors.append(str(e)))
    yield pg
    ctx.close()
    assert not errors, errors


def open_replay(page, base_url, recording=RUN):
    page.goto(f"{base_url}?recording={recording}")
    page.wait_for_selector("#play:not([disabled])")


def progress(page) -> float:
    return page.eval_on_selector("#progress-bar", "e => parseFloat(e.style.width) || 0")


def test_play_and_pause(page, base_url):
    open_replay(page, base_url)
    page.click("#play")
    page.wait_for_timeout(1200)
    assert page.get_attribute("#play", "aria-pressed") == "true"
    assert progress(page) > 0
    page.click("#play")
    assert page.get_attribute("#play", "aria-pressed") == "false"
    paused_at = progress(page)
    page.wait_for_timeout(600)
    assert progress(page) == paused_at


def test_speed_changes_the_pace(page, base_url):
    open_replay(page, base_url)
    page.click("#play")
    page.wait_for_timeout(1000)
    page.click("#play")
    at_1x = progress(page)
    page.click('#speed [data-speed="2"]')
    assert page.get_attribute('#speed [data-speed="2"]', "aria-checked") == "true"
    page.click("#play")
    page.wait_for_timeout(1000)
    page.click("#play")
    assert progress(page) - at_1x > at_1x * 1.5


def test_playback_takes_60_to_90_seconds(page, base_url):
    open_replay(page, base_url)
    total = page.text_content("#elapsed").split("/")[1].strip()
    minutes, seconds = map(int, total.split(":"))
    assert 60 <= minutes * 60 + seconds <= 90


def test_state_is_available_as_text(page, base_url):
    open_replay(page, base_url)
    page.click('#speed [data-speed="2"]')
    before = page.text_content("#status")
    page.click("#play")
    page.wait_for_function("t => document.querySelector('#status').textContent !== t", arg=before, timeout=15000)
    assert "Batch" in page.text_content("#status") or "Legacy" in page.text_content("#status")
    assert page.get_attribute("#status", "aria-live") == "polite"
    assert " ms" in page.text_content("#race")


def test_batch_details(page, base_url):
    open_replay(page, base_url)
    page.click("#tl li:first-child button")
    page.wait_for_selector("#detail:not([hidden])")
    assert page.get_attribute("#tl li:first-child button", "aria-expanded") == "true"
    assert "Batch 1" in page.text_content("#detail-head")
    assert page.text_content("#pane-log").strip()
    page.click("#tab-job")
    assert page.is_visible("#pane-job") and page.is_hidden("#pane-log")
    assert page.text_content("#pane-job").strip()
    page.click("#tab-ddl")
    page.wait_for_function("document.querySelector('#pane-ddl').textContent.includes('CREATE TABLE')")


def test_drill_toggle(page, base_url):
    open_replay(page, base_url, "../recordings/run.json")
    assert page.is_hidden("#drill")
    page.click('#kind [data-recording="../recordings/drill.json"]')
    page.wait_for_selector("#drill:not([hidden])")
    assert "drill.json" in page.url
    assert page.locator("#late tbody tr").count() == 2
    assert "crashed" in page.text_content("#tl")


def test_drill_fixture(page, base_url):
    open_replay(page, base_url, DRILL)
    assert page.is_visible("#drill")
    assert page.locator("#tl li.failed").count() == 1


def test_no_horizontal_scroll_at_phone_width(browser, base_url):
    ctx = browser.new_context(viewport={"width": 360, "height": 780})
    page = ctx.new_page()
    for rec in (RUN, "../recordings/drill.json"):
        open_replay(page, base_url, rec)
        page.click("#tl li:first-child button")
        assert page.evaluate("document.documentElement.scrollWidth") <= 360
    ctx.close()


def test_reduced_motion_draws_no_moving_packets(browser, base_url):
    ctx = browser.new_context(viewport={"width": 1280, "height": 900}, reduced_motion="reduce")
    page = ctx.new_page()
    open_replay(page, base_url)
    page.click('#speed [data-speed="2"]')
    page.click("#play")
    positions = []
    for _ in range(4):
        page.wait_for_timeout(700)
        positions.append(page.eval_on_selector_all("#diagram circle.packet", "cs => cs.map(c => c.getAttribute('cx'))"))
    # a crashed Batch may leave a still marker; nothing travels along the wires
    assert all(p == positions[0] for p in positions) or not any(positions)
    assert len(positions[0]) <= 1
    assert progress(page) > 0
    ctx.close()


def test_rejects_an_unknown_schema_version(page, base_url):
    rec = json.loads((ROOT / "tests/fixtures/incremental-pass.json").read_text())
    rec["schema_version"] = 99
    page.route(lambda url: urlsplit(url).path.endswith("/tests/fixtures/future.json"), lambda route: route.fulfill(json=rec))
    page.goto(f"{base_url}?recording=../tests/fixtures/future.json")
    page.wait_for_selector("#error:not([hidden])")
    assert "version 99" in page.text_content("#error")
    assert page.is_disabled("#play")


def test_published_log_shows_job_lines_first(page, base_url):
    page.goto(base_url + "?recording=../recordings/run.json")
    page.wait_for_selector("#play:not([disabled])")
    page.click("#tl li:nth-child(3) button")
    page.wait_for_selector("#detail:not([hidden])")
    key = page.text_content("#pane-log .log-key")
    assert "turned from state" in key and "TaskLocation" not in key
    assert page.is_hidden("#pane-log details pre")
    page.click("#pane-log summary")
    assert "TaskLocation" in page.text_content("#pane-log details pre")


def test_plays_a_version_2_recording(page, base_url):
    page.goto(base_url + "?recording=../tests/fixtures/run-v2-pass.json")
    page.wait_for_selector("#play:not([disabled])")
    page.click("#play")
    page.wait_for_function("document.querySelector('#play').getAttribute('aria-pressed') === 'true'")
