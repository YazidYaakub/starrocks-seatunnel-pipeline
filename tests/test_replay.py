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


RUN_V2 = "../tests/fixtures/run-v2-pass.json"
DRILL_V2 = "../tests/fixtures/drill-v2-pass.json"
LAYERS = ["Elasticsearch", "SeaTunnel", "Bronze", "dbt", "Silver", "Gold", "Superset",
          "Python cron", "Postgres", "Metabase"]


def diagram_labels(page) -> str:
    return page.eval_on_selector_all("#diagram .label text", "ts => ts.map(t => t.textContent).join(' ')")


@pytest.mark.parametrize("width", [1280, 360])
def test_version_2_diagram_shows_every_layer(browser, base_url, width):
    ctx = browser.new_context(viewport={"width": width, "height": 900})
    page = ctx.new_page()
    open_replay(page, base_url, RUN_V2)
    labels = diagram_labels(page)
    assert all(name in labels for name in LAYERS), labels
    assert "Bronze" in page.text_content("#diagram-title")
    # every label sits inside the diagram, none on top of another
    boxes = page.eval_on_selector_all("#diagram .label rect", "rs => rs.map(r => r.getBBox()).map(b => [b.x, b.y, b.width, b.height])")
    vb = page.eval_on_selector("#diagram", "s => [s.viewBox.baseVal.width, s.viewBox.baseVal.height]")
    for x, y, w, h in boxes:
        assert x >= 0 and y >= 0 and x + w <= vb[0] and y + h <= vb[1], (x, y, w, h)
    for i, a in enumerate(boxes):
        for b in boxes[i + 1:]:
            # boxes may touch (1 px), not cover each other
            overlap = (a[0] + 1 < b[0] + b[2] and b[0] + 1 < a[0] + a[2]
                       and a[1] + 1 < b[1] + b[3] and b[1] + 1 < a[1] + a[3])
            assert not overlap, (a, b)
    ctx.close()


def test_version_1_keeps_its_two_store_diagram(page, base_url):
    open_replay(page, base_url, RUN)
    labels = diagram_labels(page)
    assert "StarRocks" in labels and "Bronze" not in labels and "Superset" not in labels


def test_version_2_at_phone_width_has_no_horizontal_scroll(browser, base_url):
    ctx = browser.new_context(viewport={"width": 360, "height": 780})
    page = ctx.new_page()
    for rec in (RUN_V2, DRILL_V2):
        open_replay(page, base_url, rec)
        page.click("#tl li:first-child button")
        assert page.evaluate("document.documentElement.scrollWidth") <= 360
    ctx.close()


def test_version_2_reduced_motion_keeps_labels_and_moves_nothing(browser, base_url):
    ctx = browser.new_context(viewport={"width": 360, "height": 780}, reduced_motion="reduce")
    page = ctx.new_page()
    open_replay(page, base_url, RUN_V2)
    page.click('#speed [data-speed="2"]')
    page.click("#play")
    positions = []
    for _ in range(3):
        page.wait_for_timeout(700)
        positions.append(page.eval_on_selector_all("#diagram circle.packet", "cs => cs.map(c => c.getAttribute('cx'))"))
    assert all(p == positions[0] for p in positions) and len(positions[0]) <= 1
    assert all(name in diagram_labels(page) for name in LAYERS)
    ctx.close()


def test_version_2_batch_detail_shows_step_times_and_dbt_tests(page, base_url):
    open_replay(page, base_url, RUN_V2)
    page.click("#tl li:first-child button")
    steps = page.text_content("#detail-head .steps")
    assert "Bronze (SeaTunnel) 2.1 s" in steps and "Silver (dbt) 4.3 s" in steps and "Gold refresh 0.8 s" in steps
    assert "2 of 2 dbt tests passed" in steps


def test_version_2_race_has_three_bars_as_text(page, base_url):
    open_replay(page, base_url, RUN_V2)
    assert page.text_content("#bench-title") == "Same question, three ways"
    for q in page.query_selector_all("#race .q"):
        lanes = [l.text_content() for l in q.query_selector_all(".lane")]
        assert all(n in l for n, l in zip(("Silver SQL", "Gold", "Postgres"), lanes))
        assert all(" ms" in l for l in lanes)


def test_version_2_packets_pass_through_the_layers(page, base_url):
    open_replay(page, base_url, RUN_V2)
    page.click('#speed [data-speed="2"]')
    page.click("#play")
    ys = set()
    for _ in range(25):
        page.wait_for_timeout(250)
        ys.update(page.eval_on_selector_all("#diagram circle.packet:not(.small)",
                                            "cs => cs.map(c => Math.round(parseFloat(c.getAttribute('cx'))))"))
    # Batch packets were seen beyond Bronze (x 405) on the way to Gold (x 660)
    assert any(x > 500 for x in ys), sorted(ys)


def test_dashboard_load_panel_shows_both_tools_per_question_and_images(page, base_url):
    open_replay(page, base_url, RUN_V2)
    assert page.is_visible("#dash")
    per_question = [[l.text_content() for l in q.query_selector_all(".lane")]
                    for q in page.query_selector_all("#dash-race .q")]
    assert per_question == [["Superset60 ms", "Metabase150 ms"], ["Superset80 ms", "Metabase200 ms"]]
    imgs = page.query_selector_all("#dash-shots img")
    assert [i.get_attribute("alt").split(" ")[1] for i in imgs] == ["Superset", "Metabase"]
    for i in imgs:
        i.scroll_into_view_if_needed()  # loaded lazily, below the fold
    page.wait_for_function("[...document.querySelectorAll('#dash-shots img')].every((i) => i.naturalWidth > 0)")


def test_dashboard_panel_is_hidden_without_dashboard_times(page, base_url):
    open_replay(page, base_url, RUN)
    assert page.is_hidden("#dash")
