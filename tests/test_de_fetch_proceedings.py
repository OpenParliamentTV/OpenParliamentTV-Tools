"""DE proceedings downloader: list paging, early stop, and refusing non-protocols.

The Bundestag opendata list is not strictly newest-first (21108 was once listed
above 21109), renders each entry twice per page, and may answer with a 303 to a
bot challenge. All network access is replaced by a fake PoolManager.
"""

from __future__ import annotations

import logging
import re

import pytest

from optv.parliaments.DE.scraper import fetch_proceedings as fp

PAGE_SIZE = 10


def _url(sid: str) -> str:
    return f"https://www.bundestag.de/resource/blob/{1000000 + int(sid)}/{sid}.xml"


def _page(sids: list[str]) -> bytes:
    # Each entry appears twice, like the real list view + table template.
    items = "".join(f'<li><a href="{_url(s)}">Plenarprotokoll {s}</a></li>' for s in sids)
    rows = "".join(f'<tr><td><a href="{_url(s)}">{s}</a></td></tr>' for s in sids)
    return f"<div><ul>{items}</ul><table>{rows}</table></div>".encode()


def _xml(sid: str, sitzung: int | None = None) -> bytes:
    nr = int(sid[2:]) if sitzung is None else sitzung
    return (f'<?xml version="1.0" encoding="UTF-8"?>\n'
            f'<dbtplenarprotokoll wahlperiode="{sid[:2]}" sitzung-nr="{nr}">'
            f'<sitzungsverlauf/></dbtplenarprotokoll>\n').encode()


class _Response:
    def __init__(self, status: int = 200, data: bytes = b"", headers: dict | None = None):
        self.status = status
        self.data = data
        self.headers = headers or {}


CHALLENGE = _Response(303, b"", {"Location": "/.enodia/challenge?redirect=%2Fx"})


class _FakeHttp:
    """List pages by offset (lists of session ids, or a _Response), blobs by session id."""

    def __init__(self, listing: list[str] | _Response, blobs: dict | None = None):
        self.listing = listing
        self.blobs = blobs or {}
        self.list_offsets: list[int] = []
        self.downloads: list[str] = []

    def request(self, method, url, redirect=True, **kw):
        assert method == "GET"
        assert redirect is False, "redirects must not be followed"
        m = re.search(r"/opendata/[^?]+\?noFilterSet=true&offset=(\d+)$", url)
        if m:
            offset = int(m.group(1))
            self.list_offsets.append(offset)
            if isinstance(self.listing, _Response):
                return self.listing
            chunk = self.listing[offset:offset + PAGE_SIZE]
            return _Response(data=_page(chunk) if chunk else b"\n")
        sid = re.search(r"/(\d{5})\.xml$", url).group(1)
        self.downloads.append(sid)
        blob = self.blobs.get(sid, _xml(sid))
        return blob if isinstance(blob, _Response) else _Response(data=blob)


@pytest.fixture
def run(monkeypatch, tmp_path):
    def _run(http: _FakeHttp, cached=(), fullscan=False):
        for sid in cached:
            (tmp_path / f"{sid}-proceedings.xml").write_bytes(
                fp._with_source_pi(_xml(sid), _url(sid)))
        monkeypatch.setattr(fp.urllib3, "PoolManager", lambda: http)
        created = fp.download_plenary_protocols(str(tmp_path), fullscan=fullscan, period=21)
        return [path.name[:5] for path, _ in created]
    return _run


def _sids(newest: int, count: int) -> list[str]:
    return [f"21{n:03d}" for n in range(newest, newest - count, -1)]


def test_reordered_head_still_fetches_the_missing_protocol(run, tmp_path):
    # Regression: 21108 listed above 21109 and already cached used to stop the
    # scan before 21109 was ever looked at.
    listing = ["21108", "21109", "21107"] + _sids(106, 17)
    http = _FakeHttp(listing)
    created = run(http, cached=["21108", "21107"] + _sids(106, 17))
    assert created == ["21109"]
    assert http.list_offsets == [0]
    stored = (tmp_path / "21109-proceedings.xml").read_bytes()
    assert stored.splitlines()[1] == f'<?source url="{_url("21109")}"?>'.encode()


def test_steady_state_is_one_list_request(run):
    listing = _sids(109, 25)
    http = _FakeHttp(listing)
    assert run(http, cached=listing) == []
    assert http.list_offsets == [0]
    assert http.downloads == []


def test_cold_cache_pages_through_by_entry_count(run):
    listing = _sids(30, 30)
    http = _FakeHttp(listing)
    created = run(http)
    assert sorted(created) == sorted(listing)
    # Offsets count entries (10 per page), not the doubled links.
    assert http.list_offsets == [0, 10, 20, 30]


def test_full_scan_visits_every_page(run):
    listing = _sids(30, 30)
    http = _FakeHttp(listing)
    assert run(http, cached=listing, fullscan=True) == []
    assert http.list_offsets == [0, 10, 20, 30]


def test_challenge_on_list_is_a_warning_not_an_empty_list(run, tmp_path, caplog):
    http = _FakeHttp(CHALLENGE)
    with caplog.at_level(logging.WARNING):
        assert run(http) == []
    assert "enodia" in caplog.text
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("blob", [
    CHALLENGE,
    _Response(200, b"<!DOCTYPE html><html><body>Please wait</body></html>"),
    _Response(200, _xml("21109")[:60]),  # truncated
])
def test_non_protocol_download_is_not_stored(run, tmp_path, blob):
    http = _FakeHttp(["21109", "21108"], blobs={"21109": blob})
    assert run(http, cached=["21108"]) == []
    assert not (tmp_path / "21109-proceedings.xml").exists()
    assert not list(tmp_path.glob("*.part"))


def test_challenge_on_download_stops_the_run(run):
    http = _FakeHttp(["21110", "21109", "21108"], blobs={"21110": CHALLENGE})
    assert run(http, cached=["21108"]) == []
    assert http.downloads == ["21110"]


def test_wrong_session_is_rejected(run, tmp_path):
    http = _FakeHttp(["21081", "21080"], blobs={"21081": _xml("21081", sitzung=80)})
    assert run(http, cached=["21080"]) == []
    assert not (tmp_path / "21081-proceedings.xml").exists()
    assert not list(tmp_path.glob("*.part"))


def test_source_pi_goes_after_xml_declaration_or_first():
    url = "https://example.org/x.xml"
    pi = f'<?source url="{url}"?>\n'.encode()
    with_decl = b'\xef\xbb\xbf<?xml version="1.0"?>\n<root/>\n'
    assert fp._with_source_pi(with_decl, url) == b'\xef\xbb\xbf<?xml version="1.0"?>\n' + pi + b"<root/>\n"
    assert fp._with_source_pi(b"<root/>\n", url) == pi + b"<root/>\n"


# --------------------------------------------------------------------------- #
# Preliminary protocols
# --------------------------------------------------------------------------- #

from datetime import date, timedelta  # noqa: E402
import json  # noqa: E402

TODAY = date(2026, 12, 18)


def _prelim(sid: str, sentence: str = "wird am 15. Dezember 2026 veröffentlicht.",
            element: str = '<p klasse="Ende">{}</p>', number: int | None = None) -> bytes:
    """A preliminary protocol of ``sid``: like _xml, plus the sentence naming the final's day."""
    nr = int(sid[2:])
    text = (f"Der gesamte und damit endgültige Stenografische Bericht der "
            f"{nr if number is None else number}. Sitzung {sentence}")
    return (f'<?xml version="1.0" encoding="UTF-8"?>\n'
            f'<dbtplenarprotokoll wahlperiode="{sid[:2]}" sitzung-nr="{nr}">'
            f'<sitzungsverlauf>{element.format(text)}</sitzungsverlauf></dbtplenarprotokoll>\n').encode()


@pytest.mark.parametrize("data, expected", [
    (_prelim("21115"), date(2026, 12, 15)),
    (_prelim("20073", "wird 6. Dezember 2022 veröffentlicht."), date(2022, 12, 6)),
    (_prelim("19074", "wird am 22. Januar 2019 \u00adveröffentlicht."), date(2019, 1, 22)),
    (_prelim("20109", "wird am 20. Juni 2023 veröffentlicht.", number=108), date(2023, 6, 20)),
    (_prelim("19107", "wird am 2. Juli 2019 veröffentlicht.",
             element='<ivz-eintrag-inhalt>({})</ivz-eintrag-inhalt>'), date(2019, 7, 2)),
    (_prelim("21059", "wird am 3. März 2026 veröffentlicht."), date(2026, 3, 3)),
    (_prelim("21115", "wird demnächst veröffentlicht."), date.min),
    (_xml("21115"), None),
    (_xml("21115").replace(b"<sitzungsverlauf/>",
                           "<p>Die endgültige Entscheidung fällt morgen.</p>".encode()), None),
])
def test_final_due_reads_the_announced_day(tmp_path, data, expected):
    path = tmp_path / "x-proceedings.xml"
    path.write_bytes(data)
    assert fp.final_due(path) == expected


class _Refresh:
    """Cached protocols in a data directory layout, and refresh runs over them with a fake server."""

    def __init__(self, tmp_path, monkeypatch):
        self.proceedings = tmp_path / "original" / "proceedings"
        self.proceedings.mkdir(parents=True)
        self.cache = tmp_path / "cache"
        self.monkeypatch = monkeypatch

    def cache_protocol(self, sid: str, data: bytes, with_source: bool = True) -> None:
        stored = fp._with_source_pi(data, _url(sid)) if with_source else data
        (self.proceedings / f"{sid}-proceedings.xml").write_bytes(stored)

    def stored(self, sid: str) -> bytes:
        return (self.proceedings / f"{sid}-proceedings.xml").read_bytes()

    def queued(self) -> list[str]:
        queue = self.cache / fp.UPGRADES_FILE
        return queue.read_text().split() if queue.exists() else []

    def state(self) -> dict:
        return json.loads((self.cache / fp.PRELIMINARY_STATE_FILE).read_text())

    def __call__(self, http: _FakeHttp, today: date = TODAY, period: int = 21) -> list[str]:
        self.monkeypatch.setattr(fp.urllib3, "PoolManager", lambda: http)
        return fp.refresh_preliminary_protocols(self.proceedings, self.cache, period,
                                                today=today, delay=0)


@pytest.fixture
def refresh(tmp_path, monkeypatch):
    return _Refresh(tmp_path, monkeypatch)


def test_no_request_before_the_final_is_due(refresh):
    refresh.cache_protocol("21118", _prelim("21118", "wird am 22. Dezember 2026 veröffentlicht."))
    refresh.cache_protocol("21117", _xml("21117"))
    http = _FakeHttp([])
    assert refresh(http) == []
    assert http.downloads == [] and http.list_offsets == []
    assert refresh.state()["21118-proceedings.xml"]["due"] == "2026-12-22"
    assert refresh.state()["21117-proceedings.xml"]["due"] is None


def test_due_final_replaces_the_preliminary_and_queues_a_rebuild(refresh):
    refresh.cache_protocol("21115", _prelim("21115"))
    http = _FakeHttp([], blobs={"21115": _xml("21115")})
    assert refresh(http) == ["21115"]
    assert http.downloads == ["21115"]
    assert refresh.stored("21115") == fp._with_source_pi(_xml("21115"), _url("21115"))
    assert refresh.queued() == ["21115"]
    assert refresh.state()["21115-proceedings.xml"]["due"] is None
    # Final now: later runs make no request and don't queue it again.
    assert refresh(http, today=TODAY + timedelta(days=1)) == []
    assert http.downloads == ["21115"]
    assert refresh.queued() == ["21115"]


def test_still_preliminary_is_kept_and_asked_again_only_the_next_day(refresh):
    preliminary = _prelim("21115")
    refresh.cache_protocol("21115", preliminary)
    http = _FakeHttp([], blobs={"21115": preliminary})
    assert refresh(http) == []
    assert refresh(http) == []
    assert http.downloads == ["21115"]
    assert refresh.stored("21115") == fp._with_source_pi(preliminary, _url("21115"))
    assert refresh.queued() == []
    assert not list(refresh.proceedings.glob("*.part"))
    assert refresh(http, today=TODAY + timedelta(days=1)) == []
    assert http.downloads == ["21115", "21115"]


def test_unchanged_files_are_not_read_again(refresh, monkeypatch):
    refresh.cache_protocol("21117", _xml("21117"))
    refresh.cache_protocol("21118", _prelim("21118", "wird am 22. Dezember 2026 veröffentlicht."))
    http = _FakeHttp([])
    refresh(http)
    reads = []
    real = fp.final_due
    monkeypatch.setattr(fp, "final_due", lambda path: reads.append(path) or real(path))
    refresh(http)
    assert reads == []
    refresh.cache_protocol("21117", _xml("21117") + b"\n")  # changed size
    refresh(http)
    assert [p.name for p in reads] == ["21117-proceedings.xml"]


def test_overdue_preliminary_is_a_warning(refresh, caplog):
    preliminary = _prelim("21115")
    refresh.cache_protocol("21115", preliminary)
    http = _FakeHttp([], blobs={"21115": preliminary})
    with caplog.at_level(logging.WARNING):
        refresh(http, today=date(2026, 12, 15) + timedelta(days=fp.OVERDUE_WARNING_DAYS + 1))
    assert "still preliminary" in caplog.text and _url("21115") in caplog.text


def test_check_on_the_last_day_of_the_window_still_requests(refresh):
    preliminary = _prelim("21115")
    refresh.cache_protocol("21115", preliminary)
    http = _FakeHttp([], blobs={"21115": preliminary})
    refresh(http, today=date(2026, 12, 15) + timedelta(days=fp.GIVE_UP_DAYS))
    assert http.downloads == ["21115"]


def test_no_request_after_the_window_and_one_warning(refresh, caplog):
    refresh.cache_protocol("21102", _prelim("21102", "wird am 20. Oktober 2026 veröffentlicht."))
    http = _FakeHttp([])
    late = date(2026, 10, 20) + timedelta(days=fp.GIVE_UP_DAYS + 1)
    with caplog.at_level(logging.WARNING):
        assert refresh(http, today=late) == []
    assert http.downloads == []
    assert "no longer checked" in caplog.text
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        refresh(http, today=late + timedelta(days=1))
    assert http.downloads == [] and caplog.text == ""


def test_unreadable_due_day_is_never_requested(refresh, caplog):
    refresh.cache_protocol("21115", _prelim("21115", "wird demnächst veröffentlicht."))
    http = _FakeHttp([])
    with caplog.at_level(logging.WARNING):
        assert refresh(http) == []
    assert http.downloads == []
    assert "without a readable day" in caplog.text


def test_challenge_stops_the_refresh(refresh, caplog):
    refresh.cache_protocol("21108", _prelim("21108", "wird am 1. Dezember 2026 veröffentlicht."))
    refresh.cache_protocol("21115", _prelim("21115"))
    http = _FakeHttp([], blobs={"21108": CHALLENGE})
    with caplog.at_level(logging.WARNING):
        assert refresh(http) == []
    assert http.downloads == ["21108"]
    assert "refused" in caplog.text
    assert refresh.queued() == []


@pytest.mark.parametrize("blob", [
    _xml("21115", sitzung=114),
    _Response(200, b"<!DOCTYPE html><html><body>Please wait</body></html>"),
])
def test_wrong_answer_keeps_the_preliminary(refresh, blob):
    preliminary = _prelim("21115")
    refresh.cache_protocol("21115", preliminary)
    assert refresh(_FakeHttp([], blobs={"21115": blob})) == []
    assert refresh.stored("21115") == fp._with_source_pi(preliminary, _url("21115"))
    assert refresh.queued() == []


def test_preliminary_without_source_url_is_a_warning_without_request(refresh, caplog):
    refresh.cache_protocol("21115", _prelim("21115"), with_source=False)
    http = _FakeHttp([])
    with caplog.at_level(logging.WARNING):
        assert refresh(http) == []
    assert http.downloads == []
    assert "source URL" in caplog.text


def test_only_the_given_period_is_refreshed_and_other_memo_entries_stay(refresh):
    refresh.cache_protocol("20073", _prelim("20073", "wird 6. Dezember 2022 veröffentlicht."))
    refresh.cache_protocol("21117", _xml("21117"))
    http = _FakeHttp([])
    refresh(http, period=20, today=date(2022, 12, 6))
    assert http.downloads == ["20073"]
    refresh(http, period=21, today=date(2022, 12, 6))
    assert set(refresh.state()) == {"20073-proceedings.xml", "21117-proceedings.xml"}
    assert http.downloads == ["20073"]


def test_cli_refresh_defaults_to_the_data_directory_cache(refresh, monkeypatch):
    refresh.cache_protocol("21115", _prelim("21115"))
    http = _FakeHttp([], blobs={"21115": _xml("21115")})
    monkeypatch.setattr(fp.urllib3, "PoolManager", lambda: http)
    calls = []
    real = fp.refresh_preliminary_protocols
    monkeypatch.setattr(fp, "refresh_preliminary_protocols",
                        lambda *a, **k: calls.append((a, k)) or real(*a, today=TODAY, **k))
    fp.main([str(refresh.proceedings), "--period", "21", "--refresh-preliminary", "--delay", "0"])
    assert calls[0][0][1] == refresh.cache.resolve()
    assert calls[0][1] == {"delay": 0.0}
    assert refresh.queued() == ["21115"]
