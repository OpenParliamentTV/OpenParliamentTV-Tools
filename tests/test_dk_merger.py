"""DK merger on the synthetic fixtures: every speech of the transcript becomes a time range of the meeting's recording."""

from __future__ import annotations

import copy
import json

import pytest

from optv.parliaments.DK import align_prep as A
from optv.parliaments.DK.common import Config
from optv.parliaments.DK.merger import merge_session as M
from optv.shared.validators import validate_stage2

from .dk_fixtures import SESSION, parsed_media, parsed_proceedings

VIDEO = "https://cdnapisec.kaltura.com/p/2158211/sp/0/playManifest/entryId/1_video050/flavorParamIds/487071/format/url/protocol/https/a.mp4"
AUDIO = "https://cdnapisec.kaltura.com/p/2158211/sp/0/playManifest/entryId/1_video050/flavorParamIds/1784071/format/url/protocol/https/a.mp3"
PAGE = "https://www.ft.dk/aktuelt/webtv/video/20261/salen/50.aspx"
TRANSCRIPT_PAGE = "https://www.ft.dk/forhandlinger/20261/20261M050_2026-12-01_1300.htm"


@pytest.fixture(scope="module")
def proceedings() -> dict:
    return parsed_proceedings()


@pytest.fixture(scope="module")
def media() -> dict:
    return parsed_media()


@pytest.fixture(scope="module")
def merged(proceedings, media) -> dict:
    return M.merge_documents(copy.deepcopy(proceedings), copy.deepcopy(media), SESSION)


def _range(speech: dict) -> tuple[float, float]:
    info = speech["media"]["additionalInformation"]
    return info["startOffset"], info["endOffset"]


def test_every_speech_is_merged(merged, proceedings):
    speeches = merged["data"]
    assert len(speeches) == len(proceedings["data"]) == 12
    assert [s["speechIndex"] for s in speeches] == list(range(1, 13))
    with_text = [s for s in speeches if s["textContents"]]
    assert len(with_text) == 11
    for speech in with_text:
        assert speech["textContents"][0]["textBody"]
        assert speech["debug"]["proceedingIndex"] == speech["speechIndex"]


def test_merged_document_validates(merged):
    errors = [f for f in validate_stage2(merged, schema="full", semantic=True) if f["severity"] == "error"]
    assert errors == []


def test_time_range_is_clock_time_minus_the_recordings_start(merged):
    # The recording starts at 12:59:30; the first speech runs from 13:00:05 to 13:00:35.
    first = merged["data"][0]
    assert _range(first) == (35.0 - M.LEAD_SECONDS, 65.0 + M.TAIL_SECONDS)
    assert first["media"]["duration"] == 30.0 + M.LEAD_SECONDS + M.TAIL_SECONDS
    assert (first["dateStart"], first["dateEnd"]) == ("2026-12-01T13:00:05+01:00", "2026-12-01T13:00:35+01:00")
    # After the break the offsets still count from the recording's start.
    after_break = merged["data"][9]
    assert _range(after_break) == (1230.0 - M.LEAD_SECONDS, 1354.0 + M.TAIL_SECONDS)


def test_media_names_the_range_in_video_and_audio(merged):
    media = merged["data"][3]["media"]
    start, end = _range(merged["data"][3])
    fragment = f"#t={start:g},{end:g}"
    assert media["videoFileURI"] == VIDEO + fragment
    assert media["audioFileURI"] == AUDIO + fragment
    assert media["originMediaID"] == "1_video050"
    assert media["aligned"] is False
    assert media["creator"] == "Folketinget" and media["license"].startswith("https://www.ft.dk/")


def test_source_page_is_unique_per_speech(merged):
    pages = [s["media"]["sourcePage"] for s in merged["data"]]
    assert len(set(pages)) == len(pages)
    assert pages[0] == PAGE + "#speech-130005"
    assert all(page.startswith(PAGE + "#speech-") for page in pages)


def test_period_session_and_meta(merged):
    speech = merged["data"][0]
    assert speech["parliament"] == "DK"
    assert speech["electoralPeriod"] == {"number": 2026}
    assert speech["session"] == {"number": 1050, "dateStart": "2026-12-01T13:00:05+01:00",
                                 "dateEnd": "2026-12-01T13:22:44+01:00"}
    assert speech["originalLanguage"] == "da"
    meta = merged["meta"]
    assert meta["session"] == SESSION
    assert meta["sourceLabel"] == "Folketinget 2026-27, 50. møde"
    assert meta["sourceURI"] == TRANSCRIPT_PAGE
    assert meta["reportStatus"] == "preliminary"
    assert set(meta["processing"]) == {"parse_media", "parse_proceedings", "merge"}
    assert "parliament" not in meta and "electoralPeriod" not in meta


def test_text_entry(merged):
    entry = merged["data"][3]["textContents"][0]
    assert entry["type"] == "proceedings" and entry["language"] == "da"
    assert entry["sourceURI"] == TRANSCRIPT_PAGE
    assert entry["creator"] == "Folketinget" and entry["license"].startswith("https://www.ft.dk/")
    assert "originTextID" not in entry and "originID" not in merged["data"][3]


def test_a_speech_without_text_stays_a_clip(merged):
    pending = merged["data"][8]
    assert pending["textContents"] == []
    assert pending["debug"]["textPending"] is True and "proceedingIndex" not in pending["debug"]
    assert pending["media"]["videoFileURI"].startswith(VIDEO + "#t=")


def test_a_recording_without_mp3_gives_no_audio_uri(proceedings, media):
    media = copy.deepcopy(media)
    del media["data"][0]["audio"]
    doc = M.merge_documents(copy.deepcopy(proceedings), media, SESSION)
    assert all("audioFileURI" not in s["media"] for s in doc["data"])


def test_a_meeting_outside_its_recording_is_not_merged(proceedings, media):
    late = copy.deepcopy(media)
    late["data"][0]["dateStart"] = "2026-12-01T13:30:00+01:00"       # the recording starts after the meeting opened
    with pytest.raises(M.FrameError):
        M.merge_documents(copy.deepcopy(proceedings), late, SESSION)
    short = copy.deepcopy(media)
    short["data"][0]["duration"] = 600.0                              # the recording ends before the meeting does
    with pytest.raises(M.FrameError):
        M.merge_documents(copy.deepcopy(proceedings), short, SESSION)


def test_a_range_is_cut_at_the_recordings_ends(proceedings, media):
    media = copy.deepcopy(media)
    media["data"][0]["duration"] = 1380.0                             # ends 13:22:30, within the tolerance of the meeting's end
    doc = M.merge_documents(copy.deepcopy(proceedings), media, SESSION)
    assert _range(doc["data"][-1])[1] == 1380.0
    assert len(doc["data"]) == 12


def test_no_recording_is_an_error(proceedings):
    with pytest.raises(ValueError):
        M.merge_documents(copy.deepcopy(proceedings), {"meta": {}, "data": []}, SESSION)


def test_merge_session_writes_once(tmp_path, proceedings, media):
    config = Config(tmp_path)
    config.file(SESSION, "proceedings", create=True).write_text(json.dumps(proceedings), encoding="utf-8")
    config.file(SESSION, "media", create=True).write_text(json.dumps(media), encoding="utf-8")
    out = M.merge_session(SESSION, config)
    assert out == config.file(SESSION, "merged")
    stamp = out.stat().st_mtime_ns
    assert M.merge_session(SESSION, config) == out
    assert out.stat().st_mtime_ns == stamp                             # unchanged content: file left as it is
    with pytest.raises(FileNotFoundError):
        M.merge_session("20261-051", config)


# --------------------------------------------------------------------------- #
# Audio staging
# --------------------------------------------------------------------------- #

def test_align_audio_is_cut_from_the_mp3_rendition(merged):
    speech = merged["data"][3]
    spec = A._extract(speech)
    start, end = _range(speech)
    assert spec.source_url == AUDIO
    assert spec.session_key == "1_video050"
    assert (spec.start, spec.duration) == (start, end - start)


def test_align_audio_falls_back_to_the_video(merged):
    speech = copy.deepcopy(merged["data"][3])
    del speech["media"]["audioFileURI"]
    assert A._extract(speech).source_url == VIDEO


def test_a_speech_without_text_is_not_staged(merged):
    assert A._extract(merged["data"][8]) is None
