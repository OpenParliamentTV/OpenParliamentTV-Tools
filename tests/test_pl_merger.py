"""PL merger on the synthetic fixtures: every speech of the record gets its clip of its day's transmission."""

from __future__ import annotations

import copy
import datetime
import json

import pytest

from optv.parliaments.PL.common import Config
from optv.parliaments.PL.merger import merge_session as M
from optv.shared.validators import validate_stage2

from .pl_fixtures import DAY_ONE, DAY_TWO, SESSION, parsed_media, parsed_proceedings

STREAM_ONE = "https://stream.example.org/stream/ENC01/AAAA1111/playlist.m3u8"
STREAM_TWO = "https://stream.example.org/stream/ENC01/BBBB2222/playlist.m3u8"
PAGE_ONE = "https://sejm.example.org/Sejm10.nsf/transmisje_arch.xsp?unid=AAAA1111"
API_DAY_ONE = "https://api.sejm.gov.pl/sejm/term10/proceedings/123/2030-03-05/transcripts"


@pytest.fixture(scope="module")
def proceedings() -> dict:
    return parsed_proceedings()


@pytest.fixture(scope="module")
def media() -> dict:
    return parsed_media()


@pytest.fixture(scope="module")
def merged(proceedings, media) -> dict:
    return M.merge_documents(copy.deepcopy(proceedings), copy.deepcopy(media), SESSION)


def test_clip_url_names_the_range_in_milliseconds_since_1970():
    zone = datetime.timezone(datetime.timedelta(hours=2))
    start = datetime.datetime(2026, 10, 23, 9, 6, 35, tzinfo=zone)
    end = datetime.datetime(2026, 10, 23, 9, 12, 49, tzinfo=zone)
    assert M.clip_url(STREAM_ONE, start, end) == STREAM_ONE + "?start=1792739195000&stop=1792739569000"


def test_every_speech_is_merged_with_text_and_a_clip_of_its_day(merged, proceedings):
    speeches = merged["data"]
    assert len(speeches) == len(proceedings["data"]) == 13
    assert [s["speechIndex"] for s in speeches] == list(range(1, 14))
    for speech in speeches:
        day_one = speech["dateStart"].startswith(DAY_ONE)
        assert speech["media"]["videoFileURI"].startswith((STREAM_ONE if day_one else STREAM_TWO) + "?start=")
        assert speech["textContents"][0]["textBody"]
        assert speech["debug"]["proceedingIndex"] == speech["speechIndex"]


def test_merged_document_validates(merged):
    errors = [f for f in validate_stage2(merged, schema="full", semantic=True) if f["severity"] == "error"]
    assert errors == []


def test_period_session_and_meta(merged):
    speech = merged["data"][0]
    assert speech["parliament"] == "PL"
    assert speech["electoralPeriod"] == {"number": 10}
    assert speech["session"] == {"number": 123, "dateStart": "2030-03-05T10:00:00+01:00",
                                 "dateEnd": "2030-03-06T09:16:00+01:00"}
    assert speech["originalLanguage"] == "pl"
    meta = merged["meta"]
    assert meta["session"] == SESSION
    assert meta["sourceLabel"] == "123. posiedzenie Sejmu 10. kadencji"
    assert meta["sourceURI"] == "https://api.sejm.gov.pl/sejm/term10/proceedings/123"
    assert meta["sittingDays"] == [DAY_ONE, DAY_TWO]
    assert {"parse_media", "parse_proceedings", "merge"} <= set(meta["processing"])
    assert "parliament" not in meta and "electoralPeriod" not in meta


def test_media_block_of_a_speech(merged):
    media = merged["data"][2]["media"]              # the statement from 10:04:05 to 10:05:30
    start = int(datetime.datetime.fromisoformat("2030-03-05T10:04:05+01:00").timestamp() * 1000)
    assert media["videoFileURI"] == f"{STREAM_ONE}?start={start}&stop={start + 85000}"
    assert media["duration"] == 85.0
    assert media["originMediaID"] == "AAAA1111"
    assert media["sourcePage"] == PAGE_ONE + "#speech-100405"
    assert media["additionalInformation"] == {"stream": STREAM_ONE}
    assert media["aligned"] is False
    assert "audioFileURI" not in media              # the clip is the only address; align_prep reads it


def test_text_ids_and_rights(merged):
    statement, passage = merged["data"][2], merged["data"][3]
    text = statement["textContents"][0]
    assert (text["type"], text["language"]) == ("proceedings", "pl")
    assert (text["originTextID"], text["sourceURI"]) == ("2030-03-05/2", API_DAY_ONE + "/2")
    assert text["creator"] == "Sejm RP" and text["license"].startswith("https://www.sejm.gov.pl/")
    assert statement["media"]["creator"] == "Sejm RP" and statement["media"]["license"]
    assert "originID" not in statement and "originTextID" not in statement
    # A passage of the chair is addressed in statement 0, at the statement it follows.
    assert passage["textContents"][0]["originTextID"] == "2030-03-05/0#002"
    assert passage["textContents"][0]["sourceURI"] == API_DAY_ONE + "/0#002"


def test_source_pages_and_text_ids_are_unique(merged):
    pages = [s["media"]["sourcePage"] for s in merged["data"]]
    ids = [s["textContents"][0]["originTextID"] for s in merged["data"]]
    assert len(set(pages)) == len(pages)
    assert len(set(ids)) == len(ids)


def test_a_speech_is_cut_from_the_transmission_of_its_sitting_day(media):
    speech = {"date": DAY_TWO, "dateStart": "2030-03-06T09:10:00+01:00"}
    assert M.transmission_for(speech, media["data"])["id"] == "BBBB2222"
    assert M.transmission_for({**speech, "date": "2030-03-07"}, media["data"]) is None


def test_of_two_transmissions_on_a_day_the_one_that_had_begun_is_taken(media):
    second = {**media["data"][0], "id": "EEEE5555", "dateStart": "2030-03-05T10:45:00+01:00"}
    transmissions = [*media["data"], second]
    early = {"date": DAY_ONE, "dateStart": "2030-03-05T10:13:30+01:00"}
    late = {"date": DAY_ONE, "dateStart": "2030-03-05T11:00:21+01:00"}
    assert M.transmission_for(early, transmissions)["id"] == "AAAA1111"
    assert M.transmission_for(late, transmissions)["id"] == "EEEE5555"


def test_a_statement_with_an_estimated_end_is_marked_as_doubtful(merged):
    marked = [s for s in merged["data"] if s["debug"].get("confidence", 1) < 1]
    assert [s["debug"]["statement"] for s in marked] == [5]
    assert marked[0]["debug"]["confidenceReason"] == "end-estimated"
    assert marked[0]["debug"]["linkedMediaIndexes"] == [marked[0]["speechIndex"]]
    for speech in merged["data"]:
        assert speech["debug"]["confidence"] in (0.5, 1.0)
        assert speech["debug"]["linkedMediaIndexes"] == [speech["speechIndex"]]


@pytest.mark.parametrize("chars,seconds,estimated,expected", [
    (1400, 100.0, False, (1.0, None)),
    (1400, 100.0, True, (0.5, "end-estimated")),
    (2100, 69.0, False, (0.5, "text-too-long")),        # 30 characters a second
    (150, 3.0, False, (1.0, None)),                     # too little text to judge by
    (90, 400.0, False, (0.5, "text-too-short")),
    (90, 400.0, None, (1.0, None)),                     # a passage of the chair may wait in silence
])
def test_text_confidence(chars, seconds, estimated, expected):
    statement = estimated is not None
    assert M.text_confidence(chars, seconds, statement=statement, end_estimated=bool(estimated)) == expected


def test_speeches_of_a_day_without_transmission_are_dropped(proceedings, media):
    one_day = copy.deepcopy(media)
    one_day["data"] = [t for t in one_day["data"] if t["date"] == DAY_ONE]
    doc = M.merge_documents(copy.deepcopy(proceedings), one_day, SESSION)
    assert len(doc["data"]) == 10
    assert all(s["dateStart"].startswith(DAY_ONE) for s in doc["data"])
    assert [s["speechIndex"] for s in doc["data"]] == list(range(1, 11))


def test_a_speech_with_an_empty_time_range_is_left_out(proceedings, media):
    broken = copy.deepcopy(proceedings)
    broken["data"][3]["dateEnd"] = broken["data"][3]["dateStart"]
    doc = M.merge_documents(broken, copy.deepcopy(media), SESSION)
    assert len(doc["data"]) == 12
    assert "2030-03-05/0#002" not in [s["textContents"][0]["originTextID"] for s in doc["data"]]


def test_a_speech_without_text_stays_as_a_clip(proceedings, media):
    textless = copy.deepcopy(proceedings)
    textless["data"][1]["textBody"] = []
    speech = M.merge_documents(textless, copy.deepcopy(media), SESSION)["data"][1]
    assert speech["textContents"] == []
    assert "proceedingIndex" not in speech["debug"] and "confidence" not in speech["debug"]
    assert speech["media"]["videoFileURI"]


def test_merge_session_writes_the_file_and_leaves_an_unchanged_one_alone(tmp_path, proceedings, media):
    config = Config(tmp_path)
    config.file(SESSION, "proceedings", create=True).write_text(json.dumps(proceedings))
    config.file(SESSION, "media", create=True).write_text(json.dumps(media))
    out = M.merge_session(SESSION, config)
    assert out == config.file(SESSION, "merged")
    first = out.read_text()
    assert len(json.loads(first)["data"]) == 13
    M.merge_session(SESSION, config)
    assert out.read_text() == first              # same speeches: the file, with its merge stamp, is untouched


def test_merge_session_needs_both_parsed_files(tmp_path):
    with pytest.raises(FileNotFoundError):
        M.merge_session(SESSION, Config(tmp_path))
