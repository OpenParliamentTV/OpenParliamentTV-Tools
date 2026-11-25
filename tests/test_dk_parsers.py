"""DK scraper helpers and parsers on the synthetic fixtures. No network."""

from __future__ import annotations

import argparse
import json

import pytest

from optv.parliaments.DK import common as C
from optv.parliaments.DK.parsers import media2json as MP
from optv.parliaments.DK.parsers import proceedings2json as PP
from optv.parliaments.DK.scraper import fetch as F
from optv.shared.agenda_types import (
    CORE_BUDGET, CORE_ELECTION, CORE_GOVERNMENT_DECLARATION, CORE_GOVERNMENT_QUESTIONING,
    CORE_PROCEDURAL, CORE_QA, CORE_RECOMMENDATION, CORE_REGULAR, CORE_TYPES, classify_dk,
)

from .dk_fixtures import SESSION, StubNLP, feed_bytes, parsed_proceedings, raw_recording, transcript_bytes

LISTING = (
    "11-11-26  06:09PM               500941 20261_M10_helemoedet.xml\r\n"
    "12-02-26  10:19AM                29420 20261_M50_helemoedet.xml\r\n"
    "12-02-26  10:19AM                  100 readme.txt\r\n"
)


# --------------------------------------------------------------------------- #
# Session keys and periods
# --------------------------------------------------------------------------- #

def test_session_key_round_trip():
    assert C.session_key("20261", 7) == "20261-007"
    assert C.parse_session_key("20261-007") == ("20261", 7)
    with pytest.raises(ValueError):
        C.parse_session_key("2026-007")


def test_samling_label():
    assert C.samling_label("20261") == "2026-27"
    assert C.samling_label("20252") == "2025-26 (2. samling)"
    assert C.samling_label("19991") == "1999-00"


def test_period_is_read_from_the_terms_first_samling():
    assert C.period_of("20252-001") == 2026          # the samling the Folketing elected in 2026 opened
    assert C.period_of("20261-007") == 2026
    assert C.period_of("20251-090") is None          # the Folketing before it
    assert C.period_of("nonsense") is None


def test_session_number_keeps_the_samlinger_of_a_term_apart():
    assert C.session_number(2026, "20252-012") == 12
    assert C.session_number(2026, "20261-007") == 1007
    assert C.session_number(2026, "20271-101") == 2101


def test_samlinger_of_a_term():
    assert C.samlinger(2026, 2025) == ["20252"]
    assert C.samlinger(2026, 2027) == ["20252", "20261", "20271"]


def test_samlinger_end_where_the_next_term_begins(monkeypatch):
    monkeypatch.setattr(C, "TERM_FIRST_SAMLING", {2026: "20252", 2029: "20292"})
    assert C.samlinger(2026, 2031) == ["20252", "20261", "20271", "20281", "20291"]
    assert C.period_of("20291-050") == 2026
    assert C.period_of("20292-001") == 2029


def test_in_scope():
    args = argparse.Namespace(period=2026, limit_to_period=True, limit_session="")
    assert C.in_scope(args, "20261-007")
    assert not C.in_scope(args, "20251-007")
    args.limit_to_period = False
    assert C.in_scope(args, "20251-007")
    args.limit_session = "^20261-(007|010)$"
    assert C.in_scope(args, "20261-010") and not C.in_scope(args, "20261-011")


# --------------------------------------------------------------------------- #
# Scraper helpers
# --------------------------------------------------------------------------- #

def test_parse_listing_keys_the_transcripts_by_session():
    files = F.parse_listing(LISTING)
    assert files == {
        "20261-010": "11-11-26 06:09PM 500941 20261_M10_helemoedet.xml",
        "20261-050": "12-02-26 10:19AM 29420 20261_M50_helemoedet.xml",
    }


def test_transcript_url():
    assert F.transcript_url("20261-007") == "ftp://oda.ft.dk/ODAXML/Referat/samling/20261/20261_M7_helemoedet.xml"


def test_meeting_info_reads_the_preliminary_mark():
    info = F.meeting_info(transcript_bytes())
    assert info == {"samling": "20261", "number": 50, "date": "2026-12-01T13:00:00", "status": "preliminary"}
    proofread = transcript_bytes().replace(' edixistatus="Foreløbig"'.encode("utf-8"), b"")
    assert F.meeting_info(proofread)["status"] == "final"


def test_feed_items():
    items = {i["audioEntryId"]: i for i in F.feed_items(feed_bytes())}
    assert items["1_audio050"]["number"] == 50 and not items["1_audio050"]["signLanguage"]
    assert items["1_audio050"]["published"] == "2026-12-01T13:00:00"
    assert items["1_sign050"]["signLanguage"] and items["1_sign049"]["signLanguage"]
    assert items["1_audio048"]["number"] is None
    assert items["1_audio047"]["number"] == 47       # "Møde i salen nr. 47"
    # A summer date is given in summer time; the item's time is the local one either way.
    assert items["1_church"]["published"] == "2026-10-06T09:40:00"


def test_find_feed_item_skips_sign_language_and_other_events():
    items = F.feed_items(feed_bytes())
    assert F.find_feed_item(items, "2026-12-01T13:00:00", 50)["audioEntryId"] == "1_audio050"
    assert F.find_feed_item(items, "2026-12-01T09:00:00", 49) is None            # only the sign-language recording
    assert F.find_feed_item(items, "2026-11-30T10:00:00", 48)["audioEntryId"] == "1_audio048"   # no number, same start
    assert F.find_feed_item(items, "2026-11-30T13:00:00", 48) is None            # no number, another start
    assert F.find_feed_item(items, "2026-10-06T09:40:00", 1) is None             # not a meeting


def test_recording_ready():
    recording = raw_recording()
    assert F.recording_ready(recording)
    recording["videoEntry"]["status"] = 1
    assert not F.recording_ready(recording)
    recording = raw_recording()
    recording["flavors"] = [f for f in recording["flavors"] if f["fileExt"] != "mp4"]
    assert not F.recording_ready(recording)


class _StubSource:
    """Answers the scraper's requests from the fixtures and counts them."""

    def __init__(self, answers: dict):
        self.answers = answers
        self.requests = 0
        self.retry_count = 3
        self.name = "stub"
        self.urls: list[str] = []

    def get(self, url: str, *, retry_count=None) -> bytes:
        self.requests += 1
        self.urls.append(url)
        for part, body in self.answers.items():
            if part in url:
                return body
        raise AssertionError(f"unexpected request: {url}")

    def get_json(self, url: str):
        return json.loads(self.get(url).decode("utf-8"))


def _sources():
    recording = raw_recording()
    ftp = _StubSource({"_helemoedet.xml": transcript_bytes()})
    feed = _StubSource({"feed/Salen": feed_bytes()})
    kaltura = _StubSource({
        "startWidgetSession": json.dumps({"ks": "anonymous"}).encode(),
        "entryId=1_audio050": json.dumps({**recording["audioEntry"], "creatorId": "someone@example.org"}).encode(),
        "entryId=1_video050": json.dumps({**recording["videoEntry"], "userId": "someone@example.org"}).encode(),
        "flavorAsset": json.dumps({"objects": recording["flavors"]}).encode(),
    })
    return ftp, feed, kaltura


def test_fetch_meeting_writes_the_three_files_and_skips_what_is_there(tmp_path):
    config = C.Config(tmp_path)
    ftp, feed, kaltura = _sources()
    line = F.parse_listing(LISTING)[SESSION]

    assert F.fetch_meeting(config, SESSION, line, ftp, F._Feed(feed), F.Kaltura(kaltura))
    assert (ftp.requests, feed.requests, kaltura.requests) == (1, 1, 4)
    assert config.raw_transcript(SESSION).read_bytes() == transcript_bytes()
    info = json.loads(config.raw_transcript_info(SESSION).read_text(encoding="utf-8"))
    assert info["listing"] == line and info["status"] == "preliminary"
    stored = json.loads(config.raw_recording(SESSION).read_text(encoding="utf-8"))
    assert stored["videoEntry"]["id"] == "1_video050" and stored["feedItem"]["audioEntryId"] == "1_audio050"
    # The accounts that created the Kaltura records are not kept.
    assert "someone@example.org" not in config.raw_recording(SESSION).read_text(encoding="utf-8")
    assert config.sessions() == [SESSION]

    # Same line in the listing: nothing is requested.
    assert not F.fetch_meeting(config, SESSION, line, ftp, F._Feed(feed), F.Kaltura(kaltura))
    assert (ftp.requests, feed.requests, kaltura.requests) == (1, 1, 4)


def test_a_replaced_transcript_is_queued_for_a_rebuild(tmp_path):
    config = C.Config(tmp_path)
    ftp, feed, kaltura = _sources()
    F.fetch_meeting(config, SESSION, "first version", ftp, F._Feed(feed), F.Kaltura(kaltura))
    queue = config.dir("cache") / F.UPGRADES_FILE
    assert not queue.exists()

    # The listing changed but the file did not: fetched, nothing rewritten, nothing queued.
    before = config.raw_transcript(SESSION).stat().st_mtime_ns
    assert not F.fetch_meeting(config, SESSION, "touched", ftp, F._Feed(feed), F.Kaltura(kaltura))
    assert config.raw_transcript(SESSION).stat().st_mtime_ns == before and not queue.exists()

    # The file changed: rewritten and queued, the recording left as it is.
    ftp.answers["_helemoedet.xml"] = transcript_bytes().replace("Eksemplet er godt.".encode(), "Eksemplet er rigtig godt.".encode())
    assert F.fetch_meeting(config, SESSION, "second version", ftp, F._Feed(feed), F.Kaltura(kaltura))
    assert queue.read_text().split() == [SESSION]
    assert kaltura.requests == 4
    F.queue_transcript_upgrade(config, SESSION)
    assert queue.read_text().split() == [SESSION]


def test_fetch_meeting_refuses_a_transcript_of_another_meeting(tmp_path):
    config = C.Config(tmp_path)
    ftp, feed, kaltura = _sources()
    assert not F.fetch_meeting(config, "20261-051", "line", ftp, F._Feed(feed), F.Kaltura(kaltura))
    assert not config.raw_transcript("20261-051").exists()


def test_a_meeting_without_recording_in_the_feed_gets_no_recording_file(tmp_path):
    config = C.Config(tmp_path)
    ftp, feed, kaltura = _sources()
    feed.answers["feed/Salen"] = feed_bytes().replace(b"1_audio050", b"1_other").replace("Møde nr. 50 i salen".encode(), "Møde nr. 60 i salen".encode())
    assert F.fetch_meeting(config, SESSION, "line", ftp, F._Feed(feed), F.Kaltura(kaltura))
    assert config.raw_transcript(SESSION).exists() and not config.raw_recording(SESSION).exists()
    assert kaltura.requests == 0 and config.sessions() == []


# --------------------------------------------------------------------------- #
# Media parser
# --------------------------------------------------------------------------- #

def test_video_rendition_is_the_largest_transcoded_one_up_to_the_limit():
    recording = raw_recording()
    assert MP.video_rendition(recording)["id"] == "1_720a"          # of two at 720 the one with the lower bitrate
    recording["flavors"] = [f for f in recording["flavors"] if f["height"] != 720]
    assert MP.video_rendition(recording)["id"] == "1_432a"          # the 540 one is not ready
    recording["flavors"] = [f for f in recording["flavors"] if f["id"] in ("1_1080", "1_mp3")]
    assert MP.video_rendition(recording)["id"] == "1_1080"          # nothing fits: the smallest transcoded one there is
    recording["flavors"] = [f for f in recording["flavors"] if f["id"] == "1_mp3"]
    assert MP.video_rendition(recording) is None


def test_recording_record():
    record = MP.parse_recording(raw_recording(), SESSION)["data"][0]
    assert record["id"] == "1_video050"
    assert record["dateStart"] == "2026-12-01T12:59:30+01:00" and record["dateEnd"] == "2026-12-01T13:24:30+01:00"
    assert record["duration"] == 1500.0
    assert record["video"].endswith("/entryId/1_video050/flavorParamIds/487071/format/url/protocol/https/a.mp4")
    assert record["audio"].endswith("/entryId/1_video050/flavorParamIds/1784071/format/url/protocol/https/a.mp3")
    assert record["sourcePage"] == "https://www.ft.dk/aktuelt/webtv/video/20261/salen/50.aspx"


def test_recording_without_mp3_or_mp4():
    recording = raw_recording()
    recording["flavors"] = [f for f in recording["flavors"] if f["fileExt"] != "mp3"]
    assert "audio" not in MP.parse_recording(recording, SESSION)["data"][0]
    recording["flavors"] = []
    assert MP.parse_recording(recording, SESSION)["data"] == []


# --------------------------------------------------------------------------- #
# Proceedings parser
# --------------------------------------------------------------------------- #

@pytest.fixture(scope="module")
def proceedings() -> dict:
    return parsed_proceedings()


def _texts(speech: dict, kind: str | None = None) -> list[str]:
    return [" ".join(s["text"] for s in item["sentences"]) for item in speech["textBody"]
            if kind is None or item["type"] == kind]


def test_meta(proceedings):
    meta = proceedings["meta"]
    assert meta["sourceLabel"] == "Folketinget 2026-27, 50. møde"
    assert meta["sourceURI"] == "https://www.ft.dk/forhandlinger/20261/20261M050_2026-12-01_1300.htm"
    assert meta["transcript"] == {"status": "preliminary", "scheduled": "2026-12-01T13:00:00+01:00"}
    assert meta["dateStart"] == "2026-12-01T13:00:05+01:00"
    assert meta["dateEnd"] == "2026-12-01T13:22:44+01:00"         # the end the transcript marks


def test_turns_become_speeches(proceedings):
    speeches = proceedings["data"]
    assert [s["speechIndex"] for s in speeches] == list(range(1, 13))
    assert [s["debug"]["turns"] for s in speeches] == [1, 1, 3, 4, 1, 3, 1, 2, 2, 2, 1, 1]
    assert [s["people"][0]["label"] for s in speeches] == [
        "Dorte Lund", "Dorte Lund", "Anna Holm", "Carla Dam", "Carla Dam", "Bo Friis",
        "Erik Mose", "Anna Holm", "Frida Olsen", "Carla Dam", "Erik Mose", "Erik Mose"]


def test_speeches_follow_each_other_except_across_the_break(proceedings):
    speeches = proceedings["data"]
    gaps = [(a["dateEnd"], b["dateStart"]) for a, b in zip(speeches, speeches[1:]) if a["dateEnd"] != b["dateStart"]]
    assert gaps == [("2026-12-01T13:14:00+01:00", "2026-12-01T13:20:00+01:00")]


def test_a_short_turn_joins_the_speech_before_it(proceedings):
    answer = proceedings["data"][3]
    assert (answer["dateStart"], answer["dateEnd"]) == ("2026-12-01T13:01:17+01:00", "2026-12-01T13:02:31+01:00")
    assert [(i["speaker"], i["speakerstatus"]) for i in answer["textBody"]] == [
        ("Carla Dam", "main-speaker"), ("Carla Dam", "main-speaker"),
        ("Dorte Lund", "president"), ("Anna Holm", "speaker"), ("Dorte Lund", "president")]
    assert [p["context"] for p in answer["people"]] == ["main-speaker", "president", "speaker"]


def test_a_short_turn_with_nothing_before_it_opens_the_next_speech(proceedings):
    question = proceedings["data"][2]
    assert question["dateStart"] == "2026-12-01T13:00:52+01:00"       # the chair's "Værsgo."
    assert _texts(question, "speech") == ["Værsgo.", "Tak for det, formand. Vil ministeren give et eksempel?", "Ministeren."]
    # The second question is another agenda item: its "Værsgo." does not join the answer before it.
    assert proceedings["data"][4]["debug"]["turns"] == 1
    assert _texts(proceedings["data"][5], "speech")[0] == "Værsgo."


def test_lines_are_joined_to_paragraphs(proceedings):
    answer = proceedings["data"][3]
    assert _texts(answer)[0] == "Tak for spørgsmålet. Det vil jeg gerne, f.eks. i dag."
    assert _texts(proceedings["data"][9], "speech")[1] == "Tak for debatten. Eksemplerne mindsker udledningen af CO2 betydeligt."


def test_segments_of_a_turn_are_one_speech(proceedings):
    speech = proceedings["data"][7]
    assert (speech["dateStart"], speech["dateEnd"]) == ("2026-12-01T13:03:50+01:00", "2026-12-01T13:10:55+01:00")
    assert speech["debug"]["speechType"] == "Ordfører"
    assert _texts(speech, "speech")[2] == "Det gælder også på Færøerne og i Grønland."


def test_the_chair_says_the_heading_of_an_agenda_item(proceedings):
    question_time = proceedings["data"][1]
    assert _texts(question_time, "comment") == []
    assert _texts(question_time, "speech") == [
        "Det første punkt på dagsordenen er:", "1) Besvarelse af oversendte spørgsmål til ministrene (spørgetid).",
        "Vi starter med et spørgsmål til testministeren, stillet af fru Anna Holm."]
    first_reading = proceedings["data"][6]
    assert [(i["type"], i["speaker"], " ".join(s["text"] for s in i["sentences"])) for i in first_reading["textBody"]] == [
        ("speech", "Erik Mose", "Det næste punkt på dagsordenen er:"),
        ("speech", "Erik Mose", "2) 1. behandling af lovforslag nr. L 5:"),
        ("speech", "Erik Mose", "Forslag til lov om eksempler."),
        ("comment", None, "Af testministeren (Carla Dam)."),
        ("comment", None, "(Fremsættelse 20.11.2026)."),
        ("speech", "Erik Mose", "Forhandlingen er åbnet. Den første, der får ordet, er fru Anna Holm."),
    ]
    # A line of a heading is one sentence, whatever full stops it has.
    assert [len(i["sentences"]) for i in first_reading["textBody"]] == [1, 1, 1, 1, 1, 2]
    assert [p["label"] for p in first_reading["people"]] == ["Erik Mose"]


def test_a_heading_is_record_text_where_the_chair_does_not_open_the_item():
    # The item's first turn is a member's: nobody is known to announce it.
    xml = transcript_bytes().decode("utf-8")
    start = xml.index("<ShortTitle>1. behandling af L 5")
    first_turn = xml.index("<OratorRole>formand</OratorRole>", start)
    xml = xml[:first_turn] + "<OratorRole>medlem</OratorRole>" + xml[first_turn + len("<OratorRole>formand</OratorRole>"):]
    speech = PP.parse_transcript(xml.encode("utf-8"), SESSION, StubNLP())["data"][6]
    assert _texts(speech, "comment")[:3] == [
        "Det næste punkt på dagsordenen er:", "2) 1. behandling af lovforslag nr. L 5:", "Forslag til lov om eksempler."]


def test_questions_as_submitted_are_record_text(proceedings):
    assert _texts(proceedings["data"][2], "comment") == [
        "Spm. nr. S 11", "1) Til testministeren af:", "Anna Holm (S):", "Vil ministeren give et eksempel?"]
    assert all(i["speaker"] is None and i["speakerstatus"] is None
               for s in proceedings["data"] for i in s["textBody"] if i["type"] == "comment")
    # Record text stays one sentence per paragraph.
    assert all(len(i["sentences"]) == 1 for s in proceedings["data"] for i in s["textBody"] if i["type"] == "comment")


def test_a_speech_without_text_of_its_own_carries_none(proceedings):
    pending = proceedings["data"][8]
    assert pending["people"][0]["label"] == "Frida Olsen"
    assert pending["textBody"] == [] and pending["debug"]["textPending"] is True
    assert pending["dateEnd"] == "2026-12-01T13:14:00+01:00"          # the chair's "Tak." is still part of the clip
    assert [p["label"] for p in pending["people"]] == ["Frida Olsen"]
    assert all("textPending" not in s["debug"] for s in proceedings["data"] if s is not pending)


def test_a_break_ends_the_joining_and_is_no_speech(proceedings):
    after_break = proceedings["data"][9]
    assert after_break["dateStart"] == "2026-12-01T13:20:00+01:00"
    assert _texts(after_break, "speech")[0] == "Mødet er genoptaget."
    assert not any("Pause" in p["label"] or "MødeSlut" in p["label"] for s in proceedings["data"] for p in s["people"])


def test_the_end_of_the_meeting_and_written_announcements_are_record_text(proceedings):
    last = proceedings["data"][-1]
    assert _texts(last, "speech") == ["Der er ikke mere at foretage i dette møde."]
    assert _texts(last, "comment") == [
        "Testudvalget har afgivet beretning om eksempler.", "(Beretning nr. 1).", "Mødet er hævet. (Kl. 13:22)."]


def test_people(proceedings):
    speeches = proceedings["data"]
    chair = speeches[0]["people"][0]
    assert chair == {"type": "memberOfParliament", "label": "Dorte Lund", "firstname": "Dorte", "lastname": "Lund",
                     "role": "Formanden", "faction": {"label": "M"}, "originPersonID": "9001", "context": "president"}
    acting = speeches[6]["people"][0]
    assert (acting["role"], acting["context"]) == ("Den fg. formand", "vice-president")
    minister = speeches[3]["people"][0]
    assert minister["role"] == "Testministeren" and "faction" not in minister
    member = speeches[2]["people"][0]
    assert "role" not in member and member["faction"] == {"label": "S"}


@pytest.mark.parametrize("title,context", [
    ("Formanden", "president"),
    ("Fjerde næstformand (Anna Holm)", "vice-president"),
    ("Den fg. formand (Erik Mose)", "vice-president"),
    ("Aldersformanden (Bo Friis)", "interim-president"),
])
def test_chair_context(title, context):
    assert PP.chair_context(title) == context


def test_agenda_items(proceedings):
    speeches = proceedings["data"]
    assert speeches[0]["agendaItem"] == {"officialTitle": "Meddelelser fra formanden", "title": "Meddelelser fra formanden",
                                         "id": "0", "type": "procedural", "nativeType": "FM"}
    assert speeches[1]["agendaItem"] == {
        "officialTitle": "Besvarelse af oversendte spørgsmål til ministrene (spørgetid).",
        "title": "Besvarelse af oversendte spørgsmål til ministrene (spørgetid).", "id": "1", "type": "qa"}
    assert speeches[2]["agendaItem"] == {"officialTitle": "Spm. nr. S 11: Om eksempler.", "title": "Spm. nr. S 11: Om eksempler.",
                                         "id": "1.1", "type": "qa", "nativeType": "S"}
    assert speeches[5]["agendaItem"]["id"] == "1.2"
    assert speeches[7]["agendaItem"] == {
        "officialTitle": "1. behandling af lovforslag nr. L 5: Forslag til lov om eksempler.",
        "title": "1. behandling af L 5: Om eksempler.", "id": "2", "type": "regular", "nativeType": "L"}
    assert speeches[7]["debug"]["case"] == {"type": "L", "number": "5", "stage": "BEH1"}
    assert speeches[-1]["agendaItem"]["title"] == "Meddelelser fra formanden"


@pytest.mark.parametrize("case_type,title,core", [
    ("L", "1. behandling af L 6: Om autorisation af virksomheder på huseftersynsområdet.", CORE_REGULAR),
    ("B", "1. behandling af B 4: Om åbenhed.", CORE_REGULAR),
    ("L", "1. behandling af L 73: Om forslag til finanslov for 2027.", CORE_BUDGET),
    ("R", "Forhandling af R 2: Om den arktiske redegørelse.", CORE_GOVERNMENT_DECLARATION),
    ("R", "Forhandling af R 9.", CORE_GOVERNMENT_DECLARATION),
    ("S", "Spm. nr. S 123: Om jernmarker.", CORE_QA),
    (None, "Besvarelse af oversendte spørgsmål til ministrene (spørgetid).", CORE_QA),
    (None, "Spørgetime med statsministeren.", CORE_GOVERNMENT_QUESTIONING),
    ("FM", "Meddelelser fra formanden", CORE_PROCEDURAL),
    (None, "Spørgsmål om meddelelse af orlov til og indkaldelse af stedfortræder for medlem af Folketinget.", CORE_PROCEDURAL),
    (None, "Spørgsmål om fremme af forespørgsel nr. F 3.", CORE_PROCEDURAL),
    (None, "Valg af formand.", CORE_ELECTION),
    (None, "Indstilling fra Udvalget for Forretningsordenen.", CORE_RECOMMENDATION),
    ("F", "Forespørgsel nr. F 29: Om den indenrigs- og udenrigspolitiske situation.", CORE_REGULAR),
    (None, None, CORE_REGULAR),
])
def test_classify_dk(case_type, title, core):
    assert classify_dk(case_type, title) == (case_type, core)
    assert core in CORE_TYPES


def test_group_turns_does_not_join_across_a_long_pause(proceedings):
    import datetime
    zone = PP.COPENHAGEN
    def turn(start, seconds):
        begins = datetime.datetime(2026, 12, 1, 13, 0, start, tzinfo=zone)
        return PP.Turn(begins, begins + datetime.timedelta(seconds=seconds), {"label": "A"}, None, {"id": "1"},
                       [PP.Block("speech", ["Tekst."], {"label": "A"})])
    joined = PP.group_turns([turn(0, 20), turn(20, 5)])
    assert [len(s.turns) for s in joined] == [2]
    apart = PP.group_turns([turn(0, 20), turn(55, 3)], gap_seconds=30)
    assert [len(s.turns) for s in apart] == [1, 1]


def test_a_turn_without_end_time_runs_to_the_next_one():
    xml = transcript_bytes().replace(b"<EndDateTime>2026-12-01T13:02:17</EndDateTime>", b"")
    answer = PP.parse_transcript(xml, SESSION, StubNLP())["data"][3]
    assert answer["dateStart"] == "2026-12-01T13:01:17+01:00" and answer["dateEnd"] == "2026-12-01T13:02:31+01:00"


def test_parse_proceedings_parses_what_is_newer_than_its_output(tmp_path, monkeypatch):
    config = C.Config(tmp_path)
    for directory in ("proceedings", "media"):
        config.dir(directory, create=True)
    config.raw_transcript(SESSION).write_bytes(transcript_bytes())
    config.raw_recording(SESSION).write_text(json.dumps(raw_recording()), encoding="utf-8")
    monkeypatch.setattr(PP, "load_nlp", lambda model: StubNLP())
    args = argparse.Namespace(period=2026, limit_to_period=True, limit_session="", force=False)
    PP.parse_proceedings(config, args)
    MP.parse_media(config, args)
    out = config.file(SESSION, "proceedings")
    assert len(json.loads(out.read_text(encoding="utf-8"))["data"]) == 12
    assert len(json.loads(config.file(SESSION, "media").read_text(encoding="utf-8"))["data"]) == 1
    stamp = out.stat().st_mtime_ns
    PP.parse_proceedings(config, args)
    assert out.stat().st_mtime_ns == stamp
    args.limit_session = "^20261-999$"
    args.force = True
    PP.parse_proceedings(config, args)
    assert out.stat().st_mtime_ns == stamp
