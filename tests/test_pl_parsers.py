"""PL scraper, parsers and audio staging on the synthetic fixtures."""

from __future__ import annotations

import argparse
import datetime
import json

import pytest

from optv.parliaments.PL import align_prep
from optv.parliaments.PL.common import WARSAW, Config, in_scope, parse_session_key, session_key
from optv.parliaments.PL.parsers import media2json as MP
from optv.parliaments.PL.parsers import proceedings2json as P
from optv.parliaments.PL.scraper import fetch as F
from optv.shared.agenda_types import (
    CORE_BRIEFING, CORE_BUDGET, CORE_CURRENT_AFFAIRS, CORE_ELECTION, CORE_GOVERNMENT_DECLARATION, CORE_OATH,
    CORE_OPENING, CORE_PROCEDURAL, CORE_QA, CORE_REGULAR, CORE_REPORT, CORE_TYPES, classify_pl,
)

from .pl_fixtures import (
    DAY_ONE, DAY_TWO, SESSION, StubNLP, parsed_media, parsed_proceedings, raw_day, raw_members, raw_sitting, raw_videos,
)


@pytest.fixture(scope="module")
def proceedings() -> dict:
    return parsed_proceedings()


@pytest.fixture(scope="module")
def speeches(proceedings) -> list[dict]:
    return proceedings["data"]


def _moment(value: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(value).replace(tzinfo=WARSAW)


def _text(speech: dict, kind: str = "speech") -> list[str]:
    return [s["text"] for block in speech["textBody"] if block["type"] == kind for s in block["sentences"]]


def _speakers(speech: dict) -> list[tuple[str, str]]:
    """``(speaker, status)`` of the spoken blocks, without repeats."""
    seen = []
    for block in speech["textBody"]:
        pair = (block["speaker"], block["speakerstatus"])
        if block["type"] == "speech" and (not seen or seen[-1] != pair):
            seen.append(pair)
    return seen


# --------------------------------------------------------------------------- #
# Session keys
# --------------------------------------------------------------------------- #

def test_session_key_round_trip():
    assert session_key(10, 68) == "10068"
    assert parse_session_key("10068") == (10, 68)
    assert parse_session_key("9005") == (9, 5)
    with pytest.raises(ValueError):
        parse_session_key("10-068")


def test_in_scope_applies_term_and_limit_session():
    args = argparse.Namespace(period=10, limit_to_period=True, limit_session="")
    assert in_scope(args, "10068")
    assert not in_scope(args, "9068")
    assert not in_scope(args, "term10-members")
    args.limit_to_period = False
    assert in_scope(args, "9068")
    args.limit_session = "^(10047|10068)$"
    assert in_scope(args, "10068") and not in_scope(args, "10049")


# --------------------------------------------------------------------------- #
# Agenda types
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("title,native,core", [
    ("Pytania w sprawach bieżących.", "PL-pytania_w_sprawach_biezacych", CORE_QA),
    ("Informacja bieżąca.", "PL-informacja_biezaca", CORE_CURRENT_AFFAIRS),
    ("Oświadczenia.", "PL-oswiadczenia_poselskie", CORE_REGULAR),
    ("Sprawozdanie Komisji Finansów Publicznych o rządowym projekcie ustawy budżetowej na rok 2030 - trzecie czytanie",
     "PL-budzet", CORE_BUDGET),
    ("Sprawozdanie Komisji Przykładowej o rządowym projekcie ustawy o przykładach (druki nr 1 i 2).", None, CORE_REGULAR),
    ("Pierwsze czytanie poselskiego projektu ustawy o zmianie ustawy - Kodeks wyborczy (druk nr 9).", None, CORE_REGULAR),
    ("Wybór członka Komisji Przykładowej (druk nr 3).", "PL-wybor", CORE_ELECTION),
    ("Zmiany w składach osobowych komisji sejmowych (druk nr 4).", "PL-zmiany_w_skladach", CORE_PROCEDURAL),
    ("Ślubowanie poselskie.", "PL-slubowanie", CORE_OATH),
    ("Przedstawienie przez prezesa Rady Ministrów programu działania Rady Ministrów z wnioskiem o udzielenie jej wotum zaufania.",
     "PL-expose", CORE_GOVERNMENT_DECLARATION),
    ("Informacja prezesa Rady Ministrów w sprawie przykładów.", "PL-informacja_rzadu", CORE_BRIEFING),
    ("Sprawozdanie z działalności Najwyższej Izby Kontroli w 2029 roku (druk nr 5).", "PL-sprawozdanie", CORE_REPORT),
    ("Otwarcie posiedzenia", "PL-otwarcie_posiedzenia", CORE_OPENING),
    ("Wznowienie posiedzenia", "PL-wznowienie_posiedzenia", CORE_PROCEDURAL),
    ("Sprawy porządkowe", "PL-sprawy_porzadkowe", CORE_PROCEDURAL),
])
def test_classify_pl(title, native, core):
    assert classify_pl(title) == (native, core)
    assert core in CORE_TYPES


def test_classify_pl_without_a_title():
    assert classify_pl(None) == (None, CORE_REGULAR)


# --------------------------------------------------------------------------- #
# Media
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("title,sitting", [
    ("123. posiedzenie Sejmu X kadencji", 123),
    ("67.posiedzenie Sejmu X kadencji", 67),
    ("Planowane posiedzenie Sejmu X kadencji", None),
    ("Sesja Sejmu Dzieci i Młodzieży", None),
])
def test_a_transmission_names_its_sitting_in_the_title(title, sitting):
    assert MP.sitting_of({"title": title}) == sitting


def test_only_the_sittings_own_transmissions_are_kept():
    media = parsed_media()
    assert [(t["id"], t["date"]) for t in media["data"]] == [("AAAA1111", DAY_ONE), ("BBBB2222", DAY_TWO)]
    assert media["meta"]["session"] == SESSION


def test_transmission_record():
    record = parsed_media()["data"][0]
    assert record["stream"] == "https://stream.example.org/stream/ENC01/AAAA1111/playlist.m3u8"   # no time range
    assert record["sourcePage"] == "https://sejm.example.org/Sejm10.nsf/transmisje_arch.xsp?unid=AAAA1111"
    assert (record["dateStart"], record["dateEnd"]) == ("2030-03-05T10:00:00+01:00", "2030-03-05T11:06:00+01:00")


def test_summer_times_get_the_summer_offset():
    record = MP.transmission_record({"unid": "X", "startDateTime": "2030-07-02T09:00:00", "videoLink": "https://s/p.m3u8?start=1"},
                                    "2030-07-02")
    assert record["dateStart"] == "2030-07-02T09:00:00+02:00"
    assert record["dateEnd"] is None


def test_a_day_without_the_sittings_transmission_gives_no_record():
    raw = raw_videos()
    raw["days"][DAY_TWO] = [v for v in raw["days"][DAY_TWO] if v["unid"] != "BBBB2222"]
    assert [t["id"] for t in MP.parse_videos(raw, SESSION)["data"]] == ["AAAA1111"]


# --------------------------------------------------------------------------- #
# Text
# --------------------------------------------------------------------------- #

def test_notes_of_the_record_are_set_apart_from_what_was_said():
    assert P.split_notes("To jest przykład (druk nr 1) dobrej roboty. (Dzwonek) Jeszcze jedno zdanie.") == [
        ("To jest przykład (druk nr 1) dobrej roboty.", False), ("(Dzwonek)", True), ("Jeszcze jedno zdanie.", False)]
    assert P.split_notes("(Poseł Anna Nowak: Brawo!) (Oklaski)") == [("(Poseł Anna Nowak: Brawo!)", True), ("(Oklaski)", True)]
    # What a speaker reads out in parentheses is no note.
    assert P.split_notes("Ustawa (Dz. U. poz. 12) oraz skrót (UE).") == [("Ustawa (Dz. U. poz. 12) oraz skrót (UE).", False)]


def test_members_are_found_by_id_and_the_chair_by_name():
    members = P.Members(raw_members(), 10)
    assert members.person("Anna Nowak", "Poseł", 11) == {
        "type": "memberOfParliament", "label": "Anna Nowak", "role": "Poseł", "firstname": "Anna", "lastname": "Nowak",
        "faction": {"label": "ABC"}, "originPersonID": "10/11"}
    assert members.person("Tomasz Malinowski", "Wicemarszałek Sejmu")["originPersonID"] == "10/21"
    # Members outside the clubs carry no faction; a minister who is no member is a guest.
    assert "faction" not in members.person("Piotr Zieliński", "Poseł", 13)
    assert members.person("Ewa Wiśniewska", "Minister Przykładów") == {
        "type": "guest", "label": "Ewa Wiśniewska", "role": "Minister Przykładów"}
    # A member the list does not hold keeps the id of the statement list.
    assert members.person("Nowy Poseł", "Poseł", 99) == {
        "type": "memberOfParliament", "label": "Nowy Poseł", "role": "Poseł", "originPersonID": "10/99"}


def test_a_speaker_line_is_split_into_role_and_name():
    members = P.Members(raw_members(), 10)
    member = members.from_line("Sekretarz Stanu w Ministerstwie Przykładów Jan Kowalski:")
    assert (member["label"], member["role"], member["originPersonID"]) == (
        "Jan Kowalski", "Sekretarz Stanu w Ministerstwie Przykładów", "10/12")
    guest = members.from_line("Minister Przykładów Ewa Wiśniewska:")
    assert (guest["label"], guest["role"], guest["type"]) == ("Ewa Wiśniewska", "Minister Przykładów", "guest")


def test_the_marshal_is_named_by_the_note_on_who_presides():
    chairs = P.Chairs(P.Members(raw_members(), 10))
    assert chairs.person("Marszałek:")["label"] == "Marszałek Sejmu"            # not yet named
    chairs.note("(Na posiedzeniu przewodniczą marszałek Sejmu Barbara Wójcik oraz wicemarszałek Tomasz Malinowski)")
    marshal = chairs.person("Marszałek:")
    assert (marshal["label"], marshal["role"], marshal["context"]) == ("Barbara Wójcik", "Marszałek Sejmu", "president")
    vice = chairs.person("Wicemarszałek Tomasz Malinowski:")
    assert (vice["label"], vice["context"], vice["originPersonID"]) == ("Tomasz Malinowski", "vice-president", "10/21")
    assert chairs.person("Marszałek Senior Jan Kowalski:")["context"] == "interim-president"
    assert chairs.person("Poseł Jan Kowalski:") is None
    # A note on the vice-marshals does not rename the Marshal.
    chairs.note("(Przewodnictwo w obradach obejmuje wicemarszałek Sejmu Tomasz Malinowski)")
    assert chairs.marshal == "Barbara Wójcik"


def test_the_chairs_record_is_read_as_a_sequence():
    chairs = P.Chairs(P.Members(raw_members(), 10))
    tokens = P.chair_tokens(raw_day(DAY_ONE)["statements"]["0"], datetime.date(2030, 3, 5), chairs)
    assert [t.number for t in tokens if t.kind == "anchor"] == [1, 2, 3, 4, 5, 6]
    assert [t.number for t in tokens if t.kind == "vote"] == [1, 2, 3]
    breaks = [t for t in tokens if t.kind == "break"]
    assert [(b.start, b.end) for b in breaks] == [(_moment("2030-03-05T10:30:00"), _moment("2030-03-05T11:00:00"))]
    # The line that heads the statements handed in in writing is no chair, and nothing is said under it.
    said = [t.text for t in tokens if t.kind == "text"]
    assert "Teksty wystąpień niewygłoszonych:" not in said
    assert said[-1] == "Zarządzam przerwę w posiedzeniu do jutra do godz. 9."
    assert tokens[-1].kind == "note"                 # the day's end is no break with two times
    assert {t.chair["label"] for t in tokens if t.kind == "text"} == {"Barbara Wójcik", "Tomasz Malinowski"}


# --------------------------------------------------------------------------- #
# Speeches of the fixture
# --------------------------------------------------------------------------- #

def test_sitting_meta(proceedings):
    meta = proceedings["meta"]
    assert meta["session"] == SESSION
    assert meta["sourceLabel"] == "123. posiedzenie Sejmu 10. kadencji"
    assert meta["sourceURI"] == "https://api.sejm.gov.pl/sejm/term10/proceedings/123"
    assert meta["dates"] == [DAY_ONE, DAY_TWO]
    assert (meta["dateStart"], meta["dateEnd"]) == ("2030-03-05T10:00:00+01:00", "2030-03-06T09:16:00+01:00")


def test_statements_and_passages_of_the_chair_become_speeches(speeches):
    assert [s["speechIndex"] for s in speeches] == list(range(1, 14))
    assert [(s["debug"]["kind"], s["originTextID"]) for s in speeches] == [
        ("chair", "2030-03-05/0"), ("statement", "2030-03-05/1"), ("statement", "2030-03-05/2"),
        ("chair", "2030-03-05/0#002"), ("statement", "2030-03-05/3"),
        ("chair", "2030-03-05/0#003"), ("chair", "2030-03-05/0#003-2"), ("chair", "2030-03-05/0#003-3"),
        ("statement", "2030-03-05/4"), ("statement", "2030-03-05/5"),
        ("chair", "2030-03-06/0"), ("statement", "2030-03-06/2"), ("chair", "2030-03-06/0#002"),
    ]
    assert [s["date"] for s in speeches] == [DAY_ONE] * 10 + [DAY_TWO] * 3


def test_a_statement_runs_from_its_start_to_its_end_time(speeches):
    statement = speeches[2]
    assert (statement["dateStart"], statement["dateEnd"]) == ("2030-03-05T10:04:05+01:00", "2030-03-05T10:05:30+01:00")
    assert statement["sourceURI"] == "https://api.sejm.gov.pl/sejm/term10/proceedings/123/2030-03-05/transcripts/2"
    assert statement["debug"] == {"kind": "statement", "statement": 2}


def test_a_few_words_of_the_chair_stay_with_the_statement_before_them(speeches):
    report = speeches[1]
    assert _speakers(report) == [("Anna Nowak", "main-speaker"), ("Barbara Wójcik", "president")]
    assert _text(report)[-2:] == ["Dziękuję.", "Głos ma poseł Jan Kowalski."]
    # The speech ends that much later: 4 s and 0.6 s for each of the five words, up to the next statement.
    assert report["dateEnd"] == "2030-03-05T10:04:05+01:00"
    assert [p["label"] for p in report["people"]] == ["Anna Nowak", "Barbara Wójcik"]
    assert report["people"][0]["role"] == "Poseł Sprawozdawca"


def test_a_longer_passage_of_the_chair_is_a_speech_of_its_own(speeches):
    passage = speeches[3]
    assert (passage["dateStart"], passage["dateEnd"]) == ("2030-03-05T10:05:30+01:00", "2030-03-05T10:06:30+01:00")
    assert _speakers(passage) == [("Barbara Wójcik", "president")]
    assert passage["people"][0]["context"] == "president"
    assert _text(passage)[0] == "Dziękuję bardzo, panie pośle."
    assert _text(passage, "comment") == ["(Oklaski)", "(Głos z sali: Brawo!)"]
    assert passage["sourceURI"].endswith("/2030-03-05/transcripts/0#002")


def test_speaker_lines_inside_a_statement_change_the_speaker(speeches):
    interrupted = speeches[2]
    assert _speakers(interrupted) == [("Jan Kowalski", "main-speaker"), ("Barbara Wójcik", "president"),
                                      ("Jan Kowalski", "main-speaker")]
    assert "Marszałek:" not in _text(interrupted) and "Poseł Jan Kowalski:" not in _text(interrupted)
    assert _text(interrupted, "comment") == ["(Dzwonek)", "(Poseł Anna Nowak: Brawo!)"]
    # What a speaker reads out in parentheses stays in the sentence.
    assert "Ten projekt to przykład (druk nr 1) dobrej roboty." in _text(interrupted)
    answered = speeches[8]
    assert _speakers(answered)[:3] == [("Piotr Zieliński", "main-speaker"), ("Anna Nowak", "speaker"),
                                       ("Piotr Zieliński", "main-speaker")]
    assert [(p["label"], p["context"]) for p in answered["people"]] == [
        ("Piotr Zieliński", "main-speaker"), ("Anna Nowak", "speaker"), ("Tomasz Malinowski", "vice-president")]


def test_a_note_is_a_comment_of_one_sentence(speeches):
    opening = speeches[0]
    comments = [b for b in opening["textBody"] if b["type"] == "comment"]
    assert comments[0] == {"type": "comment", "speaker": None, "speakerstatus": None,
                           "sentences": [{"text": "(Początek posiedzenia o godz. 10 min 00)"}]}
    assert all(len(b["sentences"]) == 1 for b in comments)


def test_votes_cut_the_chairs_passage_where_the_agenda_item_changes(speeches):
    first, second, third = speeches[5:8]
    assert (first["debug"], second["debug"], third["debug"]) == (
        {"kind": "chair", "votes": [1, 2]}, {"kind": "chair", "votes": [3, 3], "part": 2}, {"kind": "chair", "part": 3})
    # A cut lies 8 s after the time of the last vote before it.
    assert (first["dateStart"], first["dateEnd"]) == ("2030-03-05T10:07:30+01:00", "2030-03-05T10:09:38+01:00")
    assert (second["dateStart"], second["dateEnd"]) == ("2030-03-05T10:09:38+01:00", "2030-03-05T10:11:38+01:00")
    assert (third["dateStart"], third["dateEnd"]) == ("2030-03-05T10:11:38+01:00", "2030-03-05T10:13:30+01:00")
    # The chair's finding belongs to the vote; the next item starts the next part.
    assert _text(first)[-1] == "Sejm ustawę uchwalił."
    assert _text(second)[0].startswith("Przystępujemy do rozpatrzenia punktu 2.")
    assert _text(second)[-1] == "Sejm wniosek przyjął."
    assert _text(third)[0].startswith("Przystępujemy do rozpatrzenia punktu 3.")


def test_agenda_items(speeches):
    item = speeches[1]["agendaItem"]
    assert item == {
        "officialTitle": "Sprawozdanie Komisji Przykładowej o rządowym projekcie ustawy o przykładach (druki nr 1 i 2).",
        "title": "Sprawozdanie Komisji Przykładowej o rządowym projekcie ustawy o przykładach",
        "id": "1", "type": "regular"}
    # The passage that opens the sitting, and the one that opens a later day.
    assert (speeches[0]["agendaItem"]["title"], speeches[0]["agendaItem"]["type"]) == ("Otwarcie posiedzenia", "opening")
    assert "id" not in speeches[0]["agendaItem"]
    assert (speeches[10]["agendaItem"]["title"], speeches[10]["agendaItem"]["type"]) == ("Wznowienie posiedzenia", "procedural")
    # Votes belong to the item their record names; an item without a statement has the title the chair announces.
    assert (speeches[5]["agendaItem"]["id"], speeches[5]["agendaItem"]["type"]) == ("1", "voting")
    assert speeches[6]["agendaItem"] == {
        "officialTitle": "Wybór członka Komisji Przykładowej (druk nr 3).", "title": "Wybór członka Komisji Przykładowej",
        "id": "2", "type": "voting", "nativeType": "PL-glosowanie"}
    # A passage without votes belongs to the item the chair announces in it.
    assert (speeches[7]["agendaItem"]["id"], speeches[7]["agendaItem"]["type"]) == ("3", "qa")
    # Statements outside the numbered items carry their heading; the chair's words after them stay under it.
    assert speeches[11]["agendaItem"] == {"officialTitle": "Oświadczenia.", "title": "Oświadczenia",
                                           "type": "regular", "nativeType": "PL-oswiadczenia_poselskie"}
    assert speeches[12]["agendaItem"]["title"] == "Oświadczenia"


def test_a_break_ends_a_passage_and_the_words_after_it_lead_to_the_next_statement(speeches):
    before, after = speeches[8], speeches[9]
    # Before the break: thanks and the announcement stay with the statement.
    assert _text(before)[-3:] == ["Dziękuję.", "Ogłaszam przerwę do godz.", "11."]
    assert _text(before, "comment")[-1] == "(Przerwa w posiedzeniu od godz. 10 min 30 do godz. 11 min 00)"
    assert before["dateEnd"] == "2030-03-05T10:14:37+01:00"
    # After it: the chair's words open the next statement, which starts that much earlier.
    assert _speakers(after)[:2] == [("Tomasz Malinowski", "vice-president"), ("Jan Kowalski", "main-speaker")]
    assert _text(after)[:2] == ["Wznawiam obrady.", "Głos ma poseł Jan Kowalski."]
    assert after["dateStart"] == "2030-03-05T11:00:21+01:00"
    assert after["people"][0]["label"] == "Jan Kowalski"


def test_an_unusable_end_time_is_estimated_from_the_length_of_the_text(speeches):
    estimated = speeches[9]
    assert estimated["debug"] == {"kind": "statement", "statement": 5, "endEstimated": True}
    # 11 words at 1.6 a second and 5 s on top, from 11:00:30; then 14 words of the chair.
    assert estimated["dateEnd"] == "2030-03-05T11:00:54+01:00"
    assert [s["debug"].get("endEstimated") for s in speeches].count(True) == 1


def test_statements_handed_in_in_writing_are_left_out(speeches):
    assert not any("Maria Lewandowska" in p["label"] for s in speeches for p in s["people"])
    # The chair's words around their list are spoken and stay.
    assert _text(speeches[9])[-2:] == ["Zarządzam przerwę w posiedzeniu do jutra do godz.", "9."]


def test_a_statement_without_times_stays_in_the_chairs_passage(speeches):
    opening = speeches[10]
    assert opening["debug"] == {"kind": "chair", "untimedStatements": [1]}
    assert (opening["dateStart"], opening["dateEnd"]) == ("2030-03-06T09:00:00+01:00", "2030-03-06T09:10:00+01:00")
    assert _speakers(opening) == [("Tomasz Malinowski", "vice-president"), ("Anna Nowak", "speaker"),
                                  ("Tomasz Malinowski", "vice-president")]
    assert [(p["label"], p["context"]) for p in opening["people"]] == [
        ("Tomasz Malinowski", "vice-president"), ("Anna Nowak", "speaker")]


def test_the_last_passage_runs_to_the_end_of_the_day(speeches):
    closing = speeches[12]
    assert (closing["dateStart"], closing["dateEnd"]) == ("2030-03-06T09:11:00+01:00", "2030-03-06T09:16:00+01:00")
    assert _text(closing)[-1] == "Zamykam posiedzenie."
    assert _text(closing, "comment")[-1] == "(Koniec posiedzenia o godz. 9 min 15)"


def test_people_carry_role_club_and_source_id(speeches):
    assert speeches[0]["people"] == [{
        "type": "memberOfParliament", "label": "Barbara Wójcik", "role": "Marszałek Sejmu", "firstname": "Barbara",
        "lastname": "Wójcik", "faction": {"label": "ABC"}, "originPersonID": "10/20", "context": "president"}]
    minister = speeches[4]["people"][0]
    assert minister == {"type": "guest", "label": "Ewa Wiśniewska", "role": "Minister Przykładów", "context": "main-speaker"}


def test_without_a_member_list_speakers_keep_their_names(proceedings):
    doc = P.parse_sitting(raw_sitting(), [raw_day(DAY_ONE), raw_day(DAY_TWO)], None, SESSION, StubNLP())
    assert len(doc["data"]) == len(proceedings["data"])
    speaker = doc["data"][1]["people"][0]
    assert (speaker["label"], speaker["originPersonID"]) == ("Anna Nowak", "10/11")
    assert "faction" not in speaker


def test_a_day_without_the_chairs_record_is_refused():
    day = raw_day(DAY_TWO)
    del day["statements"]["0"]
    with pytest.raises(ValueError):
        P.parse_sitting(raw_sitting(), [day], raw_members(), SESSION, StubNLP())


# --------------------------------------------------------------------------- #
# Cutting passages
# --------------------------------------------------------------------------- #

def _vote_run(count: int, *, seconds: int = 30, item=lambda n: 1) -> tuple[P.Passage, dict]:
    """A passage of ``count`` votes, one every ``seconds``, each with its question and its finding."""
    start = _moment("2030-03-05T12:00:00")
    chair = {"label": "Barbara Wójcik", "context": "president"}
    tokens, votes = [], {}
    for n in range(1, count + 1):
        tokens += [P.Token("text", f"Kto jest za przyjęciem {n}. poprawki?", chair=chair), P.Token("vote", number=n),
                   P.Token("text", "Sejm poprawkę odrzucił.", chair=chair)]
        when = start + datetime.timedelta(seconds=n * seconds)
        votes[n] = {"votingNumber": n, "date": when.replace(tzinfo=None).isoformat(), "title": f"Pkt. {item(n)} Ustawa"}
    end = start + datetime.timedelta(seconds=count * seconds + 20)
    return P.Passage(start, end, tokens, after=7, before=8), votes


def test_a_long_run_of_votes_is_cut_into_parts_of_about_equal_length():
    passage, votes = _vote_run(98)                    # 49 minutes on one agenda item
    parts = P.cut_at_votes(passage, votes)
    assert len(parts) == 4
    assert all(part.seconds <= P.MAX_CHAIR_SECONDS for part in parts)
    assert [len(part.votes) for part in parts] == [24, 25, 25, 24]
    # Every part holds whole votes, from the question to the finding.
    assert all(part.tokens[0].text.startswith("Kto jest za") and part.tokens[-1].text == "Sejm poprawkę odrzucił."
               for part in parts)
    assert (parts[0].start, parts[-1].end) == (passage.start, passage.end)
    assert all(a.end == b.start for a, b in zip(parts, parts[1:]))
    assert (parts[0].after, parts[0].before, parts[-1].after, parts[-1].before) == (7, None, None, 8)


def test_votes_on_one_item_within_the_limit_stay_together():
    passage, votes = _vote_run(10)
    assert P.cut_at_votes(passage, votes) == [passage]


def test_votes_are_cut_at_every_change_of_agenda_item():
    passage, votes = _vote_run(6, item=lambda n: 1 if n <= 2 else 2 if n <= 5 else 3)
    parts = P.cut_at_votes(passage, votes)
    assert [part.votes for part in parts] == [[1, 2], [3, 4, 5], [6]]
    assert parts[0].end == _moment("2030-03-05T12:01:08")      # 8 s after the second vote


def test_a_vote_without_a_time_is_no_place_to_cut():
    passage, votes = _vote_run(4, item=lambda n: n)
    votes[2]["date"] = None
    assert [part.votes for part in P.cut_at_votes(passage, votes)] == [[1], [2, 3], [4]]


def test_a_break_cuts_a_passage_within_the_minutes_the_record_names():
    start, end = _moment("2030-03-05T12:04:40"), _moment("2030-03-05T12:31:10")
    chair = {"label": "Barbara Wójcik", "context": "president"}
    tokens = [P.Token("text", "Ogłaszam przerwę.", chair=chair),
              P.Token("break", "(Przerwa…)", start=_moment("2030-03-05T12:05:00"), end=_moment("2030-03-05T12:30:00")),
              P.Token("text", "Wznawiam obrady.", chair=chair)]
    before, after = P.cut_at_breaks(P.Passage(start, end, tokens, after=3, before=4))
    assert (before.start, before.end) == (start, _moment("2030-03-05T12:06:00"))
    assert (after.start, after.end) == (_moment("2030-03-05T12:30:00"), end)
    assert (before.after, before.before, after.after, after.before) == (3, None, None, 4)
    assert before.tokens[-1].kind == "break" and after.tokens[0].text == "Wznawiam obrady."


def test_a_break_cannot_begin_before_the_vote_that_precedes_it():
    start, end = _moment("2030-03-05T10:46:44"), _moment("2030-03-05T10:59:00")
    chair = {"label": "Barbara Wójcik", "context": "president"}
    # The record repeats the first break's start for the second one; the vote between them says otherwise.
    tokens = [P.Token("text", "Ogłaszam przerwę.", chair=chair),
              P.Token("break", "(1)", start=_moment("2030-03-05T10:47:00"), end=_moment("2030-03-05T10:50:00")),
              P.Token("text", "Kto jest za?", chair=chair), P.Token("vote", number=8),
              P.Token("text", "Sejm wniosek odrzucił. Minuta przerwy.", chair=chair),
              P.Token("break", "(2)", start=_moment("2030-03-05T10:47:00"), end=_moment("2030-03-05T10:52:00")),
              P.Token("text", "Wznawiam obrady.", chair=chair)]
    votes = {8: {"date": "2030-03-05T10:52:35", "title": "Pkt. 1 Ustawa"}}
    first, second, third = P.cut_at_breaks(P.Passage(start, end, tokens), votes)
    assert (first.start, first.end) == (start, _moment("2030-03-05T10:48:00"))
    assert (second.start, second.end) == (_moment("2030-03-05T10:50:00"), _moment("2030-03-05T10:52:43"))
    assert (third.start, third.end) == (_moment("2030-03-05T10:52:43"), end)
    assert second.votes == [8]


def test_a_break_past_midnight_is_on_the_next_day():
    start, end = _moment("2030-03-06T00:02:00"), _moment("2030-03-06T00:21:00")
    chair = {"label": "Barbara Wójcik", "context": "president"}
    # The times of a break are read with the date of the sitting day.
    tokens = [P.Token("text", "Ogłaszam przerwę.", chair=chair),
              P.Token("break", "(Przerwa…)", start=_moment("2030-03-05T00:05:00"), end=_moment("2030-03-05T00:20:00")),
              P.Token("text", "Wznawiam obrady.", chair=chair)]
    before, after = P.cut_at_breaks(P.Passage(start, end, tokens))
    assert (before.end, after.start) == (_moment("2030-03-06T00:06:00"), _moment("2030-03-06T00:20:00"))


def test_a_passage_too_dense_for_its_time_is_no_speech_of_its_own():
    chair = {"label": "Barbara Wójcik", "context": "president"}
    start = _moment("2030-03-05T12:00:00")
    words = P.Token("text", " ".join(["słowo"] * 60), chair=chair)
    assert P._own_speech(P.Passage(start, start + datetime.timedelta(seconds=30), [words]))
    assert not P._own_speech(P.Passage(start, start + datetime.timedelta(seconds=16), [words]))     # 3.75 words a second
    assert not P._own_speech(P.Passage(start, start + datetime.timedelta(seconds=10), [words]))
    few = P.Token("text", "Dziękuję. Głos ma poseł Jan Kowalski.", chair=chair)
    assert not P._own_speech(P.Passage(start, start + datetime.timedelta(seconds=60), [few]))
    # A vote makes a passage a speech whatever its length in words.
    assert P._own_speech(P.Passage(start, start + datetime.timedelta(seconds=60), [few, P.Token("vote", number=1)]))


def test_repair_keeps_usable_end_times_and_small_overlaps():
    def statement(number, start, end, words=40):
        block = P.Block(" ".join(["słowo"] * words), {"label": "X"})
        return P.Statement(number, _moment(start), _moment(end) if end else None, {"label": "X"}, None, "", [block])
    day_end = _moment("2030-03-05T13:00:00")
    fine = statement(1, "2030-03-05T12:00:00", "2030-03-05T12:01:05")              # 5 s into the next one
    backwards = statement(2, "2030-03-05T12:01:00", "2030-03-05T08:36:40")
    far = statement(3, "2030-03-05T12:10:00", "2030-03-05T12:40:00")               # 20 minutes into the next one
    none = statement(4, "2030-03-05T12:20:00", None)
    statements = [fine, backwards, far, none]
    P.repair_times(statements, day_end)
    assert [s.end_estimated for s in statements] == [False, True, True, True]
    assert fine.end == _moment("2030-03-05T12:01:05")
    assert backwards.end == _moment("2030-03-05T12:01:30")                         # 40 words: 25 s and 5 s on top
    assert far.end == _moment("2030-03-05T12:10:30")
    # An estimate never reaches past the start of the next statement.
    long = statement(5, "2030-03-05T12:30:00", "2030-03-05T08:00:00", words=4000)
    following = statement(6, "2030-03-05T12:35:00", "2030-03-05T12:36:00")
    P.repair_times([long, following], day_end)
    assert long.end == following.start


# --------------------------------------------------------------------------- #
# Scraper
# --------------------------------------------------------------------------- #

class FakeSource:
    """Stands in for the API: answers from a table of paths and records what was asked."""

    def __init__(self, answers: dict):
        self.answers = answers
        self.asked: list[str] = []

    @property
    def requests(self) -> int:
        return len(self.asked)

    def get_json(self, path: str):
        self.asked.append(path)
        return self.answers.get(path)

    def get_text(self, path: str):
        self.asked.append(path)
        return self.answers.get(path)


def _api_answers() -> dict:
    """The fixture sitting as the API would answer for it."""
    sitting, answers = raw_sitting(), {}
    answers["term10/proceedings/123"] = sitting["sitting"]
    answers["term10/votings/123"] = sitting["votings"]
    for date in (DAY_ONE, DAY_TWO):
        day = raw_day(date)
        answers[f"term10/proceedings/123/{date}/transcripts"] = day["list"]
        for number, html in day["statements"].items():
            answers[f"term10/proceedings/123/{date}/transcripts/{number}"] = html
        other = {"unid": "FFFF6666", "title": "Komisja Przykładowa", "type": "komisja"}
        answers[f"term10/videos/{date}"] = [*raw_videos()["days"][date], other]
    answers["term10/MP"] = raw_members()["members"]
    answers["term10/clubs"] = raw_members()["clubs"]
    return answers


def _args(**overrides) -> argparse.Namespace:
    values = {"period": 10, "limit_to_period": True, "limit_session": "", "force": False, "pl_session": [], "retry_count": 3}
    return argparse.Namespace(**{**values, **overrides})


TODAY = datetime.date(2030, 3, 10)


def test_only_spoken_statements_are_fetched():
    assert F.spoken_statements(raw_day(DAY_ONE)["list"]) == [0, 1, 2, 3, 4, 5]
    assert F.day_complete(raw_day(DAY_ONE))
    partial = raw_day(DAY_ONE)
    del partial["statements"]["4"]
    assert not F.day_complete(partial)
    assert not F.day_complete(None) and not F.day_complete({"list": {"statements": []}, "statements": {}})


def test_a_sitting_has_ended_once_its_last_day_is_past():
    record = raw_sitting()["sitting"]
    assert F.has_ended(record, TODAY)
    assert not F.has_ended(record, datetime.date(2030, 3, 6))          # its last day
    assert not F.has_ended({**record, "number": 0}, TODAY)             # a planned sitting has no number
    assert not F.has_ended({"number": 5, "dates": []}, TODAY)


def test_a_named_sitting_is_fetched_whole_and_then_skipped_without_a_request(tmp_path):
    config, source = Config(tmp_path), FakeSource(_api_answers())
    args = _args(pl_session=[SESSION])
    sittings = F.select_sittings(config, args, source, TODAY)
    assert list(sittings) == [SESSION] and source.asked == ["term10/proceedings/123"]
    assert F.fetch_sitting(config, SESSION, sittings[SESSION], source)
    # Its record, and per day the list, the transmissions and one request per spoken statement; the votes once.
    assert source.requests == 1 + (1 + 6 + 1) + (1 + 3 + 1) + 1
    assert F.sitting_complete(config, SESSION)
    assert config.sessions() == [SESSION]
    stored = json.loads(config.raw_videos(SESSION).read_text())
    assert [v["unid"] for v in stored["days"][DAY_ONE]] == ["AAAA1111", "CCCC3333"]      # the committee is not kept
    assert len(json.loads(config.raw_sitting(SESSION).read_text())["votings"]) == 3
    assert "6" not in json.loads(config.raw_day(SESSION, DAY_ONE).read_text())["statements"]

    again = FakeSource(_api_answers())
    assert F.select_sittings(config, args, again, TODAY) == {} and again.asked == []


def test_a_sitting_outside_the_scope_costs_no_request(tmp_path):
    source = FakeSource(_api_answers())
    assert F.select_sittings(Config(tmp_path), _args(pl_session=[SESSION], limit_session="^10047$"), source, TODAY) == {}
    assert F.select_sittings(Config(tmp_path), _args(pl_session=["9123"]), source, TODAY) == {}
    assert source.asked == []


def test_without_named_sittings_the_list_of_the_term_is_confined_before_anything_else(tmp_path):
    ended = {"number": 122, "dates": ["2030-02-20"]}
    planned = {"number": 0, "dates": ["2030-04-02"]}
    running = {"number": 124, "dates": ["2030-03-09", "2030-03-10"]}
    source = FakeSource({"term10/proceedings": [ended, raw_sitting()["sitting"], running, planned]})
    assert list(F.select_sittings(Config(tmp_path), _args(), source, TODAY)) == ["10122", "10123"]
    assert list(F.select_sittings(Config(tmp_path), _args(limit_session="^10123$"), source, TODAY)) == ["10123"]
    assert source.asked == ["term10/proceedings"] * 2


def test_an_interrupted_day_continues_with_the_statements_it_lacks(tmp_path):
    config = Config(tmp_path)
    answers = _api_answers()
    missing = answers.pop(f"term10/proceedings/123/{DAY_ONE}/transcripts/4")
    first = FakeSource(answers)
    assert not F.fetch_day(config, SESSION, DAY_ONE, first)
    assert not F.fetch_sitting(config, SESSION, raw_sitting()["sitting"], FakeSource(answers))
    assert config.sessions() == []                   # an incomplete sitting is not handed on

    answers[f"term10/proceedings/123/{DAY_ONE}/transcripts/4"] = missing
    second = FakeSource(answers)
    assert F.fetch_day(config, SESSION, DAY_ONE, second)
    assert second.asked == [f"term10/proceedings/123/{DAY_ONE}/transcripts/4"]


def test_a_day_the_api_has_no_statements_for_is_left_for_later(tmp_path):
    source = FakeSource({})
    assert not F.fetch_day(Config(tmp_path), SESSION, DAY_ONE, source)
    assert not Config(tmp_path).raw_day(SESSION, DAY_ONE).exists()


def test_fetch_originals_stores_the_members_with_a_sitting_it_wrote(tmp_path, monkeypatch):
    config, source = Config(tmp_path), FakeSource(_api_answers())
    monkeypatch.setattr(F, "_Source", lambda retry_count: source)
    monkeypatch.setattr(F, "has_ended", lambda record, today: True)
    F.fetch_originals(config, _args(pl_session=[SESSION]))
    members = json.loads(config.raw_members(10).read_text())
    assert len(members["members"]) == 6 and [c["id"] for c in members["clubs"]] == ["ABC", "XYZ"]
    assert source.asked[-2:] == ["term10/MP", "term10/clubs"]
    # A second run finds everything stored and asks for nothing.
    quiet = FakeSource(_api_answers())
    monkeypatch.setattr(F, "_Source", lambda retry_count: quiet)
    F.fetch_originals(config, _args(pl_session=[SESSION]))
    assert quiet.asked == []


# --------------------------------------------------------------------------- #
# From files to files
# --------------------------------------------------------------------------- #

def test_the_parsers_write_one_file_per_session_and_skip_what_is_current(tmp_path, monkeypatch):
    config = Config(tmp_path)
    for directory in ("proceedings", "media"):
        config.dir(directory, create=True)
    config.raw_sitting(SESSION).write_text(json.dumps(raw_sitting()))
    config.raw_videos(SESSION).write_text(json.dumps(raw_videos()))
    config.raw_members(10).write_text(json.dumps(raw_members()))
    for date in (DAY_ONE, DAY_TWO):
        config.raw_day(SESSION, date).write_text(json.dumps(raw_day(date)))
    monkeypatch.setattr(P, "load_nlp", lambda model: StubNLP())
    args = _args()

    MP.parse_media(config, args)
    P.parse_proceedings(config, args)
    media_file, proceedings_file = config.file(SESSION, "media"), config.file(SESSION, "proceedings")
    assert len(json.loads(media_file.read_text())["data"]) == 2
    assert len(json.loads(proceedings_file.read_text())["data"]) == 13
    assert config.sessions() == [SESSION]            # the parsed and the members file are no sessions

    stamps = (media_file.stat().st_mtime_ns, proceedings_file.stat().st_mtime_ns)
    MP.parse_media(config, args)
    P.parse_proceedings(config, args)
    assert (media_file.stat().st_mtime_ns, proceedings_file.stat().st_mtime_ns) == stamps
    # Another term is out of scope.
    P.parse_proceedings(config, _args(period=9, force=True))
    assert proceedings_file.stat().st_mtime_ns == stamps[1]


# --------------------------------------------------------------------------- #
# Audio staging
# --------------------------------------------------------------------------- #

MASTER = """#EXTM3U
#EXT-X-STREAM-INF:PROGRAM-ID=1,BANDWIDTH=2076013,RESOLUTION=1280x720
index-f1-v1-a1.m3u8
#EXT-X-STREAM-INF:PROGRAM-ID=1,BANDWIDTH=557085,RESOLUTION=640x360
index-f4-v1-f1-a1.m3u8

#EXT-X-I-FRAME-STREAM-INF:BANDWIDTH=349663,URI="iframes-f4-v1-f1-a1.m3u8"
"""


def test_the_sound_alone_is_asked_for_first_then_the_smallest_rendition():
    base = "https://edge.example.org/mp4-abr/sejm/1000/2000/1/10/ENC01/1-2/"
    assert align_prep.audio_candidates(base + "playlist.m3u8", MASTER) == [
        base + "index-f1-a1.m3u8", base + "index-f4-v1-f1-a1.m3u8", base + "playlist.m3u8"]
    # A master that names its renditions differently: no guess at an audio playlist.
    other = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nvideo_720.m3u8\n"
    assert align_prep.audio_candidates(base + "playlist.m3u8", other) == [base + "video_720.m3u8", base + "playlist.m3u8"]
    assert align_prep.audio_candidates(base + "playlist.m3u8", "#EXTM3U\n") == [base + "playlist.m3u8"]


def test_audio_is_staged_only_for_speeches_with_text_and_alignable_length():
    text = [{"textBody": [{"type": "speech", "sentences": [{"text": "Tekst."}]}]}]
    clip = "https://stream.example.org/stream/ENC01/AAAA1111/playlist.m3u8?start=1&stop=2"
    spec = align_prep._extract({"media": {"videoFileURI": clip, "duration": 120.0}, "textContents": text})
    assert (spec.source_url, spec.session_key) == (clip, None)
    assert align_prep._extract({"media": {"videoFileURI": clip, "duration": 120.0}, "textContents": []}) is None
    assert align_prep._extract({"media": {"videoFileURI": "https://x/v.mp4"}, "textContents": text}) is None
    long = {"media": {"videoFileURI": clip, "duration": 3000.0}, "textContents": text}
    assert align_prep._extract(long) is None
    assert long["debug"]["alignSkip"] == "clip-too-long-3000s"


def test_the_staged_clips_length_replaces_the_speechs_own(tmp_path, monkeypatch):
    monkeypatch.setattr(align_prep, "clip_seconds", lambda path: 86.0)
    speech = {"media": {"duration": 85.0}}
    align_prep._write_clip_length(speech, tmp_path / "clip.mp3")
    assert speech["media"]["duration"] == 86.0
    monkeypatch.setattr(align_prep, "clip_seconds", lambda path: 0.0)
    align_prep._write_clip_length(speech, tmp_path / "missing.mp3")
    assert speech["media"]["duration"] == 86.0
