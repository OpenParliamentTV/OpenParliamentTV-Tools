"""DK entity list: Wikidata query responses turned into the document the entity linking reads. No network."""

from __future__ import annotations

from optv.parliaments.DK.scraper import build_entity_dump as B
from optv.shared.nel import cleanup


def _row(qid, *, da=None, mul=None, en=None, aliases="", latest=None):
    row = {"person": {"value": f"http://www.wikidata.org/entity/{qid}"}, "aliases": {"value": aliases}}
    for key, value in (("label_da", da), ("label_mul", mul), ("label_en", en), ("latest", latest)):
        if value is not None:
            row[key] = {"value": value}
    return row


def _payload(*rows):
    return {"results": {"bindings": list(rows)}}


def test_label_is_danish_then_language_independent_then_english():
    persons = B.parse_persons(_payload(
        _row("Q1", da="Anna Holm", en="Anna Holm (politician)"),
        _row("Q2", mul="Bo Friis", en="Bo Friis"),
        _row("Q3", en="Carla Dam"),
        _row("Q4"),                                  # no label at all: left out
    ))
    assert [p["label"] for p in persons.values()] == ["Anna Holm", "Bo Friis", "Carla Dam"]
    assert persons["Q1"]["aliases"] == ["Anna Holm (politician)"]
    assert "Q4" not in persons


def test_aliases_of_one_word_are_left_out():
    person = B.parse_persons(_payload(
        _row("Q1", da="Frida Olsen", aliases="Olsen|Frida H. Olsen|Frida Hansen Olsen")))["Q1"]
    assert person["aliases"] == ["Frida H. Olsen", "Frida Hansen Olsen"]


def test_members_are_written_oldest_term_first_so_the_latest_namesake_wins():
    members = B.parse_persons(_payload(
        _row("Q20", da="Jens Jensen", latest="2022-11-01T00:00:00Z"),
        _row("Q10", da="Jens Jensen", latest="1977-02-15T00:00:00Z"),
        _row("Q30", da="Erik Mose"),                 # no dated term: first
    ))
    doc = B.build_entities(members, {})
    persons = [e for e in doc["data"] if e["type"] == "person"]
    assert [e["id"] for e in persons] == ["Q30", "Q10", "Q20"]
    assert all(e["subType"] == "memberOfParliament" for e in persons)


def test_ministers_who_never_sat_are_persons_and_members_are_not_repeated():
    members = B.parse_persons(_payload(_row("Q1", da="Anna Holm", latest="2022-11-01T00:00:00Z")))
    ministers = B.parse_persons(_payload(
        _row("Q1", da="Anna Holm", latest="2026-04-01T00:00:00Z"),
        _row("Q2", da="Carla Dam", latest="2026-04-01T00:00:00Z"),
    ))
    doc = B.build_entities(members, ministers)
    persons = {e["id"]: e["subType"] for e in doc["data"] if e["type"] == "person"}
    assert persons == {"Q1": "memberOfParliament", "Q2": "person"}


def test_factions_carry_the_transcripts_abbreviations():
    doc = B.build_entities({}, {})
    factions = [e for e in doc["data"] if e["subType"] == "faction"]
    assert len(factions) == len(B.DK_PARTIES)
    labels = [e["label"] for e in factions]
    assert len(set(labels)) == len(labels) and {"S", "V", "M", "SF", "DF", "IA", "JF"} <= set(labels)
    assert len({e["id"] for e in factions}) == len(factions)
    assert all(e["type"] == "organisation" and e["id"].startswith("Q") for e in factions)
    # The abbreviation is what the entity linking looks a faction up by.
    assert len({cleanup(label) for label in labels}) == len(labels)
