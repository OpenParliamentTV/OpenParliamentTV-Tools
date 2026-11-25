"""PL entity list: Wikidata query responses and the Sejm's member lists turned into the document the entity linking reads. No network."""

from __future__ import annotations

from optv.parliaments.PL.scraper import build_entity_dump as B
from optv.shared.nel import cleanup, get_nel_data, link_entities


def _row(qid, *, pl=None, mul=None, en=None, aliases="", birth=None, latest=None):
    row = {"person": {"value": f"http://www.wikidata.org/entity/{qid}"}, "aliases": {"value": aliases}}
    for key, value in (("label_pl", pl), ("label_mul", mul), ("label_en", en), ("latest", latest)):
        if value is not None:
            row[key] = {"value": value}
    if birth is not None:
        row["birth"] = {"value": f"{birth}T00:00:00Z"}
    return row


def _payload(*rows):
    return {"results": {"bindings": list(rows)}}


def _member(mid, first, last, born, second=None):
    member = {"id": mid, "firstName": first, "lastName": last, "firstLastName": f"{first} {last}", "birthDate": born}
    if second:
        member["secondName"] = second
        member["firstLastName"] = f"{first} {second} {last}"
    return member


def test_label_is_polish_then_language_independent_then_english():
    persons = B.parse_persons(_payload(
        _row("Q1", pl="Anna Nowak", en="Anna Nowak (politician)", birth="1970-01-02"),
        _row("Q2", mul="Jan Kowalski", en="Jan Kowalski"),
        _row("Q3", en="Ewa Wiśniewska"),
        _row("Q4"),                                  # no label at all: left out
    ))
    assert [p["label"] for p in persons.values()] == ["Anna Nowak", "Jan Kowalski", "Ewa Wiśniewska"]
    assert persons["Q1"]["aliases"] == ["Anna Nowak (politician)"]
    assert (persons["Q1"]["birth"], persons["Q2"]["birth"]) == ("1970-01-02", "")
    assert "Q4" not in persons


def test_aliases_of_one_word_are_left_out():
    person = B.parse_persons(_payload(
        _row("Q1", pl="Maria Lewandowska", aliases="Lewandowska|Maria Anna Lewandowska|Maria Zielińska")))["Q1"]
    assert person["aliases"] == ["Maria Anna Lewandowska", "Maria Zielińska"]


def test_a_member_is_written_with_and_without_the_second_name():
    assert B.member_names(_member(1, "Mirosław", "Orliński", "1970-01-01", second="Adam")) == [
        "Mirosław Adam Orliński", "Mirosław Orliński"]
    assert B.member_names(_member(2, "Anna", "Nowak", "1970-01-01")) == ["Anna Nowak"]


def test_listed_members_are_joined_by_name_and_date_of_birth():
    persons = B.parse_persons(_payload(
        _row("Q1", pl="Anna Nowak", birth="1970-01-02"),
        _row("Q2", pl="Anna Nowak", birth="1985-05-06"),              # a namesake
        _row("Q3", pl="Mirosław Orliński", birth="1968-03-04"),       # listed with a second name
        _row("Q4", pl="Jan Kowalski"),                                # no date of birth on Wikidata
        _row("Q5", pl="Piotr Zieliński", birth="1950-01-01"),         # another man of that name
        _row("Q6", pl="Maria Lewandowska", birth="1962-06-05"),       # day and month the other way round
        _row("Q7", pl="Ewa Wiśniewska", birth="1988-01-01"),          # Wikidata has the year only
    ))
    lists = {10: [
        _member(11, "Anna", "Nowak", "1985-05-06"),
        _member(12, "Mirosław", "Orliński", "1968-03-04", second="Adam"),
        _member(13, "Jan", "Kowalski", "1975-07-08"),
        _member(14, "Piotr", "Zieliński", "1990-09-09"),
        _member(15, "Nowa", "Posłanka", "1991-01-01"),
        _member(16, "Maria", "Lewandowska", "1962-05-06"),
        _member(17, "Ewa", "Wiśniewska", "1988-05-06"),
    ]}
    matched, unmatched = B.match_members(persons, lists)
    assert matched == {"Q2": ["10/11"], "Q3": ["10/12"], "Q4": ["10/13"], "Q6": ["10/16"], "Q7": ["10/17"]}
    assert unmatched == ["10/14 Piotr Zieliński", "10/15 Nowa Posłanka"]


def test_namesakes_born_in_the_same_year_are_told_apart_by_the_day_or_not_at_all():
    persons = B.parse_persons(_payload(
        _row("Q1", pl="Jan Kowalski", birth="1970-01-02"), _row("Q2", pl="Jan Kowalski", birth="1970-11-12")))
    assert B.match_members(persons, {10: [_member(1, "Jan", "Kowalski", "1970-11-12")]})[0] == {"Q2": ["10/1"]}
    assert B.match_members(persons, {10: [_member(1, "Jan", "Kowalski", "1970-06-06")]}) == ({}, ["10/1 Jan Kowalski"])


def test_a_listed_member_known_only_as_a_minister_is_joined_too():
    government = B.parse_persons(_payload(_row("Q9", pl="Ewa Wiśniewska", birth="1981-08-27", latest="2023-12-13T00:00:00Z")))
    doc = B.build_entities({}, government, {10: [_member(68, "Ewa", "Wiśniewska", "1981-08-27")]})
    assert doc["data"][0] == {"id": "Q9", "label": "Ewa Wiśniewska", "labelAlternative": [], "type": "person",
                              "subType": "person", "additionalInformation": {"originPersonID": "10/68"}}


def test_a_member_of_two_terms_carries_both_ids():
    persons = B.parse_persons(_payload(_row("Q1", pl="Anna Nowak", birth="1970-01-02")))
    lists = {9: [_member(40, "Anna", "Nowak", "1970-01-02")], 10: [_member(11, "Anna", "Nowak", "1970-01-02")]}
    doc = B.build_entities(persons, {}, lists)
    assert doc["data"][0]["additionalInformation"] == {"originPersonID": ["9/40", "10/11"]}


def test_members_are_written_oldest_term_first_so_the_latest_namesake_wins():
    members = B.parse_persons(_payload(
        _row("Q20", pl="Jan Kowalski", latest="2023-11-13T00:00:00Z"),
        _row("Q10", pl="Jan Kowalski", latest="1993-10-14T00:00:00Z"),
        _row("Q30", pl="Ewa Wiśniewska"),            # no dated term: first
    ))
    doc = B.build_entities(members, {}, {})
    persons = [e for e in doc["data"] if e["type"] == "person"]
    assert [e["id"] for e in persons] == ["Q30", "Q10", "Q20"]
    assert all(e["subType"] == "memberOfParliament" and "additionalInformation" not in e for e in persons)


def test_members_of_the_government_who_never_sat_are_persons_and_members_are_not_repeated():
    members = B.parse_persons(_payload(_row("Q1", pl="Anna Nowak", latest="2023-11-13T00:00:00Z")))
    government = B.parse_persons(_payload(
        _row("Q1", pl="Anna Nowak", latest="2023-12-13T00:00:00Z"),
        _row("Q2", pl="Ewa Wiśniewska", latest="2023-12-13T00:00:00Z"),
    ))
    doc = B.build_entities(members, government, {})
    persons = {e["id"]: e["subType"] for e in doc["data"] if e["type"] == "person"}
    assert persons == {"Q1": "memberOfParliament", "Q2": "person"}


def test_clubs_carry_the_ids_of_the_member_lists():
    doc = B.build_entities({}, {}, {})
    clubs = [e for e in doc["data"] if e["subType"] == "faction"]
    assert len(clubs) == len(B.PL_CLUBS) > 0
    labels = [e["label"] for e in clubs]
    assert len(set(labels)) == len(labels) and {"KO", "PiS"} <= set(labels)
    assert all(e["type"] == "organisation" and e["id"].startswith("Q") for e in clubs)
    # The id of the list is what the entity linking looks a club up by.
    assert len({cleanup(label) for label in labels}) == len(labels)
    assert "niez." not in labels


def test_a_speaker_is_linked_by_the_member_id_whatever_the_form_of_the_name(tmp_path):
    persons = B.parse_persons(_payload(_row("Q3", pl="Mirosław Orliński", birth="1968-03-04")))
    lists = {10: [_member(275, "Mirosław", "Orliński", "1968-03-04", second="Adam")]}
    import json
    (tmp_path / "entities.json").write_text(json.dumps(B.build_entities(persons, {}, lists)))
    known, factions = get_nel_data(tmp_path)
    speeches = [{"people": [{"label": "Mirosław Adam Orliński", "originPersonID": "10/275", "context": "main-speaker",
                             "faction": {"label": "KO"}}]}]
    person = link_entities(speeches, known, factions)[0]["people"][0]
    assert (person["wid"], person["wtype"]) == ("Q3", "PERSON")
    assert person["faction"]["wid"].startswith("Q")
