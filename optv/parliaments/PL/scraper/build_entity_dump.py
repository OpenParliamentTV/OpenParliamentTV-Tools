"""Build ``metadata/entities.json`` for the PL entity linking from Wikidata and the Sejm's member lists.

Persons come from two queries:

1. Everyone who has held the position "member of the Sejm" (``P39 wd:Q19269361``), as ``memberOfParliament``. They are written oldest term first, so that a name two members share resolves to the more recent one.
2. Everyone who has held an office of minister or of secretary of state of Poland since ``OFFICE_SINCE``. A member of the government need not sit in the Sejm; those who never did are written as ``person``.

Wikidata does not record the Sejm's member ids, so the member lists the scraper stores (``original/proceedings/term{N}-members.json``) are joined in here: a member of a list is matched to the Wikidata person of the same name, by date of birth where two share it, and that person receives the member's id as ``additionalInformation.originPersonID`` (``10/123``: term and id, as the parser writes it). A speaker who is a member is then linked by id, whatever form of the name the record uses. Everyone else is linked by name.

A person's label is the Polish one, else the language-independent one, else the English one. The other variants and the Polish aliases of more than one word become ``labelAlternative``.

Factions are the clubs and circles of the Sejm under the ids the member lists use, a fixed list in this module.

Run: ``python -m optv.parliaments.PL.scraper.build_entity_dump <data_dir>``.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from pathlib import Path
from typing import Optional

from optv.parliaments import load_manifest
from optv.shared.cli import load_config, setup_logging
from optv.shared.entity_dump_bootstrap import bind, sparql_get
from optv.shared.nel import cleanup

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

# Members of the government are taken from this date on: the governments
# whose members can appear in the periods this parliament is set up for.
OFFICE_SINCE = "2023-10-01"

_PERSON_FIELDS = """
  OPTIONAL { ?person rdfs:label ?pl  FILTER(LANG(?pl) = "pl") }
  OPTIONAL { ?person rdfs:label ?mul FILTER(LANG(?mul) = "mul") }
  OPTIONAL { ?person rdfs:label ?en  FILTER(LANG(?en) = "en") }
  OPTIONAL { ?person skos:altLabel ?alias FILTER(LANG(?alias) IN ("pl", "mul")) }
  OPTIONAL { ?person wdt:P569 ?born }
"""
_PERSON_SELECT = """SELECT ?person (SAMPLE(?pl) AS ?label_pl) (SAMPLE(?mul) AS ?label_mul) (SAMPLE(?en) AS ?label_en)
       (GROUP_CONCAT(DISTINCT ?alias; separator="|") AS ?aliases) (MIN(?born) AS ?birth) (MAX(?start) AS ?latest)"""

# p:/ps: and not wdt:, so that a statement of non-preferred rank still counts.
SPARQL_MEMBERS = _PERSON_SELECT + """ WHERE {
  ?person p:P39 ?statement .
  ?statement ps:P39 wd:Q19269361 .
  OPTIONAL { ?statement pq:P580 ?start }
""" + _PERSON_FIELDS + "} GROUP BY ?person"

# Q83307 minister, Q736559 secretary of state; Q36 Poland, as the office's country or jurisdiction.
SPARQL_GOVERNMENT = _PERSON_SELECT + """ WHERE {
  ?person p:P39 ?statement .
  ?statement ps:P39 ?office ; pq:P580 ?start .
  ?office wdt:P279* ?kind .
  VALUES ?kind { wd:Q83307 wd:Q736559 }
  { ?office wdt:P17 wd:Q36 } UNION { ?office wdt:P1001 wd:Q36 }
  FILTER(?start >= "%(since)sT00:00:00Z"^^xsd:dateTime)
""" + _PERSON_FIELDS + "} GROUP BY ?person"

# ``label`` is the id the member lists give a club or circle; ``aliases`` add its name
# and earlier ids. A club is linked to its own item where Wikidata has one, else
# to the party or coalition it is the club of. Members outside the clubs
# (``niez.``) have no entry, nor has the circle Demokracja Bezpośrednia
# (``Demokracja``), whose item is not settled.
PL_CLUBS: list[dict] = [
    {"id": "Q1021144", "label": "KO", "aliases": ["Koalicja Obywatelska",
     "Klub Parlamentarny Koalicja Obywatelska - Platforma Obywatelska, Nowoczesna, Inicjatywa Polska, Zieloni"]},
    {"id": "Q156874", "label": "PiS", "aliases": ["Prawo i Sprawiedliwość", "Klub Parlamentarny Prawo i Sprawiedliwość"]},
    {"id": "Q140695333", "label": "RozwojPlus", "aliases": ["Rozwój Plus", "Klub Parlamentarny Rozwój Plus"]},
    {"id": "Q218477", "label": "PSL-TD", "aliases": ["Polskie Stronnictwo Ludowe", "Polskie Stronnictwo Ludowe - Trzecia Droga",
     "Klub Parlamentarny Polskie Stronnictwo Ludowe - Trzecia Droga"]},
    {"id": "Q66807204", "label": "Lewica", "aliases": ["Koalicyjny Klub Parlamentarny Lewicy (Nowa Lewica, PPS, Unia Pracy)"]},
    {"id": "Q61568052", "label": "Konfederacja", "aliases": ["Konfederacja Wolność i Niepodległość", "Klub Poselski Konfederacja"]},
    {"id": "Q141269102", "label": "Centrum", "aliases": ["Klub Parlamentarny Centrum"]},
    {"id": "Q100979832", "label": "Polska2050", "aliases": ["Polska2050-TD", "Polska 2050", "Klub Parlamentarny Polska 2050"]},
    {"id": "Q21006495", "label": "Razem", "aliases": ["Partia Razem", "Koło Poselskie Razem"]},
    {"id": "Q80578532", "label": "Konfederacja_KP", "aliases": ["Konfederacja Korony Polskiej",
     "Koło Poselskie Konfederacja Korony Polskiej"]},
]


def parse_persons(payload: dict) -> dict[str, dict]:
    """``{qid: {id, label, aliases, birth, latest}}`` from a person query's response; an item without a usable label is left out."""
    persons: dict[str, dict] = {}
    for b in (payload.get("results") or {}).get("bindings") or []:
        qid = (bind(b, "person") or "").rsplit("/", 1)[-1]
        names = [(bind(b, key) or "").strip() for key in ("label_pl", "label_mul", "label_en")]
        label = next((n for n in names if n), "")
        if not qid or not label:
            continue
        # An alias of one word is a bare surname or a first name: no key for a person.
        aliases = [a.strip() for a in (bind(b, "aliases") or "").split("|") if len(a.split()) > 1]
        persons[qid] = {
            "id": qid,
            "label": label,
            "aliases": sorted({n for n in [*names, *aliases] if n} - {label}),
            "birth": (bind(b, "birth") or "")[:10],
            "latest": bind(b, "latest") or "",
        }
    return persons


def member_names(member: dict) -> list[str]:
    """The forms a member's name takes: as the list writes it, with and without the second name."""
    first, second, last = (member.get(key) or "" for key in ("firstName", "secondName", "lastName"))
    forms = [member.get("firstLastName") or "", f"{first} {last}", f"{first} {second} {last}"]
    return list(dict.fromkeys(re.sub(r"\s+", " ", form).strip() for form in forms if form.strip()))


def match_members(persons: dict[str, dict], lists: dict[int, list[dict]]) -> tuple[dict[str, list[str]], list[str]]:
    """``({qid: [member ids]}, [unmatched])``: the members of the lists joined to the persons of Wikidata.

    A member matches the person who carries one of the member's name forms as label or alias and was born on the same day; failing that, in the same year (Wikidata often has the year only, or a day that differs from the Sejm's); failing that, a person of that name without a date of birth. A member with no such person, or with more than one, stays unmatched.
    """
    by_name: dict[str, list[dict]] = {}
    for person in persons.values():
        for name in {cleanup(n) for n in [person["label"], *person["aliases"]]}:
            if name:
                by_name.setdefault(name, []).append(person)
    matched: dict[str, list[str]] = {}
    unmatched: list[str] = []
    for term in sorted(lists):
        for member in lists[term]:
            found: dict[str, dict] = {}
            for name in member_names(member):
                for person in by_name.get(cleanup(name), []):
                    found[person["id"]] = person
            born = member.get("birthDate") or ""
            if born:
                # A person of that name born in another year is someone else.
                candidates = ([p for p in found.values() if p["birth"] == born]
                              or [p for p in found.values() if p["birth"][:4] == born[:4]]
                              or [p for p in found.values() if not p["birth"]])
            else:
                candidates = list(found.values())
            if len(candidates) == 1:
                matched.setdefault(candidates[0]["id"], []).append(f"{term}/{member['id']}")
            else:
                unmatched.append(f"{term}/{member['id']} {member.get('firstLastName')}")
    return matched, unmatched


def _entity(person: dict, sub_type: str, member_ids: Optional[list[str]] = None) -> dict:
    entity = {"id": person["id"], "label": person["label"], "labelAlternative": person["aliases"],
              "type": "person", "subType": sub_type}
    if member_ids:
        entity["additionalInformation"] = {"originPersonID": member_ids[0] if len(member_ids) == 1 else member_ids}
    return entity


def build_entities(members: dict[str, dict], government: dict[str, dict], lists: dict[int, list[dict]]) -> dict:
    """The entity document from the two person sets, the member lists and the club list."""
    # A listed member whose item lacks the membership statement can still be among the government's.
    matched, unmatched = match_members({**government, **members}, lists)
    data: list[dict] = []
    for person in sorted(members.values(), key=lambda p: (p["latest"], p["id"])):
        data.append(_entity(person, "memberOfParliament", matched.get(person["id"])))
    others = [p for qid, p in government.items() if qid not in members]
    for person in sorted(others, key=lambda p: (p["latest"], p["id"])):
        data.append(_entity(person, "person", matched.get(person["id"])))
    for club in PL_CLUBS:
        data.append({"id": club["id"], "label": club["label"], "labelAlternative": club["aliases"],
                     "type": "organisation", "subType": "faction"})
    listed = sum(len(members_of_term) for members_of_term in lists.values())
    logger.info(f"Built {len(members)} members of the Sejm ({listed - len(unmatched)} of {listed} listed members "
                f"joined by id), {len(others)} members of the government who never sat in the Sejm, "
                f"{len(PL_CLUBS)} clubs")
    if unmatched:
        logger.info(f"Listed members without a person on Wikidata: {unmatched}")
    return {
        "meta": {"source": "Wikidata SPARQL (P39 Q19269361 members of the Sejm; offices of minister and of "
                           f"secretary of state of Poland since {OFFICE_SINCE}), the Sejm's member lists "
                           "and the club list of this module"},
        "data": data,
    }


def member_lists(config) -> dict[int, list[dict]]:
    """The stored member lists by term, for the periods this parliament is set up for."""
    lists: dict[int, list[dict]] = {}
    for term in load_manifest(PARLIAMENT_ID)["periods"]:
        path = config.raw_members(term)
        if path.exists():
            lists[int(term)] = json.loads(path.read_text(encoding="utf-8")).get("members") or []
        else:
            logger.warning(f"No member list for term {term} ({path.name}): its members are linked by name only")
    return lists


def write_entity_dump(config) -> Path:
    logger.info("Querying Wikidata for members of the Sejm and of the government…")
    members = parse_persons(sparql_get(SPARQL_MEMBERS))
    government = parse_persons(sparql_get(SPARQL_GOVERNMENT % {"since": OFFICE_SINCE}))
    doc = build_entities(members, government, member_lists(config))
    target = config.dir("nel_data", create=True) / "entities.json"
    target.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info(f"Wrote {target} ({len(doc['data'])} entities)")
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir", type=Path)
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    setup_logging(args.debug)
    write_entity_dump(load_config(PARLIAMENT_ID, args.data_dir))


if __name__ == "__main__":
    main()
