"""The synthetic PL fixtures, parsed through the PL parser functions.

``tests/fixtures/PL/`` holds an invented sitting of two days in the files the PL scraper writes. Day one: an opening, a committee report, a statement the chair interrupts, a minister, three votes on two agenda items, a question with an answer from the floor, a break, a statement whose end time is unusable, and one handed in in writing. Day two: a statement without times, a statement, and the closing. The transmissions file also lists an event that is no sitting and a day of another sitting.
"""

import json
import re
from pathlib import Path

from optv.parliaments.PL.parsers.media2json import parse_videos
from optv.parliaments.PL.parsers.proceedings2json import parse_sitting

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "PL"
SESSION = "10123"
DAY_ONE, DAY_TWO = "2030-03-05", "2030-03-06"


class StubNLP:
    """Stands in for the spaCy model: splits at sentence-final punctuation."""

    def pipe(self, texts):
        for text in texts:
            yield _Doc(text)


class _Sentence:
    def __init__(self, text: str):
        self.text = text


class _Doc:
    def __init__(self, text: str):
        self.text = text
        self.sents = [_Sentence(p) for p in re.split(r"(?<=[.!?])\s+", text) if p.strip()]


def _load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def raw_sitting() -> dict:
    return _load(f"{SESSION}-sitting.json")


def raw_day(date: str) -> dict:
    return _load(f"{SESSION}-{date}-transcripts.json")


def raw_videos() -> dict:
    return _load(f"{SESSION}-videos.json")


def raw_members() -> dict:
    return _load("term10-members.json")


def parsed_proceedings() -> dict:
    return parse_sitting(raw_sitting(), [raw_day(DAY_ONE), raw_day(DAY_TWO)], raw_members(), SESSION, StubNLP())


def parsed_media() -> dict:
    return parse_videos(raw_videos(), SESSION)
