"""The synthetic DK fixtures, parsed through the DK parser functions.

``tests/fixtures/DK/referat-sample.xml`` is an invented transcript in the Folketing's transcript format: the chair's opening announcements, a question time with two questions, the first reading of a bill with a speech in two segments, a speech whose transcription is still in preparation and a break, and the end of the meeting with a written announcement. ``kaltura-sample.json`` is the matching recording file the scraper would write, ``feed-sample.xml`` a podcast feed that lists the meeting among others.
"""

import json
import re
from pathlib import Path

from optv.parliaments.DK.parsers.media2json import parse_recording
from optv.parliaments.DK.parsers.proceedings2json import parse_transcript

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "DK"
SESSION = "20261-050"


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


def transcript_bytes() -> bytes:
    return (FIXTURES / "referat-sample.xml").read_bytes()


def feed_bytes() -> bytes:
    return (FIXTURES / "feed-sample.xml").read_bytes()


def raw_recording() -> dict:
    return json.loads((FIXTURES / "kaltura-sample.json").read_text(encoding="utf-8"))


def parsed_proceedings() -> dict:
    return parse_transcript(transcript_bytes(), SESSION, StubNLP())


def parsed_media() -> dict:
    return parse_recording(raw_recording(), SESSION)
