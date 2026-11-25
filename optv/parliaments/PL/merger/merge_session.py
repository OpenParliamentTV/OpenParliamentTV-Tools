"""Merge the proceedings and the transmissions of one PL sitting into Stage 2.

The record is the spine: every speech, its text and its start and end clock times come from it. The media side is one transmission per sitting day. A speech is addressed as a time range of the transmission of its day: the stream address with the speech's start and end as ``start`` and ``stop``, in milliseconds since 1970, which the stream server cuts out.

Nothing is matched by content, so no speech can receive another speech's text. What can be wrong is a time of the list, and with it the range a speech is cut to. A speech whose text does not fit its time range, and a statement whose end time had to be estimated, is marked with ``debug.confidence`` below 1. A speech of a day without a transmission is left out.

Run for one session: ``python -m optv.parliaments.PL.merger.merge_session <session> <data_dir>``.
"""

import datetime
import json
import logging
from pathlib import Path
from typing import Optional

from optv.parliaments import get_language, get_rights
from optv.shared.cli import session_cli
from optv.shared.meta import build_meta, fill_original_language, now_iso
from optv.shared.publish import save_if_changed
from optv.shared.speech_id import normalize_speech_originid

from ..common import parse_session_key

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

# Text that cannot have been spoken in the time, and a statement with a long
# time and almost no text. Statements run at 12 to 20 characters a second.
MAX_CHARS_PER_SECOND = 25
MIN_CHARS_FOR_RATE = 400
MIN_CHARS_PER_SECOND = 2
MIN_SECONDS_FOR_RATE = 120


def _moment(value: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(value)


def _milliseconds(moment: datetime.datetime) -> int:
    return int(round(moment.timestamp() * 1000))


def clip_url(stream: str, start: datetime.datetime, end: datetime.datetime) -> str:
    """The transmission cut to ``start``–``end``."""
    return f"{stream}?start={_milliseconds(start)}&stop={_milliseconds(end)}"


def source_page(transmission: dict, start: datetime.datetime) -> str:
    """The page a speech is identified by: the transmission's page on the Sejm's site, with the speech's start time as fragment. The page has no address of its own for a speech; the fragment keeps the address unique per speech."""
    return f"{transmission['sourcePage']}#speech-{start.strftime('%H%M%S')}"


def text_confidence(chars: int, seconds: float, *, statement: bool, end_estimated: bool = False) -> tuple[float, Optional[str]]:
    """``(confidence, reason)``: below 1 when a statement's end time is an estimate, when the text is more than could be spoken in the time, or when a statement has a long time and almost no text. A passage of the chair may hold long silences."""
    if end_estimated:
        return 0.5, "end-estimated"
    if not seconds or seconds <= 0:
        return 1.0, None
    rate = chars / seconds
    if chars >= MIN_CHARS_FOR_RATE and rate > MAX_CHARS_PER_SECOND:
        return 0.5, "text-too-long"
    if statement and seconds >= MIN_SECONDS_FOR_RATE and rate < MIN_CHARS_PER_SECOND:
        return 0.5, "text-too-short"
    return 1.0, None


def transmission_for(speech: dict, transmissions: list[dict]) -> Optional[dict]:
    """The transmission of the speech's sitting day; of several, the one that had begun when the speech started."""
    of_day = [t for t in transmissions if t.get("date") == speech["date"] and t.get("stream") and t.get("sourcePage")]
    if len(of_day) < 2:
        return of_day[0] if of_day else None
    start = _moment(speech["dateStart"])
    begun = [t for t in of_day if t.get("dateStart") and _moment(t["dateStart"]) <= start]
    return max(begun, key=lambda t: t["dateStart"]) if begun else of_day[0]


def speech_record(speech: dict, transmissions: list[dict], *, term: int, sitting: int,
                  session_dates: tuple[Optional[str], Optional[str]]) -> Optional[dict]:
    """One Stage 2 speech, or ``None`` when its day has no transmission or its time range is empty."""
    transmission = transmission_for(speech, transmissions)
    start, end = _moment(speech["dateStart"]), _moment(speech["dateEnd"])
    if transmission is None or end <= start:
        return None

    media_rights = get_rights(PARLIAMENT_ID, term, "media")
    text_rights = get_rights(PARLIAMENT_ID, term, "proceedings")
    media = {
        "videoFileURI": clip_url(transmission["stream"], start, end),
        "sourcePage": source_page(transmission, start),
        "originMediaID": transmission["id"],
        "duration": (end - start).total_seconds(),
        "aligned": False,
        "creator": media_rights.get("creator", ""),
        "license": media_rights.get("license", ""),
        "additionalInformation": {"stream": transmission["stream"]},
    }

    debug = dict(speech.get("debug") or {})
    text_contents = []
    if speech.get("textBody"):
        text_contents.append({
            "type": "proceedings",
            "language": get_language(PARLIAMENT_ID),
            "originTextID": speech["originTextID"],
            "sourceURI": speech["sourceURI"],
            "creator": text_rights.get("creator", ""),
            "license": text_rights.get("license", ""),
            "textBody": speech["textBody"],
        })
        debug["proceedingIndex"] = speech["speechIndex"]
        chars = sum(len(sentence["text"]) for block in speech["textBody"] for sentence in block["sentences"])
        confidence, reason = text_confidence(chars, (end - start).total_seconds(),
                                             statement=debug.get("kind") == "statement",
                                             end_estimated=bool(debug.get("endEstimated")))
        debug["confidence"] = confidence
        if reason:
            debug["confidenceReason"] = reason

    session_info = {"number": sitting}
    if session_dates[0]:
        session_info["dateStart"] = session_dates[0]
    if session_dates[1]:
        session_info["dateEnd"] = session_dates[1]
    return {
        "parliament": PARLIAMENT_ID,
        "electoralPeriod": {"number": term},
        "session": session_info,
        "agendaItem": speech["agendaItem"],
        "dateStart": speech["dateStart"],
        "dateEnd": speech["dateEnd"],
        "people": speech["people"],
        "textContents": text_contents,
        "media": media,
        "documents": [],
        "debug": debug,
    }


def merge_documents(proceedings: dict, media: dict, session: str) -> dict:
    """The Stage 2 document of a sitting from its parsed proceedings and media documents."""
    term, sitting = parse_session_key(session)
    meta = proceedings["meta"]
    transmissions = media.get("data") or []

    speeches = []
    dropped: dict[str, int] = {}         # by reason
    for speech in proceedings.get("data") or []:
        record = speech_record(speech, transmissions, term=term, sitting=sitting,
                               session_dates=(meta.get("dateStart"), meta.get("dateEnd")))
        if record is None:
            reason = ("no transmission of the day" if transmission_for(speech, transmissions) is None
                      else "empty time range")
            dropped[reason] = dropped.get(reason, 0) + 1
            continue
        record["speechIndex"] = len(speeches) + 1
        if "confidence" in record["debug"]:
            # The platform applies the confidence only next to this field.
            record["debug"]["linkedMediaIndexes"] = [record["speechIndex"]]
        normalize_speech_originid(record)
        speeches.append(record)
    fill_original_language(speeches, PARLIAMENT_ID)

    with_text = sum(1 for s in speeches if s["textContents"])
    doubtful = sum(1 for s in speeches if s["debug"].get("confidence", 1) < 1)
    logger.info(f"[{session}] merged {len(speeches)} speeches, {with_text} with text"
                + (f", {doubtful} marked as doubtful" if doubtful else "")
                + (f"; left out: {dropped}" if dropped else ""))
    return {
        "meta": build_meta(
            PARLIAMENT_ID,
            session=session,
            electoral_period=term,
            date_start=meta.get("dateStart"),
            date_end=meta.get("dateEnd"),
            processing={
                **(media.get("meta") or {}).get("processing", {}),
                **meta.get("processing", {}),
                "merge": now_iso(),
            },
            extra={
                "sourceLabel": meta.get("sourceLabel"),
                "sourceURI": meta.get("sourceURI"),
                "sittingDays": meta.get("dates"),
            },
        ),
        "data": speeches,
    }


def merge_session(session: str, config, options=None) -> Path:
    """Write ``cache/merged/{session}-merged.json`` and return its path. An unchanged merge leaves the file untouched."""
    proceedings_file = config.file(session, "proceedings")
    media_file = config.file(session, "media")
    for path in (proceedings_file, media_file):
        if not path.exists():
            raise FileNotFoundError(f"[{session}] parsed file missing: {path}")
    doc = merge_documents(json.loads(proceedings_file.read_text(encoding="utf-8")),
                          json.loads(media_file.read_text(encoding="utf-8")), session)
    out = config.file(session, "merged", create=True)
    if save_if_changed(doc, out):
        logger.info(f"[{session}] wrote {out.name}")
    else:
        logger.info(f"[{session}] no change, {out.name} left as it is")
    return out


if __name__ == "__main__":
    session_cli(PARLIAMENT_ID, merge_session, description=__doc__, example="10068")
