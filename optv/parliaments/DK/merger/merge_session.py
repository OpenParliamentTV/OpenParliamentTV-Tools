"""Merge the proceedings and the recording of one DK meeting into Stage 2.

The transcript is the spine: every speech, its text and its start and end clock times come from it. The media side is one recording per meeting. A speech is addressed as a time range of that recording: its clock times minus the moment the recording starts. The transcript's times are accurate to a few seconds only and tend to lie before the event: a speaker's first word comes about a second after the start time, the last word ends about a second after the end time. The range therefore ends ``TAIL_SECONDS`` after the end time, so that it holds the speech's last words, and begins ``LEAD_SECONDS`` before the start time.

Nothing is matched by content, so no speech can receive another speech's text. What can go wrong is the frame as a whole: every time range rests on the recording's start time. A meeting whose clock times do not lie inside its recording is therefore not merged.

Run for one session: ``python -m optv.parliaments.DK.merger.merge_session <session> <data_dir>``.
"""

import datetime
import json
import logging
from pathlib import Path
from typing import Optional

from optv.parliaments import get_language, get_rights
from optv.shared.cli import session_cli
from optv.shared.merge_format import format_offset
from optv.shared.meta import build_meta, fill_original_language, now_iso
from optv.shared.publish import save_if_changed
from optv.shared.speech_id import normalize_speech_originid

from ..common import period_of, session_number

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

# How far a speech's time range starts before and ends after its clock times.
LEAD_SECONDS = 0.0
TAIL_SECONDS = 1.5
# How far a meeting's clock times may lie outside its recording before the two are taken not to belong together.
FRAME_TOLERANCE_SECONDS = 120.0


class FrameError(ValueError):
    """The clock times of a meeting do not lie inside its recording."""


def _moment(value: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(value)


def time_range(speech: dict, recording: dict) -> Optional[tuple[float, float]]:
    """The speech as seconds into the recording, ``None`` when it lies outside it."""
    begins = _moment(recording["dateStart"])
    length = float(recording["duration"])
    start = (_moment(speech["dateStart"]) - begins).total_seconds() - LEAD_SECONDS
    end = (_moment(speech["dateEnd"]) - begins).total_seconds() + TAIL_SECONDS
    start, end = max(0.0, start), min(length, end)
    return (round(start, 3), round(end, 3)) if end > start else None


def source_page(recording: dict, speech: dict) -> str:
    """The page a speech is identified by: the meeting's page on the Folketing's web TV, with the speech's start time as fragment. The page has no address of its own for a speech; the fragment keeps the address unique per speech."""
    return f"{recording['sourcePage']}#speech-{_moment(speech['dateStart']).strftime('%H%M%S')}"


def speech_record(speech: dict, recording: dict, *, session: str, period: int,
                  session_dates: tuple[Optional[str], Optional[str]], transcript_page: Optional[str]) -> Optional[dict]:
    """One Stage 2 speech, or ``None`` when the recording does not cover it."""
    window = time_range(speech, recording)
    if window is None:
        return None
    start, end = window
    fragment = f"#t={format_offset(start)},{format_offset(end)}"

    media_rights = get_rights(PARLIAMENT_ID, period, "media")
    text_rights = get_rights(PARLIAMENT_ID, period, "proceedings")
    media = {
        "videoFileURI": recording["video"] + fragment,
        "sourcePage": source_page(recording, speech),
        "originMediaID": recording["id"],
        "duration": round(end - start, 3),
        "aligned": False,
        "creator": media_rights.get("creator", ""),
        "license": media_rights.get("license", ""),
        "additionalInformation": {"startOffset": start, "endOffset": end},
    }
    if recording.get("audio"):
        media["audioFileURI"] = recording["audio"] + fragment

    debug = dict(speech.get("debug") or {})
    text_contents = []
    if speech.get("textBody"):
        entry = {
            "type": "proceedings",
            "language": get_language(PARLIAMENT_ID),
            "creator": text_rights.get("creator", ""),
            "license": text_rights.get("license", ""),
            "textBody": speech["textBody"],
        }
        if transcript_page:
            entry["sourceURI"] = transcript_page
        text_contents.append(entry)
        debug["proceedingIndex"] = speech["speechIndex"]

    session_info = {"number": session_number(period, session)}
    if session_dates[0]:
        session_info["dateStart"] = session_dates[0]
    if session_dates[1]:
        session_info["dateEnd"] = session_dates[1]
    return {
        "parliament": PARLIAMENT_ID,
        "electoralPeriod": {"number": period},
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


def check_frame(meta: dict, recording: dict, session: str) -> None:
    """Raise ``FrameError`` when the meeting does not lie inside the recording."""
    begins = _moment(recording["dateStart"])
    ends = begins + datetime.timedelta(seconds=float(recording["duration"]))
    tolerance = datetime.timedelta(seconds=FRAME_TOLERANCE_SECONDS)
    opened = _moment(meta["dateStart"]) if meta.get("dateStart") else None
    closed = _moment(meta["dateEnd"]) if meta.get("dateEnd") else None
    if opened is not None and opened < begins - tolerance or closed is not None and closed > ends + tolerance:
        raise FrameError(f"[{session}] the meeting ({meta.get('dateStart')} to {meta.get('dateEnd')}) does not lie inside "
                         f"its recording {recording['id']} ({recording['dateStart']} to {recording['dateEnd']})")


def merge_documents(proceedings: dict, media: dict, session: str) -> dict:
    """The Stage 2 document of a meeting from its parsed proceedings and media documents."""
    period = period_of(session)
    if period is None:
        raise ValueError(f"[{session}] the meeting lies before the first period this parliament is set up for")
    meta = proceedings["meta"]
    recordings = media.get("data") or []
    if not recordings:
        raise ValueError(f"[{session}] the media file names no recording")
    recording = recordings[0]
    check_frame(meta, recording, session)

    speeches = []
    dropped = 0
    for speech in proceedings.get("data") or []:
        record = speech_record(speech, recording, session=session, period=period,
                               session_dates=(meta.get("dateStart"), meta.get("dateEnd")),
                               transcript_page=meta.get("sourceURI"))
        if record is None:
            dropped += 1
            continue
        record["speechIndex"] = len(speeches) + 1
        normalize_speech_originid(record)
        speeches.append(record)
    fill_original_language(speeches, PARLIAMENT_ID)

    with_text = sum(1 for s in speeches if s["textContents"])
    logger.info(f"[{session}] merged {len(speeches)} speeches, {with_text} with text"
                + (f", {dropped} dropped: outside the recording" if dropped else ""))
    return {
        "meta": build_meta(
            PARLIAMENT_ID,
            session=session,
            electoral_period=period,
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
                "reportStatus": (meta.get("transcript") or {}).get("status"),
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
    session_cli(PARLIAMENT_ID, merge_session, description=__doc__, example="20261-007")
