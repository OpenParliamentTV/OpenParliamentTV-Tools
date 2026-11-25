"""Turn the transmissions of a PL sitting into ``original/media/{session}-media.json``.

One record per transmission of the sitting: the recording of one sitting day in the plenary hall, with its stream address and its page on the Sejm's site. The merger addresses each speech as a time range of the recording of its day.

The API files other events in the plenary hall under the same type as a sitting day (the children's and the seniors' parliament), and two sittings can meet on one date. A transmission belongs to the sitting when its title names the sitting's number.

Run on its own: ``python -m optv.parliaments.PL.parsers.media2json <data_dir> --session 10068``.
"""

import argparse
import datetime
import json
import logging
import re
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit, urlunsplit

from optv.shared.cli import load_config, setup_logging
from optv.shared.meta import now_iso

from ..common import WARSAW, in_scope, parse_session_key

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

# "68. posiedzenie Sejmu X kadencji"; the API also writes "67.posiedzenie".
_TITLE_RE = re.compile(r"^\s*(\d+)\.\s*posiedzenie\s+Sejmu", re.I)


def _moment(value: Optional[str]) -> Optional[str]:
    """The API's local clock time (``2026-11-05T09:00:00``) with its UTC offset."""
    if not value:
        return None
    try:
        return datetime.datetime.fromisoformat(value).replace(tzinfo=WARSAW).isoformat(timespec="seconds")
    except ValueError:
        return None


def _stream(video: dict) -> Optional[str]:
    """The stream address without the time range the API appends for the whole transmission."""
    url = video.get("videoLink")
    if not url:
        return None
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def sitting_of(video: dict) -> Optional[int]:
    """The number of the sitting a transmission's title names, ``None`` for any other event."""
    m = _TITLE_RE.match(video.get("title") or "")
    return int(m.group(1)) if m else None


def transmission_record(video: dict, date: str) -> dict:
    return {
        "id": video.get("unid"),
        "date": date,
        "title": video.get("title"),
        "dateStart": _moment(video.get("startDateTime")),
        "dateEnd": _moment(video.get("endDateTime")),
        "stream": _stream(video),
        "sourcePage": video.get("playerLink"),
    }


def parse_videos(raw: dict, session: str) -> dict:
    """The media document of one sitting from the scraper's transmissions file."""
    _, sitting = parse_session_key(session)
    records = []
    for date in sorted(raw.get("days") or {}):
        own = [v for v in raw["days"][date] if sitting_of(v) == sitting and v.get("unid")]
        if not own:
            logger.warning(f"[{session}] {date}: no transmission of the sitting among "
                           f"{[v.get('title') for v in raw['days'][date]]}")
        records.extend(transmission_record(v, date) for v in own)
    records.sort(key=lambda r: (r["date"], r["dateStart"] or ""))
    without_stream = [r["id"] for r in records if not r["stream"]]
    if without_stream:
        logger.warning(f"[{session}] {len(without_stream)} transmission(s) without a stream: {without_stream}")
    return {
        "meta": {"session": session, "processing": {"parse_media": now_iso()}},
        "data": records,
    }


def parse_session(config, session: str) -> Path:
    raw = json.loads(config.raw_videos(session).read_text(encoding="utf-8"))
    doc = parse_videos(raw, session)
    out = config.file(session, "media", create=True)
    out.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info(f"[{session}] {len(doc['data'])} transmission(s)")
    return out


def parse_media(config, args) -> None:
    """Parse the transmissions file of every session in scope whose parsed file is missing or older."""
    for session in config.sessions():
        raw = config.raw_videos(session)
        out = config.file(session, "media")
        if not in_scope(args, session) or not raw.exists():
            continue
        if out.exists() and out.stat().st_mtime >= raw.stat().st_mtime and not getattr(args, "force", False):
            continue
        parse_session(config, session)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir", type=Path)
    parser.add_argument("--session", action="append", default=[], help="session key, e.g. 10068 (repeatable); default: all")
    parser.add_argument("--force", action="store_true", help="parse again what is already parsed")
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    setup_logging(args.debug)
    args.limit_to_period = False
    args.limit_session = "^(" + "|".join(re.escape(s) for s in args.session) + ")$" if args.session else ""
    parse_media(load_config(PARLIAMENT_ID, args.data_dir), args)


if __name__ == "__main__":
    main()
