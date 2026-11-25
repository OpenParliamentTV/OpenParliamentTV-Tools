"""Fetch the originals of PL from the Sejm API: the statements of a sitting, its votes and its transmissions.

Per sitting these files are written:

- ``original/proceedings/{session}-{date}-transcripts.json``, one per sitting day: the day's statement list and the text of every statement that was spoken, as the HTML the API returns. Statement 0 is the record of the chair for the whole day.
- ``original/proceedings/{session}-sitting.json``: the sitting's record (number, days, agenda) and its votes with the time of each.
- ``original/media/{session}-videos.json``: the transmissions from the plenary hall on the sitting's days. Written last; a session exists for the later stages once this file does.

``original/proceedings/term{N}-members.json`` holds the members of the term with their clubs and the clubs' names. It is fetched when it is missing and again in every run that wrote a sitting.

Which sittings: the ones named with ``--session`` (repeatable), otherwise every sitting of the term that has ended, which costs one listing request. ``--limit-session`` confines either selection before anything is fetched for a sitting.

What a sitting costs: two requests for its record and votes, and per day one for the statement list, one for the transmissions and one per spoken statement, which is 150 to 400 a day. A run without ``--session`` or ``--limit-session`` therefore fetches the whole term: about 200 sitting days and tens of thousands of requests. Requests are spaced 1.5 seconds apart.

A sitting that is stored completely is skipped without a request; ``--force`` fetches it again. A day that was interrupted continues with the statements it lacks.

Run on its own: ``python -m optv.parliaments.PL.scraper.fetch <data_dir> --session 10068``.
"""

import argparse
import datetime
import json
import logging
from pathlib import Path
from typing import Optional

from optv.parliaments import load_manifest
from optv.shared.cli import load_config, setup_logging
from optv.shared.http import PoliteHTTP

from ..common import WARSAW, in_scope, parse_session_key, session_key

logger = logging.getLogger(__name__)

PARLIAMENT_ID = Path(__file__).resolve().parents[1].name

API = "https://api.sejm.gov.pl/sejm"
# The type the API gives a transmission from the plenary hall.
PLENARY_TYPE = "posiedzenie"
# A day's file is saved each time this many statements were added.
_SAVE_EVERY = 25
# Seconds between two requests.
_SPACING = 1.5
# The API now and then leaves a request unanswered; give up on it after this
# many seconds and ask again.
_TIMEOUT = 20.0


class _Source:
    """The API, with its request spacing and a count of the requests sent."""

    def __init__(self, retry_count: int):
        self.retry_count = retry_count
        self.requests = 0
        self._http = PoliteHTTP(polite_delay=_SPACING, none_on_404=True)

    def get(self, path: str) -> Optional[bytes]:
        """The body of ``path``, ``None`` when the API has no such record."""
        self.requests += 1
        logger.debug(f"GET {API}/{path}")
        return self._http.fetch(f"{API}/{path}", retry_count=self.retry_count, timeout=_TIMEOUT)

    def get_json(self, path: str):
        body = self.get(path)
        return None if body is None else json.loads(body.decode("utf-8"))

    def get_text(self, path: str) -> Optional[str]:
        body = self.get(path)
        return None if body is None else body.decode("utf-8", errors="replace")


def _write_json(path: Path, doc) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=2, ensure_ascii=False), encoding="utf-8")


def _read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def spoken_statements(day_list: dict) -> list[int]:
    """The numbers of the statements whose text is fetched: all but those handed in in writing (``unspoken``)."""
    return [s["num"] for s in day_list.get("statements") or [] if not s.get("unspoken")]


def day_complete(day: Optional[dict]) -> bool:
    """Whether a stored day holds its list and the text of every spoken statement."""
    if not day or not (day.get("list") or {}).get("statements"):
        return False
    return all(str(num) in day.get("statements", {}) for num in spoken_statements(day["list"]))


def sitting_complete(config, session: str) -> bool:
    """Whether everything of a sitting is stored. Reads local files only."""
    stored = _read_json(config.raw_sitting(session))
    if not stored or not config.raw_videos(session).exists():
        return False
    return all(day_complete(_read_json(config.raw_day(session, date)))
               for date in stored["sitting"].get("dates") or [])


def has_ended(record: dict, today: datetime.date) -> bool:
    """Whether a sitting's last day lies before ``today``."""
    dates = record.get("dates") or []
    return bool(dates) and bool(record.get("number")) and max(dates) < today.isoformat()


def fetch_day(config, session: str, date: str, source: _Source, *, force: bool = False) -> bool:
    """Fetch what a sitting day lacks. Returns whether the day is complete afterwards."""
    term, sitting = parse_session_key(session)
    path = config.raw_day(session, date)
    day = None if force else _read_json(path)
    if not day or not (day.get("list") or {}).get("statements"):
        day_list = source.get_json(f"term{term}/proceedings/{sitting}/{date}/transcripts")
        if not day_list or not day_list.get("statements"):
            logger.info(f"[{session}] {date}: the API has no statements yet")
            return False
        day = {"session": session, "date": date, "list": day_list, "statements": {}}
    missing = [num for num in spoken_statements(day["list"]) if str(num) not in day["statements"]]
    for count, num in enumerate(missing, start=1):
        html = source.get_text(f"term{term}/proceedings/{sitting}/{date}/transcripts/{num}")
        if html is None:
            logger.warning(f"[{session}] {date}: statement {num} is listed but has no text")
            continue
        day["statements"][str(num)] = html
        if count % _SAVE_EVERY == 0:
            _write_json(path, day)
    if missing or not path.exists():
        _write_json(path, day)
    logger.info(f"[{session}] {date}: {len(day['statements'])} statement texts stored, {len(missing)} fetched now")
    return day_complete(day)


def fetch_sitting(config, session: str, record: dict, source: _Source, *, force: bool = False) -> bool:
    """Fetch what is missing of one sitting. Returns whether the sitting was written."""
    term, sitting = parse_session_key(session)
    dates = sorted(record.get("dates") or [])
    complete = [fetch_day(config, session, date, source, force=force) for date in dates]
    if not all(complete):
        logger.warning(f"[{session}] incomplete: {complete.count(False)} of {len(dates)} day(s) lack statements; "
                       "the session is not handed to the later stages")
        return False
    votings = source.get_json(f"term{term}/votings/{sitting}") or []
    videos = {}
    for date in dates:
        day_videos = source.get_json(f"term{term}/videos/{date}") or []
        videos[date] = [v for v in day_videos if v.get("type") == PLENARY_TYPE]
    _write_json(config.raw_sitting(session), {"session": session, "sitting": record, "votings": votings})
    # Written last: the marker that the sitting is stored completely.
    _write_json(config.raw_videos(session), {"session": session, "days": videos})
    logger.info(f"[{session}] stored: {len(dates)} day(s), {len(votings)} vote(s), "
                f"{sum(len(v) for v in videos.values())} transmission(s) from the plenary hall")
    return True


def fetch_members(config, term: int, source: _Source) -> None:
    """Store the members of a term with their clubs, and the clubs."""
    members = source.get_json(f"term{term}/MP")
    clubs = source.get_json(f"term{term}/clubs")
    if members is None or clubs is None:
        logger.warning(f"The API lists no members or clubs for term {term}")
        return
    _write_json(config.raw_members(term), {"term": term, "members": members, "clubs": clubs})
    logger.info(f"Term {term}: {len(members)} members, {len(clubs)} clubs stored")


def select_sittings(config, args, source: _Source, today: datetime.date) -> dict[str, dict]:
    """The sittings a run fetches, by session key, with the record of each. Scope is applied before any request for a sitting."""
    term = int(args.period)
    force = bool(getattr(args, "force", False))
    sittings: dict[str, dict] = {}
    named = list(getattr(args, "pl_session", None) or [])
    if named:
        for session in named:
            _, sitting = parse_session_key(session)
            if not in_scope(args, session):
                logger.info(f"[{session}] outside term {term} or --limit-session, skipped")
            elif not force and sitting_complete(config, session):
                logger.debug(f"[{session}] already stored")
            else:
                record = source.get_json(f"term{term}/proceedings/{sitting}")
                if record is None:
                    logger.warning(f"[{session}] the API lists no such sitting")
                elif not has_ended(record, today):
                    logger.info(f"[{session}] the sitting has not ended, skipped")
                else:
                    sittings[session] = record
        return sittings
    for record in source.get_json(f"term{term}/proceedings") or []:
        if not has_ended(record, today):
            continue
        session = session_key(term, record["number"])
        if in_scope(args, session) and (force or not sitting_complete(config, session)):
            sittings[session] = record
    return sittings


def fetch_originals(config, args) -> None:
    if getattr(args, "period", None) is None:
        args.period = max(load_manifest(PARLIAMENT_ID)["periods"])
    term = int(args.period)
    source = _Source(getattr(args, "retry_count", None) or 10)
    today = datetime.datetime.now(WARSAW).date()

    sittings = select_sittings(config, args, source, today)
    written = 0
    for session in sorted(sittings):
        written += fetch_sitting(config, session, sittings[session], source,
                                 force=bool(getattr(args, "force", False)))
    stored_in_scope = any(in_scope(args, session) for session in config.sessions())
    if written or (stored_in_scope and not config.raw_members(term).exists()):
        fetch_members(config, term, source)
    logger.info(f"PL fetch: {written} of {len(sittings)} sitting(s) written; "
                f"{source.requests} request(s) to the Sejm API")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data_dir", type=Path)
    parser.add_argument("--period", type=int, default=None)
    parser.add_argument("--session", dest="pl_session", action="append", default=[],
                        help="session key to fetch, e.g. 10068 (repeatable)")
    parser.add_argument("--limit-session", default="", help="regex of the session keys to fetch")
    parser.add_argument("--force", action="store_true", help="fetch again what is already there")
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()
    setup_logging(args.debug)
    fetch_originals(load_config(PARLIAMENT_ID, args.data_dir), args)


if __name__ == "__main__":
    main()
