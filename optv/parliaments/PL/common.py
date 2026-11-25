#! /usr/bin/env python3
"""PL Sejm: file layout, session keys and what a session is.

A session is one sitting (*posiedzenie*) of the Sejm. A sitting spans one or more days, mostly two to four. The Sejm numbers its sittings through a term (*kadencja*), so the session key is ``{term}{sitting:03d}``, e.g. ``10068`` for the 68th sitting of the 10th term, and ``--period`` is the term.

The source works by sitting day: one statement list, one record of the chair and one recording per day. The raw files are therefore one per day. A session is present once the scraper wrote its transmissions file, which it writes last.
"""

import re
from pathlib import Path
from zoneinfo import ZoneInfo

from optv.shared.config import BaseConfig
# The Conductor imports SessionStatus from this module in-process.
from optv.shared.session_status import SessionStatus  # noqa: F401

# The Sejm API writes clock times without a zone; they are times in Poland.
WARSAW = ZoneInfo("Europe/Warsaw")

_SESSION_RE = re.compile(r"^(\d{1,2})(\d{3})$")


def session_key(term: int, sitting: int) -> str:
    """``(10, 68)`` → ``"10068"``."""
    return f"{int(term)}{int(sitting):03d}"


def parse_session_key(session: str) -> tuple[int, int]:
    """``"10068"`` → ``(10, 68)``."""
    m = _SESSION_RE.match(session)
    if not m:
        raise ValueError(f"Not a PL session key: {session!r} (expected term and three-digit sitting, e.g. 10068)")
    return int(m.group(1)), int(m.group(2))


def in_scope(args, session: str) -> bool:
    """Whether a run with ``args`` covers ``session``: its term, unless ``--no-limit-to-period``, and ``--limit-session``."""
    m = _SESSION_RE.match(session)
    if not m:
        return False
    period = getattr(args, "period", None)
    if getattr(args, "limit_to_period", True) and period is not None and int(m.group(1)) != int(period):
        return False
    limit = getattr(args, "limit_session", "")
    return not limit or bool(re.match(limit, session))


class Config(BaseConfig):
    # A session is present once the scraper wrote the transmissions of its days.
    MEDIA_GLOB_SUFFIX = "-videos.json"
    # A statement whose text the record does not hold yet stays a clip without
    # text; the session is text-bearing as long as any speech has text.
    TEXT_PROBE = "any"

    def raw_sitting(self, session: str) -> Path:
        """The sitting's record from the API: its number, its days and its agenda."""
        return self.dir('proceedings') / f"{session}-sitting.json"

    def raw_day(self, session: str, date: str) -> Path:
        """The statement list of one sitting day and the text of its statements."""
        return self.dir('proceedings') / f"{session}-{date}-transcripts.json"

    def raw_videos(self, session: str) -> Path:
        """The transmissions from the plenary hall on the sitting's days."""
        return self.dir('media') / f"{session}-videos.json"

    def raw_members(self, term: int) -> Path:
        """The members of a term with their clubs, and the clubs' names."""
        return self.dir('proceedings') / f"term{int(term)}-members.json"
