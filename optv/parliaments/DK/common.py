#! /usr/bin/env python3
"""DK Folketinget: file layout, session keys and periods.

A session is one meeting in the chamber (*møde i salen*). The Folketing numbers its meetings within a *samling*, the parliamentary year from October to October; a year with a general election has two of them. A samling has a five-digit code, the year it starts in and its ordinal in that year (``20261`` for 2026-27, ``20252`` for the second samling of 2025-26). The session key is ``{samling}-{number:03d}``, e.g. ``20261-007`` for the 7th meeting of 2026-27.

The Folketing does not number its terms. ``--period`` is the year a Folketing was elected (``2026``). A newly elected Folketing opens a samling of its own, so a term is a run of samlinger, and the term of a session is read from ``TERM_FIRST_SAMLING``.

Stage 2 has one integer ``session.number`` per period. It is ``(samling year - year of the term's first samling) * 1000 + number``, which keeps the meetings of a term's samlinger apart; the meeting as the Folketing cites it is in ``meta.sourceLabel``.
"""

import re
from pathlib import Path
from typing import Optional

from optv.shared.config import BaseConfig
# The Conductor imports SessionStatus from this module in-process.
from optv.shared.session_status import SessionStatus  # noqa: F401

# The first samling of each term, by period. A term runs until the next term's
# first samling; add an entry when a newly elected Folketing first meets.
TERM_FIRST_SAMLING = {
    2026: "20252",   # opened 2026-03-24
}

_SESSION_RE = re.compile(r"^(\d{4})(\d)-(\d{3})$")


def session_key(samling: str, number: int) -> str:
    """``("20261", 7)`` → ``"20261-007"``."""
    return f"{samling}-{int(number):03d}"


def parse_session_key(session: str) -> tuple[str, int]:
    """``"20261-007"`` → ``("20261", 7)``."""
    m = _SESSION_RE.match(session)
    if not m:
        raise ValueError(f"Not a DK session key: {session!r} (expected SSSSS-NNN, e.g. 20261-007)")
    return m.group(1) + m.group(2), int(m.group(3))


def samling_label(samling: str) -> str:
    """The samling as the Folketing writes it: ``"20261"`` → ``"2026-27"``, ``"20252"`` → ``"2025-26 (2. samling)"``."""
    year, ordinal = int(samling[:4]), int(samling[4])
    label = f"{year}-{(year + 1) % 100:02d}"
    return label if ordinal == 1 else f"{label} ({ordinal}. samling)"


def period_of(session: str) -> Optional[int]:
    """The period a session belongs to, ``None`` for a meeting before the first known term."""
    if not _SESSION_RE.match(session):
        return None
    samling, _ = parse_session_key(session)
    periods = [p for p, first in TERM_FIRST_SAMLING.items() if first <= samling]
    return max(periods) if periods else None


def session_number(period: int, session: str) -> int:
    """The period-unique integer for Stage 2 ``session.number``."""
    samling, number = parse_session_key(session)
    first_year = int(TERM_FIRST_SAMLING[int(period)][:4])
    return (int(samling[:4]) - first_year) * 1000 + number


def samlinger(period: int, last_year: int) -> list[str]:
    """The samlinger a term can have, up to the one starting in ``last_year``: the term's first, then the regular one of each following year."""
    first = TERM_FIRST_SAMLING[int(period)]
    later = [s for p, s in TERM_FIRST_SAMLING.items() if p > int(period)]
    end = min(later) if later else f"{int(last_year)}9"
    codes = [first] + [f"{year}1" for year in range(int(first[:4]) + 1, int(last_year) + 1)]
    return [code for code in codes if code < end]


def in_scope(args, session: str) -> bool:
    """Whether a run with ``args`` covers ``session``: its period, unless ``--no-limit-to-period``, and ``--limit-session``."""
    if not _SESSION_RE.match(session):
        return False
    if getattr(args, "limit_to_period", True) and period_of(session) != getattr(args, "period", None):
        return False
    limit = getattr(args, "limit_session", "")
    return not limit or bool(re.match(limit, session))


class Config(BaseConfig):
    # A session is present once the scraper wrote its recording file.
    MEDIA_GLOB_SUFFIX = "-kaltura.json"
    # A transcript lists a speech with its speaker and times before its text is
    # written; such a speech stays a clip without text, and the session is
    # text-bearing as long as any speech has text.
    TEXT_PROBE = "any"

    def raw_transcript(self, session: str) -> Path:
        """The transcript XML of the meeting."""
        return self.dir('proceedings') / f"{session}-referat.xml"

    def raw_transcript_info(self, session: str) -> Path:
        """Which version of the transcript was fetched: its line in the directory listing and its status."""
        return self.dir('proceedings') / f"{session}-referat.json"

    def raw_recording(self, session: str) -> Path:
        """The meeting's item in the podcast feed and the Kaltura records of its recording."""
        return self.dir('media') / f"{session}-kaltura.json"
