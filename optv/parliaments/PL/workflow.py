#! /usr/bin/env python3
"""PL Sejm workflow.

Fetches the statements, votes and transmissions of each sitting from the Sejm API, parses and merges them per session, then optionally links entities and aligns sentences. Stage orchestration is shared via ``optv.shared.workflow``.

``--period`` is the term (``10``). A session is one sitting with all its days; session keys are term and sitting number, e.g. ``10068``; see ``common.py``.

Which sittings a download covers: those named with ``--session`` (repeatable), otherwise every sitting of the term that has ended, confined by ``--limit-session``. One request per spoken statement makes a sitting cost several hundred requests, so a download without either option fetches tens of thousands.
"""

import logging
import os
import sys
from pathlib import Path

# Allow ./workflow.py and `python -m optv.parliaments.PL.workflow`.
if __package__ is None or __package__ == "":
    module_dir = Path(__file__).resolve().parent
    sys.path.insert(0, str(module_dir.parent))
    sys.path.insert(0, str(module_dir.parent.parent.parent))
    __package__ = module_dir.name

from optv.shared.audio_prep import make_align_hook
from optv.shared.workflow import WorkflowHooks, adapt_merge, run_main

from .align_prep import prepare_per_speech_audio
from .common import Config, in_scope
from .merger.merge_session import merge_session
from .parsers.media2json import parse_media
from .parsers.proceedings2json import parse_proceedings
from .scraper.fetch import fetch_originals

logger = logging.getLogger(__name__ if __name__ != '__main__' else os.path.basename(sys.argv[0]))

PARLIAMENT_ID = Path(__file__).parent.name


def _download(config, args):
    fetch_originals(config, args)


def _parse(config, args):
    parse_media(config, args)
    parse_proceedings(config, args)


_merge = adapt_merge(merge_session)


_align = make_align_hook(prepare_per_speech_audio)


HOOKS = WorkflowHooks(
    parliament_id=PARLIAMENT_ID,
    download_originals=_download,
    parse_originals=_parse,
    merge_session_to_file=_merge,
    align_session_to_file=_align,
    session_in_scope=in_scope,
)


def _add_arguments(parser):
    parser.add_argument("--session", dest="pl_session", action="append", default=[],
                        help="Session key to download, e.g. 10068 (repeatable). "
                             "Without it the download covers every ended sitting of the term.")


def main():
    run_main(
        PARLIAMENT_ID, HOOKS,
        description="PL Sejm workflow: download, parse, merge, link entities, align.",
        add_arguments=_add_arguments,
        config_cls=Config,
    )


if __name__ == "__main__":
    main()
