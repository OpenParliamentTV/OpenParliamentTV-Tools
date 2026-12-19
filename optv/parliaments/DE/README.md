# Deutscher Bundestag (DE)

Parliament-specific Stage 1 pipeline for the German Bundestag — the reference implementation other parliaments follow. For repo-wide context and onboarding, see [`docs/ADDING-A-PARLIAMENT.md`](../../../docs/ADDING-A-PARLIAMENT.md); for the wider system see [Architecture/PIPELINE.md](https://github.com/OpenParliamentTV/OpenParliamentTV-Architecture/blob/main/PIPELINE.md), [Architecture/STAGE2-FORMAT.md](https://github.com/OpenParliamentTV/OpenParliamentTV-Architecture/blob/main/STAGE2-FORMAT.md), and [Architecture/DATA-STRUCTURES.md](https://github.com/OpenParliamentTV/OpenParliamentTV-Architecture/blob/main/DATA-STRUCTURES.md) for how parliaments' data shapes compare.

## Data model

Two streams, both fetched from public Bundestag sources, joined per session. Proceedings are the authoritative spine — every published speech keeps its transcript text.

- **Proceedings stream** ([`scraper/fetch_proceedings.py`](scraper/fetch_proceedings.py) → [`parsers/proceedings2json.py`](parsers/proceedings2json.py)): the official TEI XML Plenarprotokoll. One file per session lands in `original/proceedings/`, parsed to intermediate JSON.
  The day after a sitting the Bundestag publishes a preliminary protocol, which ends at some point in the evening and names the day the final one comes out ("Der gesamte und damit endgültige Stenografische Bericht … wird am … veröffentlicht."); later speeches have no text until then. The final protocol replaces it under the same URL. The download step re-requests a cached preliminary protocol from that day on, once a day for at most 30 days, at the URL recorded in its `<?source url=…?>`, and replaces it once the answer is final; which files are preliminary is memoised in `cache/de-proceedings-preliminary.json`. Some protocols never get a final XML: from 14 days after the announced day each check logs a warning, and after 30 days a last warning says the protocol is no longer checked. A replaced session is queued in `cache/de-proceedings-upgrades.txt`, and the workflow re-runs the queued sessions with rebuild semantics on a run that merges. `python -m optv.parliaments.DE.scraper.fetch_proceedings <data_dir>/original/proceedings --period N --refresh-preliminary` runs only that step.
- **Media stream** ([`scraper/fetch_media.py`](scraper/fetch_media.py), [`scraper/update_media.py`](scraper/update_media.py) → [`parsers/media2json.py`](parsers/media2json.py)): the Bundestag media RSS feed (one per period). Per-speech MP4 URLs and metadata land in `original/media/`.

## Merge strategy

[`merger/merge_session.py`](merger/merge_session.py) runs **Needleman-Wunsch alignment** on the two streams, matching transcript speech entries against media items by speaker and agenda position. Confidence is recorded in `debug.confidence`.

## Running

```bash
./optv/parliaments/DE/workflow.py --period=21 <data_dir> \
    --download-original --merge-speeches \
    --link-entities --align-sentences --extract-entities
```

`<data_dir>` should be a clone of [OpenParliamentTV-Data-DE](https://github.com/OpenParliamentTV/OpenParliamentTV-Data-DE). `--period` defaults to the newest period and `--retry-count` to 20 (both from [manifest.yaml](manifest.yaml)). Each `--*` stage flag is opt-in and idempotent; `--force` re-runs an already-completed stage. A lockfile (`<data_dir>/optv.lock`) blocks concurrent runs.

## Known limitations

- **Media-server 503s on older periods.** The Bundestag media server frequently 503s when building responses for archived periods. `--retry-count` (default 20, from the manifest) retries with random backoff (≤10s); only missing files are re-fetched.
- **NER/NEL externals required.** Alignment needs `ffmpeg` + `espeak`; NER needs the `de_core_news_md` spaCy model and an `entityfishing` API endpoint (`--ner-api-endpoint`).
