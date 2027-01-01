# Global Market Intelligence

**Follow a financial announcement from the first headline to its latest correction.**

[中文指南](README.zh-CN.md) · [Offline demo](demo.py) · [Source registry](market_intelligence/sources.py) · [Tests](tests) · [MIT](LICENSE)

A Python and SQLite toolkit for tracking public releases, reconciling duplicate observations and preserving the evidence behind research reports. It separates the importance of an event from confidence in its source. A high-priority headline can still be unverified.

## Replay a correction in 30 seconds

Use Python 3.12. From a local checkout, run the example with the standard library alone.

```sh
git clone https://github.com/lhua03424-create/global-market-intelligence.git
cd global-market-intelligence
python demo.py
```

The example replays a fictional meeting notice in a temporary database. It sends no requests, needs no API key and removes its database when finished. Each line of JSON describes one observation.

| Observation | Action | Versions stored | Evidence |
| --- | --- | ---: | --- |
| First sighting | `inserted` | 1 | UNVERIFIED |
| Same item again | `duplicate` | 1 | UNVERIFIED |
| Time corrected | `revised` | 2 | UNVERIFIED |
| Notice withdrawn | `withdrawn` | 3 | WITHDRAWN |

The second sighting does not create an independent source. When the time changes, the earlier observation stays available for an audit. The parser never fetched the fictional notice, so its domain alone cannot confirm it.

## Where to start

| Your question | Module | What it does |
| --- | --- | --- |
| What changed in an announcement? | [Event history](market_intelligence/realtime_events.py) | Tracks identity, revisions, withdrawals, evidence and scoring in SQLite. |
| Which items need verification? | [Candidates](market_intelligence/candidates.py) | Groups local records by event and filters by topic, asset, evidence and priority. |
| Which facts came from the source? | [FOMC](market_intelligence/fed_evidence.py) · [ECB](market_intelligence/ecb_evidence.py) · [SEC](market_intelligence/sec.py) | Parses release text and filing metadata, preserving missing fields and references. |
| What was known at report time? | [Reports](market_intelligence/report_builder.py) · [Pipeline](market_intelligence/pipeline.py) | Builds local reports with a cutoff and keeps versioned report bundles. |
| Can a model infer more than the evidence supports? | [Analysis](market_intelligence/analysis.py) · [Schema](market_intelligence/ai_schema.py) | Labels generated hypotheses and validates their links to evidence. |

These modules have separate entry points. The offline replay exercises the event store. It never starts a collector, calls a model or delivers a notification.

## Inspect the command line

Preview the official calendar endpoints and economic series without sending requests.

```sh
python -m market_intelligence --help
python -m market_intelligence calendar-refresh --plan
python -m market_intelligence bls-data-refresh --plan
```

For a live source, review its usage policy and the [source registry](market_intelligence/sources.py) first. This example makes a network request to the Federal Reserve, then lists the saved metadata and generates candidates locally.

```sh
python -m market_intelligence collect --source FED
python -m market_intelligence latest --source FED --limit 5
python -m market_intelligence candidates --limit 10
```

Collectors write under `data/` by default. An empty or partial result may reflect unavailable data. Some sources are intentionally disabled. A missing record cannot establish that nothing happened. Source layouts, rate limits and connectivity can change independently of the code.

## Run the tests

Use an isolated Python 3.12 environment. The full suite needs the PDF dependency. Windows installations without time zone data also need `tzdata`.

```sh
python -m pip install -r requirements-pdf.txt
python -X utf8 -m unittest discover -s tests
```

Run one suite per checkout. The collector enforces a single writer. Tests use local SQLite databases, synthetic fixtures and a localhost server for transport checks. Tests do not establish live source availability. Use a short checkout and temporary path on Windows.

## Operational boundaries

- `collect` and refresh commands without `--plan` can contact publishers. Continuous modes keep running until stopped.
- AI analysis is optional. Supplying `OPENAI_API_KEY` and invoking an online analysis command may send evidence to a model and incur charges. The demo does neither.
- The delivery adapter is separate from the demo. Keep real endpoints, configuration and private records out of issues and commits. See [SECURITY.md](SECURITY.md).
- This is a research toolkit. It does not execute trades. The MIT license covers the project code. Publishers retain their own rights to source material.

## Contributing

A useful parser bug report includes the Python version, a minimal synthetic input, the command, expected fields and observed output. Keep a regression test alongside the fix. Please avoid uploading production data, raw third-party articles or credentials.
