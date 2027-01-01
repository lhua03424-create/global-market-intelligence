import argparse
import json
import os
import sqlite3
import sys
import xml.etree.ElementTree as ET

from .news import fetch_feed, latest_news, connect
from . import revisions, discovery, candidates, analysis, ofac_evidence
from .runner import AlreadyRunning, collect_sources, interval_from_env, run_sources, safe_error, status_sources
from .sources import SOURCES


def main(argv=None):
    parser = argparse.ArgumentParser(description="Official public-source metadata collector")
    parser.add_argument("--db", default=os.environ.get("GMI_DB_PATH", "data/news.sqlite3"))
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (("collect", "Read each source once"), ("run", "Run continuously; Ctrl+C to stop")):
        command = commands.add_parser(name, help=help_text)
        command.add_argument("--source", choices=tuple(SOURCES), help="Optional single source; default all registered sources")
    commands.add_parser("status", help="Show local collector status; no network")
    latest = commands.add_parser("latest", help="Print local news as JSON; no network")
    latest.add_argument("--limit", type=int, default=20)
    latest.add_argument("--source", choices=tuple(code for code in SOURCES if code != 'GDELT'))
    discover = commands.add_parser('discover', help='Unverified discovery metadata only; no network')
    discover.add_argument('--limit', type=int, default=20)
    discover.add_argument('--cluster')
    history = commands.add_parser('history', help='Local metadata revision history; no network')
    history.add_argument('id')
    events = commands.add_parser('candidates', help='Build local deterministic event candidates; no network')
    events.add_argument('--limit', type=int, default=20)
    events.add_argument('--category', choices=tuple(candidates.RULES))
    events.add_argument('--asset', choices=candidates.ASSETS)
    events.add_argument('--evidence-status', choices=candidates.STATES)
    events.add_argument('--min-priority', type=int, default=0)
    events.add_argument('--events-db', help='Separate derived database; default beside source DB')
    analyze = commands.add_parser('analyze', help='Optional bounded OpenAI hypotheses for eligible local candidates')
    analyze.add_argument('--limit', type=int, default=10)
    analyze.add_argument('--candidate-id', help='Analyze only this current eligible candidate')
    analyze.add_argument('--retry-failed', action='store_true', help='Explicit single FAILED retry; requires candidate ID and limit 1')
    analyses = commands.add_parser('analyses', help='Read stored AI hypotheses; no network')
    analyses.add_argument('--limit', type=int, default=10)
    detail = commands.add_parser('analysis', help='Read latest analysis attempt for a candidate; no network')
    detail.add_argument('--candidate-id', required=True)
    preview = commands.add_parser('analysis-preview', help='Read-only exact AI input preview; never calls API')
    preview.add_argument('--candidate-id', required=True)
    enrich = commands.add_parser('ofac-enrich', help='One bounded OFAC detail run; at most 3 existing records')
    enrich.add_argument('--limit', type=int, default=3)
    enrich.add_argument('--record-id', action='append', help='Existing OFAC record ID; repeat at most three times')
    refresh = commands.add_parser('ofac-refresh', help='Finite OFAC refresh with persisted bounded retries; no other sources')
    refresh.add_argument('--limit', type=int, default=3)
    refresh.add_argument('--record-id', action='append')
    refresh.add_argument('--plan', action='store_true', help='Read-only plan; no network or writes')
    view = commands.add_parser('ofac-evidence', help='Read OFAC evidence history and status; no network')
    view.add_argument('--url')
    fed_refresh = commands.add_parser('fed-refresh', help='Finite existing FOMC statement evidence only')
    fed_refresh.add_argument('--limit', type=int, default=1)
    fed_refresh.add_argument('--plan', action='store_true', help='Read-only plan; no network')
    commands.add_parser('fed-evidence', help='Read local FOMC evidence versions and status')
    ecb_refresh = commands.add_parser('ecb-refresh', help='Finite existing ECB monetary policy decisions only')
    ecb_refresh.add_argument('--limit', type=int, default=1)
    ecb_refresh.add_argument('--plan', action='store_true', help='Read-only plan; no network')
    commands.add_parser('ecb-evidence', help='Read local ECB evidence versions and status')
    mpd = commands.add_parser('ecb-discover', help='Finite official decision list discovery; separate store')
    mpd.add_argument('--limit', type=int, default=3)
    mpd.add_argument('--plan', action='store_true')
    mpd.add_argument('--current-year', action='store_true', help='One current-year snippet explicitly linked in the cached official index')
    for name in ('boj-discover','boj-refresh'):
        command=commands.add_parser(name,help='Finite official BOJ statement evidence; no AI')
        command.add_argument('--limit',type=int,default=3)
        command.add_argument('--plan',action='store_true',help='Read-only cached plan; no network')
    commands.add_parser('boj-evidence',help='Read local BOJ evidence and request history')
    boj_reparse=commands.add_parser('boj-reparse',help='Explicit offline parser correction of retained BOJ PDF')
    boj_reparse.add_argument('--url',required=True)
    wpsr=commands.add_parser('eia-wpsr-refresh',help='Finite latest WPSR evidence; no API key')
    wpsr.add_argument('--plan',action='store_true')
    commands.add_parser('eia-wpsr-evidence',help='Read independent WPSR evidence; no network')
    tables=commands.add_parser('eia-wpsr-tables-refresh',help='Cached-index Table 1/9 only; at most four HTTP exchanges')
    tables.add_argument('--plan',action='store_true')
    commands.add_parser('eia-wpsr-tables-evidence',help='Read-only Table 1/9 coverage and JSON comparison')
    correction=commands.add_parser('eia-wpsr-tables-reparse',help='Offline correction of a retained CSV response')
    correction.add_argument('--request-id',required=True,type=int)
    units=commands.add_parser('eia-wpsr-units-refresh',help='Finite Table 9 and active-index PDF unit evidence only')
    units.add_argument('--plan',action='store_true')
    bind=commands.add_parser('eia-wpsr-bind-units',help='Offline append-only unit correction from retained CSV and PDF')
    bind.add_argument('--csv-request-id',type=int,required=True)
    bind.add_argument('--pdf-request-id',type=int,required=True)
    report=commands.add_parser('report-preview',help='Read-only local report; no network or AI calls')
    report.add_argument('--cutoff',required=True)
    report.add_argument('--hours',type=int,default=24)
    report.add_argument('--format',choices=('json','markdown'),default='json')
    report_analysis = commands.add_parser('report-analysis-preview', help='Offline immutable report hypothesis contract; no API or database writes')
    report_analysis.add_argument('--report-id', required=True)
    report_run = commands.add_parser('report-analysis-run', help='One explicit report AI attempt; exact SUCCESS cache first')
    report_run.add_argument('--report-id', required=True)
    report_run.add_argument('--retry-failed', action='store_true', help='Explicit deterministic FAILED retry only; never unknown outcomes')
    gdelt_time = commands.add_parser('gdelt-time-correct', help='Append offline GKG time provenance; no collection')
    gdelt_time.add_argument('--cutoff', required=True)
    precise_time = commands.add_parser('gdelt-precise-time-correct', help='Append v2 article-time provenance only for retained precise tags; offline')
    precise_time.add_argument('--cutoff', required=True)
    article=commands.add_parser('article-evidence-refresh',help='Fixed five GDELT links; explicit one-shot article metadata verification')
    article.add_argument('--plan',action='store_true',help='Read-only immutable-report plan; zero network')
    commands.add_parser('article-evidence',help='Read separate article metadata evidence; zero network')
    article_report=commands.add_parser('article-report-preview',help='Offline supplement to the fixed immutable report')
    article_report.add_argument('--format',choices=('json','markdown'),default='json')
    continuous=commands.add_parser('pipeline-run',help='Foreground collection and report pipeline; Ctrl+C stops')
    continuous.add_argument('--no-collect',action='store_true',help='Continuous offline local processing; network forbidden')
    once=commands.add_parser('pipeline-once',help='One collection, candidate and atomic report cycle')
    once.add_argument('--no-collect',action='store_true',help='Offline local acceptance only; zero network')
    commands.add_parser('pipeline-status',help='Read-only pipeline state and current report paths')
    bls=commands.add_parser('bls-employment-refresh',help='Directory then RSS; at most two HTTP requests, no retry')
    bls.add_argument('--plan',action='store_true',help='Read-only plan; zero network')
    commands.add_parser('bls-employment-status',help='Read-only new and legacy BLS state and latest records')
    bls_data_refresh = commands.add_parser('bls-data-refresh', help='Independent BLS monthly API evidence; one POST, no keys')
    bls_data_refresh.add_argument('--plan', action='store_true', help='Read-only plan; zero network')
    commands.add_parser('bls-data-evidence', help='Read independent BLS monthly evidence; zero network')
    calendar = commands.add_parser('calendar-refresh', help='Three official calendars only; explicit finite refresh')
    calendar.add_argument('--plan', action='store_true')
    calendar.add_argument('--cutoff')
    commands.add_parser('calendar-evidence', help='Read independent official calendar history; offline')
    upcoming = commands.add_parser('calendar-upcoming', help='Read future 24-hour official calendar; offline')
    upcoming.add_argument('--cutoff', required=True)
    upcoming.add_argument('--hours', type=int, default=24)
    diagnose = commands.add_parser('calendar-network-diagnose', help='Bounded native/Python FED network comparison')
    diagnose.add_argument('--source', choices=('FED',), default='FED')
    diagnose.add_argument('--plan', action='store_true')
    correction=commands.add_parser('report-correct-urls',help='Offline immutable URL correction from original frozen batch')
    correction.add_argument('--report-id',required=True)
    args = parser.parse_args(argv)
    try:
        if args.command=='report-correct-urls':
            from . import report_url_correction
            result=report_url_correction.correct(args.report_id)
        elif args.command=='report-analysis-run':
            from . import report_execution
            result=report_execution.run(args.report_id, retry_failed=args.retry_failed)
        elif args.command=='report-analysis-preview':
            from . import report_analysis
            result=report_analysis.preview(args.report_id)
        elif args.command=='calendar-network-diagnose':
            from . import calendar_diagnose
            result=calendar_diagnose.plan(args.source) if args.plan else calendar_diagnose.diagnose(args.source)
        elif args.command.startswith('calendar-'):
            from . import official_calendar, report_builder
            if args.command == 'calendar-refresh' and not args.plan:
                if not args.cutoff: raise ValueError('calendar_cutoff_required')
                result = official_calendar.refresh(args.cutoff)
            else:
                with report_builder.offline_guard():
                    result = (official_calendar.plan() if args.command == 'calendar-refresh' else
                              official_calendar.view() if args.command == 'calendar-evidence' else
                              official_calendar.upcoming(args.cutoff, args.hours))
        elif args.command in ('article-evidence-refresh','article-evidence','article-report-preview'):
            from . import article_evidence,report_builder
            if args.command=='article-evidence-refresh':result=article_evidence.plan() if args.plan else article_evidence.refresh()
            elif args.command=='article-evidence':
                with report_builder.offline_guard():result=article_evidence.view()
            else:
                result=article_evidence.preview()
                if args.format=='markdown':
                    print(report_builder.markdown(result));return 0
        elif args.command in ('gdelt-time-correct','gdelt-precise-time-correct'):
            from pathlib import Path
            from . import gdelt_time, report_builder
            if Path(args.db).resolve() != (report_builder.DATA_DIR/'news.sqlite3').resolve():
                raise ValueError('gdelt-time-correct only accepts the project data directory')
            if args.command=='gdelt-precise-time-correct':
                from . import gdelt_precise_time
                result=gdelt_precise_time.correct(args.db,args.cutoff)
            else:result=gdelt_time.correct(args.db,args.cutoff)
        elif args.command.startswith('bls-data-'):
            from . import bls_data
            result = bls_data.view() if args.command == 'bls-data-evidence' else (bls_data.plan() if args.plan else bls_data.refresh())
        elif args.command.startswith('bls-employment-'):
            from . import bls_employment
            result=bls_employment.view(args.db) if args.command.endswith('-status') else bls_employment.refresh(args.db,args.plan)
        elif args.command.startswith('pipeline-'):
            from pathlib import Path
            from . import pipeline
            if Path(args.db).resolve()!=pipeline.location('news.sqlite3'):
                raise ValueError('pipeline only accepts the project data directory')
            result=pipeline.status() if args.command=='pipeline-status' else pipeline.Pipeline().execute(
                once=args.command=='pipeline-once',no_collect=getattr(args,'no_collect',False))
        elif args.command=='report-preview':
            from pathlib import Path
            from . import report_builder
            if Path(args.db).resolve()!=(report_builder.DATA_DIR/'news.sqlite3').resolve():
                raise ValueError('report-preview only accepts the project data directory')
            result=report_builder.build(args.cutoff,args.hours)
            if args.format=='markdown':
                print(report_builder.markdown(result))
                return 0
        elif args.command=='eia-wpsr-units-refresh':
            from . import eia_wpsr_units
            result=(eia_wpsr_units.plan if args.plan else eia_wpsr_units.refresh)(args.db)
        elif args.command=='eia-wpsr-bind-units':
            from . import eia_wpsr_units
            result=eia_wpsr_units.correct_units(args.db,args.csv_request_id,args.pdf_request_id)
        elif args.command=='eia-wpsr-tables-evidence':
            from . import eia_wpsr_tables
            result=eia_wpsr_tables.review(args.db)
        elif args.command in ('eia-wpsr-tables-refresh','eia-wpsr-tables-reparse'):
            from . import eia_wpsr_tables
            result=eia_wpsr_tables.reparse(args.db,args.request_id) if args.command=='eia-wpsr-tables-reparse' else (eia_wpsr_tables.plan if args.plan else eia_wpsr_tables.refresh)(args.db)
        elif args.command in ('eia-wpsr-refresh','eia-wpsr-evidence'):
            from . import eia_wpsr,eia_wpsr_json
            result=eia_wpsr.read(args.db) if args.command=='eia-wpsr-evidence' else (eia_wpsr_json.plan if args.plan else eia_wpsr_json.refresh)(args.db)
        elif args.command=='boj-reparse':
            from . import boj_evidence
            result=boj_evidence.reparse(args.db,args.url)
        elif args.command in ('boj-discover','boj-refresh','boj-evidence'):
            from . import boj_evidence
            result=boj_evidence.read(args.db) if args.command=='boj-evidence' else (boj_evidence.plan if args.plan else boj_evidence.run)(args.db,args.limit,discover=args.command=='boj-discover')
        elif args.command=='ecb-discover':
            from . import ecb_mpd
            result=(ecb_mpd.plan if args.plan else ecb_mpd.discover)(args.db,args.limit,current_year=args.current_year)
        elif args.command in ('ecb-refresh','ecb-evidence'):
            from . import ecb_evidence
            result = ecb_evidence.read(args.db) if args.command=='ecb-evidence' else (ecb_evidence.plan if args.plan else ecb_evidence.refresh)(args.db,args.limit)
        elif args.command in ('fed-refresh','fed-evidence'):
            from . import fed_evidence
            result = fed_evidence.read(args.db) if args.command=='fed-evidence' else (fed_evidence.plan if args.plan else fed_evidence.refresh)(args.db,args.limit)
        elif args.command == 'analysis-preview':
            result = analysis.preview(args.db,args.candidate_id)
        elif args.command == 'ofac-refresh':
            from . import ofac_refresh
            result = (ofac_refresh.plan if args.plan else ofac_refresh.refresh)(args.db,args.limit,args.record_id)
        elif args.command == 'ofac-enrich':
            result = ofac_evidence.collect(args.db, args.limit, args.record_id)
        elif args.command == 'ofac-evidence':
            result = ofac_evidence.read(args.db, args.url)
        elif args.command == 'analyze':
            result = analysis.analyze(args.db,args.limit,selected_ids={args.candidate_id} if args.candidate_id else None,
                                      retry_failed=args.retry_failed)
        elif args.command == 'analyses':
            result = analysis.analyses(args.db,args.limit)
        elif args.command == 'analysis':
            result = analysis.analyses(args.db,1,args.candidate_id)
        elif args.command == 'candidates':
            from . import pipeline
            if pipeline.is_running():
                result=pipeline.cached_candidates(args.limit,args.category,args.asset,args.evidence_status,args.min_priority)
            else:
                from .runner import collector_lock
                with collector_lock(args.db):
                    result = candidates.generate(args.db, args.events_db, args.limit, args.category,
                                                 args.asset, args.evidence_status, args.min_priority)
        elif args.command == "collect":
            codes = (args.source,) if args.source else tuple(SOURCES)
            result = collect_sources(args.db, interval_from_env(), codes, fetch=fetch_feed)
        elif args.command == "run":
            codes = (args.source,) if args.source else tuple(SOURCES)
            run_sources(args.db, interval_from_env(), codes, fetch=fetch_feed)
            return 0
        elif args.command == "status":
            result = status_sources(args.db)
            try:
                result['ai_analysis'] = analysis.status()
            except ValueError:
                result['ai_analysis'] = {'status':'INVALID_CONFIGURATION','automatic_calls':False}
        elif args.command == 'discover':
            connection = connect(args.db)
            try:
                result = discovery.latest(connection, args.limit, args.cluster)
            finally:
                connection.close()
        elif args.command == 'history':
            connection = connect(args.db)
            try:
                result = revisions.history(connection, args.id)
            finally:
                connection.close()
        else:
            result = latest_news(args.db, args.limit, args.source)
        output = json.dumps(result, ensure_ascii=False, indent=2)
        # OFAC may publish Arabic/native-script aliases unsupported by legacy
        # Windows pipe encodings. JSON escapes preserve the exact text losslessly.
        try:
            output.encode(getattr(sys.stdout, 'encoding', None) or 'utf-8')
        except UnicodeEncodeError:
            output = json.dumps(result, ensure_ascii=True, indent=2)
        print(output)
        failed = args.command == "collect" and any("error" in value for value in result["sources"].values())
        if args.command == 'report-analysis-run':
            failed = result['status'] not in ('SUCCESS','CACHED')
        if args.command == 'report-analysis-preview':
            failed = result['eligibility']['eligibility_status'] == 'INPUT_TOO_LARGE'
        if args.command == 'bls-data-refresh' and not args.plan:
            failed = result.get('status') == 'UNAVAILABLE'
        if args.command == 'bls-employment-refresh' and not args.plan:
            failed = any('error' in value for value in result['sources'].values())
        if args.command in ('pipeline-run','pipeline-once'):
            if result.get('exit_status')=='STOPPED':return 130
            if (result.get('last_cycle') or {}).get('status')=='FAILED':return 1
        return 1 if failed else 0
    except KeyboardInterrupt:
        print("Stopped. Existing news is preserved.", file=sys.stderr)
        return 130
    except AlreadyRunning:
        print("Error: collector_already_running", file=sys.stderr)
        return 1
    except (OSError, ValueError, sqlite3.Error, ET.ParseError) as error:
        print("Error: {}".format(safe_error(error)), file=sys.stderr)
        return 1
