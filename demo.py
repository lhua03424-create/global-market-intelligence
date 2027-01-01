"""Replay four synthetic observations in a temporary SQLite database."""
import json
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from market_intelligence import realtime, realtime_events


def replay():
    notice = dict(
        source_id="FED",
        source_event_id="demo-001",
        title="DEMO ONLY | Monetary policy meeting schedule",
        url="https://www.federalreserve.gov/test-only/schedule.htm",
        official_published_at="2024-01-02T15:00:00+00:00",
        official_timezone="UTC",
        category="central_bank",
        # Nothing was fetched, so no publication can be verified.
        evidence_saved=False,
        transport_ok=False,
    )
    observations = [
        ("first sighting", "Demo meeting at 10:00 UTC.", False),
        ("same item again", "Demo meeting at 10:00 UTC.", False),
        ("time corrected", "Demo meeting at 11:00 UTC.", False),
        ("notice withdrawn", "Demo meeting at 11:00 UTC.", True),
    ]
    with TemporaryDirectory() as folder:
        with closing(realtime.connect(Path(folder) / "demo.sqlite3")) as conn:
            realtime.migrate(conn)
            realtime_events.migrate_v2(conn)
            for label, body, withdrawn in observations:
                event = realtime_events.ingest(
                    conn, dict(notice, body=body, withdrawn=withdrawn)
                )
                row = conn.execute(
                    "SELECT evidence_status, importance_level FROM realtime_events WHERE event_id=?",
                    (event.event_id,),
                ).fetchone()
                yield {
                    "observation": label,
                    "action": event.action,
                    "stored_versions": conn.execute("SELECT COUNT(*) FROM realtime_events").fetchone()[0],
                    "evidence": row["evidence_status"],
                    "importance": row["importance_level"],
                }


if __name__ == "__main__":
    for result in replay():
        print(json.dumps(result, ensure_ascii=False))
