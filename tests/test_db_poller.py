import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import db_poller as poller

NOW = datetime(2026, 12, 18, 6, 0, 0)
END = NOW - timedelta(minutes=2)


def test_query_has_window_and_classes():
    sql = poller.build_query(NOW - timedelta(minutes=15))
    assert "timestamp '2026-12-18 05:45:00'" in sql
    assert "'Pneumothorax', 'Effusion'" in sql


def test_both_classes_one_alert_ordered_and_rounded():
    rows = [
        ("S1", END, "Effusion", 0.71236, "DX"),
        ("S1", END, "Pneumothorax", 0.2811, "DX"),
    ]
    assert poller.alerts_from_rows(rows) == [
        {
            "study_id": "S1",
            "modality": "DX",
            "critical_classes": [
                {"name": "Pneumothorax", "confidence": 0.2811},
                {"name": "Pleural Effusion", "confidence": 0.7124},
            ],
        }
    ]


def test_missing_modality_and_confidence():
    (alert,) = poller.alerts_from_rows([("S2", END, "Effusion", None, None)])
    assert alert["modality"] == ""
    assert alert["critical_classes"] == [{"name": "Pleural Effusion", "confidence": None}]


def test_poll_dedups_and_retries_failed_send():
    rows = [("S1", END, "Effusion", 0.5, "DX"), ("S2", END, "Pneumothorax", 0.2, "CR")]
    sent_alerts, sent = [], {}
    fail = {"S2"}

    def send(alert):
        if alert["study_id"] in fail:
            raise RuntimeError("teams down")
        sent_alerts.append(alert["study_id"])

    assert poller.poll_once(lambda sql: rows, send, sent, NOW, 15) == 1
    assert sent_alerts == ["S1"] and set(sent) == {"S1"}
    fail.clear()
    assert poller.poll_once(lambda sql: rows, send, sent, NOW, 15) == 1  # only S2 now
    assert sent_alerts == ["S1", "S2"]
    assert poller.poll_once(lambda sql: rows, send, sent, NOW, 15) == 0


def test_state_file_roundtrip_and_prune(tmp_path):
    path = str(tmp_path / "state" / "sent.json")
    sent = {"old": (NOW - timedelta(days=10)).isoformat(), "new": NOW.isoformat()}
    poller.save_state(path, sent, NOW)
    assert poller.load_state(path) == {"new": NOW.isoformat()}
    assert poller.load_state(str(tmp_path / "missing.json")) == {}


def test_main_once_sends_and_saves_state(tmp_path):
    state = tmp_path / "sent.json"
    got = []
    rc = poller.main(
        ["--once", "--state-file", str(state)],
        fetch=lambda sql: [("S9", END, "Pneumothorax", 0.3, "DX")],
        send=got.append,
        clock=lambda: NOW,
    )
    assert rc == 0
    assert [a["study_id"] for a in got] == ["S9"]
    assert "S9" in json.loads(state.read_text())


def test_main_loop_stops_at_deadline():
    times = iter([NOW + timedelta(minutes=m) for m in (0, 0, 0, 1, 1, 2, 2, 3)])
    polls = []
    rc = poller.main(
        ["--max-minutes", "2", "--dry-run", "--interval", "0"],
        fetch=lambda sql: polls.append(sql) or [],
        send=lambda a: None,
        clock=lambda: next(times),
        sleep=lambda s: None,
    )
    assert rc == 0 and len(polls) == 3


def test_main_gives_up_after_repeated_db_errors():
    def boom(sql):
        raise RuntimeError("db down")

    rc = poller.main(
        ["--dry-run", "--interval", "0", "--max-minutes", "999"],
        fetch=boom,
        send=lambda a: None,
        clock=lambda: NOW,
        sleep=lambda s: None,
    )
    assert rc == 1


def test_once_fails_when_poll_fails():
    def boom(sql):
        raise RuntimeError("password authentication failed")

    assert poller.main(["--once", "--dry-run"], fetch=boom, send=lambda a: None) == 1


def test_secret_is_stripped(monkeypatch):
    monkeypatch.setenv("ORION_PG_PASSWORD", "  secret\n")
    assert poller._secret("orion-alerts", "pg_password") == "secret"
