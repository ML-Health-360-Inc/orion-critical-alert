import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import alert_core as core
import send_teams_alert as sta

SAMPLES = ROOT / "samples"


def _alert(name, modality="DX", study_id="JOB-UID"):
    return core.build_alert(core.load_results(SAMPLES / name), study_id, modality)


def _facts(card):
    body = card["attachments"][0]["content"]["body"]
    return {f["title"]: f["value"] for f in body[1]["facts"]}


# ---- v5 result parsing ---------------------------------------------------


def test_both_classes_one_alert_max_confidence():
    a = _alert("v5_both_critical.json")
    assert a["study_id"] == "1.2.826.0.1.3680043.8.498.TEST.BOTH"
    assert a["critical_classes"] == [
        {"name": "Pneumothorax", "confidence": 0.8731},
        {"name": "Pleural Effusion", "confidence": 0.7124},  # max over both images
    ]


def test_effusion_only():
    a = _alert("v5_effusion_only.json", modality="CR")
    assert a["critical_classes"] == [{"name": "Pleural Effusion", "confidence": 0.7788}]
    assert a["modality"] == "CR"


def test_active_without_overlay_has_no_confidence():
    a = _alert("v5_pneumothorax_no_overlay.json")
    assert a["critical_classes"] == [{"name": "Pneumothorax", "confidence": None}]


def test_abnormal_but_not_critical_and_normal_give_no_alert():
    assert _alert("v5_abnormal_not_critical.json") is None
    assert _alert("v5_normal.json") is None


def test_study_id_falls_back_to_job_param():
    results = [{"models": {"detector": {"active_classes": ["Effusion"]}}}]
    assert core.build_alert(results, "JOB-UID", "")["study_id"] == "JOB-UID"


def test_study_dir_matches_orion_layout():
    p = core.study_dir("/data", "1.2.3/4 5")
    assert p.as_posix() == "/data/cxr_study_jobs/1.2.3_4_5"


# ---- card ------------------------------------------------------------------


def test_card_two_classes():
    facts = _facts(core.build_card(_alert("v5_both_critical.json")))
    assert facts == {
        "Study ID": "1.2.826.0.1.3680043.8.498.TEST.BOTH",
        "Critical Class": "Pneumothorax, Pleural Effusion",
        "Modality": "DX",
        "Model Confidence": "Pneumothorax: 87.3% | Pleural Effusion: 71.2%",
    }


def test_card_one_class_and_missing_values():
    a = {"study_id": "", "modality": "", "critical_classes": [{"name": "Pneumothorax"}]}
    facts = _facts(core.build_card(a))
    assert facts == {
        "Study ID": "-",
        "Critical Class": "Pneumothorax",
        "Modality": "-",
        "Model Confidence": "Not available",
    }


def test_card_shape_for_teams_workflow():
    body = core.build_card(_alert("v5_effusion_only.json"))
    att = body["attachments"][0]
    assert body["type"] == "message"
    assert att["contentType"] == "application/vnd.microsoft.card.adaptive"
    assert att["content"]["type"] == "AdaptiveCard"


# ---- send_teams_alert (CPU job) -------------------------------------------


def test_send_dry_run_from_payload_json(capsys):
    payload = (SAMPLES / "alert_both.json").read_text()
    assert sta.main(["--payload-json", payload, "--dry-run"]) == 0
    assert "Critical finding detected" in capsys.readouterr().out


def test_send_rejects_bad_payload():
    assert sta.main(["--payload-json", "not json", "--dry-run"]) == 1
    assert sta.main(["--payload-json", json.dumps({"critical_classes": []}), "--dry-run"]) == 1
    bad_conf = {"critical_classes": [{"name": "Pneumothorax", "confidence": "high"}]}
    assert sta.main(["--payload-json", json.dumps(bad_conf), "--dry-run"]) == 1


def test_send_posts_card(monkeypatch):
    sent = []
    monkeypatch.setattr(sta, "post_json", lambda url, body: sent.append((url, body)))
    rc = sta.main(
        ["--payload-file", str(SAMPLES / "alert_both.json"), "--webhook-url", "https://x"]
    )
    assert rc == 0
    assert sent[0][0] == "https://x"
    assert _facts(sent[0][1])["Critical Class"] == "Pneumothorax, Pleural Effusion"


def test_send_fails_without_webhook(monkeypatch):
    monkeypatch.delenv("TEAMS_WEBHOOK_URL", raising=False)
    args = ["--payload-file", str(SAMPLES / "alert_both.json"), "--secret-scope", ""]
    assert sta.main(args) == 1
