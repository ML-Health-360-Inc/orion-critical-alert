import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import send_teams_alert as sta  # noqa: E402

SAMPLES = ROOT / "samples"


def _alerts(name):
    return sta.build_alerts(sta.load_results(SAMPLES / name))


def _facts(card):
    body = card["attachments"][0]["content"]["body"]
    return {f["title"]: f["value"] for f in body[1]["facts"]}


def test_both_classes_one_card_max_confidence():
    alerts = _alerts("both_critical.json")
    assert len(alerts) == 1
    a = alerts[0]
    assert a["study_id"] == "1.2.826.0.1.3680043.8.498.TEST.BOTH"
    assert a["modality"] == "DX"
    assert [c["name"] for c in a["critical_classes"]] == ["Pneumothorax", "Pleural Effusion"]
    assert a["critical_classes"][1]["confidence"] == 0.7124  # max of the two effusion zones

    facts = _facts(sta.build_card(a))
    assert facts["Critical Class"] == "Pneumothorax, Pleural Effusion"
    assert facts["Model Confidence"] == "Pneumothorax: 87.3% | Pleural Effusion: 71.2%"


def test_single_class_card():
    (a,) = _alerts("effusion_only.json")
    facts = _facts(sta.build_card(a))
    assert facts == {
        "Study ID": "1.2.826.0.1.3680043.8.498.TEST.EFFUSION",
        "Critical Class": "Pleural Effusion",
        "Modality": "CR",
        "Model Confidence": "77.9%",
    }


def test_not_localized_has_no_confidence():
    (a,) = _alerts("pneumothorax_not_localized.json")
    assert a["critical_classes"] == [{"name": "Pneumothorax", "confidence": None}]
    assert _facts(sta.build_card(a))["Model Confidence"] == "Not localized"


def test_normal_study_no_alert():
    assert _alerts("normal.json") == []


def test_study_id_fallback_to_job_param():
    study = {"active_classes": ["Effusion"], "findings": [], "primary_modality": "DX"}
    a = sta.find_critical(study, fallback_study_id="JOB-UID")
    assert a["study_id"] == "JOB-UID"


def test_results_path_matches_orion_layout():
    p = sta.results_path_for("/dbfs/data", "1.2.3/4 5")
    assert p.as_posix() == "/dbfs/data/cxr_study_jobs/1.2.3_4_5/results/pipeline_results.json"


def test_card_is_valid_json_payload():
    (a,) = _alerts("both_critical.json")
    body = json.loads(json.dumps(sta.build_card(a)))
    att = body["attachments"][0]
    assert body["type"] == "message"
    assert att["contentType"] == "application/vnd.microsoft.card.adaptive"
    assert att["content"]["type"] == "AdaptiveCard"


def test_dry_run_main(capsys):
    rc = sta.main(["--results-path", str(SAMPLES / "both_critical.json"), "--dry-run"])
    assert rc == 0
    assert "Critical finding detected" in capsys.readouterr().out


def test_missing_results_file_fails():
    assert sta.main(["--study-id", "nope", "--data-dir", str(ROOT / "does-not-exist")]) == 1
