import json
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import critical_relay as relay

SAMPLES = ROOT / "samples"
UID = "1.2.826.0.1.3680043.8.498.TEST"


def _write_dicom(path: Path, modality: str) -> None:
    pydicom = pytest.importorskip("pydicom")
    from pydicom.dataset import FileMetaDataset
    from pydicom.uid import ExplicitVRLittleEndian, generate_uid

    meta = FileMetaDataset()
    meta.MediaStorageSOPClassUID = "1.2.840.10008.5.1.4.1.1.1.1"
    meta.MediaStorageSOPInstanceUID = generate_uid()
    meta.TransferSyntaxUID = ExplicitVRLittleEndian
    ds = pydicom.Dataset()
    ds.file_meta = meta
    ds.Modality = modality
    ds.SOPInstanceUID = meta.MediaStorageSOPInstanceUID
    path.parent.mkdir(parents=True, exist_ok=True)
    ds.save_as(path, enforce_file_format=True)


def _study(tmp_path, sample, modality="DX"):
    sdir = tmp_path / "cxr_study_jobs" / UID
    (sdir / "results").mkdir(parents=True)
    shutil.copy(SAMPLES / sample, sdir / "results" / "pipeline_results.json")
    if modality:
        _write_dicom(sdir / "pacs_download" / UID / "series_1" / "img1", modality)
    return sdir


def test_relay_triggers_alert_job_with_payload(tmp_path):
    _study(tmp_path, "v5_both_critical.json", modality="DX")
    calls = []
    rc = relay.main(
        ["--study-id", UID, "--data-dir", str(tmp_path), "--alert-job-id", "42"],
        trigger=lambda job_id, alert, *_: calls.append((job_id, alert)) or 999,
    )
    assert rc == 0
    job_id, alert = calls[0]
    assert job_id == 42
    assert alert["modality"] == "DX"
    assert [c["name"] for c in alert["critical_classes"]] == ["Pneumothorax", "Pleural Effusion"]
    json.dumps(alert)  # must be JSON-serialisable for job_parameters


def test_relay_normal_study_does_not_trigger(tmp_path):
    _study(tmp_path, "v5_normal.json", modality="")
    calls = []
    rc = relay.main(
        ["--study-id", UID, "--data-dir", str(tmp_path), "--alert-job-id", "42"],
        trigger=lambda *a: calls.append(a),
    )
    assert rc == 0 and calls == []


def test_relay_missing_results_fails(tmp_path):
    assert relay.main(["--study-id", UID, "--data-dir", str(tmp_path), "--dry-run"]) == 1


def test_relay_needs_job_id_unless_dry_run(tmp_path):
    _study(tmp_path, "v5_effusion_only.json", modality="")
    assert relay.main(["--study-id", UID, "--data-dir", str(tmp_path)]) == 1
    assert relay.main(["--study-id", UID, "--data-dir", str(tmp_path), "--dry-run"]) == 0


def test_read_modality_skips_non_dicom_files(tmp_path):
    root = tmp_path / "pacs_download"
    root.mkdir()
    (root / "a_readme.txt").write_text("not a dicom")
    _write_dicom(root / "b_img", "CR")
    assert relay.read_modality(root) == "CR"
    assert relay.read_modality(tmp_path / "missing") == ""


class _Resp:
    def __init__(self, body):
        self._b = json.dumps(body).encode()

    def read(self):
        return self._b

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_run_now_posts_job_parameters(monkeypatch):
    seen = {}

    def fake_urlopen(req, timeout):
        seen["url"] = req.full_url
        seen["auth"] = req.headers["Authorization"]
        seen["body"] = json.loads(req.data)
        return _Resp({"run_id": 123})

    monkeypatch.setattr(relay.urllib.request, "urlopen", fake_urlopen)
    alert = {"study_id": "x", "modality": "DX", "critical_classes": [{"name": "Pneumothorax"}]}
    assert relay.run_now("https://h", "tok", 42, alert) == 123
    assert seen["url"] == "https://h/api/2.1/jobs/run-now"
    assert seen["auth"] == "Bearer tok"
    assert seen["body"]["job_id"] == 42
    assert json.loads(seen["body"]["job_parameters"]["payload_json"]) == alert


def test_run_now_does_not_retry_on_403(monkeypatch):
    calls = []

    def fake_urlopen(req, timeout):
        calls.append(1)
        raise relay.urllib.error.HTTPError(req.full_url, 403, "Forbidden", {}, None)

    monkeypatch.setattr(relay.urllib.request, "urlopen", fake_urlopen)
    with pytest.raises(RuntimeError, match="403"):
        relay.run_now("https://h", "tok", 42, {"critical_classes": []})
    assert len(calls) == 1


def test_credentials_from_env(monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://h/")
    monkeypatch.setenv("DATABRICKS_TOKEN", "tok")
    assert relay.databricks_credentials("s", "k") == ("https://h", "tok", "env")


def test_trigger_without_credentials_fails(monkeypatch):
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.setattr(relay, "_dbutils", lambda: None)
    monkeypatch.setattr(relay, "_workspace_url_from_spark", lambda: "")
    with pytest.raises(RuntimeError, match="No Databricks host/token"):
        relay.trigger_alert_job(42, {"critical_classes": []})
