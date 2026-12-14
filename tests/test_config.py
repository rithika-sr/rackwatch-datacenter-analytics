from rackwatch.config import Settings, load_pipeline_config


def test_defaults_load():
    cfg = load_pipeline_config()
    assert {"backblaze", "simulate", "quality"} <= cfg.keys()
    assert cfg["backblaze"]["days"] >= cfg["quality"]["failure_rate_window_days"]


def test_lake_root_defaults_to_s3a(monkeypatch):
    monkeypatch.delenv("LAKE_ROOT", raising=False)
    monkeypatch.setenv("LAKE_BUCKET", "lake")
    assert Settings().lake_root == "s3a://lake"


def test_lake_root_override_for_local_runs(monkeypatch, tmp_path):
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path))
    assert Settings().lake_root == str(tmp_path.resolve())


def test_jdbc_url_batches_inserts():
    assert "reWriteBatchedInserts=true" in Settings().wh_jdbc_url
