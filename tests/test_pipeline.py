import json
from pathlib import Path

from claims_lakehouse.pipeline import build_provider_scd2, run_pipeline, select_latest_claim_events

ROOT = Path(__file__).resolve().parents[1]


def test_provider_scd2_creates_non_overlapping_effective_windows():
    rows = [
        {"provider_id": "P1", "provider_name": "Clinic", "specialty": "GENERAL", "effective_at": "2023-01-01", "source_version": "1"},
        {"provider_id": "P1", "provider_name": "Clinic", "specialty": "CARDIOLOGY", "effective_at": "2024-01-01", "source_version": "2"},
    ]
    history = build_provider_scd2(rows)
    assert len(history) == 2
    assert history[0]["valid_to"] == "2024-01-01"
    assert history[0]["is_current"] is False
    assert history[1]["valid_to"] is None
    assert history[1]["is_current"] is True


def test_event_dedupe_and_latest_version_selection():
    rows = [
        {"claim_id": "C1", "claim_version": "1", "updated_at": "2025-01-01T00:00:00Z"},
        {"claim_id": "C1", "claim_version": "1", "updated_at": "2025-01-01T00:00:00Z"},
        {"claim_id": "C1", "claim_version": "2", "updated_at": "2025-01-02T00:00:00Z"},
    ]
    latest, duplicates, superseded = select_latest_claim_events(rows)
    assert len(latest) == 1
    assert latest[0]["claim_version"] == "2"
    assert duplicates == 1
    assert superseded == 1


def test_end_to_end_reconciliation_and_quality_counts(tmp_path):
    metrics = run_pipeline(ROOT / "data" / "input", tmp_path, "test-run")
    assert metrics["input_rows"] == 9
    assert metrics["duplicate_events_removed"] == 1
    assert metrics["superseded_versions"] == 1
    assert metrics["current_claims_evaluated"] == 7
    assert metrics["accepted_claims"] == 4
    assert metrics["quarantined_claims"] == 3
    assert metrics["reconciliation_passed"] is True
    root = tmp_path / "run_id=test-run"
    quarantine = [json.loads(line) for line in (root / "silver" / "quarantine.jsonl").read_text().splitlines()]
    assert {item["claim_id"] for item in quarantine} == {"C102", "C103", "C104"}
    fact_rows = [json.loads(line) for line in (root / "gold" / "claim_fact.jsonl").read_text().splitlines()]
    assert len(fact_rows) == 4
    assert next(row for row in fact_rows if row["claim_id"] == "C100")["provider_specialty"] == "PRIMARY_CARE"


def test_same_run_id_is_idempotent(tmp_path):
    first = run_pipeline(ROOT / "data" / "input", tmp_path, "stable-run")
    first_fact = (tmp_path / "run_id=stable-run" / "gold" / "claim_fact.jsonl").read_text()
    second = run_pipeline(ROOT / "data" / "input", tmp_path, "stable-run")
    second_fact = (tmp_path / "run_id=stable-run" / "gold" / "claim_fact.jsonl").read_text()
    assert first == second
    assert first_fact == second_fact
