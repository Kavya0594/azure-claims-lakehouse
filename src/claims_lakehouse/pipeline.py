"""Local reference implementation of a CDC-aware healthcare claims lakehouse.

The module intentionally uses only the Python standard library so reviewers can
run the end-to-end data-quality and reconciliation demo without Azure credentials.
The cloud implementation is in jobs/databricks_claims_lakehouse.py.
"""
from __future__ import annotations

import argparse
import csv
import json
import shutil
from collections import defaultdict
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable

ALLOWED_STATUSES = {"APPROVED", "DENIED", "PENDING"}


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True, default=str) + "\n")


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def parse_iso_date(value: str) -> date:
    return date.fromisoformat(value)


def build_provider_scd2(provider_rows: list[dict[str, str]]) -> list[dict[str, Any]]:
    """Build deterministic type-2 provider history from effective-dated changes."""
    grouped: dict[str, list[dict[str, str]]] = defaultdict(list)
    for row in provider_rows:
        grouped[row["provider_id"]].append(row)
    output: list[dict[str, Any]] = []
    for provider_id, versions in grouped.items():
        ordered = sorted(versions, key=lambda r: (r["effective_at"], int(r["source_version"])))
        seen: set[tuple[str, int]] = set()
        unique: list[dict[str, str]] = []
        for version in ordered:
            key = (version["effective_at"], int(version["source_version"]))
            if key not in seen:
                unique.append(version)
                seen.add(key)
        for index, row in enumerate(unique):
            next_start = unique[index + 1]["effective_at"] if index + 1 < len(unique) else None
            output.append({
                "provider_id": provider_id,
                "provider_name": row["provider_name"],
                "specialty": row["specialty"],
                "source_version": int(row["source_version"]),
                "valid_from": row["effective_at"],
                "valid_to": next_start,
                "is_current": next_start is None,
            })
    return sorted(output, key=lambda r: (r["provider_id"], r["valid_from"]))


def provider_as_of(history: list[dict[str, Any]], provider_id: str, service_date: date) -> dict[str, Any] | None:
    matches = []
    for row in history:
        if row["provider_id"] != provider_id:
            continue
        start = parse_iso_date(row["valid_from"])
        end = parse_iso_date(row["valid_to"]) if row["valid_to"] else None
        if start <= service_date and (end is None or service_date < end):
            matches.append(row)
    return matches[-1] if matches else None


def select_latest_claim_events(rows: list[dict[str, str]]) -> tuple[list[dict[str, str]], int, int]:
    """Drop duplicate source events, then retain the latest version per claim."""
    by_event: dict[tuple[str, int], dict[str, str]] = {}
    duplicate_events = 0
    for row in rows:
        key = (row["claim_id"], int(row["claim_version"]))
        if key in by_event:
            duplicate_events += 1
            if (row["updated_at"], json.dumps(row, sort_keys=True)) > (by_event[key]["updated_at"], json.dumps(by_event[key], sort_keys=True)):
                by_event[key] = row
        else:
            by_event[key] = row
    latest: dict[str, dict[str, str]] = {}
    for row in by_event.values():
        claim_id = row["claim_id"]
        current = latest.get(claim_id)
        if current is None or (int(row["claim_version"]), row["updated_at"]) > (int(current["claim_version"]), current["updated_at"]):
            latest[claim_id] = row
    superseded_versions = len(by_event) - len(latest)
    return list(latest.values()), duplicate_events, superseded_versions


def validate_claim(row: dict[str, str], member_ids: set[str], provider_history: list[dict[str, Any]]) -> list[str]:
    reasons: list[str] = []
    for field in ("claim_id", "member_id", "provider_id", "service_date", "claim_amount", "claim_status", "updated_at"):
        if not row.get(field):
            reasons.append(f"missing_{field}")
    if reasons:
        return reasons
    try:
        service_date = parse_iso_date(row["service_date"])
    except ValueError:
        reasons.append("invalid_service_date")
        service_date = None
    try:
        amount = float(row["claim_amount"])
        if amount <= 0:
            reasons.append("non_positive_claim_amount")
    except ValueError:
        reasons.append("invalid_claim_amount")
    if row["claim_status"].upper() not in ALLOWED_STATUSES:
        reasons.append("unsupported_claim_status")
    if row["member_id"] not in member_ids:
        reasons.append("unknown_member_id")
    if service_date and provider_as_of(provider_history, row["provider_id"], service_date) is None:
        reasons.append("provider_not_effective_on_service_date")
    return reasons


def run_pipeline(input_dir: Path, output_dir: Path, run_id: str) -> dict[str, Any]:
    claims = read_csv(input_dir / "claims.csv")
    members = read_csv(input_dir / "members.csv")
    providers = read_csv(input_dir / "provider_changes.csv")
    member_index = {row["member_id"]: row for row in members}
    provider_history = build_provider_scd2(providers)
    latest_claims, duplicate_events, superseded_versions = select_latest_claim_events(claims)

    accepted: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []
    for row in latest_claims:
        reasons = validate_claim(row, set(member_index), provider_history)
        if reasons:
            quarantined.append({**row, "quarantine_reasons": reasons})
            continue
        service_dt = parse_iso_date(row["service_date"])
        provider = provider_as_of(provider_history, row["provider_id"], service_dt)
        member = member_index[row["member_id"]]
        accepted.append({
            "claim_id": row["claim_id"],
            "claim_version": int(row["claim_version"]),
            "member_id": row["member_id"],
            "member_region": member["region"],
            "plan_type": member["plan_type"],
            "provider_id": row["provider_id"],
            "provider_specialty": provider["specialty"],
            "service_date": row["service_date"],
            "service_month": service_dt.strftime("%Y-%m"),
            "claim_amount": round(float(row["claim_amount"]), 2),
            "claim_status": row["claim_status"].upper(),
            "updated_at": row["updated_at"],
        })

    monthly: dict[tuple[str, str, str], dict[str, Any]] = {}
    for fact in accepted:
        key = (fact["service_month"], fact["provider_specialty"], fact["plan_type"])
        bucket = monthly.setdefault(key, {
            "service_month": key[0], "provider_specialty": key[1], "plan_type": key[2],
            "claim_count": 0, "total_claim_amount": 0.0,
            "approved_amount": 0.0, "denied_amount": 0.0,
        })
        bucket["claim_count"] += 1
        bucket["total_claim_amount"] += fact["claim_amount"]
        if fact["claim_status"] == "APPROVED":
            bucket["approved_amount"] += fact["claim_amount"]
        elif fact["claim_status"] == "DENIED":
            bucket["denied_amount"] += fact["claim_amount"]
    monthly_rows = []
    for row in monthly.values():
        monthly_rows.append({k: (round(v, 2) if isinstance(v, float) else v) for k, v in row.items()})
    monthly_rows.sort(key=lambda r: (r["service_month"], r["provider_specialty"], r["plan_type"]))

    reconciliation_passed = len(latest_claims) == len(accepted) + len(quarantined)
    metrics = {
        "project": "azure-claims-lakehouse",
        "run_id": run_id,
        "input_rows": len(claims),
        "bronze_events": len(claims),
        "duplicate_events_removed": duplicate_events,
        "superseded_versions": superseded_versions,
        "current_claims_evaluated": len(latest_claims),
        "accepted_claims": len(accepted),
        "quarantined_claims": len(quarantined),
        "gold_fact_rows": len(accepted),
        "gold_aggregate_rows": len(monthly_rows),
        "reconciliation_passed": reconciliation_passed,
        "reconciliation_rule": "current_claims_evaluated = accepted_claims + quarantined_claims",
    }
    if not reconciliation_passed:
        raise RuntimeError("Claims reconciliation failed")

    run_root = output_dir / f"run_id={run_id}"
    if run_root.exists():
        shutil.rmtree(run_root)
    write_jsonl(run_root / "bronze/claims/events.jsonl", claims)
    write_jsonl(run_root / "silver/claims_current.jsonl", accepted)
    write_jsonl(run_root / "silver/quarantine.jsonl", quarantined)
    write_jsonl(run_root / "silver/provider_scd2.jsonl", provider_history)
    write_jsonl(run_root / "gold/claim_fact.jsonl", accepted)
    write_jsonl(run_root / "gold/monthly_provider_plan_summary.jsonl", monthly_rows)
    write_json(run_root / "audit/reconciliation.json", metrics)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the local Azure claims lakehouse reference pipeline")
    parser.add_argument("--input", type=Path, default=Path("data/input"))
    parser.add_argument("--output", type=Path, default=Path("data/lakehouse"))
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    args = parser.parse_args()
    metrics = run_pipeline(args.input, args.output, args.run_id)
    print(json.dumps(metrics, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
