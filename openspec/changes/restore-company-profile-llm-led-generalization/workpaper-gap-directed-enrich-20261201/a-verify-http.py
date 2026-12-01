"""Read-only deployed API comparison with the approved safe increment projection."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess

import requests

HERE = Path(__file__).resolve().parent


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--result", type=Path, required=True)
    args = parser.parse_args()
    output = args.result.resolve()
    assert output.parent == HERE and output.name.startswith("a-http-") and not output.exists()
    expected = json.loads((HERE / "b-safe-api3.json").read_text())["profiles"]
    stocks = [p["instrument_id"] for p in expected]
    session = requests.Session()
    session.trust_env = False
    base = "http://192.168.188.66:8000/api/v1/research/company"
    service = subprocess.run(["systemctl", "show", "quote-system", "--property=MainPID",
        "--property=ExecMainStartTimestamp"], text=True, capture_output=True, check=False)
    result = dict(task="6.GI", state="actual_http_not_yet_verified", model_calls=0, tasks_submitted=0,
        service_identity=service.stdout.strip(), service_identity_error=service.stderr.strip() or None,
        expected_path=str(HERE / "b-safe-api3.json"), details=[])
    try:
        batch = session.post(base + "/annual-profiles/query", json={"instrument_ids": stocks}, timeout=180)
        result["batch_status"] = batch.status_code
        batch.raise_for_status()
        body = batch.json()
        observed = {p["instrument_id"]: p for p in body["profiles"]}
        result["batch_missing_instrument_ids"] = body.get("missing_instrument_ids", [])
        result["batch_full_profiles_equal"] = (not result["batch_missing_instrument_ids"]
            and observed == {p["instrument_id"]: p for p in expected})
        for profile in expected:
            stock = profile["instrument_id"]
            response = session.get(base + "/" + stock + "/annual-profile", timeout=120)
            response.raise_for_status()
            actual = response.json()
            closed = [g for g in actual["information_gaps"] if g.get("gap_resolution", {}).get("reading_work_id")
                      == profile["latest_reading_work_id"]]
            result["details"].append(dict(instrument_id=stock, status=response.status_code,
                full_projection_equal=actual == profile, actual_sha256=digest(actual), expected_sha256=digest(profile),
                actual_latest_reading_work_id=actual["latest_reading_work_id"],
                expected_latest_reading_work_id=profile["latest_reading_work_id"],
                exact_target_gap_resolved=(len(closed) == 1 and closed[0]["active"] is False
                    and closed[0]["gap_resolution"]["status"] == "resolved")))
        catalog = session.get(base + "/annual-profiles", timeout=180)
        catalog.raise_for_status()
        result["catalog_companies"] = catalog.json()["total"]
        passed = (result["batch_full_profiles_equal"] and result["catalog_companies"] == 99
            and all(r["full_projection_equal"] and r["exact_target_gap_resolved"] for r in result["details"]))
        result["state"] = "actual_http_passed" if passed else "service_projection_not_current"
    except (requests.RequestException, ValueError, KeyError) as exc:
        result.update(state="actual_http_failed", error_type=type(exc).__name__, error=str(exc)[:600])
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
