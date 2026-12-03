"""Expected pipeline results, computed in plain Python from the files in data/.

Mirrors the rules of the completed pipeline (src/pipeline/transformations/*.py with every exercise filled in) so a live run can be checked against
known numbers, and so the offline tests can pin the data contract:

    python3 scripts/expected_counts.py            # prints the expected counts as JSON

Ages and the two-digit-year rule depend on today's date; the counts below do not.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import re
import sys
from collections import Counter
from datetime import date, datetime
from pathlib import Path

DATA = Path(__file__).resolve().parent.parent / "data"
SEMANTIC_TAG = re.compile(r"[(]([^()]+)[)]$")


def read_rows(folder: str) -> list[dict]:
    rows: list[dict] = []
    for path in sorted((DATA / folder).glob("*.csv.gz")):
        with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
            rows.extend(csv.DictReader(io.StringIO(fh.read())))
    return rows


def parse_patient_date(value: str | None, today: date | None = None) -> date | None:
    """Same rule as patients_silver: ISO or M/d/yy, two-digit years read as 20yy, then
    moved back one century when that lands after today."""
    if not value:
        return None
    today = today or date.today()
    for fmt in ("%Y-%m-%d", "%m/%d/%y"):
        try:
            parsed = datetime.strptime(value, fmt).date()
        except ValueError:
            continue
        if fmt == "%m/%d/%y" and parsed.year < 2000:  # Python pivots at 69; Spark always uses 20yy
            parsed = parsed.replace(year=parsed.year + 100)
        if parsed > today:
            try:
                parsed = parsed.replace(year=parsed.year - 100)
            except ValueError:  # 29 Feb in a non-leap year, like ADD_MONTHS
                parsed = parsed.replace(year=parsed.year - 100, day=28)
        return parsed
    return None


def original_cast(value: str | None) -> date | None:
    """What the original CAST(BIRTHDATE AS DATE) gave: only ISO dates parse."""
    try:
        return datetime.strptime(value or "", "%Y-%m-%d").date()
    except ValueError:
        return None


def compute(today: date | None = None) -> dict:
    today = today or date.today()
    patients = read_rows("patients")
    conditions = read_rows("conditions")
    delta = read_rows("patients_delta")

    kept = [p for p in patients if p["Id"] and p["GENDER"] in ("M", "F")]
    kept_ids = {p["Id"] for p in kept}
    births = {p["Id"]: parse_patient_date(p["BIRTHDATE"], today) for p in kept}
    deaths = {p["Id"]: parse_patient_date(p["DEATHDATE"], today) for p in kept}
    living = {pid for pid in kept_ids if deaths[pid] is None}

    active = [c for c in conditions if not c["STOP"]]
    gold_rows = [c for c in conditions if c["PATIENT"] in kept_ids]
    summary_keys = {
        (c["DESCRIPTION"], c["PATIENT"])
        for c in active
        if c["PATIENT"] in living
    }
    by_city = Counter()
    city = {p["Id"]: p["CITY"] for p in kept}
    for desc, pid in summary_keys:
        by_city[(desc, city[pid])] += 1
    # After the change batch, the current record of each moved patient has their new city.
    city_after = {**city, **{p["Id"]: p["CITY"] for p in delta}}
    summary_groups_after = {(desc, city_after[pid]) for desc, pid in summary_keys}
    categories = Counter(
        (SEMANTIC_TAG.search(c["DESCRIPTION"]).group(1) if SEMANTIC_TAG.search(c["DESCRIPTION"]) else None)
        for c in conditions
    )
    active_pairs = Counter((c["PATIENT"], c["DESCRIPTION"]) for c in active if c["PATIENT"] in living)

    return {
        "bronze": {"patients_bronze": len(patients), "conditions_bronze": len(conditions)},
        "silver": {
            "patients_silver": len(kept),
            "dropped_valid_gender": len(patients) - len(kept),
            "gender_values_dropped": dict(Counter(p["GENDER"] for p in patients if p["GENDER"] not in ("M", "F"))),
            "birthdate_null": sum(1 for v in births.values() if v is None),
            "lifespan_violations": sum(1 for pid in kept_ids if deaths[pid] and births[pid] and deaths[pid] < births[pid]),
            "deceased": len(kept_ids) - len(living),
            "conditions_silver": len(conditions),
            "conditions_active": len(active),
            "condition_categories": {str(k): v for k, v in categories.most_common()},
        },
        "gold": {
            "patients_conditions": len(gold_rows),
            "active_conditions_summary_rows": len(by_city),
            "active_conditions_summary_top5": [
                {"condition_description": d, "city": c, "patient_count": n} for (d, c), n in by_city.most_common(5)
            ],
            "living_patient_condition_pairs_with_repeat_active_rows": sum(1 for n in active_pairs.values() if n > 1),
        },
        "after_load_delta": {
            "patients_bronze": len(patients) + len(delta),
            "patients_silver": len(kept) + len(delta),
            "patients_scd2_rows": len(kept) + len(delta),
            "patients_scd2_current": len(kept),
            "patients_scd2_closed": len(delta),
            "patients_conditions": len(gold_rows),  # one row per condition of each current patient, as before
            "active_conditions_summary_rows": len(summary_groups_after),
        },
        "original_code": {
            # gold.active_conditions_summary compared the STRING is_active with TRUE: never matched
            "active_conditions_summary_rows": 0,
            # deceased patients whose open-ended conditions it would have counted as active
            "deceased_counted_as_active": len({c["PATIENT"] for c in active if c["PATIENT"] in kept_ids} - living),
        },
    }


def lab_check_counts(counts: dict) -> dict:
    """The row count of each table lab.check() checks, before and after the change batch (lab_helpers.EXPECTED_COUNTS)."""
    before = {
        **counts["bronze"],
        "patients_silver": counts["silver"]["patients_silver"],
        "conditions_silver": counts["silver"]["conditions_silver"],
        "patients_scd2": counts["silver"]["patients_silver"],
        "patients_conditions": counts["gold"]["patients_conditions"],
        "active_conditions_summary": counts["gold"]["active_conditions_summary_rows"],
    }
    after = counts["after_load_delta"]
    return {
        "before_change_batch": before,
        "after_change_batch": {
            **before,
            "patients_bronze": after["patients_bronze"],
            "patients_silver": after["patients_silver"],
            "patients_scd2": after["patients_scd2_rows"],
            "patients_conditions": after["patients_conditions"],
            "active_conditions_summary": after["active_conditions_summary_rows"],
        },
    }


if __name__ == "__main__":
    json.dump(compute(), sys.stdout, indent=2)
    print()
