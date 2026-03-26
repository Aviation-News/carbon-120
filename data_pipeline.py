"""
DATA PIPELINE — Aviation Carbon Scorecard
==========================================
Handles:
1. Scanning data_drops/ folders for monthly files
2. Auto-detecting new drops (estuire monthly CSVs, fleet snapshots)
3. Merging last 3 months of estuire data with latest fleet + engine profile
4. Producing a single processed/merged_data.parquet for the dashboard

USAGE:
  python data_pipeline.py                    # Process everything
  python data_pipeline.py --months 3         # Override rolling window (default: 3)
  python data_pipeline.py --watch            # Watch for new files and auto-process

Drop new files into:
  data_drops/estuire/estuire_YYYY-MM.csv     (monthly emissions)
  data_drops/fleet/fleet_YYYY-MM.csv         (fleet snapshot)
  data_drops/engine_profile/engine_profile_latest.csv  (reference, rarely changes)
"""

import pandas as pd
import numpy as np
import os
import glob
import json
import argparse
import hashlib
import time
from pathlib import Path
from datetime import datetime

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DROPS = BASE_DIR / "data_drops"
PROCESSED = BASE_DIR / "processed"
MANIFEST_FILE = PROCESSED / "manifest.json"


def load_manifest():
    """Track which files have been processed to avoid re-processing."""
    if MANIFEST_FILE.exists():
        with open(MANIFEST_FILE) as f:
            return json.load(f)
    return {"files_processed": {}, "last_run": None, "months_included": []}


def save_manifest(manifest):
    PROCESSED.mkdir(exist_ok=True)
    with open(MANIFEST_FILE, "w") as f:
        json.dump(manifest, f, indent=2, default=str)


def file_hash(filepath):
    """Quick hash to detect if a file has changed."""
    h = hashlib.md5()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()


def discover_estuire_files():
    """Find all monthly estuire CSVs and extract their YYYY-MM."""
    files = sorted(glob.glob(str(DATA_DROPS / "estuire" / "estuire_*.csv")))
    result = []
    for f in files:
        # Extract YYYY-MM from filename like estuire_2025-08.csv
        basename = os.path.basename(f)
        month = basename.replace("estuire_", "").replace(".csv", "")
        result.append({"path": f, "month": month})
    return result


def discover_fleet_files():
    """Find all fleet snapshots, return the latest one."""
    files = sorted(glob.glob(str(DATA_DROPS / "fleet" / "fleet_*.csv")))
    if not files:
        return None
    # Latest by filename (YYYY-MM sort)
    return files[-1]


def load_estuire_rolling(n_months=3):
    """Load only the last N months of estuire data."""
    all_files = discover_estuire_files()
    if not all_files:
        raise FileNotFoundError("No estuire files found in data_drops/estuire/")

    # Sort by month and take last N
    all_files.sort(key=lambda x: x["month"])
    selected = all_files[-n_months:]
    months_included = [f["month"] for f in selected]

    print(f"  Estuire: loading {len(selected)} months: {months_included}")
    print(f"  (Skipping older: {[f['month'] for f in all_files[:-n_months]]})")

    dfs = []
    for f in selected:
        df = pd.read_csv(f["path"], low_memory=False)
        dfs.append(df)
        print(f"    {f['month']}: {len(df):,} rows")

    combined = pd.concat(dfs, ignore_index=True)

    # Filter to active aircraft only (non-zero flight hours)
    active = combined[combined["flight_hours"] > 0].copy()
    print(f"  Total: {len(combined):,} rows -> Active (flight_hours > 0): {len(active):,} rows")
    return active, months_included


def load_fleet():
    """Load the latest fleet snapshot."""
    fleet_file = discover_fleet_files()
    if not fleet_file:
        raise FileNotFoundError("No fleet files found in data_drops/fleet/")

    print(f"  Fleet: loading {os.path.basename(fleet_file)}")
    fleet = pd.read_csv(fleet_file, encoding="latin-1", low_memory=False)

    # Clean the column-shift issue
    valid_owner = fleet["OWNER_TYPE"].isin(["OWNED", "LEASED"]) | fleet["OWNER_TYPE"].isna()
    dirty_count = (~valid_owner).sum()
    if dirty_count > 0:
        print(f"  ⚠ Cleaned {dirty_count} rows with column-shift issue in OWNER_TYPE/MARKET_GROUP")
        fleet.loc[~valid_owner, "OWNER_TYPE"] = np.nan
        fleet.loc[~fleet["AIRCRAFT_MARKET_GROUP"].isin(
            ["NARROW-BODY", "WIDE-BODY", "TURBOPROP", "REGIONAL-JETS"]
        ) & fleet["AIRCRAFT_MARKET_GROUP"].notna(), "AIRCRAFT_MARKET_GROUP"] = np.nan

    # Cast MSN to string for joining
    fleet["MANUFACTURER_SERIAL_NUMBER"] = fleet["MANUFACTURER_SERIAL_NUMBER"].astype(str)

    # Deduplicate: same MSN can appear multiple times (re-registrations)
    # Keep the row with highest LTM flight hours (most recently active)
    before = len(fleet)
    fleet = fleet.sort_values("FLIGHT_HOURS (LTM)", ascending=False).drop_duplicates(
        subset="MANUFACTURER_SERIAL_NUMBER", keep="first"
    )
    print(f"  Fleet: {before:,} rows -> {len(fleet):,} unique MSNs (dropped {before - len(fleet):,} duplicate registrations)")
    return fleet


def load_engine_profile():
    """Load the engine profile reference table."""
    path = DATA_DROPS / "engine_profile" / "engine_profile_latest.csv"
    if not path.exists():
        print("  Engine Profile: NOT FOUND (skipping)")
        return None
    engine = pd.read_csv(path, encoding="latin-1")
    print(f"  Engine Profile: {len(engine)} entries loaded")
    return engine


def merge_datasets(estuire, fleet, engine_profile, months_included):
    """
    Merge all datasets into a single analysis-ready table.

    Strategy:
    1. Aggregate estuire to per-aircraft level (sum CO2, hours, cycles over the rolling window)
    2. Join with fleet on MSN for aircraft specs
    3. Join with engine profile on ICAO model for engine details
    4. Compute carbon scores
    """
    print("\n--- MERGING ---")

    # Step 1: Aggregate estuire per aircraft (across the rolling months)
    estuire["aircraft_serial_number"] = estuire["aircraft_serial_number"].astype(str)

    agg = estuire.groupby("aircraft_serial_number").agg(
        aircraft_icao_code=("aircraft_icao_code", "first"),
        engine_model=("engine_model", "first"),
        operator_name=("operator_name", "first"),
        operator_group=("operator_group", "first"),
        aircraft_role=("aircraft_role", "first"),
        total_flight_hours=("flight_hours", "sum"),
        total_flight_cycles=("flight_cycles", "sum"),
        total_co2_kg=("wtw_co2_kgco2e", "sum"),
        total_saf_reduction_kg=("saf_mandate_lifecycle_reduction_kgco2e", "sum"),
        avg_passenger_load_factor=("passenger_load_factor", "mean"),
        avg_co2_per_rpk=("wtw_co2_per_rpk_gco2e", "mean"),
        avg_co2_per_ask=("wtw_co2_per_ask_gco2e", "mean"),
        avg_co2_per_rtk=("wtw_co2_per_rtk_gco2e", "mean"),
        months_active=("year_month", "nunique"),
    ).reset_index()

    # CO2 per flight hour (our core efficiency metric)
    agg["co2_per_flight_hour"] = np.where(
        agg["total_flight_hours"] > 0,
        agg["total_co2_kg"] / agg["total_flight_hours"],
        np.nan
    )

    # CO2 per cycle
    agg["co2_per_cycle"] = np.where(
        agg["total_flight_cycles"] > 0,
        agg["total_co2_kg"] / agg["total_flight_cycles"],
        np.nan
    )

    print(f"  Aggregated estuire: {len(agg):,} unique aircraft")

    # Step 2: Join with fleet
    merged = agg.merge(
        fleet,
        left_on="aircraft_serial_number",
        right_on="MANUFACTURER_SERIAL_NUMBER",
        how="left",
        suffixes=("_estuire", "_fleet")
    )
    matched_fleet = merged["AIRCRAFT_ID"].notna().sum()
    print(f"  Fleet join: {matched_fleet:,} matched ({matched_fleet/len(agg)*100:.1f}%)")

    # Step 3: Join with engine profile
    # Engine profile has multiple rows per AIRCRAFT_MODEL (multiple engine options)
    # We deduplicate by taking the first engine per model (most common pairing)
    if engine_profile is not None:
        engine_dedup = engine_profile.drop_duplicates(subset=["AIRCRAFT_MODEL"], keep="first")
        ep_cols = ["AIRCRAFT_MODEL", "AIRCRAFT_TYPE", "ENGINE_MANUFACTURER", "ENGINE_FAMILY",
                   "Sub variants", "Thrust (lb f) as per TCDS", "Sole supplier?", "Competing engine type",
                   "Engine certification date"]
        ep_cols = [c for c in ep_cols if c in engine_dedup.columns]
        merged = merged.merge(
            engine_dedup[ep_cols],
            left_on="aircraft_icao_code",
            right_on="AIRCRAFT_MODEL",
            how="left",
            suffixes=("", "_engine_profile")
        )
        ef_col = "ENGINE_FAMILY_engine_profile" if "ENGINE_FAMILY_engine_profile" in merged.columns else "ENGINE_FAMILY"
        matched_engine = merged[ef_col].notna().sum()
        print(f"  Engine profile join: {matched_engine:,} matched (deduplicated to 1 engine per model)")

    # Step 4: Compute carbon scores
    # Score = percentile rank within same aircraft type (lower CO2/FH = better)
    merged["carbon_score_raw"] = merged.groupby("aircraft_icao_code")["co2_per_flight_hour"].rank(pct=True)

    # Convert to A-F grade
    def score_to_grade(pct):
        if pd.isna(pct):
            return "N/A"
        if pct <= 0.15:
            return "A+"
        elif pct <= 0.30:
            return "A"
        elif pct <= 0.45:
            return "B+"
        elif pct <= 0.60:
            return "B"
        elif pct <= 0.75:
            return "C+"
        elif pct <= 0.85:
            return "C"
        else:
            return "D"

    merged["carbon_grade"] = merged["carbon_score_raw"].apply(score_to_grade)

    # Add metadata
    merged["_months_window"] = ",".join(months_included)
    merged["_processed_at"] = datetime.now().isoformat()

    print(f"\n  FINAL: {len(merged):,} rows, {len(merged.columns)} columns")
    print(f"  Grade distribution:\n{merged['carbon_grade'].value_counts().to_dict()}")

    return merged


def run_pipeline(n_months=3):
    """Main pipeline execution."""
    print("=" * 60)
    print("AVIATION CARBON SCORECARD — DATA PIPELINE")
    print(f"Rolling window: {n_months} months")
    print("=" * 60)

    print("\n--- LOADING DATA ---")
    estuire, months_included = load_estuire_rolling(n_months)
    fleet = load_fleet()
    engine_profile = load_engine_profile()

    merged = merge_datasets(estuire, fleet, engine_profile, months_included)

    # Save processed data
    PROCESSED.mkdir(exist_ok=True)
    out_path = PROCESSED / "merged_data.csv"
    merged.to_csv(out_path, index=False)
    print(f"\n  Saved: {out_path} ({os.path.getsize(out_path)/1024/1024:.1f} MB)")

    # Also save a summary JSON for quick dashboard loading
    summary = {
        "months_included": months_included,
        "total_aircraft": len(merged),
        "active_aircraft": int((merged["total_flight_hours"] > 0).sum()),
        "total_co2_tonnes": round(merged["total_co2_kg"].sum() / 1000, 1),
        "unique_operators": int(merged["operator_name"].nunique()),
        "unique_aircraft_types": int(merged["aircraft_icao_code"].nunique()),
        "grade_distribution": merged["carbon_grade"].value_counts().to_dict(),
        "processed_at": datetime.now().isoformat(),
        "fleet_file": os.path.basename(discover_fleet_files()) if discover_fleet_files() else None,
        "top_types_by_count": merged["aircraft_icao_code"].value_counts().head(15).to_dict(),
    }
    summary_path = PROCESSED / "summary.json"
    with open(summary_path, "w") as f:
        json.dump(summary, f, indent=2, default=str)
    print(f"  Saved: {summary_path}")

    # Update manifest
    manifest = load_manifest()
    manifest["last_run"] = datetime.now().isoformat()
    manifest["months_included"] = months_included
    for ef in discover_estuire_files():
        manifest["files_processed"][ef["path"]] = file_hash(ef["path"])
    fleet_f = discover_fleet_files()
    if fleet_f:
        manifest["files_processed"][fleet_f] = file_hash(fleet_f)
    save_manifest(manifest)

    print("\n✓ Pipeline complete!")
    return merged


def watch_mode(n_months=3, interval=5):
    """Watch for new/changed files and auto-reprocess."""
    print(f"Watching data_drops/ for changes (checking every {interval}s)...")
    manifest = load_manifest()
    last_hashes = manifest.get("files_processed", {})

    while True:
        current_hashes = {}
        for ef in discover_estuire_files():
            current_hashes[ef["path"]] = file_hash(ef["path"])
        fleet_f = discover_fleet_files()
        if fleet_f:
            current_hashes[fleet_f] = file_hash(fleet_f)

        if current_hashes != last_hashes:
            # Find what changed
            new_files = set(current_hashes.keys()) - set(last_hashes.keys())
            changed_files = {k for k in current_hashes if k in last_hashes and current_hashes[k] != last_hashes[k]}

            if new_files:
                print(f"\n🆕 New files detected: {[os.path.basename(f) for f in new_files]}")
            if changed_files:
                print(f"\n🔄 Changed files detected: {[os.path.basename(f) for f in changed_files]}")

            run_pipeline(n_months)
            last_hashes = current_hashes

        time.sleep(interval)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Aviation Carbon Scorecard Data Pipeline")
    parser.add_argument("--months", type=int, default=3, help="Rolling window in months (default: 3)")
    parser.add_argument("--watch", action="store_true", help="Watch mode: auto-reprocess on new files")
    args = parser.parse_args()

    if args.watch:
        run_pipeline(args.months)  # Initial run
        watch_mode(args.months)
    else:
        run_pipeline(args.months)
