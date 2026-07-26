import os
import sys
import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
from telemetry_dag import extract, transform, load

def test_extract_creates_file(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    extract(ds="2026-07-25")
    assert os.path.exists(f"data/raw/date=2026-07-25/data.parquet")
    
def test_transform_creates_aggregated_file(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    extract(ds="2026-07-25")
    transform(ds="2026-07-25")
    assert os.path.exists(f"data/processed/date=2026-07-25/data.parquet")
    
def test_transform_output_has_correct_columns(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    extract(ds="2026-07-25")
    transform(ds="2026-07-25")
    df = pd.read_parquet(f"data/processed/date=2026-07-25/data.parquet")
    assert "battery_temp" in df.columns
    assert "vehicle_id" in df.index.names or "vehicle_id" in df.columns