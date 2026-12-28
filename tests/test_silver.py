from unittest.mock import MagicMock
import pandas as pd

from src import silver


def test_cross_chunk_duplicate_reconciliation(tmp_path, monkeypatch):
    # Arrange: Create four raw rides with one cross-chunk duplicate
    start_ms = pd.Timestamp(
        "2024-06-15T14:00:00Z"
    ).value // 1_000_000

    df_raw = pd.DataFrame([
        {
            "STARTSTATIONNAME": "Station A",
            "STARTSTATIONARRONDISSEMENT": "Montreal",
            "STARTSTATIONLATITUDE": 45.50,
            "STARTSTATIONLONGITUDE": -73.57,
            "ENDSTATIONNAME": "Station B",
            "ENDSTATIONARRONDISSEMENT": "Montreal",
            "ENDSTATIONLATITUDE": 45.52,
            "ENDSTATIONLONGITUDE": -73.59,
            "STARTTIMEMS": start_ms + offset,
            "ENDTIMEMS": start_ms + offset + 600_000,
        }
        for offset in [0, 600_000, 0, 1_200_000]
    ])

    csv_path = tmp_path / "test_rides.csv"
    df_raw.to_csv(csv_path, index=False)

    # Isolate the test environment
    monkeypatch.setattr(silver, "CHUNK", 2)
    monkeypatch.setattr(silver.config, "ROOT", tmp_path)
    monkeypatch.setattr(
        silver.config, "SILVER", tmp_path / "silver"
    )

    # Mock external database operations
    monkeypatch.setattr(
        silver,
        "register_file",
        MagicMock(return_value={
            "schema_era": "era_c",
            "sha256": "test_hash"
        })
    )
    monkeypatch.setattr(silver, "mark_processed", MagicMock())
    monkeypatch.setattr(silver, "bronze_db", MagicMock())
    monkeypatch.setattr(silver, "log_run", MagicMock())

    # Act: Process the raw CSV
    result = silver.process_rides_file(csv_path)

    # Assert: Validate record accounting
    assert result["rows_in"] == 4
    assert result["rows_out"] == 3
    assert result["cleaning_log"]["duplicates_in_file"] == 1
    assert result["cleaning_log"]["rows_out"] == 3
    
    # Verify the Parquet partition
    expected_path = (
        tmp_path / "silver" / "rides"
        / "season=2024" / "month=06"
        / "test_rides.parquet"
    )

    assert expected_path.is_file()

    assert result["partitions"] == [
        str(expected_path.relative_to(tmp_path))
    ]

    # Read the persisted data
    df_parquet = pd.read_parquet(expected_path)

    # Validate persisted data
    assert len(df_parquet) == result["rows_out"]
    assert df_parquet["ride_id"].is_unique

    assert df_parquet.columns.tolist() == list(
        silver.config.SILVER_COLUMNS
    )

    silver.RideSchema.validate(df_parquet)

    # Verify idempotency by processing the same file again
    result_second = silver.process_rides_file(csv_path)

    df_parquet_second = pd.read_parquet(expected_path)

    assert result_second["rows_out"] == result["rows_out"]
    assert result_second["partitions"] == result["partitions"]

    pd.testing.assert_frame_equal(
        df_parquet,
        df_parquet_second
    )

    assert len(list(
        (tmp_path / "silver").rglob("*.parquet")
    )) == 1
    
def test_missing_start_station_removal():
    # Arrange: Create a valid canonical Silver ride
    start_ts = pd.Timestamp(
        "2024-06-15 10:00:00",
        tz=silver.config.TZ
    )

    valid_ride = {
        "ride_id": "valid-ride",
        "season": 2024,
        "month": 6,
        "start_ts": start_ts,
        "end_ts": start_ts + pd.Timedelta(minutes=10),
        "duration_sec": 600.0,
        "start_station_key": "name:station a",
        "end_station_key": "name:station b",
        "start_lat": 45.50,
        "start_lon": -73.57,
        "end_lat": 45.52,
        "end_lon": -73.59,
        "is_member": 1.0,
        "source_file": "test_rides.csv",
        "schema_era": "era_c"
    }

    invalid_ride = {
        **valid_ride,
        "ride_id": "missing-start",
        "start_station_key": None,
        "start_lat": float("nan"),
        "start_lon": float("nan")
    }

    df_test = pd.DataFrame([valid_ride, invalid_ride])

    # Act
    df_cleaned, log = silver._clean(df_test)

    # Assert
    assert len(df_cleaned) == 1
    assert df_cleaned["ride_id"].tolist() == ["valid-ride"]
    assert log["missing_start_station"] == 1
    assert log["rows_in"] == 2
    assert log["rows_out"] == 1

    # Verify the remaining data passes the hard gate
    silver.RideSchema.validate(df_cleaned)
    
    
def test_read_silver_rides_month_scope(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from src import silver

    monkeypatch.setattr(silver.config, "SILVER", tmp_path)

    logs = []

    monkeypatch.setattr(
        silver,
        "bronze_db",
        lambda: {
            "dq_results": SimpleNamespace(
                insert_one=logs.append
            )
        }
    )

    # Establish controlled Silver partitions
    partitions = [
        (2021, 4, "file_a", ["ride_1", "ride_2"]),
        (2021, 4, "file_b", ["ride_2", "ride_3"]),
        (2021, 5, "file_c", ["ride_4"]),
        (2023, 4, "file_d", ["ride_5"])
    ]

    for season, month, filename, ride_ids in partitions:
        path = (
            tmp_path / "rides"
            / f"season={season}"
            / f"month={month:02d}"
            / f"{filename}.parquet"
        )

        path.parent.mkdir(parents=True, exist_ok=True)

        pd.DataFrame({
            "ride_id": ride_ids
        }).to_parquet(path, index=False)

    # Verify monthly filtering and cross-file deduplication
    df_month = silver.read_silver_rides(
        seasons=[2021],
        month=4
    )

    assert len(df_month) == 3

    assert set(df_month["ride_id"]) == {
        "ride_1", "ride_2", "ride_3"
    }

    assert df_month["ride_id"].is_unique
    assert logs[-1]["cross_file_duplicates_dropped"] == 1

    # Verify backward compatibility
    df_season = silver.read_silver_rides(seasons=[2021])

    assert len(df_season) == 4