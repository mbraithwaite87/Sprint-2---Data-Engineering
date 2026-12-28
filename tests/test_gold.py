import pandas as pd
import pytest
import json

from sqlalchemy import create_engine, text

from src import gold


def test_delete_insert_rollback(tmp_path, monkeypatch):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'test_gold.db'}"
    )

    monkeypatch.setattr(gold, "gold_engine", lambda: engine)
    monkeypatch.setattr(
        gold, "qualify", lambda table: table.split(".")[-1]
    )

    # Establish existing valid data
    with engine.begin() as con:
        con.execute(text("""
            CREATE TABLE daily_rides (
                season INTEGER,
                month INTEGER,
                rides INTEGER CHECK (rides >= 0)
            )
        """))

        con.execute(text("""
            INSERT INTO daily_rides
            VALUES (2021, 4, 100)
        """))

    # Attempt to replace existing data with invalid data
    df_invalid = pd.DataFrame({
        "season": [2021],
        "month": [4],
        "rides": [-1]
    })

    with pytest.raises(pd.errors.DatabaseError, match="CHECK constraint failed"):
        gold._delete_insert(
            df_invalid,
            "gold.daily_rides",
            ["season", "month"]
        )

    # Verify that the original data survived
    with engine.connect() as con:
        rows = con.execute(text("""
            SELECT season, month, rides
            FROM daily_rides
        """)).fetchall()

    assert rows == [(2021, 4, 100)]
    
    
def test_delete_insert_idempotency(tmp_path, monkeypatch):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'test_idempotency.db'}"
    )

    monkeypatch.setattr(gold, "gold_engine", lambda: engine)
    monkeypatch.setattr(
        gold, "qualify", lambda table: table.split(".")[-1]
    )

    # Establish existing records across two months
    with engine.begin() as con:
        con.execute(text("""
            CREATE TABLE daily_rides (
                date TEXT PRIMARY KEY,
                season INTEGER,
                month INTEGER,
                rides INTEGER CHECK (rides >= 0)
            )
        """))

        con.execute(text("""
            INSERT INTO daily_rides VALUES
                ('2021-04-09', 2021, 4, 50),
                ('2021-05-01', 2021, 5, 300)
        """))

    df_new = pd.DataFrame({
        "date": ["2021-04-09", "2021-04-10"],
        "season": [2021, 2021],
        "month": [4, 4],
        "rides": [100, 200]
    })

    expected = [
        ("2021-04-09", 2021, 4, 100),
        ("2021-04-10", 2021, 4, 200),
        ("2021-05-01", 2021, 5, 300)
    ]

    # Execute the same monthly load twice
    for _ in range(2):
        assert gold._delete_insert(
            df_new,
            "gold.daily_rides",
            ["season", "month"]
        ) == 2

        with engine.connect() as con:
            rows = con.execute(text("""
                SELECT date, season, month, rides
                FROM daily_rides
                ORDER BY date
            """)).fetchall()

        assert rows == expected
        
def test_load_gold_marts_month_scope(tmp_path, monkeypatch):
    monkeypatch.setattr(gold.config, "SILVER", tmp_path)

    # Create partition paths for discovery
    for month in [4, 5]:
        path = (
            tmp_path / "rides" / "season=2021"
            / f"month={month:02d}" / "rides.parquet"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()

    # April contains one ride at 08:00.
    # May contains three rides at 09:00.
    monthly_rides = {}

    for month, hours in [(4, [8]), (5, [9, 9, 9])]:
        monthly_rides[month] = pd.DataFrame({
            "ride_id": [
                f"{month}-{i}" for i in range(len(hours))
            ],
            "start_ts": [
                pd.Timestamp(
                    f"2021-{month:02d}-09 {hour:02d}:00",
                    tz=gold.config.TZ
                )
                for hour in hours
            ],
            "season": 2021,
            "month": month,
            "duration_sec": 600.0,
            "is_member": 1.0,
            "schema_era": "era_b",
            "start_station_key": "code:1",
            "end_station_key": "code:2"
        })

    # Simulate the monthly Silver reader
    read_calls = []

    def fake_read(seasons=None, month=None):
        read_calls.append((seasons, month))
        return monthly_rides[month].copy()

    monkeypatch.setattr(gold, "read_silver_rides", fake_read)

    # Controlled weather records for both months
    df_weather = pd.DataFrame({
        "ts": [
            pd.Timestamp("2021-04-09 08:00", tz=gold.config.TZ),
            pd.Timestamp("2021-05-09 09:00", tz=gold.config.TZ)
        ],
        "temp_c": [10.0, 15.0],
        "precip_mm": [0.0, 0.0],
        "snow_cm": [0.0, 0.0],
        "wind_kmh": [5.0, 10.0]
    })

    monkeypatch.setattr(
        gold, "read_silver_weather", lambda: df_weather
    )

    # Capture simulated database writes
    writes = {}

    def fake_insert(df, table, key_cols):
        writes[table] = df.copy()
        return len(df)

    monkeypatch.setattr(gold, "_delete_insert", fake_insert)

    # Process April only
    gold.load_gold_marts(seasons=[2021], month=4)

    # Verify that rides were read one month at a time
    assert read_calls == [
        ([2021], 4),
        ([2021], 5)
    ]

    # Monthly marts must contain April only
    for mart in [
        "gold.daily_rides",
        "gold.station_day",
        "gold.weather_daily"
    ]:
        assert (writes[mart]["month"] == 4).all()

    # Hourly profile must include the entire season
    df_hourly = writes["gold.hourly_profile"]

    assert df_hourly["rides"].sum() == 4
    assert df_hourly["hour"].tolist() == [8, 9]
    assert df_hourly["share"].tolist() == [0.25, 0.75]
    
    
def test_replace_ops_snapshot(tmp_path, monkeypatch):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'test_ops.db'}"
    )

    monkeypatch.setattr(gold, "gold_engine", lambda: engine)

    monkeypatch.setattr(
        gold, "qualify", lambda table: table.split(".")[-1]
    )

    # Establish a controlled destination schema
    with engine.begin() as con:
        con.execute(text("""
            CREATE TABLE dq_results (
                stage TEXT,
                file TEXT,
                rows_out INTEGER CHECK (rows_out >= 0),
                cleaning_log TEXT,
                seasons TEXT,
                note TEXT
            )
        """))

    # Simulate MongoDB documents
    df_source = pd.DataFrame([{
        "stage": "silver",
        "file": "rides.csv",
        "rows_out": 100,
        "cleaning_log": {"rows_removed": 10},
        "seasons": [2021, 2023],
        "extra_field": "MongoDB only"
    }])

    columns = [
        "stage", "file", "rows_out",
        "cleaning_log", "seasons", "note"
    ]

    json_cols = ["cleaning_log", "seasons"]

    # Replace the same snapshot twice
    for _ in range(2):

        assert gold._replace_ops_snapshot(
            df_source,
            "ops.dq_results",
            columns,
            json_cols
        ) == 1

        with engine.connect() as con:
            rows = con.execute(text("""
                SELECT * FROM dq_results
            """)).fetchall()

        assert len(rows) == 1
        assert rows[0][0] == "silver"
        assert rows[0][1] == "rides.csv"
        assert rows[0][2] == 100
        assert json.loads(rows[0][3]) == {"rows_removed": 10}
        assert json.loads(rows[0][4]) == [2021, 2023]
        assert rows[0][5] is None

    # Attempt an invalid replacement
    df_invalid = df_source.copy()
    df_invalid["rows_out"] = -1

    with pytest.raises(
        pd.errors.DatabaseError,
        match="CHECK constraint failed"
    ):
        gold._replace_ops_snapshot(
            df_invalid,
            "ops.dq_results",
            columns,
            json_cols
        )

    # Confirm the previous snapshot survived
    with engine.connect() as con:
        rows_after_failure = con.execute(text("""
            SELECT * FROM dq_results
        """)).fetchall()

    assert rows_after_failure == rows
    

def test_load_gold_delegates_scope(monkeypatch):

    calls = []

    def fake_marts(seasons=None, month=None):
        calls.append(("marts", seasons, month))
        return {"gold.daily_rides": 22}

    def fake_ops():
        calls.append(("ops",))
        return {"ops.dq_results": 61}

    def fake_log(step, status, **counts):
        calls.append(("log", step, status, counts))

    monkeypatch.setattr(gold, "load_gold_marts", fake_marts)
    monkeypatch.setattr(gold, "load_gold_ops", fake_ops)
    monkeypatch.setattr(gold, "log_run", fake_log)

    result = gold.load_gold(
        seasons=[2021],
        month=4
    )

    expected = {
        "gold.daily_rides": 22,
        "ops.dq_results": 61
    }

    assert result == expected

    assert calls == [
        ("marts", [2021], 4),
        ("ops",),
        ("log", "gold.load", "ok", expected)
    ]