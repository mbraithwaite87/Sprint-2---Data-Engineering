"""
gold.py — silver → gold marts in PostgreSQL (Neon) or SQLite fallback.

Marts (one row per …):
  gold.daily_rides      date            rides, median/mean duration, member share (NULL when the era has no flag),
                                        weather of the day (mean temp, total precip), weekday flag
  gold.hourly_profile   season × hour   share of rides starting at that hour
  gold.station_day      station × date  departures, arrivals (keyed by code: or name: key)
  gold.weather_daily    date            mean/min/max temp, precipitation, rainy-day flag
  ops.schema_registry   file            era, columns, rows in/out (from the manifest)
  ops.dq_results        run × file      cleaning log + warnings
  ops.pipeline_runs     step            status log

Loading is idempotent: every load deletes the partition (season/month) it is about to write.
"""
from __future__ import annotations

import json

import pandas as pd
from sqlalchemy import inspect, text

from . import config
from .silver import read_silver_rides, read_silver_weather
from .storage import gold_engine, qualify, bronze_db
from . import storage
from .bronze import log_run


def _delete_insert(df, table, key_cols):
    if df.empty:
        return 0

    eng = gold_engine()
    t = qualify(table)

    schema, table_name = (
        t.split(".", 1) if "." in t else (None, t)
    )

    with eng.begin() as con:
        # Preserve support for creating missing local SQLite tables
        if schema is not None or inspect(con).has_table(table_name):
            keys = df[key_cols].drop_duplicates()

            for _, row in keys.iterrows():
                cond = " AND ".join(
                    f"{c} = :{c}" for c in key_cols
                )

                params = {
                    c: row[c].item()
                    if hasattr(row[c], "item")
                    else row[c]
                    for c in key_cols
                }

                con.execute(
                    text(f"DELETE FROM {t} WHERE {cond}"),
                    params
                )

        df.to_sql(
            table_name,
            con,
            schema=schema,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=5000
        )

    return len(df)


def _replace_ops_snapshot(
    df: pd.DataFrame,
    table: str,
    columns: list[str],
    json_cols: list[str]
) -> int:

    # Preserve existing records if the source snapshot is empty
    if df.empty:
        return 0

    # Match the destination relational schema
    projected = df.reindex(columns=columns).copy()

    # Serialize nested MongoDB structures
    for col in json_cols:
        projected[col] = projected[col].map(
            lambda value: json.dumps(
                value,
                default=str,
                sort_keys=True
            )
            if isinstance(value, (dict, list, tuple))
            else value
        )

    eng = gold_engine()
    t = qualify(table)

    schema, table_name = (
        t.split(".", 1) if "." in t else (None, t)
    )

    # Replace the snapshot atomically
    with eng.begin() as con:

        if schema is not None or inspect(con).has_table(table_name):
            con.execute(text(f"DELETE FROM {t}"))

        projected.to_sql(
            table_name,
            con,
            schema=schema,
            if_exists="append",
            index=False,
            method="multi",
            chunksize=1000
        )

    return len(projected)


def build_daily_rides(rides: pd.DataFrame, weather: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["date"] = r["start_ts"].dt.tz_convert(config.TZ).dt.date
    g = r.groupby("date").agg(rides=("ride_id", "count"), mean_duration_min=("duration_sec", lambda s: s.mean() / 60),
                              median_duration_min=("duration_sec", lambda s: s.median() / 60),
                              member_share=("is_member", "mean"), schema_era=("schema_era", "first")).reset_index()
    g["date"] = pd.to_datetime(g["date"]); g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    g["is_weekend"] = g["date"].dt.day_of_week >= 5
    if not weather.empty:
        w = weather.copy(); w["date"] = w["ts"].dt.tz_convert(config.TZ).dt.normalize().dt.tz_localize(None)
        wd = w.groupby("date").agg(temp_mean_c=("temp_c", "mean"), temp_max_c=("temp_c", "max"), precip_mm=("precip_mm", "sum")).reset_index()
        g = g.merge(wd, on="date", how="left")
    else:
        g["temp_mean_c"] = g["temp_max_c"] = g["precip_mm"] = None
    return g[["date", "season", "month", "is_weekend", "rides", "mean_duration_min", "median_duration_min", "member_share", "temp_mean_c", "temp_max_c", "precip_mm", "schema_era"]]


def build_hourly_profile(rides: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["hour"] = r["start_ts"].dt.tz_convert(config.TZ).dt.hour; r["season"] = r["season"].astype(int)
    g = r.groupby(["season", "hour"]).size().rename("rides").reset_index()
    g["share"] = g["rides"] / g.groupby("season")["rides"].transform("sum")
    return g


def build_station_day(rides: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["date"] = pd.to_datetime(r["start_ts"].dt.tz_convert(config.TZ).dt.date)
    dep = r.groupby(["date", "start_station_key"]).size().rename("departures").reset_index().rename(columns={"start_station_key": "station_key"})
    arr = r.dropna(subset=["end_station_key"]).groupby(["date", "end_station_key"]).size().rename("arrivals").reset_index().rename(columns={"end_station_key": "station_key"})
    g = dep.merge(arr, on=["date", "station_key"], how="outer").fillna({"departures": 0, "arrivals": 0})
    g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    return g[["date", "season", "month", "station_key", "departures", "arrivals"]]


def build_weather_daily(weather: pd.DataFrame) -> pd.DataFrame:
    if weather.empty:
        return pd.DataFrame()
    w = weather.copy(); w["date"] = w["ts"].dt.tz_convert(config.TZ).dt.normalize().dt.tz_localize(None)
    g = w.groupby("date").agg(temp_mean_c=("temp_c", "mean"), temp_min_c=("temp_c", "min"), temp_max_c=("temp_c", "max"),
                              precip_mm=("precip_mm", "sum"), snow_cm=("snow_cm", "sum"), wind_max_kmh=("wind_kmh", "max"),
                              hours_observed=("temp_c", "count")).reset_index()
    g["rainy_day"] = g["precip_mm"] >= 1.0; g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    return g


def load_gold_marts(
    seasons: list[int] | None = None,
    month: int | None = None
) -> dict:

    if month is not None and not 1 <= month <= 12:
        raise ValueError("month must be between 1 and 12")

    # Discover available Silver partitions
    available = {}

    for path in (config.SILVER / "rides").glob(
        "season=*/month=*/*.parquet"
    ):
        season = int(path.parent.parent.name.split("=")[1])
        partition_month = int(path.parent.name.split("=")[1])

        available.setdefault(season, set()).add(partition_month)

    selected_seasons = sorted(set(seasons or available))

    # Validate the requested scope before writing
    for season in selected_seasons:
        if season not in available:
            raise RuntimeError(f"No Silver partitions for {season}")

        if month is not None and month not in available[season]:
            raise RuntimeError(
                f"No Silver partition for {season}-{month:02d}"
            )

    if not selected_seasons:
        raise RuntimeError("No Silver rides to load")

    weather = read_silver_weather()

    counts = {
        "gold.daily_rides": 0,
        "gold.hourly_profile": 0,
        "gold.station_day": 0,
        "gold.weather_daily": 0
    }

    for season in selected_seasons:
        monthly_hourly = []

        for partition_month in sorted(available[season]):

            # Read one monthly partition at a time
            rides = read_silver_rides(
                seasons=[season],
                month=partition_month
            )

            if rides.empty:
                raise RuntimeError(
                    f"Empty Silver partition: "
                    f"{season}-{partition_month:02d}"
                )

            # Validate the partition's actual timestamp scope
            local_ts = rides["start_ts"].dt.tz_convert(config.TZ)

            if not (
                (local_ts.dt.year == season)
                & (local_ts.dt.month == partition_month)
            ).all():
                raise ValueError("Silver partition scope mismatch")

            # Collect hourly counts for the entire available season
            hp = build_hourly_profile(rides)

            monthly_hourly.append(
                hp[["season", "hour", "rides"]]
            )

            # Replace only the requested monthly marts
            if month is None or month == partition_month:

                if weather.empty:
                    weather_month = weather
                else:
                    weather_ts = weather["ts"].dt.tz_convert(
                        config.TZ
                    )

                    weather_month = weather.loc[
                        (weather_ts.dt.year == season)
                        & (weather_ts.dt.month == partition_month)
                    ]

                daily = build_daily_rides(rides, weather_month)

                counts["gold.daily_rides"] += _delete_insert(
                    daily,
                    "gold.daily_rides",
                    ["season", "month"]
                )

                station = build_station_day(rides)

                counts["gold.station_day"] += _delete_insert(
                    station,
                    "gold.station_day",
                    ["season", "month"]
                )

                wd = build_weather_daily(weather_month)

                counts["gold.weather_daily"] += _delete_insert(
                    wd,
                    "gold.weather_daily",
                    ["season", "month"]
                )

            # Release references to the monthly ride data
            del rides, local_ts

        # Combine hourly counts across the season
        hourly = (
            pd.concat(monthly_hourly, ignore_index=True)
            .groupby(["season", "hour"], as_index=False)["rides"]
            .sum()
        )

        # Calculate correctly weighted seasonal shares
        hourly["share"] = (
            hourly["rides"] / hourly["rides"].sum()
        )

        counts["gold.hourly_profile"] += _delete_insert(
            hourly,
            "gold.hourly_profile",
            ["season"]
        )

    return counts


def load_gold_ops() -> dict:

    db = bronze_db()

    manifest_columns = [
        "file_name",
        "path",
        "kind",
        "sha256",
        "size_bytes",
        "columns",
        "schema_era",
        "registered_at",
        "processed",
        "rows_in",
        "rows_out",
        "processed_at"
    ]

    dq_columns = [
        "stage",
        "file",
        "schema_era",
        "rows_in",
        "rows_out",
        "cleaning_log",
        "warnings",
        "partitions",
        "year",
        "month",
        "partition",
        "seasons",
        "cross_file_duplicates_dropped",
        "note"
    ]

    df_manifest = pd.DataFrame(
        list(db["file_manifest"].find({}))
    )

    df_dq = pd.DataFrame(
        list(db["dq_results"].find({}))
    )

    return {
        "ops.schema_registry": _replace_ops_snapshot(
            df_manifest,
            "ops.schema_registry",
            manifest_columns,
            ["columns"]
        ),
        "ops.dq_results": _replace_ops_snapshot(
            df_dq,
            "ops.dq_results",
            dq_columns,
            ["cleaning_log", "warnings", "partitions", "seasons"]
        )
    }


def load_gold(
    seasons: list[int] | None = None,
    month: int | None = None
) -> dict:

    counts = load_gold_marts(
        seasons=seasons,
        month=month
    )

    counts.update(load_gold_ops())

    log_run("gold.load", "ok", **counts)

    return counts
