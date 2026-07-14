"""Data cleaning pipeline for TLC trip records.

Renames columns, maps zone names, converts timestamps to UTC, and
applies data quality filters to produce a clean, normalised DataFrame
ready for event generation.
"""

import pandas as pd

from src.real_data._constants import (
    _COL_DROPOFF_DATETIME,
    _COL_DROPOFF_LOCATION_ID,
    _COL_DROPOFF_ZONE_NAME,
    _COL_FARE_AMOUNT,
    _COL_PASSENGER_COUNT,
    _COL_PICKUP_DATETIME,
    _COL_PICKUP_LOCATION_ID,
    _COL_PICKUP_ZONE_NAME,
    _COL_TIP_AMOUNT,
    _COL_TRIP_DISTANCE_MILES,
    _DEFAULT_PASSENGER_COUNT,
    _DEFAULT_TIP_AMOUNT,
    _EST_TZ,
    _GREEN_COLUMN_RENAME,
    _MAX_PASSENGER_COUNT,
    _MIN_PASSENGER_COUNT,
    _TAXI_YELLOW,
    _UNKNOWN_ZONE_TEMPLATE,
    _YELLOW_COLUMN_RENAME,
)


def _rename_tlc_columns(raw_df: pd.DataFrame, car_type: str) -> pd.DataFrame:
    """Select and rename only the TLC columns needed for event generation.

    Args:
        raw_df: Raw DataFrame from TLC Parquet with original column names.
        car_type: ``'yellow'`` or ``'green'``.

    Returns:
        DataFrame with normalized column names, containing only the
        columns present in the rename mapping.

    Raises:
        RuntimeError: If no expected TLC columns are found in the data.
    """
    col_rename = (
        _YELLOW_COLUMN_RENAME if car_type == _TAXI_YELLOW else _GREEN_COLUMN_RENAME
    )

    available = [c for c in col_rename if c in raw_df.columns]
    if not available:
        raise RuntimeError(
            f"No expected TLC columns found in Parquet. Expected columns like "
            f"{list(col_rename.keys())[:4]}..., but got: {list(raw_df.columns)[:10]}"
        )

    column_mapping: dict[str, str] = {k: col_rename[k] for k in available}
    return raw_df[available].rename(columns=column_mapping)


def _map_zone_names(
    df: pd.DataFrame,
    zone_map: dict[int, str],
) -> pd.DataFrame:
    """Map integer LocationIDs to human-readable zone names.

    Unmapped LocationIDs are filled with a labelled fallback
    (e.g., ``'Unknown-123'``).

    Args:
        df: DataFrame with ``PULocationID`` and ``DOLocationID`` columns.
        zone_map: Mapping from integer LocationID to zone name.

    Returns:
        DataFrame with ``pickup_zone_name`` and ``dropoff_zone_name``
        columns added.
    """
    df[_COL_PICKUP_ZONE_NAME] = df[_COL_PICKUP_LOCATION_ID].map(zone_map)
    df[_COL_DROPOFF_ZONE_NAME] = df[_COL_DROPOFF_LOCATION_ID].map(zone_map)

    # Vectorized fill of unmapped pickup zones
    mask_pu = df[_COL_PICKUP_ZONE_NAME].isna()
    if mask_pu.any():
        df.loc[mask_pu, _COL_PICKUP_ZONE_NAME] = _UNKNOWN_ZONE_TEMPLATE.format(
            location_id=df.loc[mask_pu, _COL_PICKUP_LOCATION_ID].astype(int)
        )

    # Vectorized fill of unmapped dropoff zones
    mask_do = df[_COL_DROPOFF_ZONE_NAME].isna()
    if mask_do.any():
        df.loc[mask_do, _COL_DROPOFF_ZONE_NAME] = _UNKNOWN_ZONE_TEMPLATE.format(
            location_id=df.loc[mask_do, _COL_DROPOFF_LOCATION_ID].astype(int)
        )

    # Drop rows that still have no zone (shouldn't happen after fallback)
    return df.dropna(subset=[_COL_PICKUP_ZONE_NAME, _COL_DROPOFF_ZONE_NAME])


def _convert_timestamps_to_utc(df: pd.DataFrame) -> pd.DataFrame:
    """Convert pickup and dropoff timestamps from America/New_York to UTC.

    Args:
        df: DataFrame with ``pickup_datetime`` and optionally
            ``dropoff_datetime`` columns in local time.

    Returns:
        DataFrame with timestamps converted to timezone-aware UTC.
        Rows with invalid pickup times are dropped.
    """
    for col in (_COL_PICKUP_DATETIME, _COL_DROPOFF_DATETIME):
        if col in df.columns:
            dt_series = pd.to_datetime(df[col], errors="coerce")
            dt_series = dt_series.dt.tz_localize(
                _EST_TZ, ambiguous="infer"
            ).dt.tz_convert("UTC")
            df[col] = dt_series

    return df.dropna(subset=[_COL_PICKUP_DATETIME])


def _apply_trip_quality_filters(df: pd.DataFrame) -> pd.DataFrame:
    """Apply data quality filters and fill default values.

    - Filters out rows with non-positive ``trip_distance_miles``
    - Filters out rows with non-positive ``fare_amount``
    - Defaults ``tip_amount`` to 0.0 if missing
    - Clips ``passenger_count`` to [1, 8] range
    - Defaults ``passenger_count`` to 1 if missing

    Args:
        df: DataFrame with normalized columns.

    Returns:
        Cleaned DataFrame with quality filters applied.
    """
    if _COL_TRIP_DISTANCE_MILES in df.columns:
        df = df.loc[df[_COL_TRIP_DISTANCE_MILES] > 0]

    if _COL_FARE_AMOUNT in df.columns:
        df = df.loc[df[_COL_FARE_AMOUNT] > 0]

    # Default tip to 0 if missing
    if _COL_TIP_AMOUNT not in df.columns:
        df[_COL_TIP_AMOUNT] = _DEFAULT_TIP_AMOUNT
    df[_COL_TIP_AMOUNT] = pd.to_numeric(df[_COL_TIP_AMOUNT], errors="coerce").fillna(
        _DEFAULT_TIP_AMOUNT
    )

    # Ensure passenger_count is valid
    if _COL_PASSENGER_COUNT not in df.columns:
        df[_COL_PASSENGER_COUNT] = _DEFAULT_PASSENGER_COUNT
    df[_COL_PASSENGER_COUNT] = (
        pd.to_numeric(df[_COL_PASSENGER_COUNT], errors="coerce")
        .fillna(_DEFAULT_PASSENGER_COUNT)
        .clip(lower=_MIN_PASSENGER_COUNT, upper=_MAX_PASSENGER_COUNT)
        .astype(int)
    )

    return df


def _clean_and_normalize(
    raw_df: pd.DataFrame,
    car_type: str,
    zone_map: dict[int, str],
) -> pd.DataFrame:
    """Clean, rename, timezone-convert, and zone-map a raw TLC DataFrame.

    Returns a DataFrame with the normalized column names expected by the
    event-building functions.
    """
    df = _rename_tlc_columns(raw_df, car_type)
    df = _map_zone_names(df, zone_map)
    df = _convert_timestamps_to_utc(df)
    df = _apply_trip_quality_filters(df)
    return df.reset_index(drop=True)
