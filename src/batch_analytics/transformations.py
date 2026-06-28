"""Batch analytics transformations for dispatch optimization objectives."""

from datetime import datetime, timedelta
import hashlib

import pandas as pd

from src.utils.logging import logger


def _string_series_or_default(
    df: pd.DataFrame, column_name: str, default: str = ""
) -> pd.Series:
    """Return a string Series for a column, or a same-length default-filled Series."""
    if column_name in df.columns:
        return df[column_name].astype(str)
    return pd.Series([default] * len(df), index=df.index, dtype="string")


class DemandHeatmapAnalyzer:
    """Build hourly and zonal demand density signals for hotspot heatmaps."""

    @staticmethod
    def analyze(
        taxi_trips_df: pd.DataFrame,
        ride_requests_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """Analyze trip and request data to generate demand heatmap signals."""
        if taxi_trips_df.empty and ride_requests_df.empty:
            return pd.DataFrame()

        trips = taxi_trips_df.copy()
        requests = ride_requests_df.copy()

        if "pickup_datetime" in trips.columns:
            trips["event_time"] = pd.to_datetime(
                trips["pickup_datetime"], errors="coerce"
            )
        if "pickup_zone" in trips.columns:
            trips["zone_id"] = trips["pickup_zone"].astype(str)

        if "request_time" in requests.columns:
            requests["event_time"] = pd.to_datetime(
                requests["request_time"], errors="coerce"
            )
        if "request_zone" in requests.columns:
            requests["zone_id"] = requests["request_zone"].astype(str)

        trip_agg = (
            trips.dropna(subset=["zone_id", "event_time"])
            .assign(
                hour_of_day=lambda df: df["event_time"].dt.hour,
                day_of_week=lambda df: df["event_time"].dt.dayofweek,
            )
            .groupby(["zone_id", "hour_of_day", "day_of_week"], as_index=False)
            .agg(trip_count=("trip_id", "count"))
        )

        request_agg = (
            requests.dropna(subset=["zone_id", "event_time"])
            .assign(
                hour_of_day=lambda df: df["event_time"].dt.hour,
                day_of_week=lambda df: df["event_time"].dt.dayofweek,
            )
            .groupby(["zone_id", "hour_of_day", "day_of_week"], as_index=False)
            .agg(request_count=("request_id", "count"))
        )

        merged = trip_agg.merge(
            request_agg,
            on=["zone_id", "hour_of_day", "day_of_week"],
            how="outer",
        )

        if merged.empty:
            return pd.DataFrame()

        merged["trip_count"] = merged["trip_count"].fillna(0).astype(int)
        merged["request_count"] = merged["request_count"].fillna(0).astype(int)

        total_orders = merged["trip_count"] + merged["request_count"]
        max_orders = max(float(total_orders.max()), 1.0)
        merged["demand_index"] = (total_orders / max_orders).round(4)

        merged["supply_index"] = (
            merged["trip_count"] / (merged["request_count"] + 1)
        ).round(4)
        merged["gap_score"] = (merged["demand_index"] - merged["supply_index"]).round(4)
        merged["generated_at"] = datetime.utcnow()
        merged["hotspot_id"] = merged.apply(
            lambda row: f"{row['zone_id']}-{int(row['day_of_week'])}-{int(row['hour_of_day'])}",
            axis=1,
        )

        logger.info(
            "Generated demand heatmap hotspots",
            extra={"extra_fields": {"count": len(merged)}},
        )

        return merged[
            [
                "hotspot_id",
                "zone_id",
                "hour_of_day",
                "day_of_week",
                "demand_index",
                "supply_index",
                "gap_score",
                "generated_at",
            ]
        ]


class SupplyDemandImbalanceAnalyzer:
    """Produce zonal imbalance index outputs for real-time dashboarding."""

    @staticmethod
    def analyze(
        zone_hotspots_df: pd.DataFrame,
        vehicle_profiles_df: pd.DataFrame,
        ride_requests_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """Analyze supply-demand imbalance and generate forecasts for each zone."""
        if zone_hotspots_df.empty:
            return pd.DataFrame()

        now = datetime.utcnow()
        vehicle_status = _string_series_or_default(vehicle_profiles_df, "status")
        if not vehicle_profiles_df.empty:
            active_supply = vehicle_profiles_df.loc[
                vehicle_status.str.lower().isin(["available", "idle"]), :
            ].copy()
        else:
            active_supply = pd.DataFrame(columns=["current_zone", "vehicle_id"])

        supply = (
            active_supply.groupby("current_zone", as_index=False).agg(
                predicted_available_vehicles=("vehicle_id", "count"),
            )
            if not active_supply.empty
            else pd.DataFrame(columns=["zone_id", "predicted_available_vehicles"])
        )
        if not supply.empty and "current_zone" in supply.columns:
            supply["zone_id"] = supply["current_zone"]
            supply = supply.drop(columns=["current_zone"])

        requests = (
            ride_requests_df.groupby("request_zone", as_index=False)
            .agg(predicted_trips=("request_id", "count"))
            .rename(columns={"request_zone": "zone_id"})
            if not ride_requests_df.empty
            else pd.DataFrame(columns=["zone_id", "predicted_trips"])
        )

        hotspot_latest = zone_hotspots_df.sort_values("generated_at").drop_duplicates(
            "zone_id", keep="last"
        )
        base = hotspot_latest[["zone_id", "gap_score"]].copy()
        merged = base.merge(
            supply, on="zone_id", how="left", suffixes=("_hotspot", "_supply")
        )
        merged = merged.merge(
            requests, on="zone_id", how="left", suffixes=("", "_request")
        )

        merged["predicted_available_vehicles"] = (
            merged["predicted_available_vehicles"].fillna(0).astype(int)
        )
        merged["predicted_trips"] = merged["predicted_trips"].fillna(0).astype(int)
        merged["predicted_wait_minutes"] = (
            (merged["predicted_trips"] / (merged["predicted_available_vehicles"] + 1))
            * 6
        ).round(2)
        merged["confidence_score"] = (
            1 - merged["gap_score"].abs().clip(upper=1)
        ).round(4)
        merged["forecast_window_start"] = now
        merged["forecast_window_end"] = now + timedelta(hours=1)
        merged["forecast_model"] = "real_time_imbalance_index_v1"

        logger.info(
            "Generated supply-demand imbalance forecasts",
            extra={"extra_fields": {"count": len(merged)}},
        )

        return merged[
            [
                "zone_id",
                "forecast_window_start",
                "forecast_window_end",
                "predicted_trips",
                "predicted_wait_minutes",
                "predicted_available_vehicles",
                "forecast_model",
                "confidence_score",
            ]
        ]


class DriverEarningsOptimizer:
    """Rank driver shift assignments by earnings opportunity."""

    @staticmethod
    def rank_assignments(
        dispatch_forecasts_df: pd.DataFrame,
        driver_profiles_df: pd.DataFrame,
        vehicle_profiles_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """Rank driver shift assignments by earnings opportunity."""
        if (
            dispatch_forecasts_df.empty
            or driver_profiles_df.empty
            or vehicle_profiles_df.empty
        ):
            return pd.DataFrame()

        driver_status = _string_series_or_default(driver_profiles_df, "status")
        active_drivers = driver_profiles_df.loc[
            driver_status.str.lower().isin(["available", "idle"]), :
        ].copy()
        vehicle_status = _string_series_or_default(vehicle_profiles_df, "status")
        active_vehicles = vehicle_profiles_df.loc[
            vehicle_status.str.lower().isin(["available", "idle"]), :
        ].copy()

        if active_drivers.empty or active_vehicles.empty:
            return pd.DataFrame()

        active_drivers["zone_id"] = active_drivers["current_zone"].fillna(
            active_drivers.get("home_zone", "unknown")
        )
        active_vehicles["zone_id"] = active_vehicles["current_zone"].fillna("unknown")

        forecast = dispatch_forecasts_df.copy()
        forecast["earnings_potential"] = (
            forecast["predicted_trips"] * 18.0
            - forecast["predicted_wait_minutes"].fillna(0) * 0.8
        ).round(2)

        assignments = []

        for _, zone_forecast in forecast.sort_values(
            "earnings_potential", ascending=False
        ).iterrows():
            zone_id = zone_forecast["zone_id"]
            zone_drivers = active_drivers[active_drivers["zone_id"] == zone_id]
            zone_vehicles = active_vehicles[active_vehicles["zone_id"] == zone_id]
            if zone_drivers.empty or zone_vehicles.empty:
                continue

            pair_count = min(len(zone_drivers), len(zone_vehicles), 10)
            for idx in range(pair_count):
                driver_row = zone_drivers.iloc[idx]
                vehicle_row = zone_vehicles.iloc[idx]
                start_ts = str(zone_forecast.get("forecast_window_start", ""))
                end_ts = str(zone_forecast.get("forecast_window_end", ""))
                id_seed = f"{zone_id}|{driver_row['driver_id']}|{vehicle_row['vehicle_id']}|{start_ts}|{end_ts}"
                assignment_hash = hashlib.sha1(id_seed.encode("utf-8")).hexdigest()[:16]
                assignments.append(
                    {
                        "assignment_id": f"asg-{assignment_hash}",
                        "driver_id": driver_row["driver_id"],
                        "vehicle_id": vehicle_row["vehicle_id"],
                        "zone_id": zone_id,
                        "shift_start": zone_forecast["forecast_window_start"],
                        "shift_end": zone_forecast["forecast_window_end"],
                        "assignment_status": "recommended",
                        "expected_trip_count": int(
                            max(zone_forecast["predicted_trips"], 0)
                        ),
                        "expected_earnings": float(
                            max(zone_forecast["earnings_potential"], 0.0)
                        ),
                    }
                )

        result = pd.DataFrame(assignments)
        if result.empty:
            return result

        logger.info(
            "Generated driver earnings optimization rankings",
            extra={"extra_fields": {"count": len(result)}},
        )
        return result
