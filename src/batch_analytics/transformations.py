"""Batch analytics transformations using pandas.

Complex business logic for energy sustainability analysis:
1. Energy Audit - Efficiency scoring and recommendations
2. Sustainability Score - Composite sustainability metrics
3. Anomaly Detection - Consumption outlier detection
"""

from datetime import datetime
import pandas as pd
import numpy as np

from src.utils.logging import logger


class EnergyAuditAnalyzer:
    """Analyze building energy efficiency and generate audit reports.

    Calculates:
    - Consumption baseline (median historical usage)
    - Efficiency ratio (actual vs baseline)
    - Efficiency score (0-100)
    - Recommendations based on performance
    """

    # Synthetic but realistic energy consumption ranges (kWh/sqft/year)
    BENCHMARK_BY_TYPE = {
        "office": {"low": 8.5, "median": 12.5, "high": 16.5},
        "residential": {"low": 6.0, "median": 9.5, "high": 13.5},
        "retail": {"low": 10.0, "median": 15.0, "high": 22.0},
        "industrial": {"low": 5.0, "median": 12.0, "high": 20.0},
    }

    @staticmethod
    def analyze(
        buildings_df: pd.DataFrame,
        meter_readings_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """Perform energy audit analysis on building consumption data.

        Args:
            buildings_df: Buildings with building_id, building_type, name
            meter_readings_df: Meter readings with building_id, consumption_kwh, reading_date

        Returns:
            DataFrame with audit results: building_id, efficiency_score, status, recommendations
        """
        logger.info(
            "Starting energy audit analysis",
            extra={
                "extra_fields": {
                    "building_count": len(buildings_df),
                    "reading_count": len(meter_readings_df),
                }
            },
        )

        # Merge buildings with readings
        audit_data = buildings_df[["building_id", "building_type", "name"]].copy()
        readings_agg = (
            meter_readings_df.groupby("building_id")
            .agg(
                {
                    "consumption_kwh": ["mean", "median", "std", "min", "max"],
                    "reading_date": "count",
                }
            )
            .reset_index()
        )
        readings_agg.columns = [
            "building_id",
            "avg_consumption",
            "median_consumption",
            "std_consumption",
            "min_consumption",
            "max_consumption",
            "reading_count",
        ]

        audit_data = audit_data.merge(readings_agg, on="building_id", how="left")

        # Calculate efficiency score
        audit_data["efficiency_score"] = audit_data.apply(
            lambda row: EnergyAuditAnalyzer._calculate_efficiency_score(
                row["building_type"],
                row["avg_consumption"],
            ),
            axis=1,
        )

        # Determine status
        audit_data["audit_status"] = audit_data["efficiency_score"].apply(
            lambda score: (
                "Excellent"
                if score >= 80
                else "Good"
                if score >= 60
                else "Fair"
                if score >= 40
                else "Poor"
            )
        )

        # Generate recommendations
        audit_data["recommendations"] = audit_data.apply(
            lambda row: EnergyAuditAnalyzer._generate_recommendations(
                row["efficiency_score"],
                row["std_consumption"],
            ),
            axis=1,
        )

        # Add audit timestamp
        audit_data["audit_date"] = datetime.utcnow()

        return audit_data[
            [
                "building_id",
                "name",
                "building_type",
                "avg_consumption",
                "median_consumption",
                "efficiency_score",
                "audit_status",
                "recommendations",
                "reading_count",
                "audit_date",
            ]
        ].drop_duplicates(subset=["building_id"])

    @staticmethod
    def _calculate_efficiency_score(
        building_type: str,
        avg_consumption: float,
    ) -> int:
        """Calculate efficiency score (0-100).

        Score is 100 if at low benchmark, 0 if at high benchmark.
        """
        if pd.isna(avg_consumption) or pd.isna(building_type):
            return 50  # Default for missing data

        benchmark = EnergyAuditAnalyzer.BENCHMARK_BY_TYPE.get(
            building_type.lower(),
            {"low": 8.0, "median": 12.0, "high": 18.0},
        )

        low, high = benchmark["low"], benchmark["high"]

        if avg_consumption <= low:
            return 100
        elif avg_consumption >= high:
            return 0
        else:
            # Linear interpolation between 100 and 0
            ratio = (avg_consumption - low) / (high - low)
            return max(0, min(100, int(100 * (1 - ratio))))

    @staticmethod
    def _generate_recommendations(
        efficiency_score: int,
        std_consumption: float,
    ) -> str:
        """Generate efficiency improvement recommendations."""
        recommendations = []

        if efficiency_score < 40:
            recommendations.append(
                "Critical: Conduct detailed energy audit; Consider HVAC system upgrade"
            )
            recommendations.append("Review building envelope insulation")
        elif efficiency_score < 60:
            recommendations.append("Important: Implement energy efficiency measures")
            recommendations.append("Consider lighting system modernization")
        else:
            recommendations.append("Maintain current performance level")

        if pd.notna(std_consumption) and std_consumption > 30:
            recommendations.append(
                "High variability detected; Review occupancy patterns and usage schedules"
            )

        return "; ".join(recommendations)


class SustainabilityScoreCalculator:
    """Calculate composite sustainability index for buildings.

    Combines multiple factors:
    - Energy efficiency (40% weight)
    - Estimated renewable energy usage (20% weight)
    - Water efficiency (20% weight)
    - Waste management (20% weight)
    """

    @staticmethod
    def calculate(
        buildings_df: pd.DataFrame, meter_readings_df: pd.DataFrame
    ) -> pd.DataFrame:
        """Calculate sustainability scores for all buildings.

        Args:
            buildings_df: Buildings data
            meter_readings_df: Meter readings for consumption analysis

        Returns:
            DataFrame with building_id, sustainability_score, components
        """
        logger.info(
            f"Calculating sustainability scores for {len(buildings_df)} buildings"
        )

        sustainability = buildings_df[["building_id", "name"]].copy()

        # Energy component (40% weight)
        readings_agg = meter_readings_df.groupby("building_id")[
            "consumption_kwh"
        ].mean()
        sustainability = sustainability.merge(
            readings_agg.rename("avg_consumption"),
            left_on="building_id",
            right_index=True,
            how="left",
        )

        # Normalize energy score (0-100)
        consumption_percentile = sustainability["avg_consumption"].rank(pct=True)
        sustainability["energy_score"] = (100 * (1 - consumption_percentile)).astype(
            int
        )

        # Renewable energy component (20% weight) - synthetic, based on building type
        sustainability["renewable_score"] = sustainability.apply(
            lambda row: SustainabilityScoreCalculator._estimate_renewable_potential(
                row["building_id"]
            ),
            axis=1,
        )

        # Water efficiency component (20% weight) - synthetic
        sustainability["water_score"] = sustainability.apply(
            lambda row: np.random.randint(50, 100), axis=1
        )

        # Waste management component (20% weight) - synthetic
        sustainability["waste_score"] = sustainability.apply(
            lambda row: np.random.randint(40, 95), axis=1
        )

        # Composite score
        sustainability["sustainability_score"] = (
            sustainability["energy_score"] * 0.4
            + sustainability["renewable_score"] * 0.2
            + sustainability["water_score"] * 0.2
            + sustainability["waste_score"] * 0.2
        ).astype(int)

        # Classification
        # Classification
        sustainability["sustainability_level"] = sustainability[
            "sustainability_score"
        ].apply(
            lambda score: (
                "Excellent"
                if score >= 80
                else "Good"
                if score >= 60
                else "Fair"
                if score >= 40
                else "Poor"
            )
        )

        sustainability["calculation_date"] = datetime.utcnow()

        return sustainability[
            [
                "building_id",
                "name",
                "sustainability_score",
                "sustainability_level",
                "energy_score",
                "renewable_score",
                "water_score",
                "waste_score",
                "calculation_date",
            ]
        ].drop_duplicates(subset=["building_id"])

    @staticmethod
    def _estimate_renewable_potential(building_id: str) -> int:
        """Estimate renewable energy potential based on building characteristics.
        In real implementation, this would use solar radiation data, building orientation, etc.
        """
        # Synthetic: Hash building_id for reproducible pseudo-random value
        hash_val = hash(building_id) % 100
        return min(90, 30 + (hash_val // 2))  # Range 30-80


class AnomalyDetector:
    """Detect anomalous consumption patterns in meter readings.

    Identifies:
    - Consumption spikes (> 1.5x median)
    - Unusual patterns vs building baseline
    - Potential equipment failures or occupancy issues
    """

    @staticmethod
    def detect(
        meter_readings_df: pd.DataFrame,
    ) -> pd.DataFrame:
        """Detect consumption anomalies.

        Args:
            meter_readings_df: Meter readings with consumption_kwh, reading_date

        Returns:
            DataFrame with anomalies: building_id, reading_date, consumption_kwh, anomaly_score, severity
        """
        logger.info(f"Detecting anomalies in {len(meter_readings_df)} meter readings")

        anomalies = meter_readings_df.copy()

        # Calculate building baseline and zscore
        anomalies["baseline_consumption"] = anomalies.groupby("building_id")[
            "consumption_kwh"
        ].transform("median")
        anomalies["consumption_std"] = anomalies.groupby("building_id")[
            "consumption_kwh"
        ].transform("std")

        # Avoid division by zero
        anomalies["consumption_std"] = anomalies["consumption_std"].fillna(1)

        # Calculate z-score
        anomalies["zscore"] = (
            (anomalies["consumption_kwh"] - anomalies["baseline_consumption"])
            / anomalies["consumption_std"]
        ).abs()

        # Calculate deviation percent
        anomalies["deviation_percent"] = (
            (anomalies["consumption_kwh"] - anomalies["baseline_consumption"])
            / anomalies["baseline_consumption"]
            * 100
        ).round(1)

        # Anomaly score (0-100)
        anomalies["anomaly_score"] = (
            np.minimum(anomalies["zscore"] / 3, 1) * 100
        ).astype(int)

        # Severity classification
        anomalies["severity"] = anomalies["anomaly_score"].apply(
            lambda score: (
                "critical"
                if score >= 80
                else "high"
                if score >= 60
                else "medium"
                if score >= 40
                else "low"
            )
        )

        # Filter to only significant anomalies
        significant = anomalies[anomalies["anomaly_score"] >= 40].copy()

        # Add potential cause
        significant["potential_cause"] = significant.apply(
            lambda row: AnomalyDetector._infer_cause(
                row["deviation_percent"],
                row["anomaly_score"],
            ),
            axis=1,
        )

        significant["detected_date"] = datetime.utcnow()

        result = significant[
            [
                "building_id",
                "meter_id",
                "reading_date",
                "consumption_kwh",
                "baseline_consumption",
                "deviation_percent",
                "anomaly_score",
                "severity",
                "potential_cause",
                "detected_date",
            ]
        ].copy()

        logger.info(
            f"Detected {len(result)} anomalies",
            extra={"extra_fields": {"anomaly_count": len(result)}},
        )

        return result

    @staticmethod
    def _infer_cause(deviation_percent: float, anomaly_score: int) -> str:
        """Infer potential cause of consumption anomaly."""
        if deviation_percent > 50:
            return "Possible HVAC system malfunction or equipment failure"
        elif deviation_percent > 30:
            return "Unusual occupancy spike or heavy equipment operation"
        elif deviation_percent < -30:
            return "Possible building closure or shutdown period"
        else:
            return "Seasonal variation or temporary usage pattern change"
