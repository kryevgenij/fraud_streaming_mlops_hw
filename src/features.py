from __future__ import annotations

import numpy as np
import pandas as pd

DROP_COLUMNS = ["name_1", "name_2", "street", "post_code"]
CAT_COLUMNS = ["merch", "cat_id", "gender", "one_city", "us_state", "jobs"]


def _haversine_km(lat1, lon1, lat2, lon2):
    """Vectorized distance between client and merchant coordinates."""
    r = 6371.0088
    lat1 = np.radians(lat1.astype(float))
    lon1 = np.radians(lon1.astype(float))
    lat2 = np.radians(lat2.astype(float))
    lon2 = np.radians(lon2.astype(float))
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = np.sin(dlat / 2.0) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2.0) ** 2
    return 2 * r * np.arcsin(np.sqrt(a))


def make_features(df: pd.DataFrame) -> pd.DataFrame:
    """Create model features for the fraud dataset.

    The function is intentionally deterministic and uses only row-level data, so it is safe
    for inference inside Docker.
    """
    out = df.copy()

    out = out.drop(columns=[c for c in DROP_COLUMNS if c in out.columns], errors="ignore")
    if "target" in out.columns:
        out = out.drop(columns=["target"])

    dt = pd.to_datetime(out["transaction_time"], errors="coerce")
    out["hour"] = dt.dt.hour.astype("float")
    out["day_of_week"] = dt.dt.dayofweek.astype("float")
    out["day_of_month"] = dt.dt.day.astype("float")
    out["month"] = dt.dt.month.astype("float")
    out["is_weekend"] = out["day_of_week"].isin([5.0, 6.0]).astype("int8")
    out = out.drop(columns=["transaction_time"])

    coord_cols = ["lat", "lon", "merchant_lat", "merchant_lon"]
    if all(c in out.columns for c in coord_cols):
        out["distance_km"] = _haversine_km(out["lat"], out["lon"], out["merchant_lat"], out["merchant_lon"])
        out = out.drop(columns=coord_cols)

    if "amount" in out.columns:
        out["amount_log1p"] = np.log1p(out["amount"].clip(lower=0))
    if "population_city" in out.columns:
        out["population_city_log1p"] = np.log1p(out["population_city"].clip(lower=0))

    for col in CAT_COLUMNS:
        if col in out.columns:
            out[col] = out[col].astype("string").fillna("__MISSING__")

    return out


def get_cat_features(df: pd.DataFrame) -> list[str]:
    return [c for c in CAT_COLUMNS if c in df.columns]
