"""Prepare a clean hydropower dataset that fits our schema."""

import sys
from typing import TYPE_CHECKING, Any

import _schemas
import _utils
import geopandas as gpd
import numpy as np
import pandas as pd

if TYPE_CHECKING:
    snakemake: Any


def _powerplant_id(gem_df: pd.DataFrame) -> pd.Series:
    """Unique ID of each powerplant."""
    return "GloHydroRes_" + gem_df["ID"]


def _technology(gem_df: pd.DataFrame, tech_mapping: dict[str, str]) -> pd.Series:
    """Remap technology names, cleaning CCS specifics and inconsistencies."""
    return gem_df["plant_type"].fillna("unknown").apply(lambda x: tech_mapping[x])


def _head_m(gem_df: pd.DataFrame) -> pd.Series:
    """Get the reported hydraulic head if available (no imputation)."""
    return gem_df["head_m"].where(gem_df["head_m"] > 0, np.nan)


def _reservoir_km3(gem_df: pd.DataFrame) -> pd.Series:
    """Get reservoir volume if available."""
    return gem_df["res_vol_km3"].where(gem_df["res_vol_km3"] >= 0, np.nan)


def _dams(gem_df: pd.DataFrame, crs: str) -> gpd.GeoDataFrame:
    """Get the dams with a known location, one per powerplant."""
    located = gem_df.dropna(subset=["man_dam_lon", "man_dam_lat"])
    powerplant_id = _powerplant_id(located)
    return gpd.GeoDataFrame(
        {
            "dam_id": powerplant_id + "_dam",
            "powerplant_id": powerplant_id,
            "height_m": located["dam_height_m"].where(
                located["dam_height_m"] > 0, np.nan
            ),
            "geometry": _utils.get_point_col(
                located, "man_dam_lon", "man_dam_lat", crs
            ),
        },
        crs=crs,
    )


def main():
    """Prepare a cleaned hydropower dataset, and the dams of its powerplants."""
    raw_df = pd.read_csv(snakemake.input.glohydrores_path)
    technology_mapping = snakemake.params.technology_mapping
    crs = snakemake.params.geo_crs

    raw_df = raw_df.dropna(subset=["capacity_mw", "plant_lon", "plant_lat"])
    hydro_df = gpd.GeoDataFrame(
        {
            "powerplant_id": _powerplant_id(raw_df),
            "name": raw_df["name"],
            "category": "hydropower",
            "technology": _technology(raw_df, technology_mapping),
            "output_capacity_mw": raw_df["capacity_mw"],
            "start_year": raw_df["year"],
            "end_year": np.nan,
            "status": "operating",
            "geometry": _utils.get_point_col(raw_df, "plant_lon", "plant_lat", crs),
            "reservoir_km3": _reservoir_km3(raw_df),
            "head_m": _head_m(raw_df),
        },
        crs=crs,
    )
    hydro_df = _utils.filter_noncontributing_powerplants(hydro_df)
    schema = _schemas.build_schema(technology_mapping, "prepare")
    schema.validate(hydro_df).to_parquet(snakemake.output.output_path)

    dams = _dams(raw_df, crs)
    dams = dams[dams["powerplant_id"].isin(hydro_df["powerplant_id"])]
    dams = _schemas.DamSchema.validate(dams.reset_index(drop=True))
    dams.to_parquet(snakemake.output.dams_path)


if __name__ == "__main__":
    sys.stderr = open(snakemake.log[0], "w", buffering=1)
    main()
