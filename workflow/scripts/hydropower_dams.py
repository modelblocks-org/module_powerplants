"""Select the dams of the hydropower powerplants in the user shapes."""

import sys
from typing import TYPE_CHECKING, Any

import _schemas
import geopandas as gpd

if TYPE_CHECKING:
    snakemake: Any


def main():
    """Keep the dams whose powerplant is in the shapes, wherever the dam itself lies."""
    dams = _schemas.DamSchema.validate(gpd.read_parquet(snakemake.input.dams))
    powerplants = gpd.read_parquet(snakemake.input.powerplants)

    dams = dams[dams["powerplant_id"].isin(powerplants["powerplant_id"])]
    dams = _schemas.DamSchema.validate(dams.reset_index(drop=True))
    dams.to_parquet(snakemake.output.dams)


if __name__ == "__main__":
    sys.stderr = open(snakemake.log[0], "w", buffering=1)
    main()
