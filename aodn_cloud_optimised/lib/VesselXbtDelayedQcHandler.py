from typing import Generator, Tuple

import pandas as pd
import xarray as xr

from .GenericParquetHandler import GenericHandler


class VesselXbtDelayedQcHandler(GenericHandler):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)

    def preprocess_data(
        self, netcdf_fp
    ) -> Generator[Tuple[pd.DataFrame, xr.Dataset], None, None]:
        """
        Preprocess a NetCDF file containing Vessel XBT delayed QC product data.

        This method reads a NetCDF file for Vessel XBT (eXpendable BathyThermograph) delayed QC products
        and processes it to remove the N_HISTORY dimension, which creates repeated rows.
        Each row in the output corresponds to one DEPTH value.

        The method ensures proper handling of the dataset using a context manager and validates
        the expected dimensions (DEPTH and N_HISTORY).

        :param netcdf_fp: Path to the input NetCDF file, or an open S3 file object (using s3fs).
        :return: Generator yielding tuples of (DataFrame, Dataset) where DataFrame contains
                 the data with DEPTH dimension preserved and N_HISTORY dimension removed,
                 and Dataset is the corresponding xarray Dataset.
        """

        # Use open_dataset as a context manager to ensure proper handling of the dataset
        with xr.open_dataset(netcdf_fp, engine="h5netcdf") as ds:
            # Validate expected dimensions
            assert (
                "DEPTH" in ds.dims
            ), f"DEPTH dimension not found in dataset. Dimensions: {set(ds.dims)}"
            assert (
                "N_HISTORY" in ds.dims
            ), f"N_HISTORY dimension not found in dataset. Dimensions: {set(ds.dims)}"

            # Drop the N_HISTORY dimension to eliminate duplicate rows
            ds = ds.drop_dims("N_HISTORY")

            # Convert xarray to pandas DataFrame
            df = ds.to_dataframe()

            # Decode strings from bytes
            for col, dtype in df.dtypes.items():
                if dtype == object:
                    df[col] = df[col].astype(str)

            yield df, ds
