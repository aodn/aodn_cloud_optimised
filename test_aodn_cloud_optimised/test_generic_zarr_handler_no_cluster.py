import json
import logging
import os
import unittest
from io import StringIO
from unittest.mock import patch

import boto3
import numpy as np
import pytest
import s3fs
import xarray as xr
import zarr
from moto import mock_aws
from moto.moto_server.threaded_moto_server import ThreadedMotoServer

from aodn_cloud_optimised.lib.config import load_dataset_config
from aodn_cloud_optimised.lib.GenericZarrHandler import GenericHandler
from aodn_cloud_optimised.lib.s3Tools import get_free_local_port, s3_ls

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))

# Specify the filename relative to the current directory
filenames = [
    "IMOS_ACORN_V_20240101T000000Z_TURQ_FV01_1-hour-avg.nc",
    "IMOS_ACORN_V_20240101T010000Z_TURQ_FV01_1-hour-avg.nc",
    "IMOS_ACORN_V_20240101T020000Z_TURQ_FV01_1-hour-avg.nc",
    "IMOS_ACORN_V_20240101T030000Z_TURQ_FV01_1-hour-avg.nc",
]

TEST_FILE_NC_ACORN = [
    os.path.join(ROOT_DIR, "resources", file_name) for file_name in filenames
]

DATASET_CONFIG_NC_ACORN_JSON = os.path.join(
    ROOT_DIR,
    "resources",
    "radar_TurquoiseCoast_velocity_hourly_averaged_delayed_qc.json",
)


@pytest.fixture(scope="function")
def mock_aws_server():
    with mock_aws():
        yield


@mock_aws
class TestGenericZarrHandler(unittest.TestCase):
    def setUp(self):
        # TODO: remove this abomination for unittesting. but it works. Only for zarr !
        # os.environ["RUNNING_UNDER_UNITTEST"] = "true"

        # Create a mock S3 service
        self.BUCKET_OPTIMISED_NAME = "imos-data-lab-optimised"
        self.ROOT_PREFIX_CLOUD_OPTIMISED_PATH = "testing"
        self.ROOT_PREFIX_CLOUD_OPTIMISED_PATH_NO_CLUSTER = "nocluster"

        # create moto server; needed for s3fs and parquet
        self.port = get_free_local_port()
        os.environ["MOTO_PORT"] = str(self.port)
        self.endpoint_ip = "127.0.0.1"
        self.server = ThreadedMotoServer(ip_address=self.endpoint_ip, port=self.port)

        self.server.start()

        self.s3_client_opts_common = {
            "service_name": "s3",
            "region_name": "us-east-1",
            "endpoint_url": f"http://{self.endpoint_ip}:{self.port}",
        }
        self.s3 = boto3.client(**self.s3_client_opts_common)

        self.s3.create_bucket(Bucket="imos-data")
        self.s3.create_bucket(Bucket=self.BUCKET_OPTIMISED_NAME)

        self.s3_fs = s3fs.S3FileSystem(
            anon=False,
            client_kwargs={
                "endpoint_url": f"http://{self.endpoint_ip}:{self.port}/",
                "region_name": "us-east-1",
            },
        )

        # Make the "imos-data" bucket public
        public_policy_imos_data = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": "s3:GetObject",
                    "Resource": "arn:aws:s3:::imos-data/*",
                }
            ],
        }

        public_policy_cloud_optimised_data = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": "s3:GetObject",
                    "Resource": f"arn:aws:s3:::{self.BUCKET_OPTIMISED_NAME}/*",
                }
            ],
        }

        self.s3.put_bucket_policy(
            Bucket="imos-data", Policy=json.dumps(public_policy_imos_data)
        )

        self.s3.put_bucket_policy(
            Bucket=self.BUCKET_OPTIMISED_NAME,
            Policy=json.dumps(public_policy_cloud_optimised_data),
        )

        # Copy files to the mock S3 bucket

        for test_file in TEST_FILE_NC_ACORN:
            self._upload_to_s3(
                "imos-data",
                f"acorn/{os.path.basename(test_file)}",
                test_file,
            )

        dataset_acorn_netcdf_config = load_dataset_config(DATASET_CONFIG_NC_ACORN_JSON)

        self.handler_nc_acorn_file_no_cluster = GenericHandler(
            optimised_bucket_name=self.BUCKET_OPTIMISED_NAME,
            root_prefix_cloud_optimised_path=self.ROOT_PREFIX_CLOUD_OPTIMISED_PATH_NO_CLUSTER,
            dataset_config=dataset_acorn_netcdf_config,
            s3_client_opts_common=self.s3_client_opts_common,
            s3_fs_common_session=self.s3_fs,
            # clear_existing_data=True,
            # cluster_mode="local",
        )

    def _upload_to_s3(self, bucket_name, key, file_path):
        with open(file_path, "rb") as f:
            self.s3.upload_fileobj(f, bucket_name, key)

    def tearDown(self):
        # Delete all objects and buckets in the mock S3
        bucket_list = self.s3.list_buckets()["Buckets"]
        for bucket in bucket_list:
            bucket_name = bucket["Name"]
            objects = self.s3.list_objects_v2(Bucket=bucket_name).get("Contents", [])
            for obj in objects:
                self.s3.delete_object(Bucket=bucket_name, Key=obj["Key"])
            self.s3.delete_bucket(Bucket=bucket_name)

        self.server.stop()
        # del os.environ["RUNNING_UNDER_UNITTEST"]

    # TODO: find a solution to patch s3fs properly and not relying on changing the s3fs values in the code
    def test_zarr_nc_acorn_handler_no_cluster(self):
        # Capture logs
        log_stream = StringIO()
        log_handler = logging.StreamHandler(log_stream)
        logger = logging.getLogger()
        logger.addHandler(log_handler)

        nc_obj_ls = s3_ls("imos-data", "acorn")

        # TODO: capture logging from handler as done in the test_generic_parquet_handler for SOOP SST.
        #       Then test that we're getting to correct logging messages
        # 1st pass
        # 2024-07-02 11:16:16,538 - INFO - GenericZarrHandler.py:381 - publish_cloud_optimised_fileset_batch - Writing data to new Zarr dataset
        # 2024-07-02 11:16:19,366 - INFO - GenericZarrHandler.py:391 - publish_cloud_optimised_fileset_batch - Batch 1 processed and written to <fsspec.mapping.FSMap object at 0x78166762b730>

        self.handler_nc_acorn_file_no_cluster.to_cloud_optimised(nc_obj_ls)

        log_handler.flush()
        captured_logs = log_stream.getvalue().strip().split("\n")

        # Validate logs
        self.assertTrue(
            any("Writing data to a new Zarr store at" in log for log in captured_logs)
        )
        # 2nd pass, process the same file a second time. Should be overwritten in ONE region slice
        # 2024-07-02 11:16:21,649 - INFO - GenericZarrHandler.py:303 - publish_cloud_optimised_fileset_batch - Duplicate values of TIME
        # 2024-07-02 11:16:21,650 - INFO - GenericZarrHandler.py:353 - publish_cloud_optimised_fileset_batch - Overwriting Zarr dataset in Region: {'TIME': slice(0, 4, None)}, Matching Indexes in new ds: [0 1 2 3]
        # 2024-07-02 11:16:22,573 - INFO - GenericZarrHandler.py:391 - publish_cloud_optimised_fileset_batch - Batch 1 processed and written to <fsspec.mapping.FSMap object at 0x78166762b730>
        self.handler_nc_acorn_file_no_cluster.to_cloud_optimised(nc_obj_ls)

        log_handler.flush()
        captured_logs = log_stream.getvalue().strip().split("\n")

        # Validate logs
        self.assertTrue(
            any(
                "Batch 4, Region 1 - Overwriting Zarr dataset in region: {'TIME': slice(3, 4, None)}, with matching indexes in the new dataset: [0]"
                in log
                for log in captured_logs
            )
        )

        # read zarr
        dataset_config = load_dataset_config(DATASET_CONFIG_NC_ACORN_JSON)
        dataset_name = dataset_config["dataset_name"]
        dname = f"s3://{self.BUCKET_OPTIMISED_NAME}/{self.ROOT_PREFIX_CLOUD_OPTIMISED_PATH_NO_CLUSTER}/{dataset_name}.zarr/"

        # TODO: calling open_zarr in the unitest is crazy finiky. Sometimes it works sometimes it doesnt
        #       ValueError: The future belongs to a different loop than the one specified as the loop argument
        #       the only way is to run it multiple times. Could be a local machine issue
        #       Also debugging and trying to load open_zarr in debug doesnt work... However it's possible to do a
        #       print(np.nanmax(ds.UCUR.values)) to get value to write unittests

        ds = xr.open_zarr(self.s3_fs.get_mapper(dname), consolidated=True)
        self.assertEqual(ds.UCUR.standard_name, "eastward_sea_water_velocity")

        np.testing.assert_almost_equal(
            np.nanmax(ds.UCUR.values),
            0.69455004,
            decimal=3,
            err_msg="Maximum value in UCUR is not as expected.",
        )

    def test_zarr_schema_encoding_keeps_integer_dtype(self):
        dataset_config = load_dataset_config(DATASET_CONFIG_NC_ACORN_JSON)
        int_vars = ["UCUR_quality_control", "VCUR_quality_control"]
        for var in int_vars:
            dataset_config["schema"][var]["encoding"] = {
                "dtype": "int8",
                "_FillValue": -99,
            }

        handler = GenericHandler(
            optimised_bucket_name=self.BUCKET_OPTIMISED_NAME,
            root_prefix_cloud_optimised_path=self.ROOT_PREFIX_CLOUD_OPTIMISED_PATH_NO_CLUSTER,
            dataset_config=dataset_config,
            s3_client_opts_common=self.s3_client_opts_common,
            s3_fs_common_session=self.s3_fs,
        )

        nc_obj_ls = s3_ls("imos-data", "acorn")
        handler.to_cloud_optimised(nc_obj_ls)

        dname = f"s3://{self.BUCKET_OPTIMISED_NAME}/{self.ROOT_PREFIX_CLOUD_OPTIMISED_PATH_NO_CLUSTER}/{dataset_config['dataset_name']}.zarr/"
        # Swap fill and finite values so the region-overwrite pass must restore both
        group = zarr.open_group(self.s3_fs.get_mapper(dname), mode="r+")
        for var in int_vars:
            stored = group[var][:]
            group[var][:] = np.where(stored == -99, 1, -99)

        handler.to_cloud_optimised(nc_obj_ls)

        store = zarr.open_consolidated(self.s3_fs.get_mapper(dname), mode="r")
        ds = xr.open_zarr(self.s3_fs.get_mapper(dname), consolidated=True)
        ds_src = xr.open_mfdataset(TEST_FILE_NC_ACORN, combine="by_coords")

        for var in int_vars:
            self.assertEqual(store[var].dtype, np.int8)
            self.assertEqual(store[var].fill_value, -99)
            self.assertNotIn("encoding", ds[var].attrs)
            np.testing.assert_array_equal(ds[var].values, ds_src[var].values)

        self.assertEqual(store["UCUR"].dtype, np.float32)

    def test_zarr_skip_cftime_decode_keeps_non_time_reference_units(self):
        dataset_config = load_dataset_config(DATASET_CONFIG_NC_ACORN_JSON)
        dataset_config["schema_transformation"]["skip_cftime_decode"] = ["UCUR"]

        handler = GenericHandler(
            optimised_bucket_name=self.BUCKET_OPTIMISED_NAME,
            root_prefix_cloud_optimised_path=self.ROOT_PREFIX_CLOUD_OPTIMISED_PATH_NO_CLUSTER,
            dataset_config=dataset_config,
            s3_client_opts_common=self.s3_client_opts_common,
            s3_fs_common_session=self.s3_fs,
        )
        handler.to_cloud_optimised(s3_ls("imos-data", "acorn"))

        dname = f"s3://{self.BUCKET_OPTIMISED_NAME}/{self.ROOT_PREFIX_CLOUD_OPTIMISED_PATH_NO_CLUSTER}/{dataset_config['dataset_name']}.zarr/"
        store = zarr.open_consolidated(self.s3_fs.get_mapper(dname), mode="r")
        self.assertEqual(store["UCUR"].attrs.get("units"), "m s-1")


if __name__ == "__main__":
    unittest.main()
