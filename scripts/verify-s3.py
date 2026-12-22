# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server]==5.2.7"]
# ///
"""Loopback S3 integration fixture for the same two release binaries."""

import hashlib
import logging
import os
from pathlib import Path
import subprocess

import boto3
from moto.server import ThreadedMotoServer


def verify():
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server.get_host_and_port()
        assert host == "127.0.0.1"
        client = boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{port}",
            aws_access_key_id="local",
            aws_secret_access_key="test",
            region_name="us-east-1",
        )
        buckets = ["ph-original", "ph-restored", "ph-direct"]
        for bucket in buckets:
            client.create_bucket(Bucket=bucket)
        subprocess.run(
            ["node", "interop/deployment.mjs"],
            cwd=Path(__file__).resolve().parents[1],
            env={**os.environ, "PH_TEST_S3_LOOPBACK_PORT": str(port)},
            check=True,
            timeout=150,
        )
        expected = b"N" * (11 * 1024 * 1024)
        digest = hashlib.sha256(expected).hexdigest()
        for bucket in buckets:
            key = (f"tenant/private/{digest[:2]}/{digest[2:4]}/{digest}"
                   if bucket == "ph-direct" else f"content/{digest[:2]}/{digest}")
            keys = client.list_objects_v2(Bucket=bucket)["Contents"]
            assert [item["Key"] for item in keys] == [key]
            assert client.get_object(Bucket=bucket, Key=key)["Body"].read() == expected
            assert not client.list_multipart_uploads(Bucket=bucket).get("Uploads")
        print("PASS  Multipart upload, portable backup, direct uploads and canonical keys across three isolated S3 buckets")
    finally:
        server.stop()


if __name__ == "__main__":
    verify()
