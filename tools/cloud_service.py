#!/usr/bin/env python3
"""Object stores on this machine, for the tests of core/cloud and of the file connectors.

    cloud_service.py start NAME   start this one in Docker, make a bucket, print ELVER_TEST_CLOUD
                                  and add it to $GITHUB_ENV if that is set
    cloud_service.py stop NAME    remove its container

NAME is rustfs, minio or azurite. With that variable, run `cargo test -p elver-cloud live` in
core, or `cargo test --test cloud` in a connector.
"""

import base64
import datetime
import hashlib
import hmac
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

BUCKET = "elver-test"
USER, PASSWORD = "elveruser", "elverpass1"
# Everybody knows this one. It is in the documentation of Azurite.
AZURITE = "devstoreaccount1"
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

SERVERS = {
    "rustfs": {
        "image": "rustfs/rustfs:1.1.0",
        "port": (19002, 9000),
        "environment": {"RUSTFS_ACCESS_KEY": USER, "RUSTFS_SECRET_KEY": PASSWORD},
        "args": ["/data"],
    },
    "minio": {
        "image": "pgsty/minio:RELEASE.2026-08-04T00-00-00Z",
        "port": (19000, 9000),
        "environment": {"MINIO_ROOT_USER": USER, "MINIO_ROOT_PASSWORD": PASSWORD},
        "args": ["server", "/data"],
    },
    "azurite": {
        "image": "mcr.microsoft.com/azure-storage/azurite:3.38.0",
        "port": (19001, 10000),
        "environment": {},
        "args": ["azurite-blob", "--blobHost", "0.0.0.0", "--skipApiVersionCheck", "--silent"],
    },
}


def s3_request(port, now):
    """Creates the bucket, signed as AWS wants it."""
    host, day = f"127.0.0.1:{port}", now.strftime("%Y%m%d")
    stamp, scope = now.strftime("%Y%m%dT%H%M%SZ"), f"{day}/us-east-1/s3/aws4_request"
    empty = hashlib.sha256(b"").hexdigest()
    signed = "host;x-amz-content-sha256;x-amz-date"
    request = f"PUT\n/{BUCKET}\n\nhost:{host}\nx-amz-content-sha256:{empty}\nx-amz-date:{stamp}\n\n{signed}\n{empty}"
    text = f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(request.encode()).hexdigest()}"
    key = f"AWS4{PASSWORD}".encode()
    for part in (*scope.split("/"), text):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    login = f"AWS4-HMAC-SHA256 Credential={USER}/{scope}, SignedHeaders={signed}, Signature={key.hex()}"
    headers = {"x-amz-date": stamp, "x-amz-content-sha256": empty, "Authorization": login}
    return urllib.request.Request(f"http://{host}/{BUCKET}", method="PUT", headers=headers)


def azure_request(port, now):
    date = now.strftime("%a, %d %b %Y %H:%M:%S GMT")
    headers = {"x-ms-date": date, "x-ms-version": "2023-11-03"}
    lines = "".join(f"{k}:{v}\n" for k, v in sorted(headers.items()))
    text = "PUT" + "\n" * 12 + f"{lines}/{AZURITE}/{AZURITE}/{BUCKET}\nrestype:container"
    code = hmac.new(base64.b64decode(AZURITE_KEY), text.encode(), hashlib.sha256).digest()
    headers["Authorization"] = f"SharedKey {AZURITE}:{base64.b64encode(code).decode()}"
    url = f"http://127.0.0.1:{port}/{AZURITE}/{BUCKET}?restype=container"
    return urllib.request.Request(url, method="PUT", headers=headers)


def storage(name):
    """What a pipeline file would say about it."""
    port = SERVERS[name]["port"][0]
    if name == "azurite":
        endpoint = f"http://127.0.0.1:{port}/{AZURITE}"
        return {f"az://{BUCKET}": {"account": AZURITE, "endpoint": endpoint, "account_key": AZURITE_KEY}}
    return {
        f"s3://{BUCKET}": {
            "endpoint": f"http://127.0.0.1:{port}",
            "access_key_id": USER,
            "secret_access_key": PASSWORD,
        }
    }


def start(name, attempts=60, pause=1.0):
    server = SERVERS[name]
    outside, inside = server["port"]
    command = ["docker", "run", "--detach", "--name", f"elver-cloud-{name}"]
    command += ["--publish", f"127.0.0.1:{outside}:{inside}"]
    for key, value in server["environment"].items():
        command += ["--env", f"{key}={value}"]
    subprocess.run([*command, server["image"], *server["args"]], check=True, stdout=sys.stderr)
    direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    make = azure_request if name == "azurite" else s3_request
    why = None
    for _ in range(attempts):
        try:
            direct.open(make(outside, datetime.datetime.now(datetime.timezone.utc)), timeout=5).close()
            break
        except urllib.error.HTTPError as err:
            if err.code == 409:  # It is there.
                break
            why = f"{err} {err.read()[:300]}"
        except OSError as err:
            why = err
        time.sleep(pause)
    else:
        raise SystemExit(f"cloud_service.py: {name} did not become ready: {why}")
    line = "ELVER_TEST_CLOUD=" + json.dumps(storage(name))
    print(line)
    if "GITHUB_ENV" in os.environ:
        with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as f:
            f.write(line + "\n")


def main(argv):
    if len(argv) != 3 or argv[1] not in ("start", "stop") or argv[2] not in SERVERS:
        print(__doc__, file=sys.stderr)
        return 2
    if argv[1] == "start":
        start(argv[2])
    else:
        subprocess.run(["docker", "rm", "--force", "--volumes", f"elver-cloud-{argv[2]}"], check=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
