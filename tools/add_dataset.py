"""Register a large dataset that is already on the master instance (no browser upload).

    python tools/add_dataset.py /path/to/file.csv [--name covertype.csv]

The file is checked the same way as on the 'Upload dataset' page, uploaded to S3
and saved in the datasets table, so it shows up in the app.
"""
import argparse
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import cloud  # noqa: E402
import helpers  # noqa: E402

HEAD_BYTES = 5 * 1024 * 1024


def read_head(path):
    """The first few MB of a CSV / JSON Lines file, cut at the last full line."""
    with open(path, "rb") as f:
        data = f.read(HEAD_BYTES)
    if os.path.getsize(path) > HEAD_BYTES and b"\n" in data:
        data = data[: data.rfind(b"\n") + 1]
    return data


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("path")
    ap.add_argument("--name", default=None)
    args = ap.parse_args()

    name = args.name or os.path.basename(args.path)
    is_parquet = name.lower().endswith(".parquet")
    data = open(args.path, "rb").read() if is_parquet else read_head(args.path)
    info = helpers.inspect_upload(name, data)
    if not info["ok"]:
        sys.exit(info["error"])

    size = os.path.getsize(args.path)
    dataset_id = helpers.new_id("ds")
    print(f"Uploading {name} ({round(size / 1024 / 1024, 1)} MB) to S3 ...")
    with open(args.path, "rb") as f:
        s3_path = cloud.upload_file(f, size, f"uploads/{dataset_id}/{name}")
    doc = {
        "dataset_id": dataset_id,
        "name": name,
        "format": info["format"],
        "s3_path": s3_path,
        "size_bytes": size,
        "uploaded_at": datetime.now(timezone.utc).isoformat(),
        "columns": info["columns"],
        "numeric_columns": info["numeric_columns"],
        "json_multiline": info["json_multiline"],
    }
    if info["num_rows"] is not None:
        doc["num_rows"] = int(info["num_rows"])
    cloud.save_dataset(doc)
    print(f"Done: {dataset_id} -> {s3_path}")


if __name__ == "__main__":
    main()
