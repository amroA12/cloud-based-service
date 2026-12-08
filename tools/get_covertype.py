"""Download the UCI Covertype dataset and save it as a CSV with a header.

    python tools/get_covertype.py [--repeat N] [--out covertype.csv]

Source: UCI Machine Learning Repository, Covertype (id 31), 581,012 rows, 54 features
and the class column Cover_Type (1-7). --repeat N writes the rows N times, to get a
bigger file for the scaling experiments (the report must mention the factor).
"""
import argparse
import gzip
import io
import urllib.request
import zipfile

URL = "https://archive.ics.uci.edu/static/public/31/covertype.zip"

COLUMNS = (
    ["Elevation", "Aspect", "Slope", "Horizontal_Distance_To_Hydrology",
     "Vertical_Distance_To_Hydrology", "Horizontal_Distance_To_Roadways", "Hillshade_9am",
     "Hillshade_Noon", "Hillshade_3pm", "Horizontal_Distance_To_Fire_Points"]
    + [f"Wilderness_Area{i}" for i in range(1, 5)]
    + [f"Soil_Type{i}" for i in range(1, 41)]
    + ["Cover_Type"]
)


def load_rows():
    print(f"Downloading {URL} ...")
    raw = urllib.request.urlopen(URL, timeout=300).read()
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        name = next(n for n in z.namelist() if n.startswith("covtype.data"))
        data = z.read(name)
    if name.endswith(".gz"):
        data = gzip.decompress(data)
    return data


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--out", default="covertype.csv")
    args = ap.parse_args()

    rows = load_rows()
    if not rows.endswith(b"\n"):
        rows += b"\n"
    with open(args.out, "wb") as f:
        f.write((",".join(COLUMNS) + "\n").encode())
        for _ in range(args.repeat):
            f.write(rows)
    count = rows.count(b"\n") * args.repeat
    print(f"Saved {args.out} ({count:,} rows)")


if __name__ == "__main__":
    main()
