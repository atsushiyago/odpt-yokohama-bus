"""国土地理院 標高タイル（DEM）から GTFS shapes.txt 全頂点の標高プロファイルを生成する。"""

import csv
import gzip
import io
import json
import math
import time
import zipfile
from collections import defaultdict
from pathlib import Path

import requests

BASE_DIR = Path(__file__).resolve().parent
GTFS_ZIP = BASE_DIR / "Bus-20261101.zip"
OUTPUT_GZ = BASE_DIR / "shape_elevations.json.gz"

ZOOM = 14
TILE_LAYERS = [
    ("dem5a", "https://cyberjapandata.gsi.go.jp/xyz/dem5a/{z}/{x}/{y}.txt"),
    ("dem5b", "https://cyberjapandata.gsi.go.jp/xyz/dem5b/{z}/{x}/{y}.txt"),
    ("dem", "https://cyberjapandata.gsi.go.jp/xyz/dem/{z}/{x}/{y}.txt"),
]


def latlon_to_tile_pixel(lat: float, lon: float, z: int) -> tuple[int, int, int, int]:
    lat_rad = math.radians(lat)
    n = 2.0**z
    xf = (lon + 180.0) / 360.0 * n
    yf = (
        (1.0 - math.log(math.tan(lat_rad) + 1.0 / math.cos(lat_rad)) / math.pi)
        / 2.0
        * n
    )
    tx = int(math.floor(xf))
    ty = int(math.floor(yf))
    px = min(255, max(0, int((xf - tx) * 256)))
    py = min(255, max(0, int((yf - ty) * 256)))
    return tx, ty, px, py


def fetch_tile_grid(
    session: requests.Session, tx: int, ty: int, z: int
) -> list[list[float | None]] | None:
    merged = None
    for _, tpl in TILE_LAYERS:
        url = tpl.format(z=z, x=tx, y=ty)
        try:
            res = session.get(url, timeout=10)
        except requests.RequestException:
            continue
        if res.status_code != 200:
            continue
        rows = [line.split(",") for line in res.text.strip().splitlines()]
        if len(rows) != 256:
            continue
        if merged is None:
            merged = [[None if v == "e" else float(v) for v in row] for row in rows]
        else:
            missing_left = 0
            for r_idx in range(256):
                m_row = merged[r_idx]
                s_row = rows[r_idx]
                for c_idx in range(256):
                    if m_row[c_idx] is None:
                        val = s_row[c_idx]
                        if val != "e":
                            m_row[c_idx] = float(val)
                        else:
                            missing_left += 1
            if missing_left == 0:
                break
        if all(all(v is not None for v in r) for r in merged):
            break
    return merged


def main() -> None:
    t0 = time.perf_counter()
    shapes_raw = defaultdict(list)
    with zipfile.ZipFile(GTFS_ZIP, "r") as zf:
        with zf.open("shapes.txt") as f:
            for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
                shapes_raw[row["shape_id"]].append(
                    (
                        int(row["shape_pt_sequence"]),
                        float(row["shape_pt_lat"]),
                        float(row["shape_pt_lon"]),
                    )
                )

    shapes = {}
    needed_tiles = set()
    for shid, pts in shapes_raw.items():
        pts.sort(key=lambda x: x[0])
        coords = [(lat, lon) for _, lat, lon in pts]
        shapes[shid] = coords
        for lat, lon in coords:
            tx, ty, _, _ = latlon_to_tile_pixel(lat, lon, ZOOM)
            needed_tiles.add((tx, ty))

    session = requests.Session()
    session.headers["User-Agent"] = "odpt-yokohama-bus-dem-builder/1.0"
    tile_grids = {}
    for tx, ty in sorted(needed_tiles):
        tile_grids[(tx, ty)] = fetch_tile_grid(session, tx, ty, ZOOM)

    shape_elevs = {}
    for shid, coords in shapes.items():
        elevs: list[float | None] = []
        for lat, lon in coords:
            tx, ty, px, py = latlon_to_tile_pixel(lat, lon, ZOOM)
            grid = tile_grids.get((tx, ty))
            elevs.append(grid[py][px] if grid is not None else None)
        last_valid = None
        for i, v in enumerate(elevs):
            if v is not None:
                last_valid = v
            elif last_valid is not None:
                elevs[i] = last_valid
        last_valid = None
        for i in range(len(elevs) - 1, -1, -1):
            if elevs[i] is not None:
                last_valid = elevs[i]
            elif last_valid is not None:
                elevs[i] = last_valid
        shape_elevs[shid] = [round(v, 1) if v is not None else 0.0 for v in elevs]

    raw = json.dumps(shape_elevs, separators=(",", ":")).encode("utf-8")
    OUTPUT_GZ.write_bytes(gzip.compress(raw, compresslevel=9))
    print(
        f"Wrote {OUTPUT_GZ.name}: shapes={len(shape_elevs)}, "
        f"size={OUTPUT_GZ.stat().st_size / 1024:.1f} KB, elapsed={time.perf_counter() - t0:.2f}s"
    )


if __name__ == "__main__":
    main()
