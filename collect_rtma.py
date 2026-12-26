#!/usr/bin/env python3
"""
RTMA Collector for KLAS and downtown Las Vegas
==============================================
Reads NOAA's 15-minute RTMA Rapid Update analysis (2.5 km grid) from the
public AWS bucket and appends point values to a growing CSV file.

Source: https://registry.opendata.aws/noaa-rtma/
  - Free, no account or API key
  - Files stay in the bucket, so a late or missed run loses nothing:
    each run fills every gap in the last LOOKBACK_HOURS

The files are ~80 MB each, but the values are packed at a fixed width, so
this script computes where each point sits and reads only those bytes.

Data model:
  One row per analysis time per site (valid_time_utc + site is the key).
  climate_date is the local STANDARD time day (UTC-8 all year), which is the
  day the NWS CLI report uses for its highs and lows.

Note: RTMA assimilates the KLAS observation, so agreement with METAR is a
consistency check, not an independent verification.

Usage:
  python collect_rtma.py                       last 48 hours, every 15 min
  python collect_rtma.py --start 2026-03-20 --step 60     hourly backfill
"""

import argparse
import csv
import math
import os
import struct
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import requests

# ── Configuration ──────────────────────────────────────────────────────────────
OUTPUT_FILE    = "data/observations_rtma.csv"
LOOKBACK_HOURS = 48
MIN_AGE_MIN    = 25      # files normally post 14–23 minutes after valid time
WORKERS        = 16      # cycles read at once
BUCKET         = "https://noaa-rtma-pds.s3.amazonaws.com"
HEADERS        = {"User-Agent": "RTMA-Collector/1.0 (github-actions; klas-verification)"}

# name: (latitude, longitude, true elevation in metres)
SITES = {
    "KLAS":     (36.0719, -115.1634, 665),
    "DOWNTOWN": (36 + 10/60 + 7.0/3600, -(115 + 9/60 + 24.5/3600), 625),
}
MAX_TERRAIN_DIFF_M = 100   # a bigger mismatch means the wrong grid cell

# GRIB field: plausible range in native units (K, m/s, Pa, m, %)
FIELDS = {
    "TMP": (240, 325), "DPT": (210, 305), "WDIR": (0, 360), "WIND": (0, 60),
    "GUST": (0, 80), "PRES": (85000, 100000), "VIS": (0, 100000), "TCDC": (0, 100),
}

CSV_COLUMNS = [
    "valid_time_utc", "climate_date", "site", "retrieved_at",
    "temp_f", "dewpoint_f", "relative_humidity",
    "wind_dir_deg", "wind_speed_mph", "wind_gust_mph",
    "visibility_sm", "sky_cover_pct", "station_pressure_inhg",
]


class NotPosted(Exception):
    """The file is not in the bucket."""

class BadData(Exception):
    """The file is there but failed a check."""


# ── HTTP ───────────────────────────────────────────────────────────────────────
_local = threading.local()

def get(url, start=None, end=None, retries=4):
    """GET with retries. Range replies must be exactly the bytes asked for."""
    if not hasattr(_local, "session"):
        _local.session = requests.Session()
        _local.session.headers.update(HEADERS)
    headers = {} if start is None else {"Range": f"bytes={start}-{end}"}
    for attempt in range(1, retries + 1):
        try:
            # stream=True: never pull 80 MB if a Range request is ignored
            with _local.session.get(url, headers=headers, timeout=20, stream=True) as r:
                if r.status_code == 404:
                    raise NotPosted(url)
                r.raise_for_status()
                if start is not None and r.status_code != 206:
                    raise BadData("server ignored the byte range")
                body = r.content
            if start is not None and len(body) != end - start + 1:
                raise requests.exceptions.ConnectionError("short read")
            return body
        except requests.exceptions.HTTPError as e:
            if attempt == retries or e.response.status_code not in (429, 500, 502, 503, 504):
                raise
        except requests.exceptions.RequestException:
            if attempt == retries:
                raise
        time.sleep(1.5 * 2 ** (attempt - 1))


# ── GRIB2 ──────────────────────────────────────────────────────────────────────
def signed(v, bits):
    """GRIB2 stores negatives as sign bit + magnitude."""
    top = 1 << (bits - 1)
    return -(v & (top - 1)) if v & top else v

def parse_header(b):
    """Read time, grid and packing from the first bytes of a GRIB2 message."""
    if b[:4] != b"GRIB" or b[7] != 2:
        raise BadData("not a GRIB2 message")
    h, p = {}, 16
    while p + 5 <= len(b):
        length, section = struct.unpack(">IB", b[p:p + 5])
        s = b[p:p + length]
        u = lambda o: struct.unpack(">I", s[o:o + 4])[0]
        if section == 1:
            h["time"] = datetime(*struct.unpack(">HBBBBB", s[12:19]), tzinfo=timezone.utc)
        elif section == 3:
            if struct.unpack(">H", s[12:14])[0] != 30 or s[14] != 1 or s[64] != 0x40:
                raise BadData("grid definition changed")
            h.update(R=u(16) / 10 ** s[15], nx=u(30), ny=u(34),
                     lat1=signed(u(38), 32) / 1e6, lon1=signed(u(42), 32) / 1e6,
                     lov=signed(u(51), 32) / 1e6, dx=u(55) / 1e3, dy=u(59) / 1e3,
                     latin1=signed(u(65), 32) / 1e6, latin2=signed(u(69), 32) / 1e6)
        elif section == 5:
            if struct.unpack(">H", s[9:11])[0] != 0:
                raise BadData("packing changed — byte-range reads no longer work")
            h["ref"] = struct.unpack(">f", s[11:15])[0]
            e, d = struct.unpack(">HH", s[15:19])
            h["E"], h["D"], h["nbits"] = signed(e, 16), signed(d, 16), s[19]
        elif section == 6 and s[5] != 255:
            raise BadData("unexpected bitmap")
        elif section == 7:
            h["data"] = p + 5
            return h
        p += length
    raise BadData("incomplete GRIB header")

def cell_index(h, lat, lon):
    """Index of the nearest grid cell, from the grid in the file itself."""
    rad = math.pi / 180
    a, b = h["latin1"] * rad, h["latin2"] * rad
    t = lambda x: math.tan(math.pi / 4 + x / 2)
    n = math.sin(a) if abs(a - b) < 1e-9 else \
        math.log(math.cos(a) / math.cos(b)) / math.log(t(b) / t(a))
    f = h["R"] * math.cos(a) * t(a) ** n / n
    def xy(la, lo):
        r = f / t(la * rad) ** n
        theta = n * ((lo - h["lov"] + 180) % 360 - 180) * rad
        return r * math.sin(theta), -r * math.cos(theta)
    (x0, y0), (x, y) = xy(h["lat1"], h["lon1"]), xy(lat, lon)
    i, j = round((x - x0) / h["dx"]), round((y - y0) / h["dy"])
    if not (0 <= i < h["nx"] and 0 <= j < h["ny"]):
        raise BadData("site is outside the grid")
    return j * h["nx"] + i

def read_field(url, start, cycle):
    """Return {site: value} for one field, checking its time stamp."""
    h = parse_header(get(url, start, start + 299))
    # The .idx shows only the hour, so confirm the minute here.
    if h["time"] != cycle:
        raise BadData(f"file is valid {h['time']:%Y-%m-%d %H:%MZ}")
    nb, out = h["nbits"], {}
    if nb == 0:
        return {s: h["ref"] / 10.0 ** h["D"] for s in SITES}
    bits = {s: cell_index(h, la, lo) * nb for s, (la, lo, _) in SITES.items()}
    # The sites are ~15 KB apart in the file: one read covers both.
    first = min(bits.values()) // 8
    last  = (max(bits.values()) + nb - 1) // 8
    base  = start + h["data"]
    block = get(url, base + first, base + last)
    for site, bit in bits.items():
        b0, b1 = bit // 8 - first, (bit + nb - 1) // 8 - first
        raw = int.from_bytes(block[b0:b1 + 1], "big")
        raw = (raw >> ((b1 - b0 + 1) * 8 - bit % 8 - nb)) & ((1 << nb) - 1)
        out[site] = (h["ref"] + raw * 2.0 ** h["E"]) / 10.0 ** h["D"]
    return out


# ── One analysis time ──────────────────────────────────────────────────────────
def cycle_url(c):
    return f"{BUCKET}/rtma2p5_ru.{c:%Y%m%d}/rtma2p5_ru.t{c:%H%M}z.2dvaranl_ndfd.grb2"

def read_index(url):
    """The .idx posts just after the data, so its presence means 'ready'."""
    starts = {}
    for line in get(url + ".idx").decode().splitlines():
        parts = line.split(":")
        if len(parts) > 4:
            starts[parts[3]] = int(parts[1])
    return starts

def relative_humidity(tc, tdc):
    e = lambda t: math.exp(17.625 * t / (243.04 + t))
    return max(1, min(100, round(100 * e(tdc) / e(tc))))

def fetch_cycle(cycle, retrieved_at):
    """Return one CSV row per site. Raises rather than returning bad values."""
    url    = cycle_url(cycle)
    starts = read_index(url)
    missing = [f for f in FIELDS if f not in starts]
    if missing:
        raise BadData(f"fields missing: {missing}")
    data = {f: read_field(url, starts[f], cycle) for f in FIELDS}
    rows = []
    for site in SITES:
        v = {f: data[f][site] for f in FIELDS}
        for f, (lo, hi) in FIELDS.items():
            if not lo - 1e-6 <= v[f] <= hi + 1e-6:
                raise BadData(f"{site} {f}={v[f]:.2f} is out of range")
        tc, tdc = v["TMP"] - 273.15, v["DPT"] - 273.15
        rows.append({
            "valid_time_utc":        cycle.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "climate_date":          (cycle - timedelta(hours=8)).strftime("%Y-%m-%d"),
            "site":                  site,
            "retrieved_at":          retrieved_at,
            "temp_f":                round(tc * 9/5 + 32, 1),
            "dewpoint_f":            round(tdc * 9/5 + 32, 1),
            "relative_humidity":     relative_humidity(tc, tdc),
            "wind_dir_deg":          round(v["WDIR"]) % 360,
            "wind_speed_mph":        round(v["WIND"] * 2.236936, 1),
            "wind_gust_mph":         round(v["GUST"] * 2.236936, 1),
            "visibility_sm":         round(v["VIS"] / 1609.344, 1),
            "sky_cover_pct":         round(v["TCDC"]),
            "station_pressure_inhg": round(v["PRES"] / 3386.389, 2),
        })
    return rows

def check_terrain(cycle):
    """Stop everything if the grid cells are not where the sites are."""
    url = cycle_url(cycle)
    hgt = read_field(url, read_index(url)["HGT"], cycle)
    for site, (_, _, elev) in SITES.items():
        print(f"  {site}: grid elevation {hgt[site] / 0.3048:.0f} ft ({hgt[site]:.0f} m)")
        if abs(hgt[site] - elev) > MAX_TERRAIN_DIFF_M:
            raise SystemExit(f"ERROR: {site} grid cell is {hgt[site]:.0f} m, expected "
                             f"~{elev} m. The grid may have changed; nothing was written.")


# ── CSV helpers ────────────────────────────────────────────────────────────────
def load_existing():
    """Return the set of (valid_time_utc, site) already stored."""
    if not os.path.exists(OUTPUT_FILE) or os.path.getsize(OUTPUT_FILE) == 0:
        return set()
    with open(OUTPUT_FILE, newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != CSV_COLUMNS:
            raise SystemExit(f"ERROR: unexpected header in {OUTPUT_FILE}")
        return {(r["valid_time_utc"], r["site"]) for r in reader}

def append_rows(rows):
    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)
    new = not os.path.exists(OUTPUT_FILE) or os.path.getsize(OUTPUT_FILE) == 0
    with open(OUTPUT_FILE, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_COLUMNS, lineterminator="\n")
        if new:
            w.writeheader()
        w.writerows(rows)


# ── Main ───────────────────────────────────────────────────────────────────────
def main():
    ap = argparse.ArgumentParser(description="RTMA collector")
    ap.add_argument("--start", help="backfill from this UTC date, YYYY-MM-DD")
    ap.add_argument("--step", type=int, choices=(15, 60), default=15,
                    help="minutes between analyses")
    args = ap.parse_args()

    now = datetime.now(timezone.utc)
    retrieved_at = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    first = (datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
             if args.start else now - timedelta(hours=LOOKBACK_HOURS))
    # Round the first time up to the next step
    step  = args.step * 60
    cycle = datetime.fromtimestamp(math.ceil(first.timestamp() / step) * step, timezone.utc)

    print("RTMA Collector — " + ", ".join(SITES))
    existing, todo = load_existing(), []
    while cycle <= now - timedelta(minutes=MIN_AGE_MIN):
        key = cycle.strftime("%Y-%m-%dT%H:%M:%SZ")
        if any((key, s) not in existing for s in SITES):
            todo.append(cycle)
        cycle += timedelta(minutes=args.step)
    print(f"  Rows stored: {len(existing)}   Analyses to read: {len(todo)}")

    written = not_posted = failed = 0
    terrain_ok = False

    def work(c):
        try:
            return c, fetch_cycle(c, retrieved_at), None
        except Exception as e:                       # reported below, never hidden
            return c, None, e

    # Batches, so a long backfill keeps what it has if it is interrupted
    for n in range(0, len(todo), 480):
        rows = []
        with ThreadPoolExecutor(WORKERS) as pool:
            for c, got, err in pool.map(work, todo[n:n + 480]):
                if err is None:
                    if not terrain_ok:
                        check_terrain(c)
                        terrain_ok = True
                    rows += [r for r in got if (r["valid_time_utc"], r["site"]) not in existing]
                elif isinstance(err, NotPosted):
                    not_posted += 1
                    print(f"  -- {c:%Y-%m-%d %H:%MZ} not in the bucket")
                else:
                    failed += 1
                    print(f"  !! {c:%Y-%m-%d %H:%MZ} {type(err).__name__}: {err}")
        append_rows(rows)
        written += len(rows)
        if len(todo) > 480:
            print(f"  {min(n + 480, len(todo))}/{len(todo)} analyses read")
        for r in rows[-len(SITES):]:
            print(f"  OK {r['valid_time_utc']} {r['site']:<8} T={r['temp_f']}°F "
                  f"Td={r['dewpoint_f']}°F Wnd={r['wind_dir_deg']}°/{r['wind_speed_mph']}mph")

    print(f"\n  Written    : {written} rows")
    print(f"  Not posted : {not_posted}")
    print(f"  Failed     : {failed} (retried next run while inside the lookback)")
    # Turn the workflow red on an outage, but not for the odd missing file
    return 1 if written == 0 and (failed or not_posted > 8) else 0


if __name__ == "__main__":
    sys.exit(main())
