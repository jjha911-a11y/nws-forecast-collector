#!/usr/bin/env python3
"""
METAR Collector for KLAS (Las Vegas)
=====================================
Fetches hourly METAR observations from the Aviation Weather Center API
(aviationweather.gov) and appends them to a growing CSV file.

Each run asks for everything the API still holds (15 days) and writes any
observations not already in the CSV. GitHub often starts scheduled runs hours
late, so a short lookback leaves gaps; this one refills them on the next run.

Source: https://aviationweather.gov/api/data/metar
  - Free, no API key required
  - Keeps 15 days of history
  - Returns clean pre-decoded JSON

Data model:
  One row per METAR observation. Each row joins to forecasts.csv on
  obs_time_utc date matching forecast_date (with lead_days = 0 for
  same-day verification, or join all leads for lead-time analysis).

Scheduled: runs alongside collect_forecast.py (4x daily).

Older gaps: `python collect_metar.py --fill-archive` adds any observation
missing since the first stored row, from Iowa State University's ASOS archive
(https://mesonet.agron.iastate.edu). Run it by hand; it is not scheduled.
"""

import argparse
import requests
import csv
import math
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone, date

# ── Configuration ──────────────────────────────────────────────────────────────
STATION     = "KLAS"
OUTPUT_FILE = "data/observations_metar.csv"
LOOKBACK_HOURS = 360 # all 15 days the API keeps, in one request (~400 rows)

AWC_BASE = "https://aviationweather.gov/api/data/metar"
IEM_BASE = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"
IEM_PAUSE_S = 30     # the archive refuses closely spaced requests
HEADERS  = {
    "User-Agent": "METAR-Collector/1.0 (github-actions; klas-verification)",
    "Accept":     "application/json",
}

# Cloud cover codes → sky cover percentage (oktas * 12.5%)
CLOUD_COVER = {"SKC": 0, "CLR": 0, "FEW": 19, "SCT": 44, "BKN": 75, "OVC": 100, "OVX": 100, "VV": 100}

CSV_COLUMNS = [
    # ── Identity ───────────────────────────────────────────────────────────────
    "obs_time_utc",          # observation timestamp (UTC ISO8601) — primary key
    "obs_date_utc",          # calendar date of observation (UTC YYYY-MM-DD)
    "obs_date_local",        # calendar date of observation (PDT/PST YYYY-MM-DD)
    "metar_type",            # METAR or SPECI
    "retrieved_at",          # when this script ran (UTC ISO8601)
    # ── Temperature & Dewpoint ─────────────────────────────────────────────────
    "temp_c",                # temperature °C
    "temp_f",                # temperature °F
    "dewpoint_c",            # dewpoint °C
    "dewpoint_f",            # dewpoint °F
    "relative_humidity",     # computed relative humidity %
    # ── Wind ──────────────────────────────────────────────────────────────────
    "wind_dir_deg",          # wind direction degrees (0 = calm/variable)
    "wind_dir_compass",      # wind direction cardinal
    "wind_speed_kt",         # wind speed knots
    "wind_speed_mph",        # wind speed mph
    "wind_gust_kt",          # wind gust knots (empty if no gust)
    "wind_gust_mph",         # wind gust mph (empty if no gust)
    # ── Visibility ────────────────────────────────────────────────────────────
    "visibility_sm",         # visibility statute miles ("10+" = unlimited)
    "visibility_sm_numeric", # visibility as number (10.0 for "10+")
    # ── Sky Cover ─────────────────────────────────────────────────────────────
    "sky_cover_pct",         # estimated sky cover % from cloud layers
    "ceiling_ft",            # ceiling height AGL feet (lowest BKN/OVC/VV layer)
    "cloud_layers",          # raw cloud layer string e.g. "FEW025 SCT080 BKN200"
    # ── Pressure ──────────────────────────────────────────────────────────────
    "altimeter_inhg",        # altimeter setting inHg
    "sea_level_pressure_mb", # sea level pressure mb
    # ── Precipitation ─────────────────────────────────────────────────────────
    "precip_1hr_in",         # 1-hour precipitation inches (trace = 0.001, as in CLI)
    "precip_3hr_in",         # 3-hour precipitation inches
    "precip_6hr_in",         # 6-hour precipitation inches
    "precip_24hr_in",        # 24-hour precipitation inches
    # ── Weather Phenomena ─────────────────────────────────────────────────────
    "wx_string",             # present weather string e.g. "-RA BR" "DU BLDU"
    "flight_category",       # VFR / MVFR / IFR / LIFR
    # ── Raw ───────────────────────────────────────────────────────────────────
    "raw_metar",             # complete raw METAR string
]


# ── Helpers ────────────────────────────────────────────────────────────────────
def c_to_f(c):
    if c is None: return None
    return round(c * 9/5 + 32, 1)

def kt_to_mph(kt):
    if kt is None: return None
    return round(kt * 1.15078, 1)

def compute_rh(temp_c, dewp_c):
    """Relative humidity % (August-Roche-Magnus approximation)."""
    try:
        t, td = float(temp_c), float(dewp_c)
    except (TypeError, ValueError):
        return None
    e = lambda x: math.exp(17.625 * x / (243.04 + x))
    return max(1, min(100, round(100 * e(td) / e(t))))

def altimeter_inhg(value):
    """The API reports the altimeter in hPa; convert it to inHg."""
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return round(value / 33.8639 if value > 100 else value, 2)

def degrees_to_compass(deg):
    if deg is None: return None
    try:
        deg = float(deg)
    except (TypeError, ValueError):
        return None   # handles "VRB" and other non-numeric values
    return ['N','NNE','NE','ENE','E','ESE','SE','SSE','S','SSW','SW','WSW','W','WNW','NW','NNW'][round(deg / 22.5) % 16]

def parse_visibility(vis_str):
    """Return (display_str, numeric_value) from AWC visibility field."""
    if vis_str is None: return None, None
    s = str(vis_str).strip()
    if s == "10+" or s == "10+SM":
        return "10+", 10.0
    try:
        return s, float(s)
    except ValueError:
        return s, None

def parse_clouds(cloud_list, cover=None):
    """
    Parse AWC clouds array: [{"cover": "FEW", "base": 2500}, ...]
    Returns (sky_cover_pct, ceiling_ft, cloud_layer_string).
    Ceiling = lowest BKN, OVC, or VV layer.
    A clear sky comes with no layers, only cover = "CLR" or "SKC".
    """
    if not cloud_list:
        return (0 if cover in ("CLR", "SKC") else None), None, ""

    sky_pct = 0
    ceiling = None
    layer_parts = []

    for layer in cloud_list:
        cover = (layer.get("cover") or "").upper()
        base  = layer.get("base")  # feet AGL, may be None

        if cover in CLOUD_COVER:
            pct = CLOUD_COVER[cover]
            sky_pct = max(sky_pct, pct)

        if cover in ("BKN", "OVC", "OVX", "VV") and base is not None:
            if ceiling is None or base < ceiling:
                ceiling = base

        if cover and cover not in ("SKC", "CLR", "NSC", "CAVOK"):
            if base is not None:
                layer_parts.append(f"{cover}{base:03d}" if base < 100000 else cover)
            else:
                layer_parts.append(cover)

    return sky_pct if sky_pct > 0 else 0, ceiling, " ".join(layer_parts)

def flight_category(vis_numeric, ceiling_ft):
    """Compute standard IFR flight category from visibility and ceiling."""
    if vis_numeric is None and ceiling_ft is None:
        return ""
    v = vis_numeric if vis_numeric is not None else 10.0
    c = ceiling_ft  if ceiling_ft  is not None else 99999

    if v >= 5 and c >= 3000:  return "VFR"
    if v >= 3 and c >= 1000:  return "MVFR"
    if v >= 1 and c >= 500:   return "IFR"
    return "LIFR"

def utc_to_local_date(utc_str):
    """Convert UTC ISO string to Las Vegas local date (PDT=-7, PST=-8)."""
    try:
        # Parse the UTC time
        dt = datetime.fromisoformat(utc_str.replace("Z", "+00:00"))
        # Determine offset: PDT (Mar 2nd Sun – Nov 1st Sun) = -7, else -8
        # Simple approximation: months 3-10 = PDT=-7, else PST=-8
        offset_hours = -7 if 3 <= dt.month <= 10 else -8
        local_hour = dt.hour + offset_hours
        local_date = dt.date()
        if local_hour < 0:
            from datetime import timedelta
            local_date = local_date - timedelta(days=1)
        return str(local_date)
    except Exception:
        return ""


# ── API fetch ──────────────────────────────────────────────────────────────────
def fetch_metars(hours=3, retries=3, timeout=20):
    """
    Fetch recent METARs from AWC API.
    Returns list of observation dicts.
    """
    url = f"{AWC_BASE}?ids={STATION}&format=json&hours={hours}"
    for attempt in range(1, retries + 1):
        try:
            print(f"    GET {url}  (attempt {attempt}/{retries})")
            resp = requests.get(url, headers=HEADERS, timeout=timeout)
            resp.raise_for_status()
            data = resp.json()
            # AWC returns a list directly
            if isinstance(data, list):
                return data
            # Or wrapped in a data key
            return data.get("data", data)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
            if attempt == retries: raise
            print(f"    Timeout — waiting 10s…"); time.sleep(10)
        except requests.exceptions.HTTPError:
            if attempt == retries or resp.status_code not in (500, 503): raise
            print(f"    HTTP {resp.status_code} — waiting 10s…"); time.sleep(10)


# ── Parse one METAR observation ────────────────────────────────────────────────
def parse_observation(ob, retrieved_at):
    """Convert one AWC METAR JSON object into a CSV row dict."""

    # Timestamp — AWC gives obsTime (epoch) and reportTime (string)
    obs_time_utc = ""
    obs_date_utc = ""
    obs_date_local = ""

    obs_epoch = ob.get("obsTime")
    if obs_epoch:
        dt = datetime.fromtimestamp(obs_epoch, tz=timezone.utc)
        obs_time_utc   = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        obs_date_utc   = dt.strftime("%Y-%m-%d")
        obs_date_local = utc_to_local_date(obs_time_utc)

    # Temperature
    temp_c  = ob.get("temp")
    dewp_c  = ob.get("dewp")
    temp_f  = c_to_f(temp_c)
    dewp_f  = c_to_f(dewp_c)
    rh      = compute_rh(temp_c, dewp_c)

    # Wind — wdir may be an int, float, or "VRB" (variable)
    wdir_raw = ob.get("wdir")
    wspd_kt  = ob.get("wspd")
    wgst_kt  = ob.get("wgst")

    # Normalise wdir: "VRB" → store as "VRB"; numeric → int
    if wdir_raw is None:
        wdir    = None
        compass = None
    elif str(wdir_raw).upper() == "VRB":
        wdir    = "VRB"
        compass = "VRB"
    else:
        try:
            wdir    = int(float(wdir_raw))
            compass = degrees_to_compass(wdir) if wdir != 0 else "CALM"
        except (TypeError, ValueError):
            wdir    = wdir_raw
            compass = None

    # Visibility
    vis_str, vis_num = parse_visibility(ob.get("visib"))

    # Clouds
    sky_pct, ceil_ft, cloud_str = parse_clouds(ob.get("clouds", []), ob.get("cover"))

    # Flight category (use AWC's if available, else compute)
    fc = ob.get("flightCategory") or flight_category(vis_num, ceil_ft)

    # Pressure
    altim = altimeter_inhg(ob.get("altim"))
    slp   = ob.get("slp")     # mb

    # Precip accumulations (may be None)
    def pn(val):
        if val is None or val == "": return ""
        try: val = float(val)
        except (TypeError, ValueError): return ""
        # A trace arrives as 0.005; store 0.001 like the CLI file, so it
        # can't be mistaken for a measurable 0.01
        return 0.001 if 0 < val < 0.0099 else round(val, 2)

    def v(val):
        return val if val is not None else ""

    return {
        "obs_time_utc":          obs_time_utc,
        "obs_date_utc":          obs_date_utc,
        "obs_date_local":        obs_date_local,
        "metar_type":            v(ob.get("metarType")),
        "retrieved_at":          retrieved_at,
        "temp_c":                v(temp_c),
        "temp_f":                v(temp_f),
        "dewpoint_c":            v(dewp_c),
        "dewpoint_f":            v(dewp_f),
        "relative_humidity":     v(rh),
        "wind_dir_deg":          v(wdir),      # int degrees, "VRB", or None
        "wind_dir_compass":      v(compass),   # cardinal, "VRB", "CALM", or None
        "wind_speed_kt":         v(wspd_kt),
        "wind_speed_mph":        v(kt_to_mph(wspd_kt)),
        "wind_gust_kt":          v(wgst_kt),
        "wind_gust_mph":         v(kt_to_mph(wgst_kt)),
        "visibility_sm":         v(vis_str),
        "visibility_sm_numeric": v(vis_num),
        "sky_cover_pct":         v(sky_pct),
        "ceiling_ft":            v(ceil_ft),
        "cloud_layers":          cloud_str,
        "altimeter_inhg":        v(altim),
        "sea_level_pressure_mb": v(slp),
        "precip_1hr_in":         pn(ob.get("precip")),
        "precip_3hr_in":         pn(ob.get("pcp3hr")),
        "precip_6hr_in":         pn(ob.get("pcp6hr")),
        "precip_24hr_in":        pn(ob.get("pcp24hr")),
        "wx_string":             v(ob.get("wxString")),
        "flight_category":       v(fc),
        "raw_metar":             v(ob.get("rawOb")),
    }


# ── Iowa State archive ─────────────────────────────────────────────────────────
def decode_raw(raw, obs_time, metar_type):
    """
    Decode a raw US METAR into the same fields the AWC API returns, so archive
    rows go through parse_observation() and match the rest of the file.
    """
    body, _, remarks = raw.partition(" RMK")
    num = lambda x: int(x) if float(x) == int(float(x)) else float(x)
    ob  = {"obsTime": int(obs_time.timestamp()), "metarType": metar_type,
           "rawOb": f"{metar_type} {raw}"}

    m = re.search(r" (\d{3}|VRB)(\d{2,3})(?:G(\d{2,3}))?(?:KT)?(?= )", body)
    if m:
        ob["wdir"] = "VRB" if m[1] == "VRB" else int(m[1])
        ob["wspd"] = int(m[2])
        if m[3]: ob["wgst"] = int(m[3])

    m = re.search(r" (M?)(?:(\d+) )?(\d+)(?:/(\d+))?SM\b", body)
    if m:
        vis = int(m[3]) / int(m[4] or 1) + int(m[2] or 0)
        ob["visib"] = "10+" if vis >= 10 else num(round(vis, 2))
        # Present weather sits between visibility and the first cloud group
        wx = re.split(r" (?:CLR|SKC|(?:FEW|SCT|BKN|OVC|VV)\d{3}|M?\d{2}/)", body[m.end():])[0]
        wx = re.sub(r"\bR\d{2}[LCR]?/\S+", "", wx).split()
        if wx: ob["wxString"] = " ".join(wx)

    ob["clouds"] = [{"cover": c, "base": int(b) * 100}
                    for c, b in re.findall(r" (FEW|SCT|BKN|OVC|VV)(\d{3})", body)]
    m = re.search(r" (CLR|SKC)\b", body)
    if m: ob["cover"] = m[1]

    # Tenths from the remarks when present, otherwise the whole-degree group
    m = re.search(r" T([01])(\d{3})([01])(\d{3})\b", remarks)
    if m:
        ob["temp"] = num((-1 if m[1] == "1" else 1) * int(m[2]) / 10)
        ob["dewp"] = num((-1 if m[3] == "1" else 1) * int(m[4]) / 10)
    else:
        m = re.search(r" (M?\d{2})/(M?\d{2})\b", body)
        if m: ob["temp"], ob["dewp"] = (int(x.replace("M", "-")) for x in m.groups())

    m = re.search(r" A(\d{4})\b", body)
    if m: ob["altim"] = int(m[1]) / 100
    m = re.search(r" SLP(\d{3})\b", remarks)
    if m: ob["slp"] = num(int(m[1]) / 10 + (900 if int(m[1]) >= 500 else 1000))

    # The API reports a trace as 0.005
    amount = lambda x: 0.005 if int(x) == 0 else int(x) / 100
    m = re.search(r" P(\d{4})\b", remarks)
    if m: ob["precip"] = amount(m[1])
    m = re.search(r" 6(\d{4})\b", remarks)
    if m: ob["pcp6hr" if (obs_time.hour + 1) % 6 == 0 else "pcp3hr"] = amount(m[1])
    m = re.search(r" 7(\d{4})\b", remarks)
    if m: ob["pcp24hr"] = amount(m[1])
    return ob


def fetch_archive(first_day):
    """All observations from first_day to now, as AWC-style dicts."""
    end, found = datetime.now(timezone.utc) + timedelta(days=1), {}
    for n, (code, kind) in enumerate((("3", "METAR"), ("4", "SPECI"))):
        if n: time.sleep(IEM_PAUSE_S)
        params = {
            "station": STATION[1:], "data": "metar", "tz": "Etc/UTC",
            "format": "onlycomma", "latlon": "no", "missing": "empty", "report_type": code,
            "year1": first_day.year, "month1": first_day.month, "day1": first_day.day,
            "year2": end.year, "month2": end.month, "day2": end.day,
        }
        for attempt in range(1, 5):
            resp = requests.get(IEM_BASE, params=params, headers={"User-Agent": HEADERS["User-Agent"]},
                                timeout=180)
            if resp.status_code not in (429, 503) or attempt == 4: break
            print(f"    Archive is busy — waiting {IEM_PAUSE_S * attempt}s…")
            time.sleep(IEM_PAUSE_S * attempt)
        resp.raise_for_status()
        rows = list(csv.DictReader(resp.text.splitlines()))
        if not rows or "metar" not in rows[0]:
            raise RuntimeError(f"unexpected archive reply: {resp.text[:200]!r}")
        print(f"  Archive returned {len(rows)} {kind} reports")
        for r in rows:
            raw = " ".join(r["metar"].split())
            if not raw.startswith(STATION + " "): continue
            when = datetime.strptime(r["valid"], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
            # A corrected report (COR) replaces the original for the same time
            if when not in found or " COR " in raw:
                found[when] = decode_raw(raw, when, kind)
    return [found[t] for t in sorted(found)]


# ── CSV helpers ────────────────────────────────────────────────────────────────
def ensure_output_file():
    os.makedirs("data", exist_ok=True)
    if not os.path.exists(OUTPUT_FILE) or os.path.getsize(OUTPUT_FILE) == 0:
        with open(OUTPUT_FILE, "w", newline="") as f:
            csv.DictWriter(f, fieldnames=CSV_COLUMNS).writeheader()
        print(f"  Created file with header: {OUTPUT_FILE}")
        return
    with open(OUTPUT_FILE, "r", newline="") as f:
        first_line = f.readline().strip()
    if first_line != ",".join(CSV_COLUMNS):
        print(f"  Header outdated — rewriting…")
        with open(OUTPUT_FILE, "r") as f:
            existing = f.read()
        with open(OUTPUT_FILE, "w", newline="") as f:
            csv.DictWriter(f, fieldnames=CSV_COLUMNS).writeheader()
            for line in existing.splitlines():
                if line and not line.startswith("obs_time_utc"):
                    f.write(line + "\n")
        print(f"  Header updated.")


def load_existing_timestamps():
    """Return set of obs_time_utc values already in the CSV."""
    seen = set()
    if not os.path.exists(OUTPUT_FILE):
        return seen
    with open(OUTPUT_FILE, newline="") as f:
        for row in csv.DictReader(f):
            t = row.get("obs_time_utc", "").strip()
            if t: seen.add(t)
    return seen


def repair_existing():
    """
    Correct rows stored before Dec 2026: humidity came from a wrong formula,
    altimeter_inhg held hPa, clear skies left sky_cover_pct blank, and a trace
    of rain (P0000, 60000 or 70000 in the raw report) was stored as 0.01. Only
    those columns are touched, and the file is rewritten only if something
    changes, so this is safe every run.
    """
    with open(OUTPUT_FILE, newline="") as f:
        rows = list(csv.DictReader(f))
    changed = 0
    for row in rows:
        rh, alt = compute_rh(row["temp_c"], row["dewpoint_c"]), altimeter_inhg(row["altimeter_inhg"])
        fixed = {
            "relative_humidity": row["relative_humidity"] if rh is None else str(rh),
            "altimeter_inhg":    row["altimeter_inhg"] if alt is None else str(alt),
        }
        if row["sky_cover_pct"] == "" and re.search(r" (CLR|SKC)\b", row["raw_metar"].partition(" RMK")[0]):
            fixed["sky_cover_pct"] = "0"
        remarks = row["raw_metar"].partition(" RMK")[2]
        for group, cols in (("P0000", ["precip_1hr_in"]), ("60000", ["precip_3hr_in", "precip_6hr_in"]),
                            ("70000", ["precip_24hr_in"])):
            if re.search(rf" {group}\b", remarks):
                fixed.update({c: "0.001" for c in cols if row[c] == "0.01"})
        if any(row[k] != val for k, val in fixed.items()):
            row.update(fixed)
            changed += 1
    if changed:
        tmp = OUTPUT_FILE + ".tmp"
        with open(tmp, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
        os.replace(tmp, OUTPUT_FILE)
    print(f"  Repaired rows: {changed}")


# ── Main ───────────────────────────────────────────────────────────────────────
def main(fill_archive=False):
    retrieved_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"METAR Collector — {STATION}")
    print(f"Output: {OUTPUT_FILE}")
    print(f"Retrieved at: {retrieved_at}")

    ensure_output_file()
    repair_existing()
    existing = load_existing_timestamps()
    print(f"  Existing observations in CSV: {len(existing)}")

    if fill_archive:
        if not existing: raise RuntimeError("no stored rows, so there are no gaps to fill")
        first = min(existing)
        print(f"  Filling gaps since {first} from the Iowa State archive…")
        start = datetime.fromisoformat(first.replace("Z", "+00:00"))
        observations = [ob for ob in fetch_archive(start) if ob["obsTime"] >= start.timestamp()]
    else:
        print(f"  Fetching last {LOOKBACK_HOURS} hours of METARs…")
        observations = fetch_metars(hours=LOOKBACK_HOURS)
        print(f"  Got {len(observations)} observations from API")

    written = 0
    skipped = 0

    with open(OUTPUT_FILE, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        for ob in observations:
            row = parse_observation(ob, retrieved_at)
            ts  = row.get("obs_time_utc", "")

            if not ts:
                print(f"  ?? Could not parse timestamp, skipping")
                continue

            if ts in existing:
                skipped += 1
                continue

            writer.writerow(row)
            existing.add(ts)
            written += 1

            # Print each new observation on one line
            wx = f"  {row['wx_string']}" if row.get('wx_string') else ""
            print(
                f"  OK {ts}  "
                f"T={row['temp_f']}°F  "
                f"Td={row['dewpoint_f']}°F  "
                f"RH={row['relative_humidity']}%  "
                f"Wnd={row['wind_speed_mph']}mph {row['wind_dir_compass']}  "
                f"Gst={row['wind_gust_mph'] or '—'}  "
                f"Vis={row['visibility_sm']}SM  "
                f"Sky={row['sky_cover_pct']}%  "
                f"{row['flight_category']}"
                f"{wx}"
            )

    print(f"\n  Written : {written}")
    print(f"  Skipped : {skipped} (already existed)")
    print(f"  Done.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="KLAS METAR collector")
    parser.add_argument("--fill-archive", action="store_true",
                        help="fill older gaps from the Iowa State archive")
    try:
        main(parser.parse_args().fill_archive)
    except requests.exceptions.RequestException as e:
        print(f"\nERROR: Network request failed: {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        import traceback
        traceback.print_exc()
        print(f"\nERROR: {e}", file=sys.stderr)
        sys.exit(1)
