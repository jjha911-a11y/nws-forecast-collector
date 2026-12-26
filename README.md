# nws-forecast-collector
NWS hourly forecast collector for KLAS verification

## RTMA analysis
`collect_rtma.py` stores NOAA's 15-minute RTMA Rapid Update analysis for two grid
points, KLAS and downtown Las Vegas (36°10'07.0"N 115°09'24.5"W), in
`data/observations_rtma.csv`. The workflow runs 4x daily and refills any gap in
the last 48 hours. To backfill, run **Collect RTMA Analysis** from the Actions tab
with a start date (hourly steps are enough for most uses).
