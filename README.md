# MBTA Line Recovery

A small Flask app that charts how MBTA lines have recovered ridership compared with 2019.

Opening `/` serves a D3 page. The page calls `/line_recovery`, which reads the Snowflake table `line_recovery` and returns one row per line and year: total ridership, the 2019 baseline, and recovery percent. Checkboxes show or hide each line.

`sql/mbta_setup.sql` builds that table. Run it in Snowflake after the gated-station-entry CSV is loaded into the `raw_gse` table stage. The script cleans station and line names, sums ridership by line and year, and computes recovery as a percent of 2019 ridership. It then removes the Mattapan Line from the yearly and recovery tables.

## Run

```
pip install flask snowflake-connector-python
```

Copy `.env.example` to `.env` and fill in the Snowflake settings. `.env` is gitignored. The app reads these environment variables and exits with an error that names any that are missing:

- `SNOWFLAKE_USER`
- `SNOWFLAKE_PASSWORD`
- `SNOWFLAKE_ACCOUNT`
- `SNOWFLAKE_WAREHOUSE`
- `SNOWFLAKE_DATABASE`
- `SNOWFLAKE_SCHEMA`

Export them, then start the app:

```
set -a
source .env
set +a
python mbta.py
```

The app listens on http://127.0.0.1:5000/.
