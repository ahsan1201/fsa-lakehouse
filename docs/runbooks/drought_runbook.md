Runbook: Drought ingestion (FSA-110)
What it is
Pulls weekly drought % by state (8 states) from the U.S. Drought Monitor REST API.
Job: `fsa_daily_load`, task `fetch_drought` (notebook `notebooks/07_drought_api`), daily 9:00 AM ET.
Tables: `fsa.bronze.drought_raw` → `fsa.silver.drought_weekly` → `fsa.gold.drought_vs_payments`.
Bad rows go to `fsa.silver.drought_quarantine`.
Raw API responses: `/Volumes/fsa/landing/raw/drought_api/<run_id>/<STATE>.json`
Monitoring: the DROUGHT section of the 9:30 AM `fsa_daily_checks_alert` email.
USDM publishes a new map every Thursday (the map is dated the Tuesday before).
Rerunning is always safe. The MERGE on `state_code + map_date` never creates duplicates.
If something fails
1. Job email: `fetch_drought` failed
Open the failed run → click `fetch_drought` → read the error at the bottom.
Error	Meaning	What to do
`RetryError` / 429 / 5xx	USDM is down or rate-limiting us (already retried 3× in code + 1 job retry)	Check droughtmonitor.unl.edu. When it's back, click Repair run (re-runs `fetch_drought` and `gold`).
`HTTPError` 400 / 404	Our request is wrong: the API may have changed	Don't retry. Check the API docs, open a bug ticket.
`ValueError: Unexpected USDM response`	The API returned something other than a JSON list	Open the latest landing file to see what came back. Open a bug ticket.
Timeout (10 min)	A call hung	Repair run. If it repeats, treat it like "USDM down".
Note: when `fetch_drought` fails, `gold` is skipped that day (payment gold tables too). Repair run fixes both.
2. Alert: "Latest drought week is recent" = no
No new week has arrived for more than ~8 days after publication.
Check recent `fetch_drought` runs: did they succeed, and what did "MERGE → inserted" say?
Check the USDM site: holiday weeks can be published late.
If USDM published but we didn't load it: run `07_drought_api` by hand and read the "fetching X to Y" line.
3. Alert: "States with the latest week" ≠ 8
One state's API call returned nothing. Open that run's landing folder and check the state's file (`[]` = empty). Rerun `07_drought_api`.
4. Alert: duplicate state + week rows > 0
Should never happen: the MERGE or the dedupe is broken. Check recent code changes to `07_drought_api` / `drought.py`. Escalate.
5. Alert: drought rows in quarantine > 0
```sql
SELECT state_code, map_date, dq_errors, _source_file
FROM fsa.silver.drought_quarantine ORDER BY _ingest_ts DESC;
```
Usually bad source data. Decide whether to accept it or wait for a USDM correction (the 14-day overlap picks corrections up automatically).
6. Alert: gold rows ≠ drought weeks
Fan-out in the gold join (the `04_gold` assert also fails the job). Look for duplicate keys in `fsa.silver.drought_weekly` or a changed join.
Rebuild from scratch
Empty the silver table; the next run backfills from Oct 1 automatically:
```sql
TRUNCATE TABLE fsa.silver.drought_weekly;
```
Then run `07_drought_api` and `04_gold`.
Reading gold correctly
`d2_plus_pct` = % of the state in severe drought or worse (cumulative, never add levels).
`payments_complete = false` → payment data doesn't cover that week yet. A 0 there means "no data yet", not "nothing paid".
