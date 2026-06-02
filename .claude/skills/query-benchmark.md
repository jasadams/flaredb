# Query Benchmark: Pinot vs FlareDB

Compare every dashboard query against both Pinot and FlareDB in production.
Each query runs 30 times, reports median and variance in a table.

Use when asked to "benchmark queries", "compare pinot vs flare", "query benchmark",
"run the benchmark", or "compare query performance".

## Instructions

Run every query listed below against both backends via kubectl port-forward or
direct cluster access. Use the Bash tool to execute curl commands.

### Setup

1. Port-forward both services (run in background):
```bash
kubectl port-forward svc/pinot-broker 18099:8099 -n data-pipeline &
kubectl port-forward svc/flaredb 28099:8099 -n data-pipeline &
```

2. Pinot endpoint: `http://localhost:18099/query/sql` — POST `{"sql": "..."}`
   Response includes `timeUsedMs` in the JSON response.

3. FlareDB endpoint: `http://localhost:28099/query/sql` — POST `{"sql": "..."}` with header `X-Include-Stats: true`
   Response includes `query_stats.elapsed_ms` in the JSON response.

### Execution

For each query below:
1. Run it 30 times against Pinot, collect `timeUsedMs` from each response
2. Run it 30 times against FlareDB, collect `query_stats.elapsed_ms` from each response
3. Calculate median and variance for each backend
4. Record whether results match (same row count, same values where deterministic)

Use a bash loop like:
```bash
for i in $(seq 1 30); do
  curl -s -X POST http://localhost:18099/query/sql \
    -H 'Content-Type: application/json' \
    -d '{"sql":"THE QUERY"}' | jq '.timeUsedMs'
done
```

For FlareDB:
```bash
for i in $(seq 1 30); do
  curl -s -X POST http://localhost:28099/query/sql \
    -H 'Content-Type: application/json' \
    -H 'X-Include-Stats: true' \
    -d '{"sql":"THE QUERY"}' | jq '.query_stats.elapsed_ms'
done
```

### Queries

Use a real tenant_id from the data (e.g. `acme-corp`). For user-specific queries,
first fetch a real canonical_id from: `SELECT canonical_id FROM profiles WHERE tenant_id = 'acme-corp' LIMIT 1`.
For event-specific queries, first fetch a real event_id and event_time from:
`SELECT event_id, event_time FROM events WHERE tenant_id = 'acme-corp' ORDER BY event_time DESC LIMIT 1`.

Compute time cutoffs dynamically:
- `{24h_ago}` = now minus 24 hours, formatted as `YYYY-MM-DD HH:MM:SS.000`
- `{7d_ago}` = now minus 7 days
- `{30d_ago}` = now minus 30 days
- `{90d_ago}` = now minus 90 days

#### Category 1: Global Stats (stats page)

```
Q01: SELECT COUNT(*) AS total_users FROM profiles
Q02: SELECT COUNT(*) AS total_events FROM events
Q03: SELECT DISTINCTCOUNTHLL(session_id) AS active_sessions FROM events WHERE event_time > '{30min_ago}'
```

#### Category 2: Tenant Overview

```
Q04: SELECT tenant_id, COUNT(*) as total_events FROM events GROUP BY tenant_id ORDER BY total_events DESC
Q05: SELECT tenant_id, COUNT(*) as unique_users FROM profiles GROUP BY tenant_id
Q06: SELECT tenant_id, COUNT(*) as total_events FROM events WHERE tenant_id = 'acme-corp' GROUP BY tenant_id
Q07: SELECT COUNT(*) as unique_users FROM profiles WHERE tenant_id = 'acme-corp'
Q08: SELECT DISTINCTCOUNTHLL(session_id) AS active_sessions FROM events WHERE tenant_id = 'acme-corp' AND event_time > '{30min_ago}'
```

#### Category 3: Time-Range Stats (per tenant, Day range)

```
Q09: SELECT COUNT(*) AS users FROM profiles WHERE last_seen > '{24h_ago}'
Q10: SELECT COUNT(*) AS sessions FROM sessions WHERE start_time >= '{24h_ago}'
Q11: SELECT COUNT(*) AS events FROM events WHERE event_time >= '{24h_ago}'
Q12: SELECT AVG(duration_sec) AS avg_duration_sec FROM sessions WHERE start_time >= '{24h_ago}' AND duration_sec > 0
```

#### Category 4: Time-Range Stats (per tenant, Week range)

```
Q13: SELECT COUNT(*) AS users FROM profiles WHERE last_seen > '{7d_ago}'
Q14: SELECT COUNT(*) AS sessions FROM sessions WHERE start_time >= '{7d_ago}'
Q15: SELECT COUNT(*) AS events FROM events WHERE event_time >= '{7d_ago}'
Q16: SELECT AVG(duration_sec) AS avg_duration_sec FROM sessions WHERE start_time >= '{7d_ago}' AND duration_sec > 0
```

#### Category 5: Time Series Charts (Day range)

```
Q17: SELECT event_hour AS time_bucket, event_type, COUNT(*) AS value FROM events WHERE event_time >= '{24h_ago}' GROUP BY time_bucket, event_type ORDER BY time_bucket ASC, event_type ASC LIMIT 480
Q18: SELECT event_hour AS time_bucket, DISTINCTCOUNTHLL(canonical_id) AS value FROM events WHERE event_time >= '{24h_ago}' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24
Q19: SELECT session_hour AS time_bucket, COUNT(*) AS value FROM sessions WHERE start_time >= '{24h_ago}' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24
Q20: SELECT session_hour AS time_bucket, AVG(duration_sec) AS value FROM sessions WHERE start_time >= '{24h_ago}' AND duration_sec > 0 GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 24
```

#### Category 6: Time Series Charts (Week range)

```
Q21: SELECT event_date AS time_bucket, event_type, COUNT(*) AS value FROM events WHERE event_time >= '{7d_ago}' GROUP BY time_bucket, event_type ORDER BY time_bucket ASC, event_type ASC LIMIT 140
Q22: SELECT event_date AS time_bucket, DISTINCTCOUNTHLL(canonical_id) AS value FROM events WHERE event_time >= '{7d_ago}' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7
Q23: SELECT session_date AS time_bucket, COUNT(*) AS value FROM sessions WHERE start_time >= '{7d_ago}' GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7
Q24: SELECT session_date AS time_bucket, AVG(duration_sec) AS value FROM sessions WHERE start_time >= '{7d_ago}' AND duration_sec > 0 GROUP BY time_bucket ORDER BY time_bucket ASC LIMIT 7
```

#### Category 7: Breakdown Charts

```
Q25: SELECT page_url AS label, COUNT(*) AS value FROM events WHERE event_time >= '{7d_ago}' AND page_url != '' GROUP BY label ORDER BY value DESC LIMIT 10
Q26: SELECT device_type AS label, COUNT(*) AS value FROM events WHERE event_time >= '{7d_ago}' AND device_type != '' GROUP BY label ORDER BY value DESC
Q27: SELECT browser AS label, COUNT(*) AS value FROM events WHERE event_time >= '{7d_ago}' AND browser != '' GROUP BY label ORDER BY value DESC LIMIT 10
Q28: SELECT country AS label, COUNT(*) AS value FROM events WHERE event_time >= '{7d_ago}' AND country != '' GROUP BY label ORDER BY value DESC LIMIT 10
```

#### Category 8: Tenant Event Summary

```
Q29: SELECT event_type, COUNT(*) as total_events FROM events WHERE tenant_id = 'acme-corp' GROUP BY event_type ORDER BY total_events DESC
```

#### Category 9: User List (pagination)

```
Q30: SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles WHERE tenant_id = 'acme-corp' ORDER BY last_seen DESC LIMIT 25
Q31: SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles WHERE tenant_id = 'acme-corp' ORDER BY last_seen DESC LIMIT 25 OFFSET 100
Q32: SELECT COUNT(*) AS total FROM profiles WHERE tenant_id = 'acme-corp'
Q33: SELECT tenant_id, canonical_id, first_seen, last_seen, total_events, total_sessions, page_views, clicks, logins, feature_uses, last_country, last_device, last_browser, events_1d, events_7d, events_30d, events_90d, sessions_1d, sessions_7d, sessions_30d, sessions_90d, avg_session_duration_sec FROM profiles ORDER BY first_seen DESC LIMIT 25
Q34: SELECT COUNT(*) AS total FROM profiles
```

#### Category 10: Event List

```
Q35: SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' ORDER BY event_time DESC LIMIT 50
Q36: SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_type = 'page_view' ORDER BY event_time DESC LIMIT 50
Q37: SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '{canonical_id}' ORDER BY event_time DESC LIMIT 50
```

#### Category 11: Event Detail (optimized — includes event_time)

```
Q38: SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND event_id = '{event_id}' AND event_time = '{event_time}' LIMIT 1
```

#### Category 12: Nearby Events (optimized — centered on event timestamp)

```
Q39: SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '{canonical_id}' AND event_time <= '{event_time}' ORDER BY event_time DESC LIMIT 25
Q40: SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '{canonical_id}' AND event_time > '{event_time}' ORDER BY event_time ASC LIMIT 25
```

#### Category 13: User Detail — Recent Events (optimized — time-bounded)

```
Q41: SELECT event_id, event_type, tenant_id, event_time, canonical_id, anonymous_id, user_id, page_url, device_type, browser, country FROM events WHERE tenant_id = 'acme-corp' AND canonical_id = '{canonical_id}' AND event_time >= '{7d_ago}' ORDER BY event_time DESC LIMIT 50
```

#### Category 14: Tenant Aggregate (group by dimension)

```
Q42: SELECT country as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND country != '' GROUP BY key ORDER BY count DESC LIMIT 100
Q43: SELECT device_type as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND device_type != '' GROUP BY key ORDER BY count DESC LIMIT 100
Q44: SELECT browser as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND browser != '' GROUP BY key ORDER BY count DESC LIMIT 100
Q45: SELECT page_url as key, COUNT(*) as count FROM events WHERE tenant_id = 'acme-corp' AND page_url != '' GROUP BY key ORDER BY count DESC LIMIT 100
```

### Report Format

Output a markdown table with columns:

```
| # | Category | Query | Pinot Median (ms) | Pinot Var | Flare Median (ms) | Flare Var | Ratio | Result Match |
```

Where:
- Ratio = Flare Median / Pinot Median (< 1.0 means FlareDB is faster)
- Result Match = ✓ if row counts match and deterministic values match, ✗ if not (with note)
- Variance = standard deviation in ms

Also output a summary:
- Total queries: N
- FlareDB faster: N (list query numbers)
- Pinot faster: N (list query numbers)
- Average ratio across all queries
- Worst FlareDB query (highest ratio)
- Best FlareDB query (lowest ratio)

### Notes

- FlareDB uses `DISTINCTCOUNTHLL` as a UDAF. Pinot uses the same function name. Results are approximate and may differ slightly — flag but don't count as mismatch.
- Some FlareDB queries may fail if features aren't implemented yet. Record the error and mark as N/A.
- Kill the port-forwards when done.
