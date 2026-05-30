#!/bin/bash
# FlareDB table setup for arcstream test environment.
# Paste these commands into the FlareDB REPL after starting `cargo run`.
#
# Prerequisites: docker compose up -d (Redpanda + Flink must be running)
# FlareDB: cargo run -- --data-dir /tmp/flaredb-arcstream
#
# NOTE: This script uses localhost:19092 (Redpanda's external port) for local
# development. In Docker Compose mode, the JSON config files use redpanda:9092
# (internal DNS) instead, and this script is not needed — use --load-tables.

cat << 'COMMANDS'
# ── Events table (append, star-tree indexed) ─────────────────────────
# Source: unified-events topic (from Identity Resolution Flink job)

.create events '[{"name":"event_id","type":"Utf8","nullable":false},{"name":"event_type","type":"Utf8","nullable":false},{"name":"tenant_id","type":"Utf8","nullable":false},{"name":"event_time","type":"Utf8","nullable":false},{"name":"canonical_id","type":"Utf8","nullable":false},{"name":"anonymous_id","type":"Utf8","nullable":true},{"name":"session_id","type":"Utf8","nullable":true},{"name":"user_id","type":"Utf8","nullable":true},{"name":"page_url","type":"Utf8","nullable":true},{"name":"device_type","type":"Utf8","nullable":true},{"name":"browser","type":"Utf8","nullable":true},{"name":"country","type":"Utf8","nullable":true},{"name":"referrer","type":"Utf8","nullable":true},{"name":"element_id","type":"Utf8","nullable":true},{"name":"feature_name","type":"Utf8","nullable":true},{"name":"os","type":"Utf8","nullable":true},{"name":"properties","type":"Utf8","nullable":true}]'

.transform events set '[{"source_column":"event_time","derived_column":"event_date","function":"DATE_FROM_STRING"},{"source_column":"event_time","derived_column":"event_hour","function":"HOUR_FROM_STRING"}]'

.inverted events set tenant_id,event_type,device_type,country

.bloom events set canonical_id

.index events set '{"dimensions_split_order":["tenant_id","event_date","country","event_type","device_type"],"metric_aggregations":[{"column":"*","functions":["COUNT"]},{"column":"session_id","functions":["DISTINCT_COUNT_HLL"]},{"column":"canonical_id","functions":["DISTINCT_COUNT_HLL"]}],"max_leaf_records":10000}'

.ingest unified-events events --brokers localhost:19092

# ── Profiles table (UPSERT on tenant_id + canonical_id) ─────────────
# Source: profile-updates topic (from Profile Updater Flink job)

.create profiles '[{"name":"canonical_id","type":"Utf8","nullable":false},{"name":"tenant_id","type":"Utf8","nullable":false},{"name":"user_id","type":"Utf8","nullable":true},{"name":"first_seen","type":"Int64","nullable":true},{"name":"last_seen","type":"Int64","nullable":true},{"name":"updated_at","type":"Int64","nullable":true},{"name":"total_events","type":"Int64","nullable":true},{"name":"total_sessions","type":"Int64","nullable":true},{"name":"events_1d","type":"Int64","nullable":true},{"name":"events_7d","type":"Int64","nullable":true},{"name":"events_30d","type":"Int64","nullable":true},{"name":"events_90d","type":"Int64","nullable":true},{"name":"sessions_1d","type":"Int64","nullable":true},{"name":"sessions_7d","type":"Int64","nullable":true},{"name":"sessions_30d","type":"Int64","nullable":true},{"name":"sessions_90d","type":"Int64","nullable":true},{"name":"avg_session_duration_sec","type":"Int64","nullable":true},{"name":"page_views","type":"Int64","nullable":true},{"name":"clicks","type":"Int64","nullable":true},{"name":"logins","type":"Int64","nullable":true},{"name":"feature_uses","type":"Int64","nullable":true},{"name":"last_page","type":"Utf8","nullable":true},{"name":"last_country","type":"Utf8","nullable":true},{"name":"last_device","type":"Utf8","nullable":true},{"name":"last_browser","type":"Utf8","nullable":true},{"name":"action","type":"Utf8","nullable":true},{"name":"timestamp","type":"Utf8","nullable":true},{"name":"trigger","type":"Utf8","nullable":true}]' --upsert '{"mode":"FULL","primary_key_columns":["tenant_id","canonical_id"]}'

.inverted profiles set tenant_id,last_country,last_device

.ingest profile-updates profiles --brokers localhost:19092

# ── Sessions table (append) ──────────────────────────────────────────
# Source: session-events topic (from Sessionization Flink job)

.create sessions '[{"name":"session_id","type":"Utf8","nullable":false},{"name":"canonical_id","type":"Utf8","nullable":false},{"name":"tenant_id","type":"Utf8","nullable":false},{"name":"start_time","type":"Utf8","nullable":false},{"name":"end_time","type":"Utf8","nullable":true},{"name":"duration_sec","type":"Int64","nullable":true},{"name":"event_count","type":"Int32","nullable":true},{"name":"device_type","type":"Utf8","nullable":true},{"name":"browser","type":"Utf8","nullable":true},{"name":"country","type":"Utf8","nullable":true}]'

.transform sessions set '[{"source_column":"start_time","derived_column":"session_date","function":"DATE_FROM_STRING"},{"source_column":"start_time","derived_column":"session_hour","function":"HOUR_FROM_STRING"}]'

.inverted sessions set tenant_id,canonical_id,device_type,country

.index sessions set '{"dimensions_split_order":["tenant_id","session_date","country","device_type"],"metric_aggregations":[{"column":"duration_sec","functions":["SUM"]},{"column":"event_count","functions":["SUM"]},{"column":"*","functions":["COUNT"]}],"max_leaf_records":10000}'

.ingest session-events sessions --brokers localhost:19092

# ── Verification queries ─────────────────────────────────────────────

-- Check events are flowing
SELECT COUNT(*) FROM events;

-- Events by tenant
SELECT tenant_id, COUNT(*) as cnt FROM events GROUP BY tenant_id;

-- Profiles (upsert dedup — should show unique users, not total updates)
SELECT COUNT(*) FROM profiles;
SELECT tenant_id, COUNT(*) as users FROM profiles GROUP BY tenant_id;

-- Sessions
SELECT COUNT(*) FROM sessions;

-- Star-tree aggregation (should be fast)
SELECT tenant_id, event_date, COUNT(*) as event_count FROM events GROUP BY tenant_id, event_date ORDER BY event_date DESC LIMIT 20;

-- Profile lookup
SELECT canonical_id, total_events, total_sessions, last_country FROM profiles WHERE tenant_id = 'acme-corp' ORDER BY total_events DESC LIMIT 10;
COMMANDS
