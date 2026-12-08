# The source query supplies event_time, kind, user_id, country and integer cents.
insert_events_sql() {
    cat <<SQL
INSERT INTO events_seed (event_time, event_type, user_id, country, amount)
SELECT event_time, kind, user_id, country, toDecimal64(cents, 2) / 100
FROM ($1)
SETTINGS max_threads = 4
SQL
}
