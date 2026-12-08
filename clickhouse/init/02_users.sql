CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash
    BY 'cf5069c465a1d8ea147a6f4e08ad4a268537712fbf12ae9c2174496076898d35';
GRANT SELECT ON default.events TO analyst_ro;
CREATE SETTINGS PROFILE IF NOT EXISTS analyst_limits;
ALTER SETTINGS PROFILE analyst_limits
    SETTINGS
        readonly = 1,
        max_memory_usage = 2000000000,
        max_execution_time = 30
    TO analyst_ro;
CREATE QUOTA IF NOT EXISTS analyst_hourly;
ALTER QUOTA analyst_hourly KEYED BY user_name
    FOR INTERVAL 1 HOUR MAX queries = 100 TO analyst_ro;
