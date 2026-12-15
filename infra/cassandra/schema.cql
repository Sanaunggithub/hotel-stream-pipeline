CREATE KEYSPACE IF NOT EXISTS hotel_stream
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS hotel_stream.destination_stats_by_minute (
    destination text,
    day date,
    window_start timestamp,
    searches bigint,
    bookings bigint,
    conversion_rate double,
    updated_at timestamp,
    PRIMARY KEY ((destination, day), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

CREATE TABLE IF NOT EXISTS hotel_stream.destinations_by_day (
    day date,
    destination text,
    PRIMARY KEY ((day), destination)
);
