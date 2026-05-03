-- Keyspace and table for ALS top-K recommendations (run via cqlsh or scripts/init_cassandra_schema.py).
-- Example: Get-Content cassandra\init.cql -Raw | docker exec -i amazon-cassandra cqlsh

CREATE KEYSPACE IF NOT EXISTS amazon_rs
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE amazon_rs;

CREATE TABLE IF NOT EXISTS recommendations (
    user_id text PRIMARY KEY,
    recommended_items list<text>
);
