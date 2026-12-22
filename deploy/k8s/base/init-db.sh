#!/bin/sh
# Runs once, when the database volume is empty: both databases, the schema, and 100 shows to play with.
set -e
for db in sba_a sba_b; do
  createdb -U "$POSTGRES_USER" "$db"
  psql -v ON_ERROR_STOP=1 -q -U "$POSTGRES_USER" -d "$db" -f /schema.sql
  psql -v ON_ERROR_STOP=1 -q -U "$POSTGRES_USER" -d "$db" -c "INSERT INTO shows SELECT g, 1000, 1000 FROM generate_series(1,100) g"
done
