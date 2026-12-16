-- Applied to both sba_a and sba_b. shows.remaining is used only by A (B keeps it in the grid).
DROP TABLE IF EXISTS reservations;
DROP TABLE IF EXISTS shows;
CREATE TABLE shows (
  id        BIGINT PRIMARY KEY,
  capacity  BIGINT NOT NULL,
  remaining BIGINT NOT NULL
);
CREATE TABLE reservations (
  id           UUID PRIMARY KEY,
  show_id      BIGINT NOT NULL,
  user_id      BIGINT NOT NULL,
  qty          INT NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL,                       -- when the sale happened (PU clock for B)
  persisted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp() -- when it reached the DB
);
CREATE INDEX reservations_show ON reservations(show_id);
