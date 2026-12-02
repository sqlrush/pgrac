-- Run once with psql -X -v ON_ERROR_STOP=1 in a dedicated shared database.
BEGIN;
CREATE SCHEMA pingpong;
REVOKE ALL ON SCHEMA pingpong FROM PUBLIC;
CREATE TABLE pingpong.micro_heap (id integer, value bigint)
  WITH (autovacuum_enabled=false);
INSERT INTO pingpong.micro_heap SELECT i, 0 FROM generate_series(1,16) AS i;
CREATE TABLE pingpong.aux_mutate (id integer, value bigint, pad text)
  WITH (fillfactor=10, autovacuum_enabled=false);
INSERT INTO pingpong.aux_mutate SELECT i, 0, repeat('x',700) FROM generate_series(1,256) AS i;
CREATE FUNCTION pingpong.heap_step(regclass, integer) RETURNS void
  AS '$libdir/test_pgrac_aux_consumer', 'test_pgrac_micro_heap_lock_step' LANGUAGE C STRICT;
CREATE FUNCTION pingpong.aux_step(regclass, integer, integer) RETURNS void
  AS '$libdir/test_pgrac_aux_consumer', 'test_pgrac_aux_step' LANGUAGE C STRICT;
CREATE FUNCTION pingpong.trace_begin(regclass, integer, integer, bigint) RETURNS boolean
  AS '$libdir/test_pgrac_aux_consumer', 'test_pgrac_rx_trace_begin' LANGUAGE C STRICT;
CREATE FUNCTION pingpong.trace_seal(bigint) RETURNS boolean
  AS '$libdir/test_pgrac_aux_consumer', 'test_pgrac_rx_trace_seal' LANGUAGE C STRICT;
CREATE FUNCTION pingpong.trace_stats() RETURNS text
  AS '$libdir/test_pgrac_aux_consumer', 'test_pgrac_rx_trace_stats' LANGUAGE C STRICT;
CREATE FUNCTION pingpong.trace_export(bigint) RETURNS bytea
  AS '$libdir/test_pgrac_aux_consumer', 'test_pgrac_rx_trace_export' LANGUAGE C STRICT;
CREATE FUNCTION pingpong.trace_release(bigint) RETURNS boolean
  AS '$libdir/test_pgrac_aux_consumer', 'test_pgrac_rx_trace_release' LANGUAGE C STRICT;
CREATE FUNCTION pingpong.clock_ticks() RETURNS bigint
  AS '$libdir/test_pgrac_aux_consumer', 'test_pgrac_clock_ticks' LANGUAGE C STABLE;
-- Replace the body with the installed read-only counter provider when available.
-- NULL preserves unknown coverage for servers without PI instrumentation.
CREATE FUNCTION pingpong.pi_snapshot(regclass, integer, integer) RETURNS jsonb
  LANGUAGE sql STABLE STRICT AS 'SELECT NULL::jsonb';
COMMIT;
VACUUM (FREEZE, ANALYZE) pingpong.aux_mutate;
