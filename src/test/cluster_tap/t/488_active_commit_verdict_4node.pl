#!/usr/bin/env perl
# Author: SqlRush <sqlrush@gmail.com>
#-------------------------------------------------------------------------
#
# 488_active_commit_verdict_4node.pl
#	  Four-node real-path TAP test for the concurrent active-commit
#	  visibility verdict window:
#
#	  1. Prime origin (node0) so at least one horizon-gated recycle has
#	     occurred and retention_max_recycle_horizon (H_old) > 0 with
#	     retention_off_recycle_count == 0.
#	  2. Advance node1's SCN clock to >= H_old and pin a REPEATABLE READ
#	     snapshot Q on node1 (Q.read_scn >= H_old).
#	  3. Start an uncommitted transaction T on node0 performing UPDATE,
#	     DELETE, and INSERT on c1_target so T's durable TT slot is still
#	     TT_SLOT_ACTIVE.
#	  4. Issue a scan under snapshot Q on node1 so origin LMS runs
#	     lms_resolve_own_xid_verdict_observed() and reaches
#	     CLUSTER_TT_DURABLE_RECYCLED_ZERO_MATCH.  Arm
#	     cluster-lms-verdict-zero-match-before-clog:sleep on node0 so
#	     LMS pauses right after the durable TT scan returns 0-match and
#	     before any post-scan CLOG sampling.
#	  5. Once node0 logs the pause for T's exact raw xid, commit T on
#	     node0 strictly inside the pause window (commit_scn > Q.read_scn).
#	  6. Assert that Q completes with zero SQL errors (no 53R97), never
#	     observes T as visible (no false-visible UPDATE/INSERT), never
#	     treats T's DELETE as committed (no false-invisible DELETE),
#	     resolves T via COMMITTED_EXACT (rtvis_verdict_exact_count >= +1),
#	     never consumes a forged COMMITTED_BELOW_HORIZON bound
#	     (rtvis_verdict_below_horizon_count delta == 0), and triggers zero
#	     verdict refusals/denials on either node.
#
# Portions Copyright (c) 2026, pgrac contributors
#
# IDENTIFICATION
#	  src/test/cluster_tap/t/488_active_commit_verdict_4node.pl
#
#-------------------------------------------------------------------------

use strict;
use warnings;

use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);

my $INJECT_POINT = 'cluster-lms-verdict-zero-match-before-clog';

# Default 2s pause leaves wide margin for local COMMIT (typically <50ms)
# while staying well below reader's 15s cluster.gcs_reply_timeout_ms.
my $VERDICT_SLEEP_US = $ENV{PGRAC_T488_VERDICT_SLEEP_US} // 2_000_000;
die "invalid PGRAC_T488_VERDICT_SLEEP_US: $VERDICT_SLEEP_US"
  unless $VERDICT_SLEEP_US =~ /^[1-9][0-9]*$/
  && $VERDICT_SLEEP_US >= 200_000
  && $VERDICT_SLEEP_US <= 10_000_000;

my $PRIME_TIMEOUT_S = $ENV{PGRAC_T488_PRIME_TIMEOUT_S} // 45;
die "invalid PGRAC_T488_PRIME_TIMEOUT_S: $PRIME_TIMEOUT_S"
  unless $PRIME_TIMEOUT_S =~ /^[1-9][0-9]*$/ && $PRIME_TIMEOUT_S <= 300;

my $PAUSE_WAIT_S = $ENV{PGRAC_T488_PAUSE_WAIT_S} // 30;
die "invalid PGRAC_T488_PAUSE_WAIT_S: $PAUSE_WAIT_S"
  unless $PAUSE_WAIT_S =~ /^[1-9][0-9]*$/ && $PAUSE_WAIT_S <= 180;

my $SQL_TIMEOUT_S       = 60;
my $STATE_SQL_TIMEOUT_S = 30;
my $SCN_LOCAL_MASK      = '72057594037927935';    # (1 << 56) - 1
my $PRE2_DIR            = "$FindBin::RealBin/../pre2";

sub log_size
{
	my ($node) = @_;
	my $sz = -s $node->logfile;
	return defined($sz) ? $sz : 0;
}

sub read_log_since
{
	my ($node, $offset) = @_;
	my $path = $node->logfile;
	return '' unless -f $path;
	open(my $fh, '<', $path) or die "open $path: $!";
	binmode($fh);
	my $size = -s $fh;
	$size   = 0 unless defined($size);
	$offset = 0 if !defined($offset) || $offset < 0;
	if ($offset > $size)
	{
		close($fh);
		return '';
	}
	seek($fh, $offset, 0) or die "seek $path to $offset: $!";
	local $/ = undef;
	my $data = <$fh>;
	close($fh) or die "close $path: $!";
	return defined($data) ? $data : '';
}

sub wait_log_since
{
	my ($node, $offset, $pattern, $seconds) = @_;
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $seconds;
	my $chunk    = '';
	while (1)
	{
		$chunk = read_log_since($node, $offset);
		return $chunk if $chunk =~ $pattern;
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.02);
	}
	return $chunk;
}

sub log_tail_excerpt
{
	my ($node, $max_bytes) = @_;
	$max_bytes //= 4096;
	my $path = $node->logfile;
	return '(logfile missing)' unless -f $path;
	open(my $fh, '<', $path) or return "(open failed: $!)";
	binmode($fh);
	my $size = -s $fh;
	$size = 0 unless defined($size);
	my $start = $size > $max_bytes ? $size - $max_bytes : 0;
	seek($fh, $start, 0);
	local $/ = undef;
	my $data = <$fh>;
	close($fh);
	return defined($data) ? $data : '';
}

sub cluster_state_map
{
	my ($node, @categories) = @_;
	my $in_list = join(', ', map { "'$_'" } @categories);
	my $out     = $node->safe_psql(
		'postgres',
		"SELECT category || '|' || key || '|' || value "
		  . "FROM pg_cluster_state WHERE category IN ($in_list)",
		timeout => $STATE_SQL_TIMEOUT_S);
	my %map;
	for my $line (split /\r?\n/, $out)
	{
		next unless length($line);
		my ($cat, $key, $val) = split /\|/, $line, 3;
		next unless defined($cat) && defined($key) && defined($val);
		$map{"$cat.$key"} = $val;
	}
	return \%map;
}

sub safe_cluster_state_map
{
	my ($node, @categories) = @_;
	my $map;
	my $ok = eval {
		$map = cluster_state_map($node, @categories);
		1;
	};
	my $err = $ok ? '' : ($@ // 'unknown error');
	chomp($err);
	return ($map, $err);
}

sub require_int_metric
{
	my ($map, $key) = @_;
	die "missing pg_cluster_state metric $key" unless exists $map->{$key};
	my $v = $map->{$key};
	die "non-numeric pg_cluster_state metric $key=$v"
	  unless defined($v) && $v =~ /^-?[0-9]+$/;
	return $v + 0;
}

sub format_metric_delta
{
	my ($before, $after, $after_err, $key) = @_;
	return "(unavailable: $after_err)" unless defined($after);
	return "(missing $key)"
	  unless exists($before->{$key}) && exists($after->{$key});
	my $b = $before->{$key};
	my $a = $after->{$key};
	return "(non-numeric $b->$a)"
	  unless $b =~ /^-?[0-9]+$/ && $a =~ /^-?[0-9]+$/;
	return sprintf('%d (%d->%d)', $a - $b, $b, $a);
}

sub immediate_stop_cluster
{
	my ($cluster) = @_;
	return unless defined($cluster) && $cluster->{running};

	my @members = $cluster->nodes;
	my %stopped_by_id;

	my $py_helper = <<'PY';
import json
import os
import shutil
import sys
from pathlib import Path

pre2_dir = sys.argv[1]
sys.path.insert(0, pre2_dir)
from blackbox import BlackBox

layout = json.load(sys.stdin)
bindir = os.environ.get('PGRAC_PRE2_BINDIR')
if not bindir:
    pg_ctl = shutil.which('pg_ctl')
    if not pg_ctl:
        raise RuntimeError('pg_ctl is unavailable for immediate stop')
    bindir = str(Path(pg_ctl).parent)

profile_path = os.environ.get('PGRAC_PRE2_ENTRY_FILE')
profile = json.loads(Path(profile_path).read_text()) if profile_path else None
driver_class = BlackBox
if profile and profile.get('fixture', {}).get('kind') == 'local-cohort-v1':
    from cohort_entry import CohortEntry
    driver_class = CohortEntry

driver = driver_class(layout, bindir, profile)
driver.phase_budget(45.0)
results = []
for node in layout.get('nodes', []):
    entry = {'id': node['id'], 'stopped': False, 'rc': -1, 'error': ''}
    try:
        res = driver.command(
            'pg_ctl',
            ['stop', '-D', node['data_dir'], '-m', 'immediate', '-w', '-t', '10'],
            check=False,
            seconds=15,
        )
        entry['rc'] = res.returncode
        entry['stopped'] = (res.returncode == 0) or driver.is_stopped(node)
        if not entry['stopped']:
            entry['error'] = (res.stderr or res.stdout or '').strip()
    except Exception as exc:
        entry['error'] = str(exc)
    results.append(entry)

print(json.dumps({'results': results}))
PY

	my $layout_json = encode_json($cluster->{layout});
	my ($py_out, $py_err) = ('', '');
	my $py_ok = eval {
		run(
			[ $ENV{PYTHON} // 'python3', '-c', $py_helper, $PRE2_DIR ],
			'<',  \$layout_json,
			'>',  \$py_out,
			'2>', \$py_err,
			timeout(50));
	};
	my $py_eval_err = $@ // '';
	if ($py_ok && length($py_out))
	{
		my $decoded = eval { decode_json($py_out) };
		if (ref($decoded) eq 'HASH' && ref($decoded->{results}) eq 'ARRAY')
		{
			for my $entry (@{ $decoded->{results} })
			{
				my $id = $entry->{id};
				next unless defined($id) && $id >= 0 && $id < @members;
				if ($entry->{stopped})
				{
					$stopped_by_id{$id} = 1;
					$members[$id]->_update_pid(0);
				}
				else
				{
					diag(sprintf(
						'PRE2 adapter immediate stop for node%d returned rc=%d err=%s',
						$id, $entry->{rc} // -1, $entry->{error} // ''));
				}
			}
		}
		else
		{
			diag(
				"PRE2 adapter immediate stop returned invalid JSON: $py_out (err=$py_err)"
			);
		}
	}
	else
	{
		diag(
			"PRE2 adapter immediate stop helper failed (err=$py_eval_err stderr=$py_err)"
		);
	}

	for my $idx (0 .. $#members)
	{
		next if $stopped_by_id{$idx};
		my $fallback_ok = eval {
			local $ENV{PATH} = (
				defined($ENV{PGRAC_PRE2_BINDIR})
				  && -d $ENV{PGRAC_PRE2_BINDIR})
			  ? "$ENV{PGRAC_PRE2_BINDIR}:$ENV{PATH}"
			  : $ENV{PATH};
			$members[$idx]->stop('immediate', fail_ok => 1);
		};
		my $fb_err = $@ // '';
		diag("fallback immediate stop for node$idx failed: $fb_err")
		  unless $fallback_ok;
	}
	$cluster->{running} = 0;
}

sub local_scn_from_sql
{
	my ($node) = @_;
	my $v = $node->safe_psql(
		'postgres',
		"SELECT (cluster_scn_current()::bigint & $SCN_LOCAL_MASK)::text",
		timeout => $STATE_SQL_TIMEOUT_S);
	die "unexpected local SCN value from node: $v"
	  unless defined($v) && $v =~ /^[0-9]+$/;
	return $v + 0;
}

my $cluster;
my $writer;
my $reader;
my $normal_stop_done = 0;

END {
	my $saved_exit = $?;
	eval { $writer->quit if defined($writer); };
	eval { $reader->quit if defined($reader); };
	if (defined($cluster) && $cluster->{running} && !$normal_stop_done)
	{
		eval { immediate_stop_cluster($cluster); };
		diag("END immediate_stop_cluster failed: $@") if $@;
	}
	$? = $saved_exit;
}

# ============================================================
# Setup: Start 4-node PRE2 cluster with node0 verdict pause armed
# ============================================================

$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'active_commit_verdict',
	nodes               => 4,
	blackbox            => 1,
	required_operations => [],
	extra_conf          => [
		'autovacuum = off',
		'log_error_verbosity = verbose',
		'cluster.lms_workers = 2',
		'cluster.undo_cleaner_interval_ms = 200',
	],
);

my @nodes = $cluster->nodes;
my ($node0, $node1, $node2, $node3) = @nodes;

# Arm the verdict zero-match pause only on node0 before startup so postmaster
# populates the process-local injection registry and node0 LMS workers inherit
# it on fork without affecting startup or peer nodes.
$node0->append_conf('postgresql.conf',
	"cluster.injection_points = '$INJECT_POINT:sleep:$VERDICT_SLEEP_US'\n");

$cluster->start_cluster;

for my $idx (0 .. 3)
{
	my $n         = $nodes[$idx];
	my $guc_check = $n->safe_psql(
		'postgres',
		q{SELECT current_setting('cluster.shared_config') || '|' ||
			current_setting('cluster.shared_catalog') || '|' ||
			current_setting('cluster.xid_striping') || '|' ||
			current_setting('cluster.crossnode_runtime_visibility') || '|' ||
			current_setting('cluster.undo_retention_horizon_enabled') || '|' ||
			current_setting('cluster.undo_gcs_coherence') || '|' ||
			current_setting('cluster.lms_workers')},
		timeout => $STATE_SQL_TIMEOUT_S);
	is($guc_check, 'on|on|on|on|on|on|2',
		"node$idx runs 4-node shared config with runtime visibility, retention, and 2 LMS workers"
	);
}

my $armed_guc = $node0->safe_psql('postgres',
	q{SHOW cluster.injection_points}, timeout => $STATE_SQL_TIMEOUT_S);
is($armed_guc, "$INJECT_POINT:sleep:$VERDICT_SLEEP_US",
	'node0 carries armed verdict pause injection GUC');

my $startup_log = read_log_since($node0, 0);
my $inject_known =
  ok($startup_log !~ /unknown cluster injection point.*$INJECT_POINT/i,
	"node0 registered injection point $INJECT_POINT without unknown-point warning"
  );
my @startup_pauses =
  ($startup_log =~ /cluster injection pause: \Q$INJECT_POINT\E/g);
is(scalar(@startup_pauses), 0,
	"shared_start SELECT 1 probe triggered zero $INJECT_POINT pauses on node0");
if (!$inject_known)
{
	diag(
		"Binary does not register $INJECT_POINT yet; stopping cluster cleanly."
	);
	diag("node0 log tail:\n" . log_tail_excerpt($node0));
	$cluster->stop_cluster;
	$normal_stop_done = 1;
	undef $cluster;
	done_testing();
	exit 0;
}

# ============================================================
# Phase 1: Seed frozen target rows and churn table across 4 nodes
# ============================================================

$node0->safe_psql(
	'postgres',
	q{
		CREATE TABLE c1_target (
			id  int PRIMARY KEY,
			v   int NOT NULL,
			tag text NOT NULL
		);
		INSERT INTO c1_target VALUES
			(1, 1, 'seed_update'),
			(2, 1, 'seed_delete');
		CREATE TABLE c1_churn (
			id      serial PRIMARY KEY,
			payload text NOT NULL
		);
		VACUUM (FREEZE) c1_target;
		CHECKPOINT;
	},
	timeout => $SQL_TIMEOUT_S);

my $expected_seed = "1|1|seed_update\n2|1|seed_delete";
for my $idx (0 .. 3)
{
	my $got = $nodes[$idx]->safe_psql(
		'postgres',
		'SELECT id, v, tag FROM c1_target ORDER BY id',
		timeout => $SQL_TIMEOUT_S);
	is($got, $expected_seed, "node$idx observes frozen seed rows");
}

# ============================================================
# Phase 2: Prime gated recycle on node0 so retention_max_recycle_horizon > 0
# ============================================================

for my $i (1 .. 12)
{
	$node0->safe_psql(
		'postgres',
		"INSERT INTO c1_churn (payload) VALUES ('prime_$i')",
		timeout => $SQL_TIMEOUT_S);
}

my $primed_horizon_raw   = 0;
my $primed_horizon_local = 0;
my $primed_recycle_cnt   = 0;
my $primed_off_cnt       = 0;
my $prime_deadline       = clock_gettime(CLOCK_MONOTONIC) + $PRIME_TIMEOUT_S;
my $poll_iter            = 0;

while (1)
{
	# Keep peer snapshots short without reading unfrozen churn rows (whose
	# evicted/recycled xids would trigger premature 2s verdict sleeps on node0).
	if (($poll_iter % 4) == 0)
	{
		for my $peer ($node1, $node2, $node3)
		{
			$peer->safe_psql('postgres', 'SELECT count(*) FROM c1_target',
				timeout => $SQL_TIMEOUT_S);
		}
	}
	if ($poll_iter > 0 && ($poll_iter % 12) == 0)
	{
		$node0->safe_psql(
			'postgres',
			"INSERT INTO c1_churn (payload) VALUES ('prime_tick_$poll_iter')",
			timeout => $SQL_TIMEOUT_S);
	}

	my $prime_row = $node0->safe_psql(
		'postgres',
		"SELECT "
		  . "COALESCE((SELECT value::bigint FROM pg_cluster_state WHERE category = 'undo' AND key = 'retention_max_recycle_horizon'), 0)::text || '|' || "
		  . "COALESCE((SELECT (value::bigint & $SCN_LOCAL_MASK) FROM pg_cluster_state WHERE category = 'undo' AND key = 'retention_max_recycle_horizon'), 0)::text || '|' || "
		  . "COALESCE((SELECT value::bigint FROM pg_cluster_state WHERE category = 'undo' AND key = 'retention_recycle_count'), 0)::text || '|' || "
		  . "COALESCE((SELECT value::bigint FROM pg_cluster_state WHERE category = 'undo' AND key = 'retention_off_recycle_count'), 0)::text",
		timeout => $STATE_SQL_TIMEOUT_S);
	($primed_horizon_raw, $primed_horizon_local, $primed_recycle_cnt,
		$primed_off_cnt)
	  = split /\|/, $prime_row;

	last
	  if defined($primed_horizon_local)
	  && $primed_horizon_local > 0
	  && $primed_recycle_cnt > 0;
	last if clock_gettime(CLOCK_MONOTONIC) >= $prime_deadline;

	$poll_iter++;
	sleep(0.5);
}

cmp_ok($primed_horizon_local, '>', 0,
	"node0 primed valid retention_max_recycle_horizon (raw=$primed_horizon_raw local=$primed_horizon_local)"
);
cmp_ok($primed_recycle_cnt, '>', 0,
	"node0 recorded gated recycle count ($primed_recycle_cnt)");
is($primed_off_cnt, 0,
	'node0 retention_off_recycle_count stays zero throughout priming');

# ============================================================
# Phase 3: Advance node1 SCN >= H_old and pin REPEATABLE READ snapshot Q
# ============================================================

for my $i (1 .. 2)
{
	$node0->safe_psql(
		'postgres',
		"INSERT INTO c1_churn (payload) VALUES ('clock_sync_$i')",
		timeout => $SQL_TIMEOUT_S);
}

# Freeze c1_churn locally on node0 before node1 reads it so node1 pulls the
# freshly written page to observe node0's latest SCN (>= H_old) without issuing
# remote verdict RPCs for recycled churn xids.
$node0->safe_psql('postgres', 'VACUUM (FREEZE) c1_churn',
	timeout => $SQL_TIMEOUT_S);

my $node1_local_scn = 0;
my $sync_deadline   = clock_gettime(CLOCK_MONOTONIC) + 15;
while (1)
{
	$node1->safe_psql('postgres', 'SELECT count(*) FROM c1_churn',
		timeout => $SQL_TIMEOUT_S);
	$node1_local_scn = local_scn_from_sql($node1);
	last if $node1_local_scn >= $primed_horizon_local;
	last if clock_gettime(CLOCK_MONOTONIC) >= $sync_deadline;
	sleep(0.2);
}

cmp_ok($node1_local_scn, '>=', $primed_horizon_local,
	"node1 local SCN ($node1_local_scn) is at or above primed H_old ($primed_horizon_local)"
);

$reader = $node1->background_psql(
	'postgres',
	timeout       => 120,
	on_error_stop => 0,
	extra_params  => [ '-v', 'VERBOSITY=verbose' ],
);
$reader->query_safe('SET cluster.gcs_reply_timeout_ms = 15000');
$reader->query_safe('SET enable_indexonlyscan = off');
$reader->query_safe('SET enable_indexscan = off');
$reader->query_safe('SET enable_bitmapscan = off');
$reader->query_safe('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ');
my $snap_initial =
  $reader->query_safe('SELECT id, v, tag FROM c1_target ORDER BY id');
is($snap_initial, $expected_seed,
	'node1 pinned REPEATABLE READ snapshot Q sees seed rows before T modifies c1_target'
);

# ============================================================
# Phase 4: Start uncommitted writer T on node0 (UPDATE + DELETE + INSERT)
# ============================================================

$writer = $node0->background_psql('postgres', timeout => 120);
$writer->query_safe('BEGIN');
$writer->query_safe(
	"UPDATE c1_target SET v = 2, tag = 'uncommitted_update' WHERE id = 1");
$writer->query_safe('DELETE FROM c1_target WHERE id = 2');
$writer->query_safe(
	"INSERT INTO c1_target VALUES (3, 3, 'uncommitted_insert')");
my $txid = $writer->query_safe(
	'SELECT (txid_current()::bigint % 4294967296)::text');
like($txid, qr/^[1-9][0-9]*$/,
	"captured uncommitted node0 writer raw xid ($txid)");

# ============================================================
# Phase 5: Pause origin verdict after TT 0-match, commit T inside window
# ============================================================

my $n0_log_off = log_size($node0);
my $pre_phase5_log = read_log_since($node0, 0);
my @pre_phase5_pauses =
  ($pre_phase5_log =~ /cluster injection pause: \Q$INJECT_POINT\E/g);
is(scalar(@pre_phase5_pauses), 0,
	"Phases 0-4 triggered zero premature $INJECT_POINT pauses on node0");
my $n0_before  = cluster_state_map($node0, 'cr', 'undo');
my $n1_before  = cluster_state_map($node1, 'cr', 'undo');

# Trigger node1 scan under pinned snapshot Q while T is still uncommitted.
my $pre_out = $reader->query_until(
	qr/^C1_READ_SENT$/m,
	"\\echo C1_READ_SENT\n"
	  . "SELECT id, v, tag FROM c1_target ORDER BY id;\n");
$pre_out =~ s/\A.*?^C1_READ_SENT\r?\n//ms;

my $pause_re =
  qr/cluster injection pause: \Q$INJECT_POINT\E xid=$txid\b/;
my $pause_chunk = wait_log_since($node0, $n0_log_off, $pause_re, $PAUSE_WAIT_S);
my $pause_hit = ok($pause_chunk =~ $pause_re,
	"node0 LMS paused at $INJECT_POINT for active xid=$txid after durable TT 0-match"
);
my $pause_seen = clock_gettime(CLOCK_MONOTONIC);

if (!$pause_hit)
{
	diag("node0 log since offset $n0_log_off:\n$pause_chunk");
	diag("node1 log tail:\n" . log_tail_excerpt($node1));
	eval { $writer->query('ROLLBACK'); $writer->quit; };
	undef $writer;
	eval { $reader->query('ROLLBACK'); $reader->quit; };
	undef $reader;
	my $stopped_ok = eval {
		$cluster->stop_cluster;
		$normal_stop_done = 1;
		1;
	};
	diag("stop_cluster on pause miss failed: $@") unless $stopped_ok;
	undef $cluster if $normal_stop_done;
	done_testing();
	exit 0;
}

# Commit T on node0 strictly inside the pause window.
$writer->query_safe('COMMIT');
my $commit_elapsed = clock_gettime(CLOCK_MONOTONIC) - $pause_seen;
my $sleep_s        = $VERDICT_SLEEP_US / 1_000_000.0;

cmp_ok($commit_elapsed, '<', $sleep_s,
	sprintf(
		'node0 writer T (xid=%s) committed inside pause window (%.3fs < %.3fs)',
		$txid, $commit_elapsed, $sleep_s));

# Collect node1 query output/error and cleanly close snapshot Q's transaction.
my ($tail_out, $had_err) = $reader->query('ROLLBACK');
my $reader_err = $reader->{stderr} // '';
$reader->{stderr} = '';

my $reader_out = $pre_out . $tail_out;
$reader_out =~ s/\r\n/\n/g;
$reader_out =~ s/\A\n+//;
$reader_out =~ s/\n+\z//;

my $phase5_log = read_log_since($node0, $n0_log_off);
my @pause_hits = ($phase5_log =~ /$pause_re/g);
is(scalar(@pause_hits), 1,
	"node0 LMS paused at $INJECT_POINT exactly once for xid=$txid (rescan did not re-sleep)"
);

my ($n0_after, $n0_after_err) = safe_cluster_state_map($node0, 'cr', 'undo');
my ($n1_after, $n1_after_err) = safe_cluster_state_map($node1, 'cr', 'undo');

ok(defined($n0_after) && defined($n1_after),
	'captured post-window pg_cluster_state snapshots on node0 and node1');

if (defined($n0_after) && defined($n1_after))
{
	my $wire_delta =
	  require_int_metric($n1_after, 'cr.rtvis_verdict_wire_count') -
	  require_int_metric($n1_before, 'cr.rtvis_verdict_wire_count');
	my $exact_delta =
	  require_int_metric($n1_after, 'cr.rtvis_verdict_exact_count') -
	  require_int_metric($n1_before, 'cr.rtvis_verdict_exact_count');
	my $below_delta =
	  require_int_metric($n1_after, 'cr.rtvis_verdict_below_horizon_count') -
	  require_int_metric($n1_before, 'cr.rtvis_verdict_below_horizon_count');
	my $failclosed_delta =
	  require_int_metric($n1_after, 'cr.rtvis_verdict_failclosed_count') -
	  require_int_metric($n1_before, 'cr.rtvis_verdict_failclosed_count');
	my $zero_refuse_delta =
	  require_int_metric($n0_after, 'cr.vis53r97_leg_zero_match_refuse_count')
	  - require_int_metric($n0_before,
		'cr.vis53r97_leg_zero_match_refuse_count');
	my $denied_delta =
	  require_int_metric($n0_after, 'cr.cr_server_verdict_denied_count') -
	  require_int_metric($n0_before, 'cr.cr_server_verdict_denied_count');

	# Require zero SQL error (no 53R97) and exact MVCC visibility when
	# concurrent commit lands inside the origin 0-match verdict window.
	is($had_err, 0,
		'reader completes with zero SQL error (no 53R97) on concurrent commit window'
	);
	is($reader_err, '',
		'reader stderr is empty (zero ERROR / SQLSTATE 53R97)');
	is($reader_out, $expected_seed,
		'reader under pinned snapshot Q observes exact pre-T rows');
	unlike($reader_out, qr/^1\|2\|/m,
		'reader does not observe uncommitted-as-of-Q UPDATE as visible');
	unlike($reader_out, qr/^3\|3\|/m,
		'reader does not observe uncommitted-as-of-Q INSERT as visible');
	like($reader_out, qr/^2\|1\|seed_delete$/m,
		'reader does not hide row deleted by concurrent commit T');

	cmp_ok($wire_delta, '>=', 1,
		"node1 executed real cross-node origin verdict RPC2 (delta=$wire_delta)"
	);
	cmp_ok($exact_delta, '>=', 1,
		"node1 resolved concurrent commit T via COMMITTED_EXACT (delta=$exact_delta)"
	);
	is($below_delta, 0,
		'node1 never consumed a forged COMMITTED_BELOW_HORIZON verdict for concurrent commit T'
	);
	is($failclosed_delta, 0,
		'node1 incurred zero visibility verdict fail-closed refusals');
	is($zero_refuse_delta, 0,
		'node0 incurred zero RECYCLED_ZERO_MATCH refusals for concurrent commit T'
	);
	is($denied_delta, 0,
		'node0 incurred zero denied origin verdict replies during concurrent commit T'
	);

	if ($had_err
		|| $reader_err ne ''
		|| $reader_out ne $expected_seed
		|| $exact_delta < 1
		|| $below_delta != 0
		|| $failclosed_delta != 0
		|| $zero_refuse_delta != 0
		|| $denied_delta != 0)
	{
		diag(sprintf(
			'window diagnostics: xid=%s had_err=%d out=[%s] err=[%s]',
			$txid, $had_err, $reader_out, $reader_err));
		diag('node1 rtvis_verdict_wire_count delta='
			  . format_metric_delta($n1_before, $n1_after, $n1_after_err,
				'cr.rtvis_verdict_wire_count'));
		diag('node1 rtvis_verdict_exact_count delta='
			  . format_metric_delta($n1_before, $n1_after, $n1_after_err,
				'cr.rtvis_verdict_exact_count'));
		diag('node1 rtvis_verdict_below_horizon_count delta='
			  . format_metric_delta($n1_before, $n1_after, $n1_after_err,
				'cr.rtvis_verdict_below_horizon_count'));
		diag('node1 rtvis_verdict_failclosed_count delta='
			  . format_metric_delta($n1_before, $n1_after, $n1_after_err,
				'cr.rtvis_verdict_failclosed_count'));
		diag('node0 vis53r97_leg_zero_match_refuse_count delta='
			  . format_metric_delta($n0_before, $n0_after, $n0_after_err,
				'cr.vis53r97_leg_zero_match_refuse_count'));
		diag('node0 cr_server_verdict_denied_count delta='
			  . format_metric_delta($n0_before, $n0_after, $n0_after_err,
				'cr.cr_server_verdict_denied_count'));
	}
}

# ============================================================
# Phase 6: Post-window 4-node coherence and clean normal stop
# ============================================================

$writer->quit;
undef $writer;
$reader->quit;
undef $reader;

my $expected_committed = "1|2|uncommitted_update\n3|3|uncommitted_insert";
for my $idx (0 .. 3)
{
	my $fresh = $nodes[$idx]->safe_psql(
		'postgres',
		'SELECT id, v, tag FROM c1_target ORDER BY id',
		timeout => $SQL_TIMEOUT_S);
	is($fresh, $expected_committed,
		"node$idx fresh snapshot sees committed state of T consistently across all 4 nodes"
	);
}

$cluster->stop_cluster;
$normal_stop_done = 1;
undef $cluster;

for my $idx (0 .. 3)
{
	my $full_log = read_log_since($nodes[$idx], 0);
	unlike($full_log, qr/PANIC|TRAP:|FailedAssertion|Assertion .* failed/,
		"node$idx completed clean normal stop with zero PANIC or assertion failures"
	);
}

done_testing();
