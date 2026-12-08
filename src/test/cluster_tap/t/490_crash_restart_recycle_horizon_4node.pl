#!/usr/bin/env perl
#-------------------------------------------------------------------------
#
# 490_crash_restart_recycle_horizon_4node.pl
#	  4-node crash-restart origin verdict scoping test
#	  (startup_checkpoint_state = 3).
#
#	  After an origin node (node0) crashes via immediate stop and restarts
#	  through crash recovery (startup_checkpoint_state = 3), any volatile
#	  retention recycle horizon produced in the new post-crash cycle
#	  (H_new > 0) must NEVER be borrowed to issue COMMITTED_BELOW_HORIZON
#	  for a pre-crash committed XID whose durable TT slot was recycled
#	  (0-match).  At the same time:
#	    1. Pre-crash committed & 0-match recycled rows (crh_old_commit):
#	       - Remote reads (node1..node3) must fail closed with explicit
#	         SQLSTATE 53R97 (RETENTION_UNAVAILABLE) and zero BELOW_HORIZON
#	         verdicts -- never misjudge visibility or borrow H_new.
#	       - Local read on node0 resolves via local CLOG to the exact
#	         committed row content with zero errors.
#	    2. Pre-crash aborted & 0-match recycled single XID (crh_old_abort)
#	       and pre-crash aborted & 0-match recycled MultiXact updater
#	       (crh_old_mx_abort):
#	       - Both remote reads (node1..node3) and local read (node0) must
#	         resolve to the exact pre-abort seed content with zero errors
#	         (exercising both ordinary single-XID CLOG abort proof and
#	         lms_undo_multi_verdict_serve legacy abort proof).
#	    3. Post-crash new-cycle committed rows (crh_new_cycle):
#	       - Page 0 ITL is recycled via index-targeted recycler rows 11..20
#	         while the durable TT slot stays RESOLVED_SCN, forcing remote
#	         reads (node1..node3) past local overlay hints onto RPC2 and
#	         proving COMMITTED_EXACT with exact row content and zero errors
#	         on both remote and local nodes.
#
#	  Uses 4-node ClusterQuad (cluster.shared_config = off) with
#	  shared_data, wal_threads_root, quorum_voting_disks,
#	  shared_system_identifier, controlfile_shared_authority (seeded in a
#	  single-node pass on node0 before concurrent 4-node cold startup),
#	  online_join, join_remaster_enabled, xid_striping, undo_gcs_coherence,
#	  and crossnode_runtime_visibility.  With wal_threads_root enabled,
#	  Phase 3 waits for quorum and live formation while Phase 4 validates
#	  shared control-file authority, so all four nodes must launch
#	  concurrently rather than via serial start_quad.  This executes the
#	  exact crash-restart startup_checkpoint_state = 3 path in StartupXLOG
#	  and the origin verdict core in cluster_tt_slot.c and
#	  cluster_cr_server.c without invoking the shared-config clean
#	  initialization owner gate.
#
# Author: SqlRush <sqlrush@gmail.com>
#
# Portions Copyright (c) 2026, pgrac contributors
#
# IDENTIFICATION
#	  src/test/cluster_tap/t/490_crash_restart_recycle_horizon_4node.pl
#
#-------------------------------------------------------------------------

use strict;
use warnings;

use File::Path qw(make_path);
use FindBin;
use lib "$FindBin::RealBin/../../perl";

use PostgreSQL::Test::ClusterQuad;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time usleep);

my $STATE_SQL_TIMEOUT_S = 30;
my $READ_SQL_TIMEOUT_S  = 45;
my $SCN_LOCAL_MASK      = '72057594037927935';    # 56-bit local SCN mask

my $EXPECTED_OLD_COMMIT_SEED = join("\n",
	'1|10|seed_commit_u',
	'2|20|seed_commit_d',
	'4|40|seed_commit_k');
my $EXPECTED_OLD_COMMIT_FINAL = join("\n",
	'1|100|old_commit_u',
	'3|300|old_commit_i',
	'4|40|seed_commit_k');

my $EXPECTED_OLD_ABORT = join("\n",
	'1|10|seed_abort_u',
	'2|20|seed_abort_d',
	'4|40|seed_abort_k');

my $EXPECTED_OLD_MX_ABORT = join("\n",
	'1|10|seed_mx_abort',
	'2|20|seed_mx_keep');

my $EXPECTED_NEW_CYCLE_SEED = join("\n",
	'1|10|seed_new_u',
	'2|20|seed_new_d',
	'4|40|seed_new_k');
my $EXPECTED_NEW_CYCLE_FINAL = join("\n",
	'1|1000|new_cycle_u',
	'3|3000|new_cycle_i',
	'4|40|seed_new_k');

my $quad;
my $mx_lock;
my $mx_upd;
my $CLEAN_STOP_DONE = 0;

END {
	my $exit_code = $?;
	for my $h ($mx_upd, $mx_lock)
	{
		next unless defined $h;
		eval { $h->quit; };
	}
	if (defined $quad && !$CLEAN_STOP_DONE)
	{
		for my $n ($quad->nodes)
		{
			next unless defined $n;
			eval { $n->_update_pid(-1); };
			my $stopped = eval { $n->stop('immediate', fail_ok => 1) };
			if (!$stopped && defined $n->{_pid})
			{
				eval { $n->kill9; };
			}
		}
	}
	$? = $exit_code;
}


sub state_int
{
	my ($node, $cat, $key) = @_;
	my $v = eval {
		$node->safe_psql(
			'postgres',
			qq{SELECT coalesce(max(value::bigint), 0)
			     FROM pg_cluster_state
			    WHERE category = '$cat' AND key = '$key'},
			timeout => $STATE_SQL_TIMEOUT_S);
	};
	return (defined($v) && $v =~ /^-?\d+$/) ? ($v + 0) : 0;
}


sub state_str
{
	my ($node, $cat, $key) = @_;
	my $v = eval {
		$node->safe_psql(
			'postgres',
			qq{SELECT coalesce(max(value), '')
			     FROM pg_cluster_state
			    WHERE category = '$cat' AND key = '$key'},
			timeout => $STATE_SQL_TIMEOUT_S);
	};
	return defined($v) ? $v : '';
}


sub snapshot_state
{
	my ($node, @categories) = @_;
	my $in_list = join(', ', map { "'$_'" } @categories);
	my $out     = $node->safe_psql(
		'postgres',
		"SELECT category || '|' || key || '|' || value "
		  . "FROM pg_cluster_state WHERE category IN ($in_list)",
		timeout => $STATE_SQL_TIMEOUT_S);
	my %snap;
	for my $line (split /\n/, ($out // ''))
	{
		next unless $line =~ /^([^|]+)\|([^|]+)\|(.*)$/;
		$snap{"$1.$2"} = $3;
	}
	return \%snap;
}


sub delta_int
{
	my ($after, $before, $cat, $key) = @_;
	my $k = "$cat.$key";
	my $a = (defined($after->{$k})  && $after->{$k}  =~ /^-?\d+$/) ? ($after->{$k} + 0)  : 0;
	my $b = (defined($before->{$k}) && $before->{$k} =~ /^-?\d+$/) ? ($before->{$k} + 0) : 0;
	return $a - $b;
}


sub current_epoch
{
	my ($node) = @_;
	my $v = eval {
		$node->safe_psql(
			'postgres',
			'SELECT coalesce(max(new_epoch), 0) FROM pg_cluster_reconfig_state',
			timeout => $STATE_SQL_TIMEOUT_S);
	};
	return (defined($v) && $v =~ /^\d+$/) ? ($v + 0) : 0;
}


sub local_scn
{
	my ($node) = @_;
	my $v = $node->safe_psql(
		'postgres',
		"SELECT (cluster_scn_current()::bigint & $SCN_LOCAL_MASK)::text",
		timeout => $STATE_SQL_TIMEOUT_S);
	return (defined($v) && $v =~ /^\d+$/) ? ($v + 0) : 0;
}


sub wait_until
{
	my ($pred, $timeout_s, $interval_us) = @_;
	$timeout_s   //= 30;
	$interval_us //= 250_000;
	my $deadline = time() + $timeout_s;
	while (time() < $deadline)
	{
		my $ok = eval { $pred->() };
		return 1 if $ok;
		usleep($interval_us);
	}
	my $ok = eval { $pred->() };
	return $ok ? 1 : 0;
}


sub run_seqscan_verbose
{
	my ($node, $sql) = @_;
	my $script = join("\n",
		'\set VERBOSITY verbose',
		'SET enable_indexscan = off;',
		'SET enable_indexonlyscan = off;',
		'SET enable_bitmapscan = off;',
		"$sql;");
	my ($rc, $out, $err) = $node->psql(
		'postgres', $script,
		timeout       => $READ_SQL_TIMEOUT_S,
		on_error_stop => 1);
	$out = '' unless defined $out;
	$err = '' unless defined $err;
	$out =~ s/\r\n/\n/g;
	$err =~ s/\r\n/\n/g;
	chomp($out);
	chomp($err);
	return ($rc, $out, $err);
}


sub run_autocommit_churn_batch
{
	my ($origin, $nodes_ref, $tag_prefix, $count) = @_;
	my $sql = join("\n",
		map { "INSERT INTO crh_churn(payload) VALUES ('${tag_prefix}_$_');" }
		  (1 .. $count));
	$origin->safe_psql('postgres', $sql, timeout => 60);
	for my $n (@$nodes_ref)
	{
		$n->safe_psql('postgres', 'SELECT count(*) FROM crh_churn',
			timeout => $STATE_SQL_TIMEOUT_S);
	}
}


sub wait_peer_horizon_reports
{
	my ($origin, $timeout_s) = @_;
	return wait_until(
		sub {
			my $rep = state_str($origin, 'undo', 'horizon_peer_reports');
			return $rep =~ /\bn1:v=1,cap=1\b/
			  && $rep =~ /\bn2:v=1,cap=1\b/
			  && $rep =~ /\bn3:v=1,cap=1\b/
			  && state_int($origin, 'undo', 'horizon_last_floor_scn') > 0;
		},
		$timeout_s,
		300_000);
}


my @IMMEDIATE_SHUTDOWN_ALLOWED_FATAL_LINES = (
	qr/\bFATAL:\s+(?:57P01:\s+)?terminating connection due to administrator command\b/,
	qr/\bFATAL:\s+(?:57P03:\s+)?the database system is shutting down\b/,
	qr/\bFATAL:\s+(?:08006:\s+)?connection to client lost\b/,
);


sub line_allowed_for_immediate_shutdown
{
	my ($line) = @_;
	for my $pat (@IMMEDIATE_SHUTDOWN_ALLOWED_FATAL_LINES)
	{
		return 1 if $line =~ $pat;
	}
	return 0;
}


sub verify_no_fatal_logs
{
	my ($nodes_ref, $label) = @_;
	for my $i (0 .. $#$nodes_ref)
	{
		my $log = PostgreSQL::Test::Utils::slurp_file($nodes_ref->[$i]->logfile);
		unlike(
			$log,
			qr/\b(?:PANIC|TRAP|FailedAssertion|Segmentation fault)\b/,
			"$label: node$i log has zero PANIC/TRAP/Assertion/SIGSEGV");
	}
}


sub verify_post_teardown_logs
{
	my ($nodes_ref, $offsets_ref, $label) = @_;
	verify_no_fatal_logs($nodes_ref, $label);
	for my $i (0 .. $#$nodes_ref)
	{
		my $full  = PostgreSQL::Test::Utils::slurp_file($nodes_ref->[$i]->logfile);
		my $off   = $offsets_ref->[$i] // 0;
		my $slice = ($off <= length($full)) ? substr($full, $off) : '';

		like(
			$slice,
			qr/received immediate shutdown request/,
			"$label: node$i recorded immediate shutdown request");
		like(
			$slice,
			qr/database system is shut down/,
			"$label: node$i completed immediate shutdown");

		my @unexpected;
		for my $line (split /\n/, $slice)
		{
			next unless $line =~ /\b(?:FATAL|ERROR):/;
			next if line_allowed_for_immediate_shutdown($line);
			push @unexpected, $line;
		}
		is(scalar(@unexpected), 0,
			"$label: node$i post-teardown log has zero unexpected FATAL/ERROR lines")
		  or diag("Unexpected post-teardown lines on node$i:\n"
				. join("\n", @unexpected));
	}
}


sub seed_shared_controlfile_authority
{
	my ($q) = @_;
	my $shared_root = $q->shared_data_root;
	my $wal_root    = $q->wal_threads_root;
	my $n0          = $q->node(0);
	my $pgrac_path  = $n0->data_dir . '/pgrac.conf';

	my $orig_pgrac = PostgreSQL::Test::Utils::slurp_file($pgrac_path);
	my ($seed_pgrac) = ($orig_pgrac =~ /\A(.*?)(?=^\[node\.1\])/ms);
	die "could not derive single-node seed pgrac.conf from $pgrac_path"
	  unless defined $seed_pgrac && $seed_pgrac =~ /^\[node\.0\]/m;

	# Grow-from-single-node shared control-file authority seed pass:
	# cluster_validate_running_configuration requires
	# cluster.controlfile_shared_authority = on whenever
	# cluster.wal_threads_dir is configured.  Seed the shared pg_control
	# authority and node0's per-node recovery anchor in a single-node pass
	# (cluster.enabled = off, wal_threads_dir = '') before all four nodes
	# boot concurrently, avoiding both a concurrent-migrate race and a
	# missing-anchor failure on node0's label-less multi-node boot.
	open(my $sfh, '>', $pgrac_path)
	  or die "open seed $pgrac_path for write: $!";
	print $sfh $seed_pgrac;
	close($sfh) or die "close seed $pgrac_path: $!";

	$n0->append_conf(
		'postgresql.conf',
		join("\n",
			'cluster.enabled = off',
			'cluster.lms_enabled = off',
			"cluster.wal_threads_dir = ''",
			'cluster.controlfile_shared_authority = on',
			''));

	$n0->start;
	my $local_cf  = $n0->data_dir . '/global/pg_control';
	my $shared_cf = "$shared_root/global/pg_control";
	die "shared control-file seed did not symlink $local_cf -> $shared_cf"
	  unless -l $local_cf && -f $shared_cf;
	$n0->stop;

	my $n0_anchor = "$shared_root/global/pgrac_recovery_anchor_n0";
	die "shared control-file seed did not create node0 recovery anchor $n0_anchor"
	  unless -f $n0_anchor;

	open(my $rfh, '>', $pgrac_path)
	  or die "open $pgrac_path to restore 4-node config: $!";
	print $rfh $orig_pgrac;
	close($rfh) or die "close restored $pgrac_path: $!";

	my $wal_root_q = $wal_root;
	$wal_root_q =~ s/'/''/g;
	$n0->append_conf(
		'postgresql.conf',
		join("\n",
			"cluster.wal_threads_dir = '$wal_root_q'",
			'cluster.lms_enabled = on',
			'cluster.enabled = on',
			''));

	for my $i (1 .. 3)
	{
		$q->node($i)->append_conf(
			'postgresql.conf',
			"cluster.controlfile_shared_authority = on\n");
	}
	return;
}


sub log_tail_excerpt
{
	my ($node, $max_bytes) = @_;
	$max_bytes //= 4096;
	my $text = eval { PostgreSQL::Test::Utils::slurp_file($node->logfile) } // '';
	return '(empty log)' if $text eq '';
	return length($text) > $max_bytes ? substr($text, -$max_bytes) : $text;
}


sub start_quad_parallel
{
	my ($q) = @_;

	# With cluster.wal_threads_dir configured, cold startup synchronously
	# waits for Phase-2 cross-node storage verification, QVOTEC quorum, and
	# live-formation admission before StartupXLOG.  Launch node1..node3
	# asynchronously with pg_ctl -W, then start node0 synchronously as the
	# rendezvous barrier and wait for all peers to accept SQL.
	for my $i (1 .. 3)
	{
		my $n = $q->node($i);
		my $rc;
		{
			local %ENV = $n->_get_env(PGAPPNAME => undef);
			$rc = PostgreSQL::Test::Utils::system_log(
				$n->installed_command('pg_ctl'), '-W',
				'-D', $n->data_dir,
				'-l', $n->logfile,
				'-o', '--cluster-name=' . $n->name,
				'start');
		}
		if ($rc != 0)
		{
			diag("node$i background pg_ctl -W start failed (rc=$rc):\n"
				  . log_tail_excerpt($n));
			BAIL_OUT("pg_ctl -W background start failed for node$i");
		}
	}

	my $n0_ok = $q->node(0)->start(fail_ok => 1);
	for my $i (1 .. 3)
	{
		$q->node($i)->_update_pid(-1);
	}
	if (!$n0_ok)
	{
		for my $i (0 .. 3)
		{
			diag("=== node$i log tail ===\n" . log_tail_excerpt($q->node($i)));
		}
		BAIL_OUT('parallel 4-node startup failed: node0 pg_ctl start failed');
	}

	for my $i (1 .. 3)
	{
		my $n     = $q->node($i);
		my $ready = wait_until(
			sub {
				$n->_update_pid(-1) unless defined $n->{_pid};
				my ($rc) = $n->psql('postgres', 'SELECT 1', timeout => 5);
				return defined($rc) && $rc == 0;
			},
			120,
			250_000);
		if (!$ready)
		{
			$n->_update_pid(-1);
			diag("=== node$i log tail ===\n" . log_tail_excerpt($n));
			BAIL_OUT("parallel 4-node startup failed: node$i did not become SQL-ready");
		}
		$n->_update_pid(1);
	}
	return;
}


# ============================================================
# Step 1: Boot 4-node ClusterQuad and verify formation readiness
# ============================================================
my $seed_sql = q{
	CREATE EXTENSION IF NOT EXISTS pageinspect;
	CREATE TABLE crh_old_commit (
		id  int PRIMARY KEY,
		v   int NOT NULL,
		tag text NOT NULL
	);
	CREATE TABLE crh_old_abort (
		id  int PRIMARY KEY,
		v   int NOT NULL,
		tag text NOT NULL
	);
	CREATE TABLE crh_old_mx_abort (
		id  int PRIMARY KEY,
		v   int NOT NULL,
		tag text NOT NULL
	);
	CREATE TABLE crh_new_cycle (
		id  int PRIMARY KEY,
		v   int NOT NULL,
		tag text NOT NULL
	);
	CREATE TABLE crh_canary (
		id int PRIMARY KEY,
		v  int NOT NULL
	);
	CREATE TABLE crh_churn (
		id      serial PRIMARY KEY,
		payload text NOT NULL
	);
};

$quad = PostgreSQL::Test::ClusterQuad->new_quad(
	'crash_recycle_horizon',
	quorum_voting_disks               => 3,
	shared_data                       => 1,
	wal_threads_root                  => 1,
	shared_system_identifier          => 1,
	shared_system_identifier_seed_sql => $seed_sql,
	data_port_span                    => 2,
	extra_conf                        => [
		'autovacuum = off',
		'jit = off',
		'log_error_verbosity = verbose',
		'cluster.lms_enabled = on',
		'cluster.lms_workers = 2',
		'cluster.online_join = on',
		'cluster.join_remaster_enabled = on',
		'cluster.xid_striping = on',
		'cluster.read_scache = on',
		# Disable page-level SCN shortcut so every cross-node read evaluates
		# tuple visibility through the origin verdict path.
		'cluster.page_scn_shortcut = off',
		'cluster.past_image = on',
		'cluster.crossnode_write_write = on',
		'cluster.crossnode_cr_data_plane = on',
		'cluster.undo_gcs_coherence = on',
		'cluster.crossnode_runtime_visibility = on',
		'cluster.multi_xmax_remote_resolve = on',
		'cluster.undo_retention_horizon_enabled = on',
		'cluster.undo_cleaner_interval_ms = 200',
		'cluster.undo_segments_max_per_instance = 256',
		'cluster.undo_segment_create_timeout_ms = 5000',
		'cluster.ges_request_timeout_ms = 30000',
		'cluster.gcs_reply_timeout_ms = 10000',
		'cluster.cssd_heartbeat_interval_ms = 500',
		'cluster.cssd_dead_deadband_factor = 6',
		'cluster.quorum_poll_interval_ms = 500',
		'cluster.join_convergence_timeout_ms = 30000',
		'cluster.grd_rebuild_timeout_ms = 15000',
	]);

make_path(
	$quad->shared_data_root . '/global',
	$quad->shared_data_root . '/pg_undo');
seed_shared_controlfile_authority($quad);
start_quad_parallel($quad);
usleep(2_000_000);

my @nodes = $quad->nodes;
my ($node0, $node1, $node2, $node3) = @nodes;

{
	my $full_mesh = 1;
	for my $from (0 .. 3)
	{
		for my $to (0 .. 3)
		{
			next if $from == $to;
			$full_mesh &&= $quad->wait_for_peer_state($from, $to, 'connected', 45);
		}
	}
	ok($full_mesh, 'Step 1: 4-node full peer mesh connected')
	  or BAIL_OUT('4-node peer mesh failed to connect');
}

ok( wait_until(
		sub {
			for my $i (0 .. 3)
			{
				my $cnt = eval {
					$nodes[$i]->safe_psql(
						'postgres',
						q{SELECT count(*) FROM pg_cluster_membership WHERE state = 'member'},
						timeout => $STATE_SQL_TIMEOUT_S);
				};
				return 0 unless defined($cnt) && $cnt eq '4';
			}
			return 1;
		},
		60,
		300_000),
	'Step 1: all 4 nodes converged to 4 MEMBERs')
  or BAIL_OUT('4-node membership did not converge');

my $mxid_floor = 0;
ok( wait_until(
		sub {
			my @floors = map {
				state_int($nodes[$_], 'xid_stripe', 'mxid_stripe_activated_floor')
			} (0 .. 3);
			return 0 unless $floors[0] > 0;
			return 0 if grep { $_ != $floors[0] } @floors;
			$mxid_floor = $floors[0];
			return 1;
		},
		60,
		300_000),
	'Step 1: 4-node MultiXact stripe activation floor converged')
  or BAIL_OUT('mxid_stripe_activated_floor did not converge');

# Prime each node's local SCN with a committed write transaction on a dedicated
# empty table (leaving all crh_* subject tables untouched).  A freshly booted
# node with current_local_scn == 0 reports InvalidScn from
# cluster_scn_current() and withholds undo-horizon reports until its first
# committed write advances the local SCN.
for my $i (0 .. 3)
{
	$nodes[$i]->safe_psql(
		'postgres',
		"CREATE TABLE scn_prime_n$i (id int)",
		timeout => $STATE_SQL_TIMEOUT_S);
	my $scn_local = state_int($nodes[$i], 'scn', 'scn_current_local');
	my $scn_commits = state_int($nodes[$i], 'scn', 'scn_commit_advance_count');
	cmp_ok($scn_local, '>=', 1,
		"Step 1: node$i local SCN advanced after priming write (scn_current_local=$scn_local)");
	cmp_ok($scn_commits, '>=', 1,
		"Step 1: node$i recorded commit SCN advance (scn_commit_advance_count=$scn_commits)");
}

ok(wait_peer_horizon_reports($node0, 45),
	'Step 1: node0 holds valid capability-backed horizon reports from node1..node3')
  or BAIL_OUT('node0 horizon_peer_reports: ' . state_str($node0, 'undo', 'horizon_peer_reports'));

for my $i (0 .. 3)
{
	my $guc_vec = $nodes[$i]->safe_psql(
		'postgres',
		q{SELECT current_setting('cluster.shared_config') || '|' ||
		         current_setting('cluster.xid_striping') || '|' ||
		         current_setting('cluster.online_join') || '|' ||
		         current_setting('cluster.join_remaster_enabled') || '|' ||
		         current_setting('cluster.undo_gcs_coherence') || '|' ||
		         current_setting('cluster.crossnode_runtime_visibility') || '|' ||
		         current_setting('cluster.multi_xmax_remote_resolve') || '|' ||
		         current_setting('cluster.undo_retention_horizon_enabled') || '|' ||
		         current_setting('cluster.page_scn_shortcut')},
		timeout => $STATE_SQL_TIMEOUT_S);
	is($guc_vec, 'off|on|on|on|on|on|on|on|off',
		"Step 1: node$i carries exact crash-restart recycle-horizon GUC profile");
}

for my $rel (
	qw(crh_old_commit crh_old_abort crh_old_mx_abort crh_new_cycle crh_canary crh_churn))
{
	my $p0 = $node0->safe_psql('postgres', "SELECT pg_relation_filepath('$rel')");
	for my $i (1 .. 3)
	{
		my $pi = $nodes[$i]->safe_psql('postgres', "SELECT pg_relation_filepath('$rel')");
		is($pi, $p0, "Step 1: $rel relfilepath matches between node0 and node$i");
	}
}

is( $node0->safe_psql('postgres',
		q{SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pageinspect')}),
	't',
	'Step 1: pageinspect extension installed on node0');

# ============================================================
# Step 2: Seed frozen baseline rows on node0 and verify on all 4 nodes
# ============================================================
$node0->safe_psql(
	'postgres',
	q{
		INSERT INTO crh_old_commit VALUES
			(1, 10, 'seed_commit_u'),
			(2, 20, 'seed_commit_d'),
			(4, 40, 'seed_commit_k');
		INSERT INTO crh_old_commit
			SELECT g, g * 10, 'r' || g::text FROM generate_series(11, 20) g;

		INSERT INTO crh_old_abort VALUES
			(1, 10, 'seed_abort_u'),
			(2, 20, 'seed_abort_d'),
			(4, 40, 'seed_abort_k');
		INSERT INTO crh_old_abort
			SELECT g, g * 10, 'r' || g::text FROM generate_series(11, 20) g;

		INSERT INTO crh_old_mx_abort VALUES
			(1, 10, 'seed_mx_abort'),
			(2, 20, 'seed_mx_keep');

		INSERT INTO crh_new_cycle VALUES
			(1, 10, 'seed_new_u'),
			(2, 20, 'seed_new_d'),
			(4, 40, 'seed_new_k');
		INSERT INTO crh_new_cycle
			SELECT g, g * 10, 'r' || g::text FROM generate_series(11, 20) g;

		INSERT INTO crh_canary
			SELECT g, g * 10 FROM generate_series(11, 20) g;
	},
	timeout => 60);

for my $rel (qw(crh_old_commit crh_old_abort crh_old_mx_abort crh_new_cycle crh_canary))
{
	$node0->safe_psql('postgres', "VACUUM (FREEZE) $rel", timeout => 60);
}
$node0->safe_psql('postgres', 'CHECKPOINT', timeout => 60);

for my $i (0 .. 3)
{
	my ($rc1, $out1, $err1) = run_seqscan_verbose(
		$nodes[$i], 'SELECT id, v, tag FROM crh_old_commit WHERE id <= 10 ORDER BY id');
	is($rc1,  0,                         "Step 2: node$i reads frozen crh_old_commit rc=0");
	is($err1, '',                        "Step 2: node$i reads frozen crh_old_commit 0 stderr");
	is($out1, $EXPECTED_OLD_COMMIT_SEED, "Step 2: node$i crh_old_commit seed content exact");

	my ($rc2, $out2, $err2) = run_seqscan_verbose(
		$nodes[$i], 'SELECT id, v, tag FROM crh_old_abort WHERE id <= 10 ORDER BY id');
	is($rc2,  0,                   "Step 2: node$i reads frozen crh_old_abort rc=0");
	is($err2, '',                  "Step 2: node$i reads frozen crh_old_abort 0 stderr");
	is($out2, $EXPECTED_OLD_ABORT, "Step 2: node$i crh_old_abort seed content exact");

	my ($rc3, $out3, $err3) = run_seqscan_verbose(
		$nodes[$i], 'SELECT id, v, tag FROM crh_old_mx_abort ORDER BY id');
	is($rc3,  0,                      "Step 2: node$i reads frozen crh_old_mx_abort rc=0");
	is($err3, '',                     "Step 2: node$i reads frozen crh_old_mx_abort 0 stderr");
	is($out3, $EXPECTED_OLD_MX_ABORT, "Step 2: node$i crh_old_mx_abort seed content exact");

	my ($rc4, $out4, $err4) = run_seqscan_verbose(
		$nodes[$i], 'SELECT id, v, tag FROM crh_new_cycle WHERE id <= 10 ORDER BY id');
	is($rc4,  0,                       "Step 2: node$i reads frozen crh_new_cycle rc=0");
	is($err4, '',                      "Step 2: node$i reads frozen crh_new_cycle 0 stderr");
	is($out4, $EXPECTED_NEW_CYCLE_SEED, "Step 2: node$i crh_new_cycle seed content exact");
}

# ============================================================
# Step 3: Create pre-crash old committed XID, old aborted single XID,
#         and old aborted MultiXact updater on node0; force and prove
#         durable TT 0-match recycle without touching the 3 target tables.
# ============================================================

# 3A: Old committed XID (UPDATE + DELETE + INSERT), then recycle page ITL via
# index-targeted updates on recycler rows 11..20 so rows 1..4 stay bare
# (zero hint bits, zero lazy ITL cleanout).
my $old_commit_xid = $node0->safe_psql(
	'postgres',
	q{
		BEGIN;
		UPDATE crh_old_commit SET v = 100, tag = 'old_commit_u' WHERE id = 1;
		DELETE FROM crh_old_commit WHERE id = 2;
		INSERT INTO crh_old_commit VALUES (3, 300, 'old_commit_i');
		SELECT (txid_current()::bigint % 4294967296)::text;
		COMMIT;
	},
	timeout => 30);
like($old_commit_xid, qr/^\d+$/, "Step 3A: captured old committed XID ($old_commit_xid)");

for my $rid (11 .. 20)
{
	$node0->safe_psql(
		'postgres',
		"SET enable_seqscan = off; SET enable_bitmapscan = off; "
		  . "UPDATE crh_old_commit SET v = v + 1 WHERE id = $rid;",
		timeout => 30);
}

is($node0->safe_psql('postgres', "SELECT pg_relation_size('crh_old_commit')"),
	'8192', 'Step 3A: crh_old_commit stays on single heap block 0');
is( $node0->safe_psql(
		'postgres',
		qq{SELECT count(*)
		     FROM heap_page_items(get_raw_page('crh_old_commit', 0)) AS h
		     CROSS JOIN LATERAL
		       heap_tuple_infomask_flags(h.t_infomask, h.t_infomask2) AS f
		    WHERE h.t_xmin::text = '$old_commit_xid'
		      AND NOT ('HEAP_XMIN_COMMITTED' = ANY(f.raw_flags))}),
	'2',
	'Step 3A: crh_old_commit retains 2 bare committed tuples (no hint bits)');

# 3B: Old aborted single XID (UPDATE + DELETE + INSERT rolled back), then
# recycle page ITL with 10 rolled-back index-targeted updates on rows 11..20 so
# crh_old_abort carries ZERO pre-crash committed XIDs anywhere on block 0.
my $old_abort_xid = $node0->safe_psql(
	'postgres',
	q{
		BEGIN;
		UPDATE crh_old_abort SET v = 888, tag = 'aborted_u' WHERE id = 1;
		DELETE FROM crh_old_abort WHERE id = 2;
		INSERT INTO crh_old_abort VALUES (99, 999, 'aborted_i');
		SELECT (txid_current()::bigint % 4294967296)::text;
		ROLLBACK;
	},
	timeout => 30);
like($old_abort_xid, qr/^\d+$/, "Step 3B: captured old aborted single XID ($old_abort_xid)");

for my $rid (11 .. 20)
{
	$node0->safe_psql(
		'postgres',
		"SET enable_seqscan = off; SET enable_bitmapscan = off; "
		  . "BEGIN; UPDATE crh_old_abort SET v = v + 1 WHERE id = $rid; ROLLBACK;",
		timeout => 30);
}

is($node0->safe_psql('postgres', "SELECT pg_relation_size('crh_old_abort')"),
	'8192', 'Step 3B: crh_old_abort stays on single heap block 0');
is( $node0->safe_psql(
		'postgres',
		qq{SELECT count(*)
		     FROM heap_page_items(get_raw_page('crh_old_abort', 0)) AS h
		     CROSS JOIN LATERAL
		       heap_tuple_infomask_flags(h.t_infomask, h.t_infomask2) AS f
		    WHERE h.t_xmin::text = '$old_abort_xid'
		      AND NOT ('HEAP_XMIN_INVALID' = ANY(f.raw_flags))}),
	'2',
	'Step 3B: crh_old_abort retains 2 bare aborted xmin tuples (no hint bits)');
is( $node0->safe_psql(
		'postgres',
		qq{SELECT count(*)
		     FROM heap_page_items(get_raw_page('crh_old_abort', 0)) AS h
		     CROSS JOIN LATERAL
		       heap_tuple_infomask_flags(h.t_infomask, h.t_infomask2) AS f
		    WHERE h.t_xmax::text = '$old_abort_xid'
		      AND NOT ('HEAP_XMAX_INVALID' = ANY(f.raw_flags))}),
	'2',
	'Step 3B: crh_old_abort retains 2 bare aborted xmax tuples (no hint bits)');

# 3C: Old aborted MultiXact updater (FOR KEY SHARE + non-key UPDATE ->
# MultiXactId {ForKeyShare, NoKeyUpdate} -> updater ROLLBACK, locker COMMIT).
$mx_lock = $node0->background_psql('postgres', on_error_die => 1);
$mx_upd  = $node0->background_psql('postgres', on_error_die => 1);

$mx_lock->query_safe('BEGIN');
$mx_lock->query_safe('SELECT id FROM crh_old_mx_abort WHERE id = 1 FOR KEY SHARE');

$mx_upd->query_safe('BEGIN');
$mx_upd->query_safe(
	"UPDATE crh_old_mx_abort SET v = 777, tag = 'mx_aborted_u' WHERE id = 1");
my $old_mx_abort_xid = $mx_upd->query_safe(
	'SELECT (txid_current()::bigint % 4294967296)::text');
$mx_upd->query_safe('ROLLBACK');
$mx_upd->quit;
$mx_upd = undef;

$mx_lock->query_safe('COMMIT');
$mx_lock->quit;
$mx_lock = undef;

like($old_mx_abort_xid, qr/^\d+$/,
	"Step 3C: captured old aborted MultiXact updater XID ($old_mx_abort_xid)");

my $old_mx_id = $node0->safe_psql(
	'postgres',
	q{SELECT coalesce(max(h.t_xmax::text), '')
	    FROM heap_page_items(get_raw_page('crh_old_mx_abort', 0)) AS h
	    CROSS JOIN LATERAL
	      heap_tuple_infomask_flags(h.t_infomask, h.t_infomask2) AS f
	   WHERE 'HEAP_XMAX_IS_MULTI' = ANY(f.raw_flags)
	     AND NOT ('HEAP_XMAX_LOCK_ONLY' = ANY(f.raw_flags))
	     AND NOT ('HEAP_XMAX_INVALID' = ANY(f.raw_flags))},
	timeout => 30);
like($old_mx_id, qr/^\d+$/,
	"Step 3C: crh_old_mx_abort page 0 carries updater-bearing HEAP_XMAX_IS_MULTI ($old_mx_id)");
cmp_ok($old_mx_id + 0, '>=', $mxid_floor,
	"Step 3C: composed MultiXactId ($old_mx_id) is >= mxid_stripe_activated_floor ($mxid_floor)");

# 3D: Commit canary row strictly AFTER all 3 target transactions, recycle its
# page ITL, then churn crh_churn so all pre-crash durable TT slots (including
# the 3 target tables and canary) are GCed and physically overwritten on disk.
$node0->safe_psql('postgres', 'INSERT INTO crh_canary VALUES (1, 100)', timeout => 30);
for my $rid (11 .. 20)
{
	$node0->safe_psql(
		'postgres',
		"SET enable_seqscan = off; SET enable_bitmapscan = off; "
		  . "UPDATE crh_canary SET v = v + 1 WHERE id = $rid;",
		timeout => 30);
}

my $gcd_pre    = state_int($node0, 'undo', 'cleaner_shmem_tt_slots_gcd');
my $rec_pre    = state_int($node0, 'undo', 'retention_recycle_count');
my $vbelow_pre = state_int($node1, 'cr',   'rtvis_verdict_below_horizon_count');

my $pre_recycled = 0;
for my $round (1 .. 10)
{
	run_autocommit_churn_batch($node0, \@nodes, "pre_r$round", 80);
	$pre_recycled = wait_until(
		sub {
			return (state_int($node0, 'undo', 'cleaner_shmem_tt_slots_gcd') - $gcd_pre) >= 64
			  && state_int($node0, 'undo', 'retention_recycle_count') > $rec_pre
			  && state_int($node0, 'undo', 'retention_max_recycle_horizon') > 0
			  && state_int($node0, 'undo', 'retention_off_recycle_count') == 0;
		},
		12,
		300_000);
	last if $pre_recycled;
}
ok($pre_recycled,
	'Step 3D: pre-crash gated recycle freed >= 64 TT slots with retention_off_recycle_count = 0')
  or BAIL_OUT(sprintf(
		'pre-crash recycle failed: gcd=%d->%d rec=%d->%d max_h=%d off=%d',
		$gcd_pre, state_int($node0, 'undo', 'cleaner_shmem_tt_slots_gcd'),
		$rec_pre, state_int($node0, 'undo', 'retention_recycle_count'),
		state_int($node0, 'undo', 'retention_max_recycle_horizon'),
		state_int($node0, 'undo', 'retention_off_recycle_count')));

# Overwrite all 48 slots in the initial undo segment(s) on durable block 0 by
# allocating 64 fresh autocommit transactions strictly after the cleaner pass.
run_autocommit_churn_batch($node0, \@nodes, 'pre_overwrite', 64);
usleep(1_000_000);

# Prove pre-crash below-horizon resolution via crh_canary WITHOUT touching any
# of crh_old_commit, crh_old_abort, or crh_old_mx_abort.
my $canary_ok = 0;
for my $try (1 .. 8)
{
	my ($rc, $out, $err) = run_seqscan_verbose(
		$node1, 'SELECT id, v FROM crh_canary WHERE id = 1');
	if (   $rc == 0
		&& $out eq '1|100'
		&& state_int($node1, 'cr', 'rtvis_verdict_below_horizon_count') > $vbelow_pre)
	{
		$canary_ok = 1;
		last;
	}
	usleep(500_000);
}
ok($canary_ok,
	'Step 3D: node1 read crh_canary exact (1|100) via BELOW_HORIZON, proving pre-crash 0-match recycle');
is(state_int($node0, 'undo', 'retention_off_recycle_count'),
	0, 'Step 3D: node0 retention_off_recycle_count remained 0 pre-crash');

# Flush heap pages, CLOG, and MultiXact SLRU while keeping DB_IN_PRODUCTION.
$node0->safe_psql('postgres', 'CHECKPOINT', timeout => 60);

# ============================================================
# Step 4: Immediate crash-stop of node0, restart into state 3,
#         and wait for 4-node online rejoin + write-fence refresh
# ============================================================
my $epoch_pre_crash   = current_epoch($node1);
my $jr_done_pre_crash = state_int($node1, 'grd_recovery', 'join_remaster_done');
my $log_off_pre_crash = -s $node0->logfile;
$log_off_pre_crash = 0 unless defined $log_off_pre_crash;

$node0->stop('immediate');

ok( wait_until(
		sub {
			my $st = eval {
				$node1->safe_psql(
					'postgres',
					q{SELECT state FROM pg_cluster_cssd_peers WHERE node_id = 0},
					timeout => $STATE_SQL_TIMEOUT_S);
			};
			return defined($st) && ($st eq 'suspected' || $st eq 'dead');
		},
		60,
		250_000),
	'Step 4: survivor node1 CSSD declared crashed node0 suspected/dead')
  or BAIL_OUT('survivor CSSD did not detect node0 crash');

ok( wait_until(
		sub {
			my $cnt = eval {
				$node1->safe_psql(
					'postgres',
					q{SELECT count(*) FROM pg_cluster_membership WHERE state = 'member'},
					timeout => $STATE_SQL_TIMEOUT_S);
			};
			return defined($cnt) && $cnt eq '3';
		},
		60,
		250_000),
	'Step 4: survivors dropped crashed node0 from MEMBER set (3 members)')
  or BAIL_OUT('survivors did not drop node0 from MEMBER set');

my $epoch_dead = $epoch_pre_crash;
ok( wait_until(
		sub {
			$epoch_dead = current_epoch($node1);
			return $epoch_dead > $epoch_pre_crash;
		},
		60,
		250_000),
	"Step 4: cluster epoch bumped on node0 crash ($epoch_pre_crash -> $epoch_dead)")
  or BAIL_OUT('epoch did not bump after node0 crash');

# Restart node0: enters crash recovery (startup_checkpoint_state = 3) and
# rejoins online through coordinator node1.
$quad->join_node(0);

my $post_crash_log = substr(
	PostgreSQL::Test::Utils::slurp_file($node0->logfile),
	$log_off_pre_crash);
like(
	$post_crash_log,
	qr/database system was interrupted;/,
	'Step 4: node0 restart log proves boot_state = DB_IN_PRODUCTION (interrupted)');
like(
	$post_crash_log,
	qr/database system was not properly shut down; automatic recovery in progress/,
	'Step 4: node0 restart log proves crash recovery -> startup_checkpoint_state = 3');

ok( wait_until(
		sub {
			for my $i (0 .. 3)
			{
				my $cnt = eval {
					$nodes[$i]->safe_psql(
						'postgres',
						q{SELECT count(*) FROM pg_cluster_membership WHERE state = 'member'},
						timeout => $STATE_SQL_TIMEOUT_S);
				};
				return 0 unless defined($cnt) && $cnt eq '4';
			}
			return 1;
		},
		90,
		300_000),
	'Step 4: all 4 nodes converged back to 4 MEMBERs after node0 crash rejoin')
  or BAIL_OUT('4-node membership did not reconverge after node0 rejoin');

my $epoch_rejoined = $epoch_dead;
ok( wait_until(
		sub {
			$epoch_rejoined = current_epoch($node1);
			return $epoch_rejoined > $epoch_dead;
		},
		60,
		250_000),
	"Step 4: cluster epoch bumped on JOIN_COMMITTED ($epoch_dead -> $epoch_rejoined)")
  or BAIL_OUT('epoch did not advance on JOIN_COMMITTED');

{
	my $full_mesh = 1;
	for my $from (0 .. 3)
	{
		for my $to (0 .. 3)
		{
			next if $from == $to;
			$full_mesh &&= $quad->wait_for_peer_state($from, $to, 'connected', 45);
		}
	}
	ok($full_mesh, 'Step 4: 4-node peer mesh fully reconnected after node0 rejoin')
	  or BAIL_OUT('peer mesh did not reconnect after rejoin');
}

ok( wait_until(
		sub {
			return state_int($node1, 'grd_recovery', 'join_remaster_done') > $jr_done_pre_crash;
		},
		90,
		300_000),
	'Step 4: join-direction remaster completed (joiner-home fence lifted)')
  or BAIL_OUT('join_remaster_done did not advance');

ok( wait_until(
		sub {
			my $ok = eval {
				$node0->safe_psql(
					'postgres',
					q{INSERT INTO crh_churn(payload) VALUES ('post_rejoin_fence_probe')},
					timeout => 15);
				1;
			};
			return $ok ? 1 : 0;
		},
		60,
		500_000),
	'Step 4: node0 write gate and baseline write-fence authority reopened post-rejoin')
  or BAIL_OUT('node0 write gate did not reopen after rejoin');

ok(wait_peer_horizon_reports($node0, 60),
	'Step 4: node0 restored valid capability-backed horizon reports from node1..node3')
  or BAIL_OUT('post-rejoin node0 horizon_peer_reports: '
		. state_str($node0, 'undo', 'horizon_peer_reports'));

# ============================================================
# Step 5: Establish new-cycle volatile recycle horizon H_new > 0 on node0
#         (in state 3), then write crh_new_cycle strictly after H_new and
#         recycle its page 0 ITL so remote reads must traverse RPC2.
# ============================================================
my $post_recycled = 0;
for my $round (1 .. 10)
{
	run_autocommit_churn_batch($node0, \@nodes, "post_r$round", 80);
	$post_recycled = wait_until(
		sub {
			return state_int($node0, 'undo', 'retention_max_recycle_horizon') > 0
			  && state_int($node0, 'undo', 'retention_recycle_count') > 0
			  && state_int($node0, 'undo', 'retention_off_recycle_count') == 0;
		},
		12,
		300_000);
	last if $post_recycled;
}
ok($post_recycled,
	'Step 5: node0 established post-crash gated recycle horizon H_new > 0 in state 3')
  or BAIL_OUT(sprintf(
		'post-crash H_new failed: max_h=%d rec=%d off=%d',
		state_int($node0, 'undo', 'retention_max_recycle_horizon'),
		state_int($node0, 'undo', 'retention_recycle_count'),
		state_int($node0, 'undo', 'retention_off_recycle_count')));

# Commit new-cycle rows strictly AFTER H_new > 0, then recycle page 0's 8-slot
# ITL via 10 index-targeted updates on recycler rows 11..20 (without running
# further churn, keeping the durable TT slot RESOLVED_SCN so remote readers
# cannot short-circuit via local TT_STATUS_HINT overlay and must resolve
# through RPC2 COMMITTED_EXACT).
my $new_cycle_xid = $node0->safe_psql(
	'postgres',
	q{
		BEGIN;
		UPDATE crh_new_cycle SET v = 1000, tag = 'new_cycle_u' WHERE id = 1;
		DELETE FROM crh_new_cycle WHERE id = 2;
		INSERT INTO crh_new_cycle VALUES (3, 3000, 'new_cycle_i');
		SELECT (txid_current()::bigint % 4294967296)::text;
		COMMIT;
	},
	timeout => 30);
like($new_cycle_xid, qr/^\d+$/, "Step 5: captured new-cycle committed XID ($new_cycle_xid)");

for my $rid (11 .. 20)
{
	$node0->safe_psql(
		'postgres',
		"SET enable_seqscan = off; SET enable_bitmapscan = off; "
		  . "UPDATE crh_new_cycle SET v = v + 1 WHERE id = $rid;",
		timeout => 30);
}

is($node0->safe_psql('postgres', "SELECT pg_relation_size('crh_new_cycle')"),
	'8192', 'Step 5: crh_new_cycle stays on single heap block 0');
is( $node0->safe_psql(
		'postgres',
		qq{SELECT count(*)
		     FROM heap_page_items(get_raw_page('crh_new_cycle', 0)) AS h
		     CROSS JOIN LATERAL
		       heap_tuple_infomask_flags(h.t_infomask, h.t_infomask2) AS f
		    WHERE h.t_xmin::text = '$new_cycle_xid'
		      AND NOT ('HEAP_XMIN_COMMITTED' = ANY(f.raw_flags))}),
	'2',
	'Step 5: crh_new_cycle retains 2 bare new-cycle tuples (no hint bits)');

my $post_new_cycle_scn = local_scn($node0);
for my $i (1 .. 3)
{
	ok( wait_until(
			sub {
				$nodes[$i]->safe_psql('postgres', 'SELECT count(*) FROM crh_churn',
					timeout => $STATE_SQL_TIMEOUT_S);
				return local_scn($nodes[$i]) >= $post_new_cycle_scn;
			},
			20,
			250_000),
		"Step 5: node$i Lamport clock caught up past crh_new_cycle commit SCN");
}

# ============================================================
# Step 6: Content-verified remote (node1..node3 FIRST) and local (node0)
#         reads in startup_checkpoint_state = 3
# ============================================================

# ------------------------------------------------------------
# Step 6A: Pre-crash committed & recycled old XID (crh_old_commit)
# ------------------------------------------------------------
for my $i (1 .. 3)
{
	my $r_before  = snapshot_state($nodes[$i], 'cr');
	my $n0_before = snapshot_state($node0,     'cr');

	my ($rc, $out, $err) = run_seqscan_verbose(
		$nodes[$i],
		'SELECT id, v, tag FROM crh_old_commit WHERE id <= 10 ORDER BY id');

	my $r_after  = snapshot_state($nodes[$i], 'cr');
	my $n0_after = snapshot_state($node0,     'cr');

	my $d_wire       = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_wire_count');
	my $d_below      = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_below_horizon_count');
	my $d_exact      = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_exact_count');
	my $d_failclosed = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_failclosed_count');
	my $d_srv_other  = delta_int($n0_after, $n0_before, 'cr', 'vis53r97_leg_srv_other_refuse_count');
	my $d_fenced     = delta_int($n0_after, $n0_before, 'cr', 'cr_server_fence_refused_count');

	isnt($rc, 0,
		"Step 6A: node$i remote read of crh_old_commit fails closed in state 3 (rc=$rc)")
	  or diag("out=[$out] err=[$err]");
	is($out, '',
		"Step 6A: node$i remote read of crh_old_commit returns empty stdout (never misjudged)");
	like($err, qr/ERROR:\s+53R97:/,
		"Step 6A: node$i remote read of crh_old_commit returns explicit SQLSTATE 53R97");

	unlike($out, qr/^1\|10\|seed_commit_u$/m,
		"Step 6A: node$i never observed misjudged pre-update seed row 1");
	unlike($out, qr/^2\|20\|seed_commit_d$/m,
		"Step 6A: node$i never observed misjudged deleted seed row 2");

	cmp_ok($d_wire, '>=', 1,
		"Step 6A: node$i sent real cross-node verdict RPC2 (d_wire=$d_wire)");
	is($d_below, 0,
		"Step 6A: HARD INVARIANT: node$i NEVER borrowed post-crash H_new BELOW_HORIZON in state 3 (d_below=$d_below)");
	is($d_exact, 0,
		"Step 6A: node$i zero exact verdicts on recycled pre-crash XID (d_exact=$d_exact)");
	is($d_fenced, 0,
		"Step 6A: node0 did not refuse via write-fence (d_fenced=$d_fenced)");
	cmp_ok($d_failclosed, '>=', 1,
		"Step 6A: node$i recorded fail-closed verdict refusal (d_failclosed=$d_failclosed)");
	cmp_ok($d_srv_other, '>=', 1,
		"Step 6A: node0 origin refused via RETENTION_UNAVAILABLE srv_other leg (d_srv_other=$d_srv_other)");
}

{
	my ($rc, $out, $err) = run_seqscan_verbose(
		$node0,
		'SELECT id, v, tag FROM crh_old_commit WHERE id <= 10 ORDER BY id');
	is($rc,  0,                         'Step 6A: local node0 read of crh_old_commit rc=0');
	is($err, '',                        'Step 6A: local node0 read of crh_old_commit 0 stderr');
	is($out, $EXPECTED_OLD_COMMIT_FINAL, 'Step 6A: local node0 read of crh_old_commit exact content');
}

# ------------------------------------------------------------
# Step 6B: Pre-crash aborted & recycled single XID (crh_old_abort)
# ------------------------------------------------------------
for my $i (1 .. 3)
{
	my $r_before  = snapshot_state($nodes[$i], 'cr');
	my $n0_before = snapshot_state($node0,     'cr');

	my ($rc, $out, $err) = run_seqscan_verbose(
		$nodes[$i],
		'SELECT id, v, tag FROM crh_old_abort WHERE id <= 10 ORDER BY id');

	my $r_after  = snapshot_state($nodes[$i], 'cr');
	my $n0_after = snapshot_state($node0,     'cr');

	my $d_wire       = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_wire_count');
	my $d_aborted    = delta_int($r_after,  $r_before,  'cr', 'rtvis_resolve_aborted_count');
	my $d_failclosed = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_failclosed_count');
	my $d_fenced     = delta_int($n0_after, $n0_before, 'cr', 'cr_server_fence_refused_count');

	is($rc,  0,                   "Step 6B: node$i remote read of crh_old_abort rc=0 (0 ERROR)");
	is($err, '',                  "Step 6B: node$i remote read of crh_old_abort 0 stderr");
	is($out, $EXPECTED_OLD_ABORT, "Step 6B: node$i remote read of crh_old_abort exact content");
	unlike($out, qr/888|aborted_u|99\|999|aborted_i/,
		"Step 6B: node$i never observed aborted mutation on crh_old_abort");

	cmp_ok($d_wire, '>=', 1,
		"Step 6B: node$i sent cross-node verdict RPC2 for crh_old_abort (d_wire=$d_wire)");
	cmp_ok($d_aborted, '>=', 1,
		"Step 6B: node$i resolved pre-crash aborted single XID (d_aborted=$d_aborted)");
	is($d_failclosed, 0,
		"Step 6B: node$i zero fail-closed refusals on crh_old_abort (d_failclosed=$d_failclosed)");
	is($d_fenced, 0,
		"Step 6B: node0 zero fence refusals on crh_old_abort (d_fenced=$d_fenced)");

	my ($rc99, $out99, $err99) = run_seqscan_verbose(
		$nodes[$i], 'SELECT id, v, tag FROM crh_old_abort WHERE id = 99');
	is($rc99,  0,  "Step 6B: node$i aborted-insert probe (id=99) rc=0");
	is($err99, '', "Step 6B: node$i aborted-insert probe (id=99) 0 stderr");
	is($out99, '', "Step 6B: node$i aborted insert (id=99) strictly invisible");
}

{
	my ($rc, $out, $err) = run_seqscan_verbose(
		$node0,
		'SELECT id, v, tag FROM crh_old_abort WHERE id <= 10 ORDER BY id');
	is($rc,  0,                   'Step 6B: local node0 read of crh_old_abort rc=0');
	is($err, '',                  'Step 6B: local node0 read of crh_old_abort 0 stderr');
	is($out, $EXPECTED_OLD_ABORT, 'Step 6B: local node0 read of crh_old_abort exact content');

	my ($rc99, $out99, $err99) = run_seqscan_verbose(
		$node0, 'SELECT id, v, tag FROM crh_old_abort WHERE id = 99');
	is($rc99,  0,  'Step 6B: local node0 aborted-insert probe (id=99) rc=0');
	is($err99, '', 'Step 6B: local node0 aborted-insert probe (id=99) 0 stderr');
	is($out99, '', 'Step 6B: local node0 aborted insert (id=99) strictly invisible');
}

# ------------------------------------------------------------
# Step 6C: Pre-crash aborted & recycled MultiXact updater (crh_old_mx_abort)
# ------------------------------------------------------------
for my $i (1 .. 3)
{
	my $r_before  = snapshot_state($nodes[$i], 'cr');
	my $n0_before = snapshot_state($node0,     'cr');

	my ($rc, $out, $err) = run_seqscan_verbose(
		$nodes[$i], 'SELECT id, v, tag FROM crh_old_mx_abort ORDER BY id');

	my $r_after  = snapshot_state($nodes[$i], 'cr');
	my $n0_after = snapshot_state($node0,     'cr');

	my $d_mx_ask    = delta_int($r_after,  $r_before,  'cr', 'vis53r97_leg_multi_member_serve_ask_count');
	my $d_mx_hit    = delta_int($r_after,  $r_before,  'cr', 'vis53r97_leg_multi_member_serve_hit_count');
	my $d_mx_served = delta_int($n0_after, $n0_before, 'cr', 'cr_server_multi_verdict_served_count');
	my $d_mx_denied = delta_int($n0_after, $n0_before, 'cr', 'cr_server_multi_verdict_denied_count');
	my $d_fenced    = delta_int($n0_after, $n0_before, 'cr', 'cr_server_fence_refused_count');

	is($rc,  0,                      "Step 6C: node$i remote read of crh_old_mx_abort rc=0 (0 ERROR)");
	is($err, '',                     "Step 6C: node$i remote read of crh_old_mx_abort 0 stderr");
	is($out, $EXPECTED_OLD_MX_ABORT, "Step 6C: node$i remote read of crh_old_mx_abort exact content");
	unlike($out, qr/777|mx_aborted_u/,
		"Step 6C: node$i never observed aborted MultiXact update on crh_old_mx_abort");

	cmp_ok($d_mx_ask, '>=', 1,
		"Step 6C: node$i invoked origin MultiXact member verdict (d_mx_ask=$d_mx_ask)");
	cmp_ok($d_mx_hit, '>=', 1,
		"Step 6C: node$i consumed proven MultiXact member verdict (d_mx_hit=$d_mx_hit)");
	cmp_ok($d_mx_served, '>=', 1,
		"Step 6C: node0 served pre-crash aborted MultiXact verdict in state 3 (d_mx_served=$d_mx_served)");
	is($d_mx_denied, 0,
		"Step 6C: node0 zero MultiXact verdict denials in state 3 (d_mx_denied=$d_mx_denied)");
	is($d_fenced, 0,
		"Step 6C: node0 zero fence refusals on crh_old_mx_abort (d_fenced=$d_fenced)");
}

{
	my ($rc, $out, $err) = run_seqscan_verbose(
		$node0, 'SELECT id, v, tag FROM crh_old_mx_abort ORDER BY id');
	is($rc,  0,                      'Step 6C: local node0 read of crh_old_mx_abort rc=0');
	is($err, '',                     'Step 6C: local node0 read of crh_old_mx_abort 0 stderr');
	is($out, $EXPECTED_OLD_MX_ABORT, 'Step 6C: local node0 read of crh_old_mx_abort exact content');
}

# ------------------------------------------------------------
# Step 6D: Post-crash new-cycle committed rows (crh_new_cycle)
# ------------------------------------------------------------
for my $i (1 .. 3)
{
	my $r_before  = snapshot_state($nodes[$i], 'cr');
	my $n0_before = snapshot_state($node0,     'cr');

	my ($rc, $out, $err) = run_seqscan_verbose(
		$nodes[$i],
		'SELECT id, v, tag FROM crh_new_cycle WHERE id <= 10 ORDER BY id');

	my $r_after  = snapshot_state($nodes[$i], 'cr');
	my $n0_after = snapshot_state($node0,     'cr');

	my $d_wire       = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_wire_count');
	my $d_exact      = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_exact_count');
	my $d_below      = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_below_horizon_count');
	my $d_failclosed = delta_int($r_after,  $r_before,  'cr', 'rtvis_verdict_failclosed_count');
	my $d_fenced     = delta_int($n0_after, $n0_before, 'cr', 'cr_server_fence_refused_count');

	is($rc,  0,                        "Step 6D: node$i remote read of crh_new_cycle rc=0 (0 ERROR)");
	is($err, '',                       "Step 6D: node$i remote read of crh_new_cycle 0 stderr");
	is($out, $EXPECTED_NEW_CYCLE_FINAL, "Step 6D: node$i remote read of crh_new_cycle exact content");
	unlike($out, qr/^1\|10\|seed_new_u$/m,
		"Step 6D: node$i does not see stale pre-update row 1 on crh_new_cycle");
	unlike($out, qr/^2\|20\|seed_new_d$/m,
		"Step 6D: node$i does not see deleted row 2 on crh_new_cycle");

	cmp_ok($d_wire, '>=', 1,
		"Step 6D: node$i traversed RPC2 verdict path past local overlay (d_wire=$d_wire)");
	cmp_ok($d_exact, '>=', 1,
		"Step 6D: node$i resolved new-cycle commit via COMMITTED_EXACT (d_exact=$d_exact)");
	is($d_below, 0,
		"Step 6D: node$i did not use BELOW_HORIZON for live new-cycle row (d_below=$d_below)");
	is($d_failclosed, 0,
		"Step 6D: node$i zero fail-closed refusals on crh_new_cycle (d_failclosed=$d_failclosed)");
	is($d_fenced, 0,
		"Step 6D: node0 zero fence refusals on crh_new_cycle (d_fenced=$d_fenced)");
}

{
	my ($rc, $out, $err) = run_seqscan_verbose(
		$node0,
		'SELECT id, v, tag FROM crh_new_cycle WHERE id <= 10 ORDER BY id');
	is($rc,  0,                        'Step 6D: local node0 read of crh_new_cycle rc=0');
	is($err, '',                       'Step 6D: local node0 read of crh_new_cycle 0 stderr');
	is($out, $EXPECTED_NEW_CYCLE_FINAL, 'Step 6D: local node0 read of crh_new_cycle exact content');
}

# ============================================================
# Step 7: Flush checkpoints, verify logs, and tear down cluster
# ============================================================
# Normal shutdown of a formed 4-node cluster that has not completed semantic
# OPEN is outside the scope of this test case.  Flush dirty buffers via
# CHECKPOINT, verify clean logs, then tear down all four nodes with immediate
# shutdown and re-verify logs against the explicit immediate-shutdown allowlist
# (never waiving PANIC, TRAP, FailedAssertion, or Segmentation fault).
for my $i (0 .. 3)
{
	$nodes[$i]->safe_psql('postgres', 'CHECKPOINT', timeout => 60);
}
verify_no_fatal_logs(\@nodes, 'Step 7 pre-teardown');

my @pre_teardown_offsets = map {
	my $sz = -s $_->logfile;
	defined($sz) ? $sz : 0;
} @nodes;

for my $i (0 .. 3)
{
	$nodes[$i]->stop('immediate');
}
$CLEAN_STOP_DONE = 1;
verify_post_teardown_logs(\@nodes, \@pre_teardown_offsets, 'Step 7 post-teardown');

done_testing();
