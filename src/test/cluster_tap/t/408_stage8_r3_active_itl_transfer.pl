#!/usr/bin/env perl
#-------------------------------------------------------------------------
# Active-ITL current-block transfer behavioral checks (L1-L10).
#-------------------------------------------------------------------------

use strict;
use warnings;

use FindBin;
use lib "$FindBin::RealBin/../lib";
use lib "$FindBin::RealBin/../../perl";

use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC usleep);

sub state_value
{
	my ($node, $category, $key) = @_;
	my $value = $node->safe_psql('postgres',
		qq{SELECT value FROM pg_cluster_state
		   WHERE category='$category' AND key='$key'});
	BAIL_OUT("missing $category/$key counter") unless defined($value) && $value =~ /^\d+$/;
	return $value + 0;
}

sub pair_state_value
{
	my ($pair, $category, $key) = @_;
	my $node0 = state_value($pair->node0, $category, $key);
	my $node1 = state_value($pair->node1, $category, $key);
	note("$key node0=$node0 node1=$node1") if $key eq 'g_active_itl_transfer_count';
	return $node0 + $node1;
}

# The immutable native source record identifies the exact page and requester.
# Only inspect the source log written while the peer was acquiring that page.
sub target_tag
{
	my ($node, $table) = @_;
	my $tag = $node->safe_psql('postgres', qq{
		SELECT format('%s/%s/%s/0/0', coalesce(nullif(c.reltablespace, 0), d.dattablespace),
					  d.oid, pg_relation_filenode(c.oid))
		FROM pg_class c, pg_database d
		WHERE c.oid = '$table'::regclass AND d.datname = current_database()});
	BAIL_OUT("missing target identity for $table") unless $tag =~ /^\d+\/\d+\/\d+\/0\/0$/;
	return $tag;
}

sub source_prepared
{
	my ($node, $offset, $tag, $requester) = @_;
	open my $log, '<', $node->logfile or die $!;
	seek $log, $offset, 0 or die $!;
	while (<$log>) {
		return 1 if /X_SOURCE_REFUSAL .* tag=\Q$tag\E requester=$requester .* stage=capture event=complete reason=(?:capture_exact|covered_capture) result=0 /;
	}
	return 0;
}

# Match one writer's new X reservation to its native installation, and then
# to the peer's successful capture for that same request and master session.
sub return_x_prepared
{
	my ($writer_node, $writer_offset, $source_node, $source_offset, $pid, $tag) = @_;
	my $identity = qr/request=([1-9][0-9]*) epoch=[1-9][0-9]* session=([1-9][0-9]*) backend_generation=[1-9][0-9]* generation=[0-9]+ token=[1-9][0-9]*/;
	my (@requests, @installs);
	open my $writer_log, '<', $writer_node->logfile or die $!;
	seek $writer_log, $writer_offset, 0 or die $!;
	while (<$writer_log>)
	{
		push @requests, [$1, $2, $3]
		  if /BLOCK_IO event=X_REQUEST node=0 pid=$pid tag=\Q$tag\E ($identity) x_grant_mono_us=0$/;
		push @installs, $1
		  if /BLOCK_IO event=X_INSTALL node=0 pid=$pid tag=\Q$tag\E ($identity) x_grant_mono_us=[1-9][0-9]*$/;
	}
	note("L9 writer=$pid tag=$tag X requests=" . scalar(@requests) . " installs=" . scalar(@installs));
	return 0 unless @requests == 1 && @installs == 1 && $requests[0][0] eq $installs[0];
	my (undef, $attempt, $session) = @{$requests[0]};
	open my $source_log, '<', $source_node->logfile or die $!;
	seek $source_log, $source_offset, 0 or die $!;
	my $captures = 0;
	while (<$source_log>)
	{
		$captures++ if /X_SOURCE_REFUSAL node=1 tag=\Q$tag\E requester=0 attempt=$attempt job=\d+ formation=\d+ session=$session stage=capture event=complete reason=(?:capture_exact|covered_capture) result=0 /;
	}
	note("L9 attempt=$attempt master_session=$session matching captures=$captures");
	return $captures == 1;
}

sub wait_for_wait_event
{
	my ($node, $pid, $query_pattern, $event, $seconds) = @_;
	my $deadline = time() + $seconds;

	while (time() < $deadline)
	{
		my $observed = $node->safe_psql('postgres', qq{
			SELECT coalesce(wait_event, '') FROM pg_stat_activity
			 WHERE query LIKE '$query_pattern'
			   AND pid = $pid
			   AND state = 'active' LIMIT 1});
		return 1 if defined($observed) && $observed eq $event;
		usleep(200_000);
	}
	return 0;
}

sub make_same_block_table
{
	my ($node0, $node1, $table, $label, $nrows, $split_seed) = @_;
	$nrows //= 2;
	my $path0 = $node0->safe_psql('postgres', "SELECT pg_relation_filepath('$table')");
	my $path1 = $node1->safe_psql('postgres', "SELECT pg_relation_filepath('$table')");
	is($path0, $path1, "$label shared relation path matches");
	if ($split_seed)
	{
		my $source_values = join(', ', map { "($_, 100)" } 2 .. $nrows);
		$node0->safe_psql('postgres', "INSERT INTO $table VALUES $source_values");
		$node1->safe_psql('postgres', "INSERT INTO $table VALUES (1, 100)");
	}
	else
	{
		my $values = join(', ', map { "($_, 100)" } 1 .. $nrows);
		$node0->safe_psql('postgres', "INSERT INTO $table VALUES $values");
	}
	$node0->safe_psql('postgres', 'CHECKPOINT');
	is($node0->safe_psql('postgres',
		"SELECT count(DISTINCT (ctid::text::point)[0]::int) FROM $table"),
		'1', "$label exact CTIDs occupy one heap block");
	return $path0 eq $path1;
}

sub different_row_transfer
{
	my ($pair, $table, $kind, $terminal, $label, $split_seed, $return_trip) = @_;
	my ($node0, $node1) = ($pair->node0, $pair->node1);
	my $tag = target_tag($node0, $table);
	my $active0 = pair_state_value($pair, 'xnode_lever', 'g_active_itl_transfer_count');
	my $self0 = pair_state_value($pair, 'gcs', 'block_x_self_ship_count');
	my $remote0 = pair_state_value($pair, 'gcs', 'block_x_transfer_ship_count');
	my $holder = $node0->background_psql('postgres', on_error_die => 1);

	$holder->query_safe('BEGIN');
	my $source_ctid = $split_seed ? '(0,1)' : '(0,2)';
	my $requester_ctid = $split_seed ? '(0,2)' : '(0,1)';
	if ($kind eq 'data')
	{
		$holder->query_safe("UPDATE $table SET ctr = 200 WHERE ctid = '$source_ctid'");
	}
	else
	{
		$holder->query_safe("SELECT ctr FROM $table WHERE ctid = '$source_ctid' FOR UPDATE");
	}
	my $capture_offset = -s $node0->logfile;
	my ($rc, undef, $err) = $node1->psql('postgres',
		"UPDATE $table SET ctr = ctr + 1 WHERE ctid = '$requester_ctid'");
	is($rc, 0, "$label different-row requester completes while source is active");
	unlike($err, qr/53R9H|held in X by a remote|cross-node write/i,
		"$label did not enter legacy refusal");
	ok(source_prepared($node0, $capture_offset, $tag, 1), "$label entered canonical SourcePrepare");
	cmp_ok(pair_state_value($pair, 'xnode_lever', 'g_active_itl_transfer_count'), '>', $active0,
		"$label counted the first immutable active-X source image");
	is(pair_state_value($pair, 'gcs', 'block_x_self_ship_count'), $self0,
		"$label did not use legacy master-holder destructive success");
	is(pair_state_value($pair, 'gcs', 'block_x_transfer_ship_count'), $remote0,
		"$label did not use legacy remote-holder destructive success");
	# Run the return writer before rollback can let the cleaner reacquire X.
	$return_trip->($tag) if $return_trip;
	$holder->query_safe(uc($terminal));
	$holder->quit;
}

sub same_row_wait
{
	my ($pair, $table, $kind, $terminal, $expected, $label) = @_;
	my ($node0, $node1) = ($pair->node0, $pair->node1);
	my $holder = $node0->background_psql('postgres', on_error_die => 1);
	my $waiter = $node1->background_psql('postgres', on_error_die => 1);

	my $holder_pid = $holder->query_safe('SELECT pg_backend_pid()');
	my $waiter_pid = $waiter->query_safe('SELECT pg_backend_pid()');
	note("$label holder=node0/$holder_pid waiter=node1/$waiter_pid key=1");
	$holder->query_safe('BEGIN');
	if ($kind eq 'data')
	{
		my $version = $holder->query_safe("UPDATE $table SET ctr = 200 WHERE id = 1 RETURNING id, ctr, ctid, xmin");
		note("$label holder wrote [$version]");
	}
	else
	{
		$holder->query_safe("SELECT ctr FROM $table WHERE id = 1 FOR UPDATE");
	}

	# Save an exact result even when the UPDATE returns zero rows. psql
	# keeps these variables in the waiting session until we collect them.
	my $update = "UPDATE $table SET ctr = ctr + 1 WHERE id = 1 RETURNING id, ctr";
	$waiter->query_until(qr/PGRAC_FIRED/,
		"\\echo PGRAC_FIRED\nWITH changed AS ($update) " .
		"SELECT count(*) AS affected, coalesce(string_agg(id::text || '|' || ctr::text, ','), 'none') AS returned " .
		"FROM changed \\gset\n");
	ok(wait_for_wait_event($node1, $waiter_pid, "%$update%", 'GesTxEnqueueWait', 20),
		"$label same-row requester waits on the exact transaction");
	$holder->query_safe(uc($terminal));
	my $start = clock_gettime(CLOCK_MONOTONIC);
	my $result = $waiter->query_safe(q{\echo :affected :returned});
	my $visible = $node1->safe_psql('postgres', "SELECT id, ctr FROM $table WHERE id = 1");
	my $elapsed = clock_gettime(CLOCK_MONOTONIC) - $start;
	note("$table waiter affected/returned=[$result] visible=[$visible] elapsed=$elapsed");
	is_deeply([$result, $visible, $elapsed <= 20 ? 1 : 0], ["1 1|$expected", "1|$expected", 1],
		"$label requester updates one row and reads its returned value after $terminal");
	$waiter->quit;
	$holder->quit;
	return $result eq "1 1|$expected" && $visible eq "1|$expected";
}

my $pair = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'stage8_r3_active_itl',
	# OPEN requires four members. Only node0 and node1 act on the test rows.
	nodes => 4, blackbox => 1, required_operations => [],
	extra_conf          => [
		'autovacuum = off',
		# Startup logs the first failed UNDO identity check at DEBUG1.
		'log_min_messages = debug1',
		'cluster.trace_tx_identity = on',
		'cluster.trace_block_io = on',
		'cluster.ges_request_timeout_ms = 30000',
		'cluster.cssd_heartbeat_interval_ms = 2000',
		'cluster.cssd_dead_deadband_factor = 10',
	]);
$pair->start_cluster;

ok($pair->wait_for_peer_state(0, 1, 'connected', 30), 'L1 node0 sees node1 connected');
ok($pair->wait_for_peer_state(1, 0, 'connected', 30), 'L1 node1 sees node0 connected');
my ($node0, $node1) = ($pair->node0, $pair->node1);
is($node0->safe_psql('postgres', 'SHOW cluster.block_self_contained'), 'off',
	'L1 compatibility setting starts off');

# Publish the fixture schema before any remote actor looks up a test table.
# Keep the commit-conflict case first so its result survives later failures.
my @tables = qw(r3_l1 r3_l2 r3_l3 r3_l4 r3_l5 r3_l6 r3_l7 r3_l8 r3_l9 r3_l10_on r3_l10_off);
$node0->safe_psql('postgres', join('; ', map { "CREATE TABLE $_ (id int PRIMARY KEY, ctr int)" } @tables));
$node0->safe_psql('postgres', 'CHECKPOINT');

if (make_same_block_table($node0, $node1, 'r3_l2', 'L2 DATA same-row commit', 2))
{
	unless (same_row_wait($pair, 'r3_l2', 'data', 'commit', 201, 'L2 DATA commit'))
	{
		$pair->stop_cluster;
		BAIL_OUT('L2 committed-row update needs comparison with the parent binary');
	}
}

if (make_same_block_table($node0, $node1, 'r3_l1', 'L1 DATA different-row', 2, 1))
{
	different_row_transfer($pair, 'r3_l1', 'data', 'rollback', 'L1 DATA', 1);
}

if (make_same_block_table($node0, $node1, 'r3_l4', 'L4 LOCK_ONLY different-row', 2))
{
	different_row_transfer($pair, 'r3_l4', 'lock', 'rollback', 'L4 LOCK_ONLY');
}

if (make_same_block_table($node0, $node1, 'r3_l3', 'L3 DATA same-row abort', 2))
{
	same_row_wait($pair, 'r3_l3', 'data', 'rollback', 101, 'L3 DATA abort');
}

if (make_same_block_table($node0, $node1, 'r3_l5', 'L5 LOCK_ONLY same-row', 2))
{
	same_row_wait($pair, 'r3_l5', 'lock', 'commit', 101, 'L5 LOCK_ONLY');
}

if (make_same_block_table($node0, $node1, 'r3_l6', 'L6 multi-slot', 3, 1))
{
	my $active0 = pair_state_value($pair, 'xnode_lever', 'g_active_itl_transfer_count');
	my $holder = $node0->background_psql('postgres', on_error_die => 1);
	$holder->query_safe('BEGIN');
	$holder->query_safe('UPDATE r3_l6 SET ctr = 200 WHERE id = 2');
	$holder->query_safe('SELECT ctr FROM r3_l6 WHERE id = 3 FOR UPDATE');
	my ($rc, undef, $err) = $node1->psql('postgres',
		'UPDATE r3_l6 SET ctr = ctr + 1 WHERE id = 1');
	is($rc, 0, 'L6 multi-slot DATA+LOCK_ONLY page transfers through one SourcePrepare');
	unlike($err, qr/53R9H|held in X by a remote|cross-node write/i,
		'L6 multi-slot page did not enter legacy refusal');
	cmp_ok(pair_state_value($pair, 'xnode_lever', 'g_active_itl_transfer_count'), '>', $active0,
		'L6 multi-slot transfer counted once at immutable source preparation');
	$holder->query_safe('ROLLBACK');
	$holder->quit;
}

if (make_same_block_table($node0, $node1, 'r3_l7', 'L7 source commit', 2, 1))
{
	my $skip0 = pair_state_value($pair, 'xnode_lever', 'g_stamp_skipped_count');
	different_row_transfer($pair, 'r3_l7', 'data', 'commit', 'L7 source commit', 1);
	cmp_ok(pair_state_value($pair, 'xnode_lever', 'g_stamp_skipped_count'), '>', $skip0,
		'L7 transferred-away source commit omits the local terminal hint');
	is($node1->safe_psql('postgres', q{SELECT ctr FROM r3_l7 WHERE id = 2}), '200',
		'L7 TT/CLOG/undo resolves the committed source version');
}

if (make_same_block_table($node0, $node1, 'r3_l8', 'L8 source abort', 2, 1))
{
	different_row_transfer($pair, 'r3_l8', 'data', 'rollback', 'L8 source abort', 1);
	is($node1->safe_psql('postgres', q{SELECT ctr FROM r3_l8 WHERE ctid = '(0,1)'}), '100',
		'L8 TT/CLOG/undo resolves the aborted source version');
}

if (make_same_block_table($node0, $node1, 'r3_l9', 'L9 away-and-back ABA', 2))
{
	different_row_transfer($pair, 'r3_l9', 'lock', 'rollback', 'L9 away leg', 0, sub {
		my ($tag) = @_;
		my $writer = $node0->background_psql('postgres', on_error_die => 1);
		my $pid = $writer->query_safe('SELECT pg_backend_pid()');
		my $source_offset = -s $node1->logfile;
		my $writer_offset = -s $node0->logfile;
		my $row = $writer->query_safe('UPDATE r3_l9 SET ctr = ctr + 1 WHERE id = 1 RETURNING id, ctr');
		is($row, '1|102', 'L9 return writer updates the original logical row');
		ok(return_x_prepared($node0, $writer_offset, $node1, $source_offset, $pid, $tag) && $row eq '1|102',
			'L9 return writer installs the new X supplied by node1 for its own UPDATE');
		$writer->quit;
	});
}

for my $setting ('on', 'off')
{
	# Both members consume the same authoritative COMMON configuration.
	$node0->safe_psql('postgres',
		"ALTER SYSTEM SET cluster.block_self_contained = $setting");
	$pair->stop_cluster;
	$pair->restart_cluster;
	ok($pair->wait_for_peer_state(0, 1, 'connected', 30),
		"L10 peers reconnect after $setting restart");
	is($node0->safe_psql('postgres', 'SHOW cluster.block_self_contained'), $setting,
		"L10 compatibility setting accepts $setting after restart");
	my $table = "r3_l10_$setting";
	if (make_same_block_table($node0, $node1, $table, "L10 GUC $setting", 2))
	{
		different_row_transfer($pair, $table, 'lock', 'rollback', "L10 GUC $setting");
	}
}

$pair->stop_cluster;
done_testing();
