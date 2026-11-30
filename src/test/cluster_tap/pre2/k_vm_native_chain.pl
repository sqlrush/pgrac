#!/usr/bin/env perl
# Manually selected native 2.12 prerequisite. CC schedules it only after the
# same-binary Rule29 gate; this fixture neither starts a VM nor grants a budget.
use strict;
use warnings;
use FindBin;
use lib "$FindBin::RealBin/../../perl";
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use JSON::PP;
use IPC::Run qw(run timeout);
use Cwd qw(abs_path);
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);

my $cluster;
my $stop_attempted = 0;
my @clients;
my $evidence = {version => 3, writer_node => 2, ios => [], normal_stop => JSON::PP::false};
my $directory = $ENV{TESTLOGDIR} // '.';
my $judge = "$FindBin::RealBin/k_vm_native_chain.py";
my $root = abs_path("$FindBin::RealBin/../../../..");

sub save_evidence
{
	open my $file, '>', "$directory/k-vm-native-chain.json" or die $!;
	print {$file} JSON::PP->new->canonical->pretty->encode($evidence);
	close $file or die $!;
}

sub close_clients
{
	my @errors;
	for my $client (reverse @clients)
	{
		eval { $client->quit; 1 } or push @errors, $@;
	}
	@clients = ();
	die join('', @errors) if @errors;
}

END
{
	eval { close_clients(); 1 } or diag("client exit failed: $@");
	if (defined($cluster) && !$stop_attempted)
	{
		$stop_attempted = 1;
		eval { $cluster->stop_cluster; 1 } or diag("original normal stop failed: $@");
	}
}

sub require_true
{
	die "native evidence refused: $_[1]\n" unless $_[0];
}

sub invoke_judge
{
	my ($input, @args) = @_;
	my ($out, $err) = ('', '');
	my $ok = run([$ENV{PYTHON} // 'python3', '-B', $judge, @args],
		'<', \$input, '>', \$out, '2>', \$err, timeout(10));
	require_true($out ne '', "judge returned no result: $err");
	return ($ok, decode_json($out));
}

sub vm_flags
{
	my ($node) = @_;
	my $flags = decode_json($node->safe_psql('postgres', q{SELECT row_to_json(v)
		FROM pg_visibility_map('k_vm_native'::regclass, 0) AS v}));
	require_true(JSON::PP::is_bool($flags->{all_visible}) && JSON::PP::is_bool($flags->{all_frozen}),
		'known VM flags required');
	return $flags;
}

sub metrics
{
	my ($node) = @_;
	return decode_json($node->safe_psql('postgres', q{SELECT json_object_agg(key, value)
		FROM pg_cluster_state WHERE category='pcm' AND key LIKE 'vm_%'}));
}

sub session
{
	my ($node) = @_;
	my $client = $node->background_psql('postgres', timeout => 120);
	push @clients, $client;
	return $client;
}

sub record_ios
{
	my ($node, $ordinal, $stage) = @_;
	my $key = $stage eq 'published' ? 1 : 42;
	# A separate backend also on the writer node must not see its uncommitted row.
	my $client = session($node);
	$client->query_safe('SET enable_seqscan=off; SET enable_bitmapscan=off; SET enable_indexonlyscan=on');
	my $vm = decode_json($client->query_safe(q{SELECT row_to_json(v)
		FROM pg_visibility_map('k_vm_native'::regclass, 0) AS v}));
	my $plan = decode_json($client->query_safe(qq{EXPLAIN
		(ANALYZE, COSTS OFF, TIMING OFF, FORMAT JSON)
		SELECT id FROM k_vm_native WHERE id=$key}));
	my $rows = $client->query_safe("SELECT id FROM k_vm_native WHERE id=$key");
	push @{$evidence->{ios}}, {node => $ordinal, stage => $stage,
		vm => $vm, plan => $plan, rows => $rows};
	$client->quit;
	pop @clients;
	save_evidence();
}

# Observe committed versions from a separate session. FullXid comes from
# each original INSERT transaction; a tuple's raw xmin cannot supply its epoch.
sub seed_nonempty_page
{
	my ($node) = @_;
	my $client = session($node);
	my %xid;
	for my $id (1, 2)
	{
		$client->query_safe('BEGIN');
		$client->query_safe("INSERT INTO k_vm_native VALUES($id,$id)");
		$xid{$id} = $client->query_safe('SELECT pg_current_xact_id()::text');
		require_true($xid{$id} =~ /^[1-9][0-9]*$/, 'original seed FullXid');
		$client->query_safe('COMMIT');
	}
	$client->quit;
	pop @clients;
	my $rows = decode_json($node->safe_psql('postgres', q{SELECT json_agg(
		json_build_object('id', id, 'ctid', ctid::text, 'xmin', xmin::text) ORDER BY id)
		FROM k_vm_native}));
	require_true(ref($rows) eq 'ARRAY' && @$rows == 2, 'both seed rows committed');
	for my $row (@$rows)
	{
		require_true(exists $xid{$row->{id}} && $row->{ctid} =~ /^\(0,[1-9][0-9]*\)$/,
			'seed tuple on the original heap block');
		$row->{creator_xid} = $xid{$row->{id}};
	}
	$evidence->{creators} = $rows;
	$evidence->{before_vacuum} = vm_flags($node);
	save_evidence();
	require_true(!$evidence->{before_vacuum}{all_visible} && !$evidence->{before_vacuum}{all_frozen},
		'nonempty seed starts with clear flags');

	# Compare as xid8 on the server; observe the same sample we export.
	# Each poll is a new statement and holds no snapshot while sleeping.
	my $poller = session($node);
	$poller->query_safe("SET statement_timeout='5s'");
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + 60;
	while (1)
	{
		my $sample = decode_json($poller->query_safe(qq{SELECT json_build_object(
			'floor', f::text, 'advanced', f > GREATEST('$xid{1}'::xid8,'$xid{2}'::xid8))
			FROM test_pgrac_published_freeze_floor() AS f}));
		$evidence->{published_floor} = $sample->{floor};
		require_true(clock_gettime(CLOCK_MONOTONIC) < $deadline,
			'published FullXid floor did not pass both seed creators in 60s');
		last if $sample->{advanced};
		sleep 0.5;
	}
	$poller->quit;
	pop @clients;
	save_evidence();
}

my ($ready, $source) = invoke_judge('', '--source-root', $root);
$evidence->{source_precheck} = $source;
save_evidence();
BAIL_OUT('original source chain is incomplete: ' . encode_json($source)) unless $ready;
pass('original source entries exist; this is not a native completion verdict');

my $ok = eval {
	$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster('k_vm_native',
		nodes => 4, blackbox => 1, required_operations => [],
		extra_conf => ['autovacuum=off', 'cluster.trace_block_io=on',
			'cluster.trace_tx_identity=on', 'cluster.read_scache=off']);
	$cluster->start_cluster;
	my @nodes = $cluster->nodes;
	my ($publisher, $reader, $writer_node) = @nodes[0, 1, 2];
	# Shared mode does not install extension objects. Bind read-only probes from the installed
	# pg_visibility, pg_walinspect and test_pgrac_r4_native_tx modules.
	$publisher->safe_psql('postgres', q{
		CREATE FUNCTION pg_visibility_map(regclass, blkno bigint,
			all_visible OUT boolean, all_frozen OUT boolean)
		RETURNS record
		AS '$libdir/pg_visibility', 'pg_visibility_map'
		LANGUAGE C STRICT;
		REVOKE ALL ON FUNCTION pg_visibility_map(regclass, bigint) FROM PUBLIC;
		CREATE FUNCTION pg_get_wal_records_info(IN start_lsn pg_lsn,
			IN end_lsn pg_lsn,
			OUT start_lsn pg_lsn,
			OUT end_lsn pg_lsn,
			OUT prev_lsn pg_lsn,
			OUT xid xid,
			OUT resource_manager text,
			OUT record_type text,
			OUT record_length int4,
			OUT main_data_length int4,
			OUT fpi_length int4,
			OUT description text,
			OUT block_ref text)
		RETURNS SETOF record
		AS '$libdir/pg_walinspect', 'pg_get_wal_records_info'
		LANGUAGE C STRICT PARALLEL SAFE;
		REVOKE EXECUTE ON FUNCTION pg_get_wal_records_info(pg_lsn, pg_lsn) FROM PUBLIC;
		CREATE FUNCTION test_pgrac_published_freeze_floor() RETURNS xid8
		AS '$libdir/test_pgrac_r4_native_tx', 'test_pgrac_published_freeze_floor'
		LANGUAGE C VOLATILE;
		REVOKE ALL ON FUNCTION test_pgrac_published_freeze_floor() FROM PUBLIC;
		CREATE TABLE k_vm_native(id int PRIMARY KEY, v int)});
	seed_nonempty_page($publisher);
	$publisher->safe_psql('postgres', 'VACUUM(TRUNCATE OFF) k_vm_native');
	my $locator = $publisher->safe_psql('postgres', q{SELECT
		COALESCE(NULLIF(c.reltablespace,0),d.dattablespace)::text || '/' ||
		d.oid::text || '/' || pg_relation_filenode(c.oid)::text
		FROM pg_class c, pg_database d WHERE c.oid='k_vm_native'::regclass
		AND d.datname=current_database()});
	require_true($locator =~ /^[1-9][0-9]*\/[1-9][0-9]*\/[1-9][0-9]*$/, 'exact relation locator');
	$evidence->{heap_tag} = "$locator/0/0";
	$evidence->{vm_tag} = "$locator/2/0";
	$evidence->{index_locator} = $publisher->safe_psql('postgres', q{SELECT
		COALESCE(NULLIF(c.reltablespace,0),d.dattablespace)::text || '/' ||
		d.oid::text || '/' || pg_relation_filenode(c.oid)::text
		FROM pg_class c, pg_database d WHERE c.oid='k_vm_native_pkey'::regclass
		AND d.datname=current_database()});
	$evidence->{heap_blocks} = $publisher->safe_psql('postgres', q{SELECT
		pg_relation_size('k_vm_native') / current_setting('block_size')::bigint});
	require_true($evidence->{heap_blocks} eq '1', 'one nonempty heap block');
	$evidence->{published} = vm_flags($publisher);
	$evidence->{retained} = vm_flags($reader);
	for my $stage (qw(published retained))
	{
		require_true($evidence->{$stage}{all_visible}, "nonempty AV must be present at $stage");
	}
	for my $ordinal (0 .. 3)
	{
		record_ios($nodes[$ordinal], $ordinal, 'published');
	}
	pass('VACUUM published AV on the committed seed page and a peer observed it');
	$evidence->{before} = metrics($writer_node);
	my $writer = session($writer_node);
	$evidence->{writer_pid} = $writer->query_safe('SELECT pg_backend_pid()');
	my $start = $writer->query_safe('SELECT pg_current_wal_insert_lsn()');
	require_true($start =~ /^[0-9A-F]+\/[0-9A-F]+$/, 'native WAL start');
	$writer->query_safe('BEGIN');
	my $tid = $writer->query_safe('INSERT INTO k_vm_native VALUES(42,7) RETURNING ctid');
	require_true($tid =~ /^\(0,[1-9][0-9]*\)$/, 'INSERT uses the original target block');
	$evidence->{xid} = $writer->query_safe(q{SELECT
		(pg_current_xact_id()::text::numeric % 4294967296)::text});
	require_true($evidence->{xid} =~ /^[1-9][0-9]*$/, 'original WAL transaction id');
	$evidence->{uncommitted_count} = $reader->safe_psql('postgres', 'SELECT count(*) FROM k_vm_native WHERE id=42');
	$evidence->{cleared} = vm_flags($reader);
	for my $ordinal (0 .. 3)
	{
		record_ios($nodes[$ordinal], $ordinal, 'uncommitted');
	}
	$writer->query_safe('COMMIT');
	my $end = $writer->query_safe('SELECT pg_current_wal_insert_lsn()');
	require_true($end =~ /^[0-9A-F]+\/[0-9A-F]+$/, 'native WAL end');
	$evidence->{wal_start} = $start;
	$evidence->{wal_end} = $end;
	$evidence->{after} = metrics($writer_node);
	my $xid = $evidence->{xid};
	$evidence->{wal} = decode_json($writer->query_safe(qq{SELECT COALESCE(json_agg(
		json_build_object('start',(start_lsn-'0/0'::pg_lsn)::text,
		'end',(end_lsn-'0/0'::pg_lsn)::text,'xid',xid::text,'rm',resource_manager,
		'type',record_type,'description',description,'block_ref',block_ref)
		ORDER BY start_lsn), '[]'::json)
		FROM pg_get_wal_records_info('$start'::pg_lsn,'$end'::pg_lsn)
		WHERE xid::text='$xid'}));
	$evidence->{peers} = [];
	for my $ordinal (0 .. 3)
	{
		my $client = session($nodes[$ordinal]);
		$client->query_safe('SET enable_seqscan=off; SET enable_bitmapscan=off; SET enable_indexonlyscan=off');
		push @{$evidence->{peers}}, {node => $ordinal,
			plan => $client->query_safe('EXPLAIN(COSTS OFF) SELECT id,v FROM k_vm_native WHERE id=42'),
			rows => $client->query_safe('SELECT id,v FROM k_vm_native WHERE id=42')};
	}
	for my $ordinal (0 .. 3)
	{
		record_ios($nodes[$ordinal], $ordinal, 'committed');
	}
	save_evidence();
	close_clients();
	$stop_attempted = 1;
	$cluster->stop_cluster;
	$evidence->{normal_stop} = JSON::PP::true;
	undef $cluster;
	save_evidence();
	my ($accepted, $verdict) = invoke_judge(encode_json($evidence));
	$evidence->{verdict} = $verdict;
	save_evidence();
	require_true($accepted, encode_json($verdict));
	require_true($verdict->{status} eq 'NATIVE_NONEMPTY_CHAIN_IOS_OBSERVED',
		'IOS verdict cannot be replaced by legacy chain evidence');
	pass('native remote VM X completion and clear precede exact heap/VM WAL, index WAL and COMMIT');
	pass('uncommitted row stays hidden, all four ordinary index reads agree, original normal stop succeeds');
	pass('all four IOS consumers avoid the heap for the published seed and fetch heap after VM clear');
	1;
};
if (!$ok)
{
	$evidence->{error} = "$@";
	save_evidence();
	BAIL_OUT($evidence->{error});
}
done_testing();
