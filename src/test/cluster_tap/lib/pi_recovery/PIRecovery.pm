package PIRecovery;
use strict;
use warnings FATAL => 'uninitialized';
use Exporter 'import';
use File::Basename qw(dirname);
use File::Spec;
use Digest::SHA qw(sha256_hex);
use JSON::PP;
use Test::More ();
our @EXPORT_OK = qw(run_cuts run_committed_restart);
my $fixture_bin = File::Spec->rel2abs(dirname(__FILE__));

sub equal
{
	my ($got, $want, $what) = @_;
	die "$what: missing or different\n" unless defined $got && defined $want && $got eq $want;
}
sub same
{
	my ($a, $b, $label) = @_;
	my $json = JSON::PP->new->canonical;
	equal($json->encode($a), $json->encode($b), $label);
}
# Fixed-width hex avoids signed SCN / LSN conversions in Perl or JSON.
sub token
{
	my ($v) = @_;
	die "invalid page SCN\n" unless defined $v && $v =~ /\A[0-9a-f]{16}\z/ && substr($v, 2) ne '0' x 14;
	return substr($v, 2);
}
sub lsn
{
	my ($v) = @_;
	die "invalid WAL position\n" unless defined $v && $v =~ /\A[0-9a-f]{16}\z/ && $v ne '0' x 16;
	return $v;
}
sub disk_page
{
	my ($path) = @_;
	open my $f, '<:raw', $path or die "open fixture heap: $!";
	die 'expected one 8K target heap block' unless -s $f == 8192;
	read($f, my $page, 8192) == 8192 or die 'short target readback';
	close($f) or die "close fixture heap: $!";
	return { scn => sprintf('%016x', unpack('Q', substr($page,24,8))), sha => sha256_hex($page) };
}
# A cleared page may release its own floor. Every remaining source still
# constrains recycling, including those unrelated to the tested block.
sub check_remaining
{
	my ($sources,$needed,$current) = @_;
	die 'missing remaining WAL inventory' unless ref($needed) eq 'HASH';
	same([sort keys %$current],[sort keys %$sources],'all WAL source positions');
	lsn($current->{$_}) for keys %$current;
	for my $source (keys %$needed)
	{
		die 'remaining WAL source missing' unless exists $current->{$source};
		die 'remaining WAL recycled' if lsn($current->{$source}) gt lsn($needed->{$source});
	}
}

sub check_lowers
{
	my ($original, $needed, $current) = @_;
	die 'unknown required WAL source' if grep { !exists $original->{$_} } keys %$needed;
	same([sort keys %$current], [sort keys %$original], 'all registered WAL sources');
	for my $src (keys %$original)
	{
		my ($was,$now) = map { lsn($_) } ($original->{$src},$current->{$src});
		die "advanced protected ROOT lower for $src" if exists $needed->{$src} && $now gt $was;
		die "missing required WAL for $src" if exists $needed->{$src} && $now gt lsn($needed->{$src});
	}
}
# Independent WAL inventory is sampled at the cut. The execution trace must
# match its exact suffix from a surviving candidate, including source and LSN.
sub expected_edges
{
	my ($cut, $base, $victim) = @_;
	die 'invalid recovery base' unless $base->{kind} eq 'disk' ||
		($base->{kind} eq 'pi' && $base->{node} =~ /\A[0-3]\z/ && $base->{node} != $victim);
	die 'recovery selected an unobserved base' unless grep {
		JSON::PP->new->canonical->encode($_) eq JSON::PP->new->canonical->encode($base)
	} @{$cut->{bases}};
	equal($base->{incarnation}, $cut->{incarnation}, 'base incarnation');
	die 'missing base digest' unless $base->{sha} =~ /\A[0-9a-f]{64}\z/;
	my $version = $base->{scn};
	token($version);
	my (%next, %previous_end);
	for my $edge (@{$cut->{wal_edges}})
	{
		my ($before,$after,$src) = @{$edge}{qw(before result source)};
		equal($edge->{incarnation},$cut->{incarnation},'WAL edge incarnation');
		die 'unknown WAL source' unless exists $cut->{needed}{$src};
		die 'non-advancing or branched PAGE history' if token($before) ge token($after) || exists $next{$before};
		my ($start,$stop) = map { lsn($_) } @{$edge}{qw(start end)};
		die 'invalid per-source WAL order' if $start ge $stop ||
			(exists $previous_end{$src} && $start lt $previous_end{$src});
		$previous_end{$src} = $stop;
		$next{$before} = $edge;
	}
	my @required;
	while ($version ne $cut->{goal_scn})
	{
		my $edge = $next{$version} // die 'missing exact before/result edge';
		push @required, $edge;
		$version = $edge->{result};
	}
	return \@required;
}

sub check_replay
{
	my ($cut, $end, $victim, $need_delta) = @_;
	my $edges = expected_edges($cut, $end->{base}, $victim);
	die 'post-modification leg did not exercise redo' if $need_delta && !@$edges;
	same($end->{applied}, $edges, 'executed PAGE edges');
	equal($end->{durable}{scn},$cut->{goal_scn},'durable result');
}

sub required_gap
{
	my ($cut, $eligible, $missing, $victim) = @_;
	die 'no eligible recovery base' unless ref($eligible) eq 'ARRAY' && @$eligible;
	my @survivors = grep {
		$_->{incarnation} eq $cut->{incarnation}
			&& ($_->{kind} eq 'disk' || ($_->{kind} eq 'pi' && $_->{node} != $victim))
	} @{$cut->{bases}};
	my $json = JSON::PP->new->canonical;
	my @expected = sort map { $json->encode($_) } @survivors;
	my @reported = sort map { $json->encode($_) } @$eligible;
	same(\@expected,\@reported,'eligible base set');
	for my $base (@survivors)
	{
		my $edges = expected_edges($cut,$base,$victim);
		die 'eligible base can bypass withheld WAL' unless grep {
			$_->{source} eq $missing->{source} && $_->{start} eq $missing->{start}
		} @$edges;
	}
}

sub check_stale_notice
{
	my ($before,$after,$kind,$bitmap,$old_revision,$old_incarnation) = @_;
	die 'no protected holder' unless $before->{holder} =~ /\A[01]\z/
		&& ($bitmap & (1 << $before->{holder})) && ($before->{bitmap} & (1 << $before->{holder}))
		&& $before->{pi_refs} == 1 && length $before->{boot};
	die 'missing live incarnation' unless $before->{incarnation} =~ /\A[0-9a-f]{32}\z/;
	if ($kind eq 'reused_tag')
	{
		die 'no new incarnation' if $before->{incarnation} eq $old_incarnation;
	}
	else
	{
		equal($before->{incarnation},$old_incarnation,'new revision in original incarnation');
		die 'no newer holder revision' unless $before->{revision} > $old_revision;
	}
	same($after,$before,'protected holder state changed on stale delivery');
}

# Counts below are actual exits for the original nonce, directory cut and
# holder revisions, accumulated over both boots. An ACK is not an exit.
sub retirement
{
	my ($phase, $s) = @_;
	my %shape = (
		synced_unsent    => [0,0,0,0,3],
		part_delivered   => [1,1,1,0,3],
		release_lost_ack => [1,1,0,0,3],
		before_clear     => [3,3,3,0,3],
		after_clear      => [3,3,3,1,0]);
	my $v = $shape{$phase} // die "unknown retirement cut";
	my ($sent,$released,$ack,$clears,$bits) = @$v;
	# Either A or B can be first. Normalize bit positions only for the
	# one-holder cuts, preserving the identity across delivery/release/ACK.
	if ($sent == 1 && ($s->{delivered_mask} // -1) == 2)
	{
		$sent = $released = 2;
		$ack = 2 if $ack;
	}
	equal($s->{delivered_mask},$sent,'delivery mask');
	equal($s->{ack_mask},$ack,'ACK mask');
	equal($s->{master_clears},$clears,'actual master clears');
	equal($s->{bitmap},$bits,'original directory bitmap');
	same($s->{holder_releases},[($released & 1) ? 1 : 0, ($released & 2) ? 1 : 0],
		'actual exits per original holder');
}

# Before the first send the durable object is the page, not a notice. Sample
# each original holder locally, both before the crash and on the survivors.
sub unsent_pi
{
	my ($s,$holder,$writers) = @_;
	my @pi = grep { $_->{kind} eq 'pi' && $_->{node} == $holder } @{$s->{bases}};
	die 'expected one original PI per holder' unless @pi == 1;
	my $pi = $pi[0];
	equal($pi->{tag},$s->{tag},'PI page');
	equal($pi->{incarnation},$s->{incarnation},'PI incarnation');
	equal($pi->{boot},$writers->[$holder]{boot},'PI holder boot');
	token($pi->{scn});
	die 'missing original PI identity' unless $pi->{revision} =~ /\A[1-9][0-9]*\z/
		&& $pi->{sha} =~ /\A[0-9a-f]{64}\z/;
	die 'empty holder WAL inventory' unless ref($pi->{needed}) eq 'HASH' && keys %{$pi->{needed}};
	for my $source (keys %{$pi->{needed}})
	{
		die 'missing holder WAL interval' unless exists $s->{needed}{$source}
			&& lsn($s->{needed}{$source}) le lsn($pi->{needed}{$source});
	}
	return $pi;
}

sub check_unsent_holders
{
	my ($cut,$survivor,$disk,$writers) = @_;
	equal($survivor->{tag},$cut->{tag},'same unsent page');
	equal($survivor->{incarnation},$cut->{incarnation},'same unsent incarnation');
	same($cut->{durable},$disk,'disk read at the synchronized cut');
	same($survivor->{durable},$disk,'disk reread after master exit');
	retirement('synced_unsent',$survivor);
	for my $holder (0,1)
	{
		my $first = unsent_pi($cut,$holder,$writers);
		my $live = unsent_pi($survivor,$holder,$writers);
		for my $field (qw(revision scn sha needed))
		{
			same($live->{$field},$first->{$field},"surviving holder $holder $field");
		}
	}
	check_lowers($cut->{lower},$cut->{needed},$survivor->{lower});
}

sub check_reissued_notice
{
	my ($cut,$r,$writers) = @_;
	my $key = $r->{retirement_key};
	my $master = $r->{master};
	die 'missing replacement master' unless defined $master && $master =~ /\A[0-3]\z/
		&& $master != $cut->{master};
	equal($key->{master},$master,'new master issued the notice');
	equal($key->{master_boot},$writers->[$master]{boot},'new master boot');
	equal($r->{master_boot},$key->{master_boot},'current directory master boot');
	for my $field (qw(tag incarnation))
	{
		equal($r->{$field},$cut->{$field},"recovered $field");
		equal($key->{$field},$cut->{$field},"reissued $field");
	}
	equal($key->{disk_scn},$cut->{durable}{scn},'reissued full disk version');
	same($r->{durable},$cut->{durable},'new proof covers synchronized bytes');
	die 'missing reissued nonce or cut' unless $key->{nonce} =~ /\A[1-9][0-9]*\z/
		&& $key->{cut} && $cut->{storage_cut} && $key->{cut} ne $cut->{storage_cut};
	# Some producers reserve a nonce before sending. It is optional at the
	# old master; when present it must not be reused by the new issuer.
	my $old = $cut->{retirement_key};
	die 'reused unsent nonce' if defined $old && $old->{nonce} && $key->{nonce} eq $old->{nonce};
	for my $holder (0,1)
	{
		my $pi = unsent_pi($cut,$holder,$writers);
		my $ack = $key->{holders}[$holder];
		for my $field (qw(node boot revision))
		{
			equal($ack->{$field},$pi->{$field},"reissued holder $holder $field");
		}
	}
	retirement('after_clear',$r);
}

sub transaction
{
	my ($i, $commit) = @_;
	my $add = 1 << ($i - 1);
	return "BEGIN;\nUPDATE pi_recovery_page SET v=v+$add WHERE id=1;\n".
		"INSERT INTO pi_recovery_commits VALUES ($i);\n".($commit ? "COMMIT;\n" : '');
}
# Keep the standard TAP lifecycle, including its PID bookkeeping. Its pg_ctl
# invocation goes through the cohort's original namespace/credential driver.
sub member_ctl
{
	my ($c, $action, $victim) = @_;
	die 'unexpected member operation' unless $action eq 'stop' || $action eq 'rejoin';
	my $node = $c->node($victim);
	local $ENV{PI_TAP_LAYOUT} = "$c->{layout}{root}/blackbox-layout.json";
	local $ENV{PI_TAP_MEMBER} = $victim;
	local $ENV{PATH} = "$fixture_bin:$ENV{PATH}";
	if ($action eq 'stop')
	{
		$node->_update_pid(1);
		$node->stop('immediate', fail_ok => 1) or die 'immediate stop failed';
		$c->{cleanup_nodes} = [grep { $_ != $victim } 0 .. 3];
	}
	else
	{
		$node->start(fail_ok => 1) or die 'same-DATA restart failed';
		delete $c->{cleanup_nodes};
	}
}

sub prepare_table
{
	my ($node) = @_;
	$node->safe_psql('postgres', q{
		CREATE TABLE pi_recovery_page(id integer, v integer) WITH (autovacuum_enabled=false);
		CREATE TABLE pi_recovery_commits(id integer PRIMARY KEY);
		INSERT INTO pi_recovery_page VALUES (1,0)});
	$node->safe_psql('postgres', 'VACUUM FREEZE pi_recovery_page');
	$node->safe_psql('postgres', 'CHECKPOINT');
	my $path = $node->safe_psql('postgres', q{SELECT pg_relation_filepath('pi_recovery_page')});
	die 'unexpected heap location' unless $path =~ m{\Abase/([1-9][0-9]*)/([1-9][0-9]*)\z};
	return ($path, "1663/$1/$2/0/0");
}

# The module reads the existing PCM owner under its own lock. Bind it once
# before a crash; observations after the stop only execute SELECT.
sub bind_holder_probe
{
	my ($node) = @_;
	$node->safe_psql('postgres', q{
		CREATE FUNCTION public.pi_tap_local_holder(oid,oid,oid) RETURNS text
		AS '$libdir/test_pi_recovery', 'test_pi_recovery_holder'
		LANGUAGE C STRICT VOLATILE}, timeout => 30);
}

sub holder_sample
{
	my ($c,$id,$writer,$tag,$label) = @_;
	my @locator = $tag =~ m{\A([1-9][0-9]*)/([1-9][0-9]*)/([1-9][0-9]*)/0/0\z};
	die 'expected fixture main fork block zero' unless @locator == 3;
	my $raw = $c->node($id)->safe_psql('postgres',
		"SELECT public.pi_tap_local_holder(" . join(',', @locator) . ")", timeout => 30);
	die "no native holder WAL sample at $label on node $id" unless length $raw;
	my $s = decode_json($raw);
	equal($s->{tag}, $tag, 'local holder physical address');
	equal($s->{system_identifier}, $c->{system_identifier}, 'local holder database');
	equal($s->{node}, $id, 'sampled holder member');
	equal($s->{boot}, $writer->{boot}, 'sampled holder boot');
	Test::More::note("$label native holder $raw");
	return $s;
}

sub check_rows
{
	my ($c, $expected) = @_;
	for my $node ($c->nodes)
	{
		equal($node->safe_psql('postgres',q{SELECT
			(SELECT string_agg(id::text || '=' || v::text, ',' ORDER BY id) FROM pi_recovery_page),
			count(*),string_agg(id::text,',' ORDER BY id) FROM pi_recovery_commits}, timeout => 30),
			$expected, 'recovered rows and exact committed transaction ledger');
	}
}

# Convert the native SQL spelling without floating-point arithmetic.
sub sql_lsn_hex
{
	my ($lsn) = @_;
	my ($hi,$lo) = $lsn =~ m{\A([0-9A-Fa-f]{1,8})/([0-9A-Fa-f]{1,8})\z};
	die 'invalid native WAL position' unless defined $hi;
	return sprintf('%08x%08x',hex($hi),hex($lo));
}

sub check_handoff_wal
{
	my ($held,$writer,$start,$flushed) = @_;
	my $edge = $held->{last};
	for my $field (qw(node thread boot))
	{
		equal($edge->{$field},$writer->{$field},"handoff source $field");
	}
	equal($edge->{generation},$writer->{wal_generation},'handoff WAL generation');
	die 'retained record outside the observed handoff WAL interval'
		unless lsn($edge->{start}) ge $start && lsn($edge->{end}) le $flushed
		&& $edge->{start} lt $edge->{end};
}

# After the committed control has recovered, hand the page from A to B
# again. The live psql session acknowledges its UPDATE and INSERT and stays
# idle inside that transaction until its postmaster is stopped.
sub crash_open_requester_transaction
{
	my ($c,$tag,$writers) = @_;
	my ($holder,$requester) = ($c->node(0),$c->node(1));
	bind_holder_probe($holder);
	my $start = sql_lsn_hex($holder->safe_psql('postgres',
		'SELECT pg_current_wal_insert_lsn()', timeout => 30));
	$holder->safe_psql('postgres', transaction(3,1), timeout => 30);
	my $flushed = sql_lsn_hex($holder->safe_psql('postgres',
		'SELECT pg_current_wal_flush_lsn()', timeout => 30));
	my $session = $requester->background_psql('postgres', timeout => 30);
	$session->query_safe(transaction(4,0));
	equal($session->query_safe(q{SELECT v FROM pi_recovery_page WHERE id=1 AND
		EXISTS (SELECT FROM pi_recovery_commits WHERE id=4)}), 15,
		'requester observed its uncommitted row and ledger entry');
	my $before = holder_sample($c,0,$writers->[0],$tag,'before requester stop');
	check_handoff_wal($before,$writers->[0],$start,$flushed);
	member_ctl($c,'stop',1);
	eval { $session->quit }; # psql loses its backend on immediate shutdown.
	my $live = holder_sample($c,0,$writers->[0],$tag,'requester down');
	same($live,$before,'surviving holder and both original WAL references');
	member_ctl($c,'rejoin',1);
	my $fresh = $c->wait_open;
	equal($fresh->[1]{thread},$writers->[1]{thread},'original requester thread');
	die 'requester boot unchanged after second crash' if $fresh->[1]{boot} eq $writers->[1]{boot};
	for my $id (0,2,3)
	{
		equal($fresh->[$id]{boot},$writers->[$id]{boot},'original survivor boot');
	}
	check_rows($c,'1=7|3|1,2,3');
}

# This independent SQL leg can exercise crash recovery on an installed cohort
# before the target-scoped barriers exist. A capture record alone says nothing
# about PI survival, replacement, or a safe WAL floor at the crash boundary.
sub run_committed_restart
{
	my ($family) = @_;
	Test::More::subtest("$family committed handoff and same-DATA restart", sub {
		my $name = "pi_${family}_sql";
		local $ENV{PGRAC_PRE2_ENTRY_FILE} = $ENV{PGRAC_PI_RECOVERY_ENTRIES}
			? "$ENV{PGRAC_PI_RECOVERY_ENTRIES}/$name.json" : $ENV{PGRAC_PRE2_ENTRY_FILE};
		Scenario::run_scenario($name, [], sub {
			my ($c) = @_;
			my @n = $c->nodes;
			my ($path,$tag) = prepare_table($n[0]);
			my @route = $family eq 'holder' ? (0,1,0,2) : (0,1);
			my $victim = $family eq 'holder' ? 0 : 1;
			my $original = $c->{writers};
			for my $i (0 .. $#route)
			{
				my $previous = $i ? $n[$route[$i-1]] : undef;
				my $offset = $previous ? -s $previous->logfile : 0;
				$n[$route[$i]]->safe_psql('postgres',transaction($i+1,1), timeout => 30);
				next unless $previous;
				open my $log, '<', $previous->logfile or die $!;
				seek($log,$offset,0) or die $!;
				my $peer = $route[$i];
				die "missing target capture for $tag to node $peer" unless grep {
					/X_SOURCE_REFUSAL .* tag=\Q$tag\E requester=$peer .* stage=capture event=complete reason=(?:capture_exact|covered_capture) result=0 /
				} <$log>;
			}
			disk_page($c->shared_root . "/$path");
			member_ctl($c,'stop',$victim);
			member_ctl($c,'rejoin',$victim);
			my $fresh = $c->wait_open;
			equal($fresh->[$victim]{thread},$original->[$victim]{thread},'restarted original WAL thread');
			die 'original boot survived immediate stop' if $fresh->[$victim]{boot} eq $original->[$victim]{boot};
			check_rows($c, $family eq 'holder' ? '1=15|4|1,2,3,4' : '1=3|2|1,2');
			crash_open_requester_transaction($c,$tag,$fresh) if $family eq 'requester';
			$c->stop_cluster;
		}, ['cluster.trace_block_io=on','cluster.trace_tx_identity=on','synchronous_commit=on']);
	});
}

sub run_case
{
	my ($c,$family,$phase,$fault) = @_;
	my @n = $c->nodes;
	my $sql = sub { $_[0]->safe_psql('postgres', $_[1], timeout => 30) };
	my ($path,$tag) = prepare_table($n[0]);
	my $unsent = $family eq 'retire' && $phase eq 'synced_unsent';
	bind_holder_probe($n[0]) if $unsent || ($family eq 'holder' && $phase eq 'published');
	my @writers = map { my $w = $_; +{ map { $_ => $w->{$_} } qw(node thread incarnation wal_generation boot) } } @{$c->{writers}};
	my $req = {system_identifier=>$c->{system_identifier}, tag=>$tag, writers=>\@writers,
		family=>$family, phase=>$phase, fault=>$fault, name=>"pi_${family}_$phase", node=>3};
	# Arm before the first handoff; hold background retirement for this tag
	# until the designated checkpoint, never freeze foreground prewrites.
	my $arm = $c->observe('barrier_arm', $req);
	equal($arm->{name},$req->{name},'armed native barrier');
	equal($arm->{tag},$tag,'armed physical tag');
	equal($arm->{system_identifier},$req->{system_identifier},'armed cluster');
	my $cookie = $arm->{cookie} // die 'missing armed cut cookie';
	die 'empty cookie' unless length $cookie;
	my $inc = $arm->{incarnation};
	die 'invalid segment incarnation' unless defined $inc && $inc =~ /\A[0-9a-f]{32}\z/ && $inc ne '0' x 32;
	my %key = (cookie=>$cookie, tag=>$tag, incarnation=>$inc, system_identifier=>$req->{system_identifier});
	my $obs = sub {
		my ($op,$where,%args) = @_;
		my $r = $c->observe($op,{%$req,%key,where=>$where,%args});
		equal($r->{$_},$key{$_},"$where $_") for keys %key;
		equal($r->{where},$where,'observation boundary');
		if ($op eq 'barrier_wait')
		{
			equal($r->{name},$args{name} // $req->{name},'original barrier hit');
			die 'missing native barrier hit' unless $r->{hits} > 0;
		}
		for my $field (qw(receipt_id duty token terminal_proof retirement_key))
		{
			same($r->{$field},$args{$field},"$where $field") if exists $args{$field};
		}
		return $r;
	};
	$sql->($n[0],transaction(1,1));
	my $requester = $family eq 'requester' ? 1 : 2;
	my $old;
	if ($family eq 'requester')
	{
		$old = $obs->('pi_recovery_sample','before_install');
	}
	else
	{
		$sql->($n[1],transaction(2,1));
		$old = $obs->('pi_recovery_sample','before_supersede');
		token($old->{holder_scn});
		equal($old->{holder_node},0,'original PI belongs to A');
		$sql->($n[0],transaction(3,1));
	}
	my $committed = $family eq 'retire' || $phase eq 'committed';
	my $session = $n[$requester]->background_psql('postgres', timeout=>90);
	my $txid = $family eq 'requester' ? 2 : 4;
	if ($committed)
	{
		$session->query_safe(transaction($txid,1));
	}
	if ($family eq 'retire' || !$committed)
	{
		my $trigger = $family eq 'retire' ? "CHECKPOINT;\n" : transaction($txid,0);
		$session->query_until(qr/^PI_WORK_ISSUED$/m,"\\echo PI_WORK_ISSUED\n$trigger");
	}
	my $cut = $obs->('barrier_wait',$phase);
	equal($cut->{held},1,'target cut remains held until instance exit');
	my $victim = $cut->{victim};
	die 'invalid failed member' unless defined $victim && $victim =~ /\A[0-3]\z/;
	equal($victim, $family eq 'retire' ? $cut->{master} : $family eq 'holder' ? 0 : $requester,
		'cut belongs to expected victim');
	same($cut->{writer},$writers[$victim],'original failed writer');
	my $file = $c->shared_root . "/$path";
	my $disk = disk_page($file);
	die 'missing stable disk candidate at cut' unless grep {
		$_->{kind} eq 'disk' && $_->{scn} eq $disk->{scn} && $_->{sha} eq $disk->{sha}
	} @{$cut->{bases}};
	my @sources = map { my $w=$writers[$_]; join('/', @{$w}{qw(thread incarnation wal_generation boot)}) } 0..3;
	same([sort keys %{$old->{lower}}],[sort @sources],'original ROOT per writer');
	# A debt that began during the new request does not freeze its thread's
	# earlier, unrelated floor. Across replacement, the old PI sources do.
	check_remaining($old->{lower},$cut->{needed},$cut->{lower});
	if ($phase ne 'after_clear')
	{
		lsn($cut->{needed}{$sources[0]});
		lsn($cut->{needed}{$sources[1]}) if $family ne 'requester' || $phase ne 'installed';
		if ($family eq 'holder')
		{
			lsn($old->{needed}{$sources[0]});
			for my $src (keys %{$old->{needed}})
			{
				die "replacement lost WAL obligation for $src" unless exists $cut->{needed}{$src};
			}
			check_lowers($old->{lower},$old->{needed},$cut->{lower});
		}
	}
	token($cut->{goal_scn});
	if ($family eq 'holder')
	{
		die 'old PI not superseded on A' unless token($cut->{holder_scn}) gt token($old->{holder_scn});
		die 'superseding PI already on disk' unless token($disk->{scn}) lt token($cut->{holder_scn});
		die 'original PI revision was not replaced' unless $old->{revision} > 0 && $cut->{revision} > $old->{revision};
		equal($cut->{pi_refs},1,'one holder body');
		die 'shared-only PENDING claimed a published replacement' if $phase eq 'pending' && $cut->{publish_count} != 0;
		equal($cut->{publish_count},1,'new pair published once') if $phase eq 'published';
		equal($cut->{pair_state},$phase eq 'pending' ? 'PENDING' : 'PUBLISHED','original pair cut');
		equal($cut->{holder_node},0,'superseding holder');
		equal($cut->{master_clears},0,'not retired before crash');
	}
	elsif ($family eq 'requester')
	{
		my ($pi) = grep { $_->{kind} eq 'pi' && $_->{node} == 0 } @{$cut->{bases}};
		die 'missing original holder PI' unless $pi && $pi->{incarnation} eq $inc && $pi->{scn} eq $cut->{installed_scn};
		equal($cut->{installed_node},$requester,'B installed');
		equal($cut->{done_count},0,'no DONE yet') if $phase eq 'installed';
		equal($cut->{original_x_grants},1,'original request granted once');
		my $cmp = token($cut->{goal_scn}) cmp token($cut->{installed_scn});
		die 'first modification cut mismatch' unless $phase eq 'installed' ? $cmp == 0 : $cmp > 0;
	}
	else
	{
		retirement($phase,$cut);
		same($cut->{durable},$disk,'synced disk reread at notification cut');
		equal($cut->{original_bitmap},3,'original two PI holders');
		equal($cut->{durable}{scn},$cut->{goal_scn},'latest page synchronized');
	}

	my $retire_key;
	die 'unsent cut requires both original holders to survive' if $unsent && $victim < 2;
	my @local;
	if ($unsent || ($family eq 'holder' && $phase eq 'published'))
	{
		for my $id ($unsent ? (0,1) : (0))
		{
			$local[$id] = holder_sample($c,$id,$writers[$id],$tag,'cut');
			equal($local[$id]{last}{incarnation},$inc,'holder WAL segment at cut');
		}
	}
	if ($family eq 'retire' && !$unsent)
	{
		$retire_key = $cut->{retirement_key};
		die 'missing durable nonce or cut' unless $retire_key->{nonce} && $retire_key->{cut};
		equal($retire_key->{disk_scn},$disk->{scn},'retirement durable version');
		die 'invalid durable writer' unless $retire_key->{writer} =~ /\A[0-3]\z/;
		equal($retire_key->{writer_boot},$writers[$retire_key->{writer}]{boot},'durable writer boot');
		for my $holder (0,1)
		{
			my $id = $retire_key->{holders}[$holder];
			equal($id->{node},$holder,'original holder for this cut');
			equal($id->{boot}, $writers[$holder]{boot},'original holder boot');
			die 'missing original holder revision' unless $id->{revision} =~ /\A[1-9][0-9]*\z/;
		}
	}
	my $original_id = $cut->{receipt_id};
	die 'missing original request or durable cut identity' unless $unsent || (defined $original_id && length $original_id);
	my @live = grep { $_ != $victim } 0..3;
	member_ctl($c, 'stop', $victim);
	if ($unsent)
	{
		for my $id (0,1)
		{
			my $live = holder_sample($c,$id,$writers[$id],$tag,'master down');
			same($live,$local[$id],'original holder WAL references after master exit');
		}
	}
	my $crash = $obs->('pi_recovery_sample','failed_instance',
		node=>0+$live[0], victim=>0+$victim, ($unsent ? () : (receipt_id=>$original_id)));
	same($crash->{writer},$writers[$victim],'fenced original boot');
	if ($unsent)
	{
		check_unsent_holders($cut,$crash,disk_page($file),\@writers);
	}
	elsif ($family eq 'retire')
	{
		same($crash->{retirement_key},$retire_key,'survivor retains the original retirement identity');
		retirement($phase,$crash);
		check_lowers($cut->{lower},$cut->{needed},$crash->{lower}) unless $phase eq 'after_clear';
	}
	die 'missing fenced recovery window' unless $crash->{duty} && $crash->{token} && $crash->{terminal_proof};
	my %scope = (($unsent ? () : (receipt_id=>$original_id)), node=>0+$live[0], victim=>0+$victim,
		map { $_=>$crash->{$_} } qw(duty token terminal_proof));
	$scope{retirement_key} = $retire_key if $family eq 'retire' && !$unsent;
	$obs->('barrier_release','after_exit',%scope);
	if ($fault ne 'none')
	{
		my $r = $obs->('pi_recovery_sample','refused',%scope);
		equal($r->{refused_at},$fault,'native refusal cause');
		my $bad = $r->{refused_edge};
		if ($fault eq 'missing_middle_wal')
		{
			equal($bad->{source},$sources[1],'missing intermediate WAL thread');
			lsn($bad->{start});
			required_gap($cut,$r->{eligible_bases},$bad,$victim);
			die 'missing interval outside input' unless grep {
				$_->{source} eq $sources[1] && $_->{start} eq $bad->{start}
			} @{$cut->{wal_edges}};
		}
		elsif ($fault eq 'wrong_incarnation')
		{
			die 'expected stale base incarnation' unless $bad->{incarnation} =~ /\A[0-9a-f]{32}\z/
				&& $bad->{incarnation} ne $inc;
		}
		else
		{
			token($bad->{expected_before}); token($bad->{actual_before});
			die 'missing-before control preserved exact edge' if $bad->{expected_before} eq $bad->{actual_before};
		}
		equal($r->{complete_publications},0,'no recovery completion');
		equal($r->{debt_bitmap},$cut->{bitmap},'failed recovery retains original obligations');
		die 'empty negative-control debt' unless $r->{debt_bitmap} > 0;
		check_lowers($cut->{lower},$cut->{needed},$r->{lower});
		# Restore the withheld input in this test's reader; the WAL itself is intact.
		$obs->('barrier_release','restore_input',%scope);
	}
	member_ctl($c, 'rejoin', $victim);
	my $r = $obs->('pi_recovery_sample','recovered',%scope);
	# ROOT lower reread on the survivor while the original duty is
	# outstanding, before completion is allowed to release its fence.
	if ($unsent)
	{
		check_reissued_notice($cut,$r,\@writers);
		# At this boundary a holder can already have released. Protect all
		# remaining WAL duties and allow a released source's floor to advance.
		check_remaining($old->{lower},$r->{held_needed},$r->{held_lower});
		die 'missing new receipt identity' unless defined $r->{receipt_id} && length $r->{receipt_id};
		@scope{qw(receipt_id retirement_key)} = @{$r}{qw(receipt_id retirement_key)};
	}
	else
	{
		check_lowers($cut->{lower},$cut->{needed},$r->{held_lower}) unless $phase eq 'after_clear';
	}
	check_replay($cut,$r,$victim,$family eq 'requester' && $phase ne 'installed');
	same(disk_page($file),$r->{durable},'independent physical final readback');
	equal($r->{complete_publications},1,'one durable completion');
	my $again = $obs->('pi_recovery_redeliver','original',%scope);
	if ($family eq 'requester')
	{
		equal($again->{original_x_grants},1,'duplicate message did not grant X twice');
	}
	if ($family eq 'holder')
	{
		equal($r->{dead_bit_before_durable},1,'dead holder obligation before durable recovery');
		equal($r->{dead_bit_after_transfer},0,'recovery consumed original dead holder obligation');
	}
	my $fresh = $c->wait_open;
	equal($fresh->[$victim]{thread},$writers[$victim]{thread},'rejoined original WAL thread');
	die 'same victim boot after rejoin' if $fresh->[$victim]{boot} eq $writers[$victim]{boot};
	for my $id (@live)
	{
		equal($fresh->[$id]{boot},$writers[$id]{boot},'survivor kept its original boot');
	}
	if ($family eq 'retire')
	{
		my $retry = $obs->('pi_recovery_redeliver','after_restart',%scope);
		retirement('after_clear',$again);
		retirement('after_clear',$retry);
		check_remaining($old->{lower},$retry->{remaining_needed},$retry->{lower});
	}
	# Close the old session before reading the committed outcome.
	if ($victim == $requester) { eval { $session->quit }; }
	else { $session->quit; }
	my $want = $family eq 'requester' ? ($committed ? '1=3|2|1,2' : '1=1|1|1')
		: ($committed ? '1=15|4|1,2,3,4' : '1=7|3|1,2,3');
	check_rows($c,$want);
	if ($phase eq 'after_clear')
	{
		# Make a new PI on the same tag. The reuse leg additionally requires
		# a real new storage incarnation exposed by the disposable test fixture.
		my $holder = $victim == 0 ? 1 : 0;
		for my $kind ('superseded_revision','reused_tag')
		{
			$obs->('barrier_arm','preserve_new_pi',%scope,name=>'preserve_new_pi',holder=>$holder,kind=>$kind);
			if ($kind eq 'superseded_revision')
			{
				$sql->($n[$holder],transaction(5,1));
				$sql->($n[2],transaction(6,1));
			}
			else
			{
				my $reuse = $obs->('pi_recovery_reuse_block',$kind,%scope,holder=>$holder);
				equal($reuse->{target_tag},$tag,'storage reused the selected tag');
			}
			my $held = $obs->('barrier_wait',$kind,%scope,name=>'preserve_new_pi');
			equal($held->{held},1,'replacement PI is held');
			my $before = $held->{current_holder};
			equal($before->{holder},$holder,'original surviving holder');
			equal($before->{boot},$fresh->[$holder]{boot},'replacement holder boot');
			my $reply = $obs->('pi_recovery_redeliver',$kind,%scope);
			equal($reply->{target_tag},$tag,'stale delivery used the same physical tag');
			check_stale_notice($before,$reply->{current_holder},$kind,$cut->{original_bitmap},
				$retire_key->{holders}[$before->{holder}]{revision},$inc);
			retirement('after_clear',$reply);
			$obs->('barrier_release',$kind,%scope,name=>'preserve_new_pi');
		}
	}
	$c->stop_cluster;
}

sub run_cuts
{
	my ($family,@cases) = @_;
	for my $case (@cases)
	{
		my ($phase,$fault) = @$case;
		$fault //= 'none';
		Test::More::subtest("$phase/$fault", sub {
			my $name = "pi_${family}_${phase}_$fault";
			local $ENV{PGRAC_PRE2_ENTRY_FILE} = $ENV{PGRAC_PI_RECOVERY_ENTRIES}
				? "$ENV{PGRAC_PI_RECOVERY_ENTRIES}/$name.json" : $ENV{PGRAC_PRE2_ENTRY_FILE};
			my @ops = qw(barrier_arm barrier_wait barrier_release pi_recovery_sample pi_recovery_redeliver);
			push @ops, 'pi_recovery_reuse_block' if $phase eq 'after_clear';
			Scenario::run_scenario($name, \@ops,
				sub { run_case($_[0],$family,$phase,$fault) },
				['cluster.trace_block_io=on','synchronous_commit=on']); });
	}
	Test::More::done_testing();
}
1;
