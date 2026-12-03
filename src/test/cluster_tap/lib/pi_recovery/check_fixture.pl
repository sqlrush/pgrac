#!/usr/bin/env perl
# Offline receipt and input checks. No client or server is started.
use strict;
use warnings;
use FindBin;
use lib $FindBin::RealBin;
use PIRecovery ();
use Test::More;
use File::Temp qw(tempfile);
use JSON::PP;

sub rejects
{
	my ($re, $fn, $name) = @_;
	my $ok = eval { $fn->(); 1 };
	ok(!$ok && $@ =~ $re, $name) or diag($@ || 'accepted invalid evidence');
}

my $before = 'ff00000000000004';
my $after = '0100000000000005';
my $seg = 'e' x 32;
my $base = {kind=>'pi', node=>0, incarnation=>$seg, scn=>$before, sha=>'a' x 64};
my $edge = {before=>$before, result=>$after, source=>'B', incarnation=>$seg,
	start=>'0000000000000010', end=>'0000000000000020'};
my $cut = {bases=>[$base], incarnation=>$seg, goal_scn=>$after,
	wal_edges=>[$edge], needed=>{B=>$edge->{start}}};
my $end = {base=>$base, applied=>[$edge], durable=>{scn=>$after}};
ok(eval {PIRecovery::check_replay($cut,$end,2,1);1}, 'surviving page and exact WAL edge') or diag($@);
rejects(qr/base/, sub { PIRecovery::check_replay($cut,$end,0,1) }, 'failed member PI excluded');
rejects(qr/missing exact/, sub { PIRecovery::check_replay({%$cut,wal_edges=>[]},$end,2,1) }, 'missing middle edge');
rejects(qr/incarnation/, sub { PIRecovery::check_replay({%$cut,incarnation=>'f' x 32},$end,2,1) }, 'wrong incarnation');
rejects(qr/executed PAGE/, sub { PIRecovery::check_replay($cut,{%$end,applied=>[]},2,1) }, 'logged WAL is insufficient without its replay');
my $lower = {A=>'0000000000000008',B=>$edge->{start}};
ok(eval {PIRecovery::check_lowers($lower,$cut->{needed},$lower);1}, 'protected source floors') or diag($@);
rejects(qr/advanced/, sub {PIRecovery::check_lowers($lower,$cut->{needed},{%$lower,B=>$edge->{end}})}, 'intermediate source floor advanced');
rejects(qr/source/, sub {PIRecovery::check_lowers($lower,{C=>$edge->{start}},$lower)}, 'unknown required source cannot vanish');

my $final = {delivered_mask=>3,ack_mask=>3,holder_releases=>[1,1],bitmap=>0,master_clears=>1};
for my $r (['synced_unsent',0,0,0,3,0,0], ['part_delivered',2,2,0,3,0,1],
	['release_lost_ack',1,0,0,3,1,0], ['before_clear',3,3,0,3,1,1], ['after_clear',3,3,1,0,1,1])
{
	my ($phase,$sent,$acks,$clears,$bits,@releases) = @$r;
	ok(eval {PIRecovery::retirement($phase,{delivered_mask=>$sent,ack_mask=>$acks,
		master_clears=>$clears,bitmap=>$bits,holder_releases=>\@releases});1}, $phase) or diag($@);
}
rejects(qr/actual exits/, sub {PIRecovery::retirement('after_clear',{%$final,holder_releases=>[2,0]})}, 'one double release cannot hide a missing release');
rejects(qr/master clears/, sub {PIRecovery::retirement('after_clear',{%$final,master_clears=>2})}, 'duplicate original clear');
rejects(qr/bitmap/, sub {PIRecovery::retirement('before_clear',{%$final,master_clears=>0})}, 'premature clear');
my ($fh,$path) = tempfile(UNLINK=>1);
binmode $fh;
print $fh "\0" x 24, pack('Q',7), "\0" x (8192-32);
close $fh;
is(PIRecovery::disk_page($path)->{scn}, '0000000000000007', 'independent heap header read');
unlike(PIRecovery::transaction(4,0),qr/COMMIT/, 'unacknowledged workload has no commit');
like(PIRecovery::transaction(4,1),qr/COMMIT;/, 'acknowledged workload commits row and record together');
my $missing = {source=>'B',start=>$edge->{start}};
ok(eval { PIRecovery::required_gap($cut,[$base],$missing,2);1 }, 'missing input is on the eligible base chain') or diag($@);
my $latest = {%$base,kind=>'disk',scn=>$after};
rejects(qr/bypass/, sub {PIRecovery::required_gap({%$cut,bases=>[$base,$latest]},[$base,$latest],$missing,2)},
	'newer eligible DATA can bypass a withheld WAL edge');
my $key = {holder=>1,boot=>'B',revision=>3,incarnation=>$seg,pi_refs=>1,bitmap=>2};
ok(eval {PIRecovery::check_stale_notice($key,{%$key},'superseded_revision',3,2,$seg);1},'stale revision preserves newer PI');
rejects(qr/changed/,sub {PIRecovery::check_stale_notice($key,{%$key,pi_refs=>0},'superseded_revision',3,2,$seg)},'stale notification released newer PI');
rejects(qr/incarnation/,sub {PIRecovery::check_stale_notice($key,{%$key},'reused_tag',3,2,$seg)},'same incarnation cannot witness physical reuse');
rejects(qr/bypass|eligible base set/, sub {
	PIRecovery::required_gap({%$cut,bases=>[$base,$latest]},[$base],$missing,2)
}, 'omitting a surviving disk candidate cannot make a gap necessary');
ok(eval {PIRecovery::check_remaining($lower,{B=>$edge->{start}},$lower);1}, 'remaining WAL stays available after directory clear') or diag($@);
rejects(qr/remaining WAL/, sub {PIRecovery::check_remaining($lower,{B=>$edge->{start}},{%$lower,B=>$edge->{end}})},
	'clearing this block cannot recycle another outstanding source');
my $w = {node=>0,thread=>1,boot=>'deed',wal_generation=>12};
my $native = {node=>0,thread=>1,boot=>'deed',generation=>12,
	start=>'00000003fffffff0',end=>'0000000400000020'};
my $floor = PIRecovery::sql_lsn_hex('3/FFFFFFF0');
my $flushed = PIRecovery::sql_lsn_hex('4/20');
ok(eval {PIRecovery::check_handoff_wal({last=>$native},$w,$floor,$flushed);1},
	'handoff record lies inside the original flushed source interval') or diag($@);
for my $case ([boot=>'beef'],[generation=>13],[start=>'00000003ffffffef'],
	[end=>'0000000400000021'])
{
	my ($key,$value) = @$case;
	rejects(qr/handoff/, sub { PIRecovery::check_handoff_wal(
		{last=>{%$native,$key=>$value}},$w,$floor,$flushed) }, "reject mismatched $key");
}
rejects(qr/native WAL/, sub { PIRecovery::sql_lsn_hex('1/100000000') },
	'reject oversized native LSN half');
done_testing();
