#!/usr/bin/perl
# A fresh recovery owner must resume from the durable mark and its original
# WAL, even when the process which wrote the mark never published the cursor.
use strict;
use warnings;
use Digest::SHA;
use File::Temp qw(tempdir);
use Test::More;

my $dir = tempdir(CLEANUP => 1);
my $segment = "$dir/undo-segment";
my $binary = './test_cluster_side_xact';

sub run_stage
{
	my ($stage, $exit, $witness) = @_;
	open(my $child, '-|', $binary, '--m2-savepoint-restart', $stage, $segment)
	  or BAIL_OUT("start $stage: $!");
	my @output = <$child>;
	close($child);
	my $status = $?;
	my $ok = is($status, $exit << 8, "$stage exited at the expected boundary");
	diag($output[-1]) if !$ok && @output;
	if (defined $witness)
	{
		chomp @output;
		is(scalar(grep { $_ eq $witness } @output), 1, "$stage reported $witness");
	}
}

sub segment_digest
{
	open(my $file, '<:raw', $segment) or BAIL_OUT("open durable segment: $!");
	my $digest = Digest::SHA->new(256)->addfile($file)->hexdigest;
	close($file) or BAIL_OUT("close durable segment: $!");
	return $digest;
}

run_stage('mark-stop', 75, undef);
-s $segment or BAIL_OUT('mark writer left no segment for recovery');
my ($device, $inode, $length) = (stat($segment))[0, 1, 7];
my $marked = segment_digest();

run_stage('missing-mark', 0, 'missing-mark writes=0 syncs=0');
is(segment_digest(), $marked, 'a gap in the sealed WAL leaves the entire segment intact');

run_stage('resume', 0, 'resume writes=1 syncs=1');
my $resumed = segment_digest();
isnt($resumed, $marked, 'the recovered cursor changed durable bytes');

run_stage('repeat', 0, 'repeat writes=0 syncs=1');
is(segment_digest(), $resumed, 'replaying the durable cursor preserves the entire segment');
is_deeply([(stat($segment))[0, 1, 7]], [$device, $inode, $length],
	'all stages used the original segment file');
done_testing();
