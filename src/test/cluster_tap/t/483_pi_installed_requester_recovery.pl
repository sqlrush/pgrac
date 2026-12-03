#!/usr/bin/env perl
use strict;
use warnings;
use FindBin;
use lib "$FindBin::RealBin/../lib/pi_recovery", "$FindBin::RealBin/../../perl",
    "$FindBin::RealBin/../pre2";
use Scenario ();
use PIRecovery qw(run_cuts run_committed_restart);

# A commits and ships to B. Stop B just after install, during its first
# uncommitted change, or after its acknowledged COMMIT. Recovery must show
# value 1 with one ledger row, or value 3 with two, on every member.
# The SQL control also crashes B inside a witnessed uncommitted transaction
# and reads both WAL references on A while B is down. Exact grant replay
# and the gap between installation and DONE require the cut observations.
run_committed_restart('requester');
run_cuts('requester',
    ['installed'], ['modified'], ['committed'],
    ['modified', 'missing_before'], ['committed', 'wrong_incarnation']);
