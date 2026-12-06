#!/usr/bin/env perl
#-------------------------------------------------------------------------
#
# 483_pi_installed_requester_recovery.pl
#	  Test requester recovery after installing a past image.
#
# Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
# Portions Copyright (c) 1994, Regents of the University of California
# Portions Copyright (c) 2026, pgrac contributors
#
# Author: SqlRush <sqlrush@gmail.com>
#
# IDENTIFICATION
#	  src/test/cluster_tap/t/483_pi_installed_requester_recovery.pl
#
# NOTES
#	  The ledger distinguishes committed requester changes from
#	  interrupted writes.
#
#-------------------------------------------------------------------------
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
# The SQL control uses existing handoff tracing. Proving that A still holds
# this PI and replaying the exact grant require the cut observations.
run_committed_restart('requester');
run_cuts('requester',
    ['installed'], ['modified'], ['committed'],
    ['modified', 'missing_before'], ['committed', 'wrong_incarnation']);
