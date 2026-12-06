#!/usr/bin/env perl
#-------------------------------------------------------------------------
#
# 484_pi_retire_notification_recovery.pl
#	  Test restart during past-image retirement notifications.
#
# Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
# Portions Copyright (c) 1994, Regents of the University of California
# Portions Copyright (c) 2026, pgrac contributors
#
# Author: SqlRush <sqlrush@gmail.com>
#
# IDENTIFICATION
#	  src/test/cluster_tap/t/484_pi_retire_notification_recovery.pl
#
# NOTES
#	  The test checks holder releases and directory cleanup across master
#	  restarts.
#
#-------------------------------------------------------------------------
use strict;
use warnings;
use FindBin;
use lib "$FindBin::RealBin/../lib/pi_recovery", "$FindBin::RealBin/../../perl",
    "$FindBin::RealBin/../pre2";
use Scenario ();
use PIRecovery qw(run_cuts);

# A and B have old images and C commits the latest value. Issue CHECKPOINT
# asynchronously, hold each notification boundary, and restart its master.
# After retry, require one release per original holder, one directory clear,
# retained WAL for outstanding duties, value 15 and four committed ledger rows.
# Without target-specific barriers and exit receipts, preflight must fail.
run_cuts('retire',
    ['synced_unsent'], ['part_delivered'], ['release_lost_ack'],
    ['before_clear'], ['after_clear']);
