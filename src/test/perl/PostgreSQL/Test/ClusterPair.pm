
# spec-2.2 D15 -- ClusterPair: 2-instance harness for tier1 TAP tests.
#
# Encapsulates the boilerplate that 076 (and future Stage 2.X tests) need
# to spin up two cooperating pgrac instances with mutual interconnect:
#   - allocate 4 random free ports (2 PG + 2 IC)
#   - init both nodes
#   - append cluster.* GUCs (cluster.enabled = on, tier = tier1, node_id)
#     using append_conf (per spec-2.1 v1.0.1 L59 -- adjust_conf is
#     replace-only and would no-op for first-time GUC writes)
#   - write mutually-trusting pgrac.conf to both data dirs
#   - start_pair / stop_pair / heartbeat_seen helpers
#
# Spec authority: pgrac:specs/spec-2.2-* §4.3.
#
# Author: SqlRush <sqlrush@gmail.com>
#
# Portions Copyright (c) 2026, pgrac contributors
#
#-------------------------------------------------------------------------

package PostgreSQL::Test::ClusterPair;

use strict;
use warnings;

use Cwd qw(abs_path);
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::ClusterVotingDisk qw(format_voting_file);
use PostgreSQL::Test::Utils;


# Relocate an init_from_backup node's copied pg_wal into its own shared WAL
# thread directory.  The seed keeps thread_1; the cloned member receives
# thread_2 while retaining the seed's real system identifier.
sub _relocate_backup_pg_wal
{
	my ($node, $wal_threads_root, $thread_id) = @_;
	my $pgwal = $node->data_dir . '/pg_wal';
	my $wal_thread = "$wal_threads_root/thread_$thread_id";

	mkdir $wal_thread or die "mkdir $wal_thread: $!";
	opendir(my $dh, $pgwal) or die "opendir $pgwal: $!";
	for my $entry (readdir $dh)
	{
		next if $entry eq '.' || $entry eq '..';
		rename("$pgwal/$entry", "$wal_thread/$entry")
		  or die "rename $pgwal/$entry -> $wal_thread/$entry: $!";
	}
	closedir $dh;
	rmdir $pgwal or die "rmdir $pgwal: $!";
	symlink($wal_thread, $pgwal) or die "symlink $pgwal -> $wal_thread: $!";
	return;
}


sub _pg_controldata_system_identifier
{
	my ($node) = @_;
	my ($output, $error) = PostgreSQL::Test::Utils::run_command(
		[ $node->installed_command('pg_controldata'), $node->data_dir ]);

	return $1 if $output =~ /Database system identifier:\s+(\d+)/;
	die "pg_controldata omitted the system identifier for " . $node->data_dir
	  . ": $error";
}


#-----------------------------------------------------------------------
# new_pair($class, $cluster_name, %opts)
#
#	Allocate two PG instances that share a pgrac cluster name.
#	Optional %opts:
#	  cluster_name_override  : write a different name into the second
#	                           node's pgrac.conf (used by 076 L6 to
#	                           force HELLO mismatch; default = same)
#	  extra_conf             : arrayref of extra GUC lines appended
#	                           to BOTH nodes' postgresql.conf
#	  quorum_voting_disks    : positive integer N — opt-in spec-2.6
#	                           strict-mode harness.  Pre-allocates N
#	                           shared voting-disk files (zero-filled,
#	                           64KB each) in a tempdir and configures
#	                           BOTH nodes with cluster.allow_single_
#	                           node=off + cluster.voting_disks=CSV.
#	                           Default unset = legacy compatibility
#	                           mode (allow_single_node=on, no voting
#	                           disks); preserves behaviour for the 8
#	                           pre-existing TAPs (075/076/079/080/
#	                           081/085/090/097-style negative).  Use
#	                           the ->voting_disk_paths accessor to
#	                           recover the file list (e.g., for fault
#	                           injection in future Hardening v0.5+).
#	  wal_threads_root       : boolean — opt-in spec-4.1 per-thread WAL
#	                           layout harness.  Creates one shared
#	                           tempdir; node N's WAL is relocated to
#	                           <root>/thread_<N+1> via initdb -X and
#	                           cluster.wal_threads_dir is set on both
#	                           nodes.  Use ->wal_threads_root to reach
#	                           the root (cross-thread pg_waldump etc.).
#	  shared_data            : boolean — opt-in spec-4.5a shared-data
#	                           backend harness.  Creates one shared data
#	                           root tempdir; BOTH nodes get
#	                           cluster.shared_storage_backend=cluster_fs
#	                           + cluster.shared_data_dir=<root> +
#	                           cluster.smgr_user_relations=on, so user
#	                           relations land in ONE shared file tree
#	                           (the same-DDL/same-relfilenode harness
#	                           premise; production naming is feature
#	                           #11).  Use ->shared_data_root to reach
#	                           the root (sentinel inspection etc.).
#	  true_shared_sysid_cf    : boolean — explicit true shared-system-id
#	                           provisioning for a formed WAL registry.  Node1
#	                           is initialized from a physical backup of node0,
#	                           both use one verified shared pg_control
#	                           authority, while their PGDATA and WAL thread
#	                           identities remain distinct.  Requires
#	                           wal_threads_root + quorum_voting_disks.  This is
#	                           opt-in so legacy shared-nothing pair tests keep
#	                           per-node control files unchanged.
#-----------------------------------------------------------------------
sub new_pair
{
	my ($class, $cluster_name, %opts) = @_;

	# Allocate 6 distinct free ports.  get_free_port() reserves the port
	# until the test exits, so successive calls return distinct values.
	# spec-7.2 D2: every node also gets an explicit DATA-plane port
	# (data_addr) -- allocator-provided, never offset-derived (r1-F2).
	my $pg_port_0 = PostgreSQL::Test::Cluster::get_free_port();
	my $pg_port_1 = PostgreSQL::Test::Cluster::get_free_port();
	my $ic_port_0 = PostgreSQL::Test::Cluster::get_free_port();
	my $ic_port_1 = PostgreSQL::Test::Cluster::get_free_port();
	# spec-7.3 D3: the LMS worker pool binds a listener per worker at
	# data_port + worker_id, so a test that runs >1 worker needs each node's
	# [data_port, data_port + span) range free and non-overlapping across the
	# two same-host nodes.  The DEFAULT span follows the shipped default
	# cluster.lms_workers = 2 (spec-7.3 D9 root fix: with a span of 1 any
	# pair test that leaves the pool at its default binds data_port + 1
	# on an unreserved port and can FATAL on "Address already in use" --
	# the D5/D7 point fixes whack-a-moled 8 files of ~85).  Tests that
	# override cluster.lms_workers above 2 pass data_port_span explicitly.
	my $data_span = $opts{data_port_span} // 2;
	my $data_port_0 =
	  $data_span > 1
	  ? PostgreSQL::Test::Cluster::get_free_port_range($data_span)
	  : PostgreSQL::Test::Cluster::get_free_port();
	my $data_port_1 =
	  $data_span > 1
	  ? PostgreSQL::Test::Cluster::get_free_port_range($data_span)
	  : PostgreSQL::Test::Cluster::get_free_port();

	my $node0 =
	  PostgreSQL::Test::Cluster->new("${cluster_name}_node0", port => $pg_port_0);
	my $node1 =
	  PostgreSQL::Test::Cluster->new("${cluster_name}_node1", port => $pg_port_1);

	# spec-2.6 strict-mode opt-in: pre-allocate N shared voting-disk
	# files (canonically formatted complete voting-member layout) in a tempdir
	# both postmasters can read/write.  Disks list is built once and
	# written into both nodes' postgresql.conf so the same file paths
	# back the same disk_index slots from both sides.
	my $voting_disks_csv;
	my @voting_disk_paths;
	if (defined $opts{quorum_voting_disks} && $opts{quorum_voting_disks} > 0)
	{
		my $disk_dir = PostgreSQL::Test::Utils::tempdir();
		for my $i (0 .. $opts{quorum_voting_disks} - 1)
		{
			my $path = "$disk_dir/disk$i";
			format_voting_file($path, $i);
			push @voting_disk_paths, $path;
		}
		$voting_disks_csv = join(',', @voting_disk_paths);
	}

	# spec-4.1 opt-in: shared per-thread WAL root.  One tempdir both
	# postmasters can reach; node N's WAL stream is relocated to
	# <root>/thread_<N+1> via initdb -X (the bootstrap-managed
	# relocation pgrac-init --wal-threads-dir performs in production)
	# and cluster.wal_threads_dir points the startup validator at the
	# root (cluster_wal_thread_init).
	my $wal_threads_root;
	if ($opts{wal_threads_root})
	{
		$wal_threads_root = PostgreSQL::Test::Utils::tempdir();
	}

	# spec-4.5a opt-in: shared data root.  One tempdir both postmasters
	# write user-relation blocks into through the cluster_fs shared_fs
	# backend (cluster_smgr passthrough).  The shared-root sentinel
	# (pgrac_shared.control) is created by the first node to attach and
	# records both node_ids as participants.
	my $shared_data_root;
	my $block_device_img;
	my $backend = $opts{storage_backend} // 'cluster_fs';   # spec-6.0a opt-in
	if ($opts{shared_data})
	{
		$shared_data_root = PostgreSQL::Test::Utils::tempdir();
		if ($backend eq 'block_device')
		{
			# spec-6.0a raw block_device backend over a loopback file image
			# (t/333 pattern); ONE image, both nodes point to it.
			$block_device_img = "$shared_data_root/pair_raw_device.img";
			open(my $fh, '>', $block_device_img) or die "open img: $!";
			truncate($fh, 512 * 1024 * 1024) or die "truncate img: $!";
			close($fh);
		}
	}

	my $shared_control_root;
	my $shared_system_identifier;
	if ($opts{true_shared_sysid_cf})
	{
		die "true_shared_sysid_cf requires wal_threads_root"
		  unless defined $wal_threads_root;
		die "true_shared_sysid_cf requires quorum_voting_disks"
		  unless defined $voting_disks_csv;
		die "true_shared_sysid_cf does not support cluster_name_override"
		  if defined $opts{cluster_name_override};
		$wal_threads_root = abs_path($wal_threads_root)
		  or die "resolve shared WAL root: $!";

		# One shared_data_dir GUC selects both user data and pg_control.
		# Keep the seed's authority in that same root when both are requested;
		# selecting a second root later would strand its symlink and anchor.
		$shared_control_root = $shared_data_root // PostgreSQL::Test::Utils::tempdir();
		$shared_control_root = abs_path($shared_control_root)
		  or die "resolve shared control root: $!";
		$shared_data_root = $shared_control_root if defined $shared_data_root;

		# initdb owns the exclusive global directory creation and signs the
		# initial HW snapshot from its own durable shutdown checkpoint.
		$node0->init(allows_streaming => 1, extra => [
			'-X', "$wal_threads_root/thread_1",
			"--pgrac-wal-state-root=$wal_threads_root",
			"--pgrac-hw-snapshot-root=$shared_control_root",
			'--pgrac-hw-snapshot-owner=0' ]);

		# A2: the seed is a legitimate one-member cluster from its first start.
		# It publishes the shared control authority and its current-member
		# recovery anchor before a physical backup is allowed to mint node1.
		# The later strict two-member start therefore grows one database instead
		# of asking a cluster-disabled seed to publish cluster-era authority.
		$node0->append_conf('postgresql.conf', <<EOC);
	fsync = on
	cluster.enabled = on
	cluster.interconnect_tier = tier1
	cluster.lms_enabled = on
	cluster.allow_single_node = off
	cluster.voting_disks = '$voting_disks_csv'
	cluster.node_id = 0
	cluster.wal_threads_dir = '$wal_threads_root'
	cluster.shared_storage_backend = cluster_fs
	cluster.shared_data_dir = '$shared_control_root'
	cluster.controlfile_shared_authority = on
EOC
		my $seed_pgrac_conf = <<EOC;
[cluster]
name = $cluster_name

[node.0]
interconnect_addr = 127.0.0.1:$ic_port_0
data_addr = 127.0.0.1:$data_port_0
EOC
		PostgreSQL::Test::Utils::append_to_file(
			$node0->data_dir . '/pgrac.conf', $seed_pgrac_conf);
		$node0->start;

		my $seed_control = $node0->data_dir . '/global/pg_control';
		my $authority = "$shared_control_root/global/pg_control";
		die "true shared-control seed did not create the verified authority"
		  unless -l $seed_control && readlink($seed_control) eq $authority
		  && -f $authority;

		$node0->backup('clusterpair_true_shared_sysid');
		$node0->stop;

		$node1->init_from_backup($node0, 'clusterpair_true_shared_sysid');
		_relocate_backup_pg_wal($node1, $wal_threads_root, 2);

		my $node0_sysid = _pg_controldata_system_identifier($node0);
		my $node1_sysid = _pg_controldata_system_identifier($node1);
		die "true shared-system-id provisioning mismatch: node0=$node0_sysid "
		  . "node1=$node1_sysid"
		  unless $node0_sysid eq $node1_sysid;
		$shared_system_identifier = $node0_sysid;
	}
	else
	{
		my $wal_node_index = 0;
		for my $node ($node0, $node1)
		{
			if (defined $wal_threads_root)
			{
				my $thread_id = $wal_node_index + 1;
				$node->init(extra => [
					'-X', "$wal_threads_root/thread_$thread_id",
					"--pgrac-wal-state-root=$wal_threads_root" ]);
			}
			else
			{
				$node->init;
			}
			$wal_node_index++;
		}
	}

	for my $node ($node0, $node1)
	{
		if (defined $wal_threads_root)
		{
			$node->append_conf('postgresql.conf',
				"cluster.wal_threads_dir = '$wal_threads_root'\n");
		}

		if (defined $shared_control_root)
		{
			$node->append_conf('postgresql.conf',
				"cluster.shared_storage_backend = cluster_fs\n");
			$node->append_conf('postgresql.conf',
				"cluster.shared_data_dir = '$shared_control_root'\n");
			$node->append_conf('postgresql.conf',
				"cluster.controlfile_shared_authority = on\n");
			$node->append_conf('postgresql.conf',
				"cluster.lms_enabled = on\n");
		}

		if (defined $shared_data_root)
		{
			if ($backend eq 'block_device')
			{
				my $q = $block_device_img;
				$q =~ s/'/''/g;
				$node->append_conf('postgresql.conf',
					"cluster.shared_storage_backend = block_device\n");
				$node->append_conf('postgresql.conf',
					"cluster.block_device_path = '$q'\n");
				$node->append_conf('postgresql.conf',
					"cluster.block_device_use_odirect = off\n");
				$node->append_conf('postgresql.conf',
					"cluster.storage_fence_driver = disabled\n");
			}
			else
			{
				$node->append_conf('postgresql.conf',
					"cluster.shared_storage_backend = cluster_fs\n");
				$node->append_conf('postgresql.conf',
					"cluster.shared_data_dir = '$shared_data_root'\n");
			}
			$node->append_conf('postgresql.conf',
				"cluster.smgr_user_relations = on\n");
		}

		# spec-2.2 §3.3 -- enable cluster + tier1.  per L59 first-time
		# GUC writes use append_conf (adjust_conf is replace-only).
		$node->append_conf('postgresql.conf', "cluster.enabled = on\n");
		$node->append_conf('postgresql.conf',
			"cluster.interconnect_tier = tier1\n");

		# spec-2.6 — default to single-node compatibility mode for
		# the harness.  ClusterPair is used by 8 TAPs (075/076/079/
		# 080/081/085/090/096) that test interconnect / cssd / smgr
		# / quorum mechanics, NOT spec-2.1 strict-mode semantics.
		# Strict mode (allow_single_node=off + cluster.voting_disks
		# CSV) triggers Q7 validator FATAL + spawns qvotec polling
		# every 2s; the polling adds background catalog activity
		# that destabilises sensitive observability assertions
		# (e.g. 090 L9c HTAB shrink check).  Tests that genuinely
		# require strict mode opt in via quorum_voting_disks =>
		# N (096 happy path) or set the GUCs explicitly via
		# extra_conf (097 does this); ClusterPair stays neutral.
		if (defined $voting_disks_csv)
		{
			$node->append_conf('postgresql.conf',
				"cluster.allow_single_node = off\n");
			$node->append_conf('postgresql.conf',
				"cluster.voting_disks = '$voting_disks_csv'\n");
		}
		else
		{
			$node->append_conf('postgresql.conf',
				"cluster.allow_single_node = on\n");
		}

		# Keep shared_buffers small so 2 postmasters fit in CI runners
		# (R8 mitigation).
		$node->append_conf('postgresql.conf', "shared_buffers = 16MB\n");

		if ($opts{extra_conf})
		{
			for my $line (@{ $opts{extra_conf} })
			{
				$node->append_conf('postgresql.conf', "$line\n");
			}
		}
	}

	$node0->append_conf('postgresql.conf', "cluster.node_id = 0\n");
	$node1->append_conf('postgresql.conf', "cluster.node_id = 1\n");

	# Mutual pgrac.conf for node0 -- declares both peers in the same cluster.
	my $pgrac_conf_0 = <<EOC;
[cluster]
name = $cluster_name

[node.0]
interconnect_addr = 127.0.0.1:$ic_port_0
data_addr = 127.0.0.1:$data_port_0

[node.1]
interconnect_addr = 127.0.0.1:$ic_port_1
data_addr = 127.0.0.1:$data_port_1
EOC

	# node1's pgrac.conf -- same except optionally a different cluster_name
	# (L6 HELLO mismatch test).
	my $alt_name = $opts{cluster_name_override} // $cluster_name;
	my $pgrac_conf_1 = <<EOC;
[cluster]
name = $alt_name

[node.0]
interconnect_addr = 127.0.0.1:$ic_port_0
data_addr = 127.0.0.1:$data_port_0

[node.1]
interconnect_addr = 127.0.0.1:$ic_port_1
data_addr = 127.0.0.1:$data_port_1
EOC

	if (defined $shared_control_root)
	{
		my $node1_only = <<EOC;

[node.1]
interconnect_addr = 127.0.0.1:$ic_port_1
data_addr = 127.0.0.1:$data_port_1
EOC
		PostgreSQL::Test::Utils::append_to_file(
			$node0->data_dir . '/pgrac.conf', $node1_only);
		# node1 inherited the seed's one-node topology from pg_basebackup.
		# Grow that same topology instead of appending a second [cluster] and
		# duplicate [node.0] section.
		PostgreSQL::Test::Utils::append_to_file(
			$node1->data_dir . '/pgrac.conf', $node1_only);
	}
	else
	{
		PostgreSQL::Test::Utils::append_to_file(
			$node0->data_dir . '/pgrac.conf', $pgrac_conf_0);
		PostgreSQL::Test::Utils::append_to_file(
			$node1->data_dir . '/pgrac.conf', $pgrac_conf_1);
	}

	return bless {
		node0       => $node0,
		node1       => $node1,
		cluster_name => $cluster_name,
		pg_ports    => [ $pg_port_0, $pg_port_1 ],
		ic_ports    => [ $ic_port_0, $ic_port_1 ],
		data_ports  => [ $data_port_0, $data_port_1 ],
		voting_disk_paths => \@voting_disk_paths,
		wal_threads_root  => $wal_threads_root,
		shared_data_root  => $shared_data_root,
		shared_control_root => $shared_control_root,
		shared_system_identifier => $shared_system_identifier,
	}, $class;
}


sub start_pair
{
	my ($self, %opts) = @_;

	# Strict-mode startup must let every declared member enter formation.
	# A blocking node0 start cannot do that: phase3 waits for node1 while the
	# harness has not launched node1 yet.  Launch node1 without pg_ctl's
	# readiness wait, then use node0's normal start as the rendezvous wait.
	if (@{ $self->{voting_disk_paths} // [] })
	{
		my $node0 = $self->{node0};
		my $node1 = $self->{node1};
		my $node1_start_rc;
		my $requested_fail_ok = $opts{fail_ok};

		{
			local %ENV = $node1->_get_env(PGAPPNAME => undef);
			$node1_start_rc = PostgreSQL::Test::Utils::system_log(
				'pg_ctl', '-W', '-D', $node1->data_dir,
				'-l', $node1->logfile, '-o',
				'--cluster-name=' . $node1->name, 'start');
		}
		if ($node1_start_rc != 0)
		{
			print "# pg_ctl background start failed for node1; logfile:\n";
			print PostgreSQL::Test::Utils::slurp_file($node1->logfile);
			Test::More::BAIL_OUT("pg_ctl background start failed")
			  unless $requested_fail_ok;
			return 0;
		}

		my %node0_opts = (%opts, fail_ok => 1);
		my $node0_started = $node0->start(%node0_opts);
		$node1->_update_pid(-1);
		if (!$node0_started)
		{
			Test::More::BAIL_OUT("pg_ctl start failed")
			  unless $requested_fail_ok;
			return 0;
		}

		my $deadline = time + 60;
		my $node1_ready = 0;
		while (time < $deadline)
		{
			my ($rc) = $node1->psql('postgres', 'SELECT 1', timeout => 2);
			if (defined $rc && $rc == 0)
			{
				$node1_ready = 1;
				last;
			}
			select(undef, undef, undef, 0.25);
		}
		if (!$node1_ready)
		{
			print "# background node1 did not become ready; logfile:\n";
			print PostgreSQL::Test::Utils::slurp_file($node1->logfile);
			$node1->_update_pid(-1);
			Test::More::BAIL_OUT("background node1 start failed")
			  unless $requested_fail_ok;
			return 0;
		}
		$node1->_update_pid(1);
	}
	else
	{
		$self->{node0}->start(%opts);
		$self->{node1}->start(%opts);
	}

	if (defined $self->{shared_control_root})
	{
		my $authority = $self->{shared_control_root} . '/global/pg_control';
		for my $node ($self->{node0}, $self->{node1})
		{
			my $local_control = $node->data_dir . '/global/pg_control';
			Test::More::BAIL_OUT(
				"true shared-control provisioning did not bind " . $node->name)
			  unless -l $local_control && readlink($local_control) eq $authority;
		}
		my $node0_sysid = _pg_controldata_system_identifier($self->{node0});
		my $node1_sysid = _pg_controldata_system_identifier($self->{node1});
		Test::More::BAIL_OUT(
			"true shared-control verification changed the system identifier")
		  unless $node0_sysid eq $self->{shared_system_identifier}
		  && $node1_sysid eq $self->{shared_system_identifier};
	}

	# spec-2.13 Hardening v1.0.2 diagnostic instrumentation
	# (L66-family HELLO bad magic root-cause investigation).
	# Dump configured IC ports + PG ports + cluster_name so failure-
	# postmortem can correlate getpeername() observed in C-side dump
	# with TAP-time configured ports.  Cheap printf-class diag.
	my $name = $self->{cluster_name} // '(unknown)';
	my $pg0  = $self->{node0}->port;
	my $pg1  = $self->{node1}->port;
	my $ic0  = $self->{ic_ports}[0] // -1;
	my $ic1  = $self->{ic_ports}[1] // -1;
	Test::More::note(
		"ClusterPair started: cluster_name='$name' "
		. "node0=pg:$pg0/ic:$ic0 node1=pg:$pg1/ic:$ic1");
	return 1;
}

sub stop_pair
{
	my ($self) = @_;
	$self->{node0}->stop if $self->{node0};
	$self->{node1}->stop if $self->{node1};
	return;
}

#-----------------------------------------------------------------------
# kill_node9($self, $idx)
#
#	spec-4.6 D0 — hard-kill one side of the pair (SIGKILL to the
#	postmaster) to simulate real node death for recovery-remaster
#	TAPs.  Children (the CSSD heartbeat producer included) exit on
#	postmaster death, so the SURVIVOR's deadband fires the DEAD
#	edge without any cooperative shutdown handshake.  kill9 clears
#	the node's _pid, so a later stop_pair skips the dead node.
#-----------------------------------------------------------------------
sub kill_node9
{
	my ($self, $idx) = @_;
	my $node = $idx == 0 ? $self->{node0} : $self->{node1};
	Test::More::note("ClusterPair kill_node9: SIGKILL node$idx postmaster");
	$node->kill9;
	return;
}

sub node0   { return $_[0]->{node0}; }
sub node1   { return $_[0]->{node1}; }
sub ic_port { return $_[0]->{ic_ports}[ $_[1] ]; }

# spec-4.1: shared per-thread WAL root (undef unless wal_threads_root => 1).
sub wal_threads_root { return $_[0]->{wal_threads_root}; }

# spec-4.5a: shared data root (undef unless shared_data => 1).
sub shared_data_root { return $_[0]->{shared_data_root}; }

#-----------------------------------------------------------------------
# voting_disk_paths($self)
#
#	Returns the list of pre-allocated voting-disk file paths (one
#	per element).  Empty list when ClusterPair was created without
#	the quorum_voting_disks opt.  Lets future fault-injection TAPs
#	(spec-2.6 Hardening v0.5+ — 096 L8 all-disk-fail) reach into the
#	files for write/chmod/unlink scenarios.
#-----------------------------------------------------------------------
sub voting_disk_paths
{
	my ($self) = @_;
	return @{ $self->{voting_disk_paths} // [] };
}


#-----------------------------------------------------------------------
# heartbeat_seen($self, $from, $to)
#
#	Returns 't' / 'f' as a string -- whether $from instance has sent
#	at least one heartbeat to $to peer (heartbeat_send_count > 0).
#	Caller wraps in a poll loop with timeout.
#-----------------------------------------------------------------------
sub heartbeat_seen
{
	my ($self, $from, $to) = @_;
	my $node = $from == 0 ? $self->{node0} : $self->{node1};
	return $node->safe_psql(
		'postgres',
		"SELECT heartbeat_send_count > 0 FROM pg_cluster_ic_peers WHERE node_id = $to"
	);
}


#-----------------------------------------------------------------------
# wait_for_peer_state($self, $from, $to, $expected_state, $timeout_s)
#
#	Polls $from's pg_cluster_ic_peers.state for $to until it matches
#	$expected_state or $timeout_s elapses.  Returns 1 on success, 0 on
#	timeout.  Default timeout = 10 s.
#-----------------------------------------------------------------------
sub wait_for_peer_state
{
	my ($self, $from, $to, $expected_state, $timeout_s) = @_;
	$timeout_s //= 10;
	my $node = $from == 0 ? $self->{node0} : $self->{node1};
	my $deadline = time + $timeout_s;
	my $last_state = '(never-queried)';
	while (time < $deadline)
	{
		my $state = $node->safe_psql('postgres',
			"SELECT state FROM pg_cluster_ic_peers WHERE node_id = $to");
		$last_state = $state // '(null)';
		return 1 if defined $state && $state eq $expected_state;
		select(undef, undef, undef, 0.25);
	}

	# spec-2.13 Hardening v1.0.2 diagnostic instrumentation
	# (L66-family HELLO bad magic root-cause investigation).
	# On timeout, dump full pg_cluster_ic_peers from BOTH sides + tail
	# of both postmaster logs so we can correlate IC state machine
	# with kernel-level connection state.
	Test::More::diag(
		"wait_for_peer_state TIMEOUT after ${timeout_s}s: from=node$from to=$to "
		. "expected='$expected_state' last_observed='$last_state'");
	for my $n (0, 1)
	{
		my $nm = $n == 0 ? $self->{node0} : $self->{node1};
		my $peers = $nm->safe_psql(
			'postgres',
			q{SELECT node_id || '|state=' || state || }
			. q{'|hb_send=' || heartbeat_send_count || }
			. q{'|hb_recv=' || heartbeat_recv_count || }
			. q{'|last_err=' || COALESCE(last_error_msg, '-') }
			. q{FROM pg_cluster_ic_peers ORDER BY node_id});
		Test::More::diag("  node$n pg_cluster_ic_peers:\n    "
			. ($peers // '(query-failed)'));

		# Tail postmaster log (last 40 lines).  Path via $node->logfile.
		my $logfile = $nm->logfile;
		if ($logfile && -r $logfile)
		{
			my @lines;
			if (open my $fh, '<', $logfile)
			{
				while (<$fh>) { push @lines, $_; shift @lines if @lines > 40; }
				close $fh;
			}
			Test::More::diag("  node$n postmaster log tail:\n"
				. join('', map { "    $_" } @lines));
		}
	}
	return 0;
}


#-----------------------------------------------------------------------
# wait_for_pcm_x_active($self, $timeout_s)
#
#	PCM-X formation follows DATA-channel HELLO asynchronously.  Tests which
#	write through a live pair must wait for BOTH runtimes to publish ACTIVE;
#	CONNECTED alone is not an application-protocol readiness proof.
#-----------------------------------------------------------------------
sub wait_for_pcm_x_active
{
	my ($self, $timeout_s) = @_;
	$timeout_s //= 30;
	my $deadline = time + $timeout_s;
	my @last = ('(never-queried)', '(never-queried)');

	while (time < $deadline)
	{
		my $all_active = 1;
		for my $i (0, 1)
		{
			my $node = $i == 0 ? $self->{node0} : $self->{node1};
			my $state = $node->safe_psql('postgres',
				q{SELECT value FROM pg_cluster_state }
				  . q{WHERE category='pcm' AND key='pcm_x_runtime_state'});
			$last[$i] = defined $state && $state ne '' ? $state : '(null)';
			$all_active = 0 unless $last[$i] eq '1';
		}
		return 1 if $all_active;
		select(undef, undef, undef, 0.10);
	}

	Test::More::diag(
		"wait_for_pcm_x_active TIMEOUT after ${timeout_s}s: "
		  . "node0=$last[0] node1=$last[1]");
	return 0;
}


1;
