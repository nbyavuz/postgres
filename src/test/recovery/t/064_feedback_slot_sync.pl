# Copyright (c) 2026, PostgreSQL Global Development Group

# Check the handoff of catalog protection from a primary failover slot to
# the physical slot of a standby replaying WAL from the archive.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(
	allows_streaming => 'logical',
	has_archiving => 1,
	extra => ['--wal-segsize=1']);
$primary->append_conf(
	'postgresql.conf', q{
autovacuum = off
log_replication_commands = on
synchronous_standby_names = 'archive_standby'
synchronous_commit = local
});
$primary->start;
$primary->safe_psql(
	'postgres', q{
	CREATE TABLE test_data (i int);
	INSERT INTO test_data VALUES (1);
	SELECT pg_create_logical_replication_slot('physical_slot', 'pgoutput');
});
my $use_injection_points = $ENV{enable_injection_points} eq 'yes'
  && $primary->check_extension('injection_points');
$primary->safe_psql('postgres', 'CREATE EXTENSION injection_points')
  if $use_injection_points;
$primary->backup('backup');
my $offset = -s $primary->logfile;
my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'backup', has_restoring => 1);
my $conninfo =
  $primary->connstr . ' dbname=postgres application_name=archive_standby';
$standby->append_conf(
	'postgresql.conf', qq{
wal_receiver_mode = feedback_only
primary_conninfo = '$conninfo'
primary_slot_name = 'physical_slot'
wal_receiver_status_interval = '1s'
wal_retrieve_retry_interval = '200ms'
max_standby_archive_delay = 0
archive_mode = off
});
$standby->start;

my $physical = "FROM pg_replication_slots WHERE slot_name = 'physical_slot'";
my $logical = "FROM pg_replication_slots WHERE slot_name = 'failover_slot'";

sub archive_and_confirm
{
	my $end = $primary->lsn('insert');
	$primary->safe_psql('postgres', 'SELECT pg_switch_wal()');
	$standby->poll_query_until('postgres',
		"SELECT pg_last_wal_replay_lsn() >= '$end'")
	  or die "archive replay did not reach $end";
	$primary->poll_query_until('postgres',
		"SELECT restart_lsn >= '$end' $physical")
	  or die "standby did not confirm replay through $end";
}

# Start with the wrong type of slot.  Recovery must continue without
# feedback.  The standby must connect once the slot is fixed on the primary,
# without a configuration reload.
$standby->wait_for_log(
	qr/cannot use START_FEEDBACK with a logical replication slot/);
$primary->safe_psql('postgres', 'SELECT pg_log_standby_snapshot()');
my $unconfirmed = $primary->lsn('insert');
$primary->safe_psql('postgres', 'SELECT pg_switch_wal()');
$standby->poll_query_until('postgres',
	"SELECT pg_last_wal_replay_lsn() >= '$unconfirmed'")
  or die 'feedback failure blocked archive replay';
$primary->safe_psql(
	'postgres', q{
	SELECT pg_drop_replication_slot('physical_slot');
	SELECT pg_create_physical_replication_slot('physical_slot', true);
});
ok( $primary->poll_query_until(
		'postgres', qq{
	SELECT active AND restart_lsn >= '$unconfirmed'
		AND xmin IS NULL AND catalog_xmin IS NULL $physical}),
	'feedback starts once the slot is fixed on the primary');
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');
$standby->poll_query_until('postgres',
	"SELECT pg_get_wal_replay_pause_state() = 'paused'")
  or die 'replay did not pause';
my $receiver =
  $standby->safe_psql('postgres', 'SELECT pid FROM pg_stat_wal_receiver');

for my $mode ('on', 'off', 'on')
{
	$standby->append_conf('postgresql.conf', "hot_standby_feedback = $mode");
	$standby->reload;
	my $condition = $mode eq 'on' ? 'IS NOT NULL' : 'IS NULL';
	$primary->poll_query_until('postgres', "SELECT xmin $condition $physical")
	  or die "hot_standby_feedback = $mode did not take effect";
}
is($standby->safe_psql('postgres', 'SELECT pid FROM pg_stat_wal_receiver'),
	$receiver, 'horizon updates during a pause reuse the receiver');
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');

# Keep the copy at its original position while consuming changes on the
# primary.  Automatic synchronization would advance the copy as well.
$primary->append_conf('postgresql.conf',
	"synchronized_standby_slots = 'physical_slot'");
$primary->reload;
$primary->safe_psql(
	'postgres', q{
	SELECT pg_create_logical_replication_slot('failover_slot', 'test_decoding', false, false, true);
	SELECT pg_log_standby_snapshot();
});
archive_and_confirm();
$standby->safe_psql(
	'postgres',
	'SELECT pg_sync_replication_slots()',
	timeout => $PostgreSQL::Test::Utils::timeout_default);
my $synced =
  "SELECT catalog_xmin $logical AND synced AND NOT temporary AND invalidation_reason IS NULL";
my $catalog_xmin = $standby->safe_psql('postgres', $synced);
like($catalog_xmin, qr/^\d+$/,
	'new failover slot is persistent on the standby');
$primary->poll_query_until('postgres',
	"SELECT catalog_xmin = '$catalog_xmin' $physical")
  or die 'receiver did not report the synchronized catalog horizon';

# Hold a snapshot on the standby across a DELETE and VACUUM.  Feedback must
# protect this row even though the standby allows no delay for conflicts.
my $reader = $standby->background_psql('postgres');
$reader->query_safe('BEGIN ISOLATION LEVEL REPEATABLE READ');
my $xmin =
  $reader->query_safe('SELECT pg_snapshot_xmin(pg_current_snapshot())');
$primary->poll_query_until('postgres', "SELECT xmin = '$xmin' $physical")
  or die 'standby snapshot not protected';
$primary->safe_psql('postgres', 'CREATE TABLE catalog_churn (i int)');
my $drop_xid = $primary->safe_psql(
	'postgres', q{
	BEGIN;
	SELECT pg_current_xact_id();
	DROP TABLE catalog_churn;
	COMMIT;
});
$primary->safe_psql(
	'postgres', q{
	DELETE FROM test_data;
	VACUUM test_data;
	SELECT pg_log_standby_snapshot();
	INSERT INTO test_data VALUES (2);
	SELECT pg_log_standby_snapshot();
	INSERT INTO test_data VALUES (3);
});

# The changes are flushed on the primary but still in an open WAL segment.
my $target = $primary->lsn('flush');
my $decoder = $primary->background_psql('postgres');
$decoder->query_until(
	qr/decoding/, qq{
	\\echo decoding
	SELECT data FROM pg_logical_slot_get_changes('failover_slot', '$target', NULL);
	\\echo decoded
});
$primary->wait_for_event('client backend', 'WaitForStandbyConfirmation');
archive_and_confirm();
like(
	$decoder->query_until(qr/decoded/, ''),
	qr/INSERT: i\[integer\]:3/,
	'archive replay releases logical decoding');
$decoder->quit;
is($reader->query_safe('SELECT count(*) FROM test_data'),
	'1', 'standby snapshot survives replay of VACUUM');
$reader->query_safe('COMMIT');
$reader->quit;

# Only the physical slot's catalog_xmin should still protect the DROP.
$primary->poll_query_until('postgres',
	"SELECT xmin::text::bigint > $drop_xid AND catalog_xmin = '$catalog_xmin' $physical"
) or die 'data horizon did not advance independently of catalog horizon';
cmp_ok($primary->safe_psql('postgres', "SELECT catalog_xmin $logical"),
	'>', $drop_xid,
	'primary logical slot no longer protects the catalog row');
$primary->safe_psql('postgres', 'VACUUM pg_class');
$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (4)');
archive_and_confirm();
is($standby->safe_psql('postgres', $synced),
	$catalog_xmin, 'synchronized slot survives replay of catalog VACUUM');

# Create a logical slot on a downstream standby before advancing the
# synchronized slot.  Both standbys read the same archive.  Delay feedback
# from the downstream standby until its catalog horizon is the older one.
$standby->safe_psql('postgres',
	"SELECT pg_create_physical_replication_slot('cascade', true)");
my $cascade = PostgreSQL::Test::Cluster->new('cascade');
$cascade->init_from_backup($primary, 'backup', has_restoring => 1);
my $upstream = $standby->connstr;
$cascade->append_conf(
	'postgresql.conf', qq{
archive_mode = off
wal_receiver_mode = feedback_only
primary_conninfo = '$upstream'
primary_slot_name = 'cascade'
hot_standby_feedback = on
wal_receiver_status_interval = 0
wal_retrieve_retry_interval = '200ms'
});
$cascade->start;
my $replayed = $standby->lsn('replay');
$cascade->poll_query_until('postgres',
	"SELECT pg_last_wal_replay_lsn() >= '$replayed'")
  or die 'downstream standby did not catch up before slot creation';
my $creator = $cascade->background_psql('postgres');
$creator->query_until(
	qr/creating/, q{
	\echo creating
	SELECT pg_create_logical_replication_slot('local_slot', 'test_decoding');
	\echo created
});
$primary->log_standby_snapshot($cascade, 'local_slot');
archive_and_confirm();
$creator->query_until(qr/created/, '');
$creator->quit;
my $downstream = q{SELECT catalog_xmin FROM pg_replication_slots
	WHERE slot_name = 'local_slot' AND invalidation_reason IS NULL};
my $older = $cascade->safe_psql('postgres', $downstream);

# A separate logical slot on the primary keeps the older catalog rows
# available until the physical slot takes over.
$primary->safe_psql(
	'postgres', q{
	SELECT pg_create_logical_replication_slot('guard', 'test_decoding');
	CREATE TABLE cascade_churn (i int);
});
my $cascade_drop = $primary->safe_psql(
	'postgres', q{
	BEGIN;
	SELECT pg_current_xact_id();
	DROP TABLE cascade_churn;
	COMMIT;
});
cmp_ok($older, '<', $cascade_drop,
	'downstream slot needs the dropped catalog row');

# Advance the primary slot in several steps and synchronize the standby
# copy in one step. Local decoding can leave the copy with an older
# catalog_xmin. The next report must protect the value saved locally.
my @positions;
for (1 .. 8)
{
	$primary->safe_psql(
		'postgres', q{
		CREATE TABLE churn (i int);
		DROP TABLE churn;
		SELECT pg_log_standby_snapshot();
	});
	push @positions, $primary->lsn('insert');
}
archive_and_confirm();
for my $position (@positions)
{
	$primary->safe_psql(
		'postgres', qq{
		SELECT count(*) FROM pg_logical_slot_get_changes('failover_slot', '$position', NULL)}
	);
}
$standby->safe_psql(
	'postgres',
	'SELECT pg_sync_replication_slots()',
	timeout => $PostgreSQL::Test::Utils::timeout_default);
my $saved = $standby->safe_psql('postgres', $synced);
$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (5)');
$target = $primary->lsn('flush');
archive_and_confirm();
is( $primary->safe_psql('postgres', "SELECT catalog_xmin $physical"),
	$saved,
	'feedback protects the local catalog horizon after slot synchronization');

# Interrupt a synchronization just before it applies the restart_lsn and
# catalog_xmin candidates from the first of two standby snapshot records.  The
# next synchronization copies the primary's newer state.  The old candidates
# must not move the slot backwards after that.
SKIP:
{
	skip 'Injection points not supported by this build', 3
	  unless $use_injection_points;

	my $point = 'logical-slot-advance-before-confirm';
	my $state =
	  "SELECT restart_lsn, catalog_xmin, confirmed_flush_lsn $logical";
	my $log_snapshot = q{
		SELECT pg_current_xact_id();
		SELECT pg_log_standby_snapshot();
	};
	my $advance = q{
		SELECT count(*) FROM pg_logical_slot_get_changes('failover_slot', '%s', NULL)};
	my $sync = 'SELECT pg_sync_replication_slots()';

	$primary->safe_psql('postgres', $log_snapshot) for 1 .. 2;
	my $end = $primary->lsn('insert');
	archive_and_confirm();
	$primary->safe_psql('postgres', sprintf($advance, $end));
	$standby->safe_psql('postgres',
		"SELECT injection_points_attach('$point', 'error')");
	my (undef, undef, $error) = $standby->psql('postgres', $sync);
	like(
		$error,
		qr/error triggered for injection point $point/,
		'interrupt a synchronization before it applies its candidates');
	$standby->safe_psql('postgres',
		"SELECT injection_points_detach('$point')");

	# Decoding the same WAL again moves the primary slot to the second record.
	# The standby has a serialized snapshot there, so it copies that state.
	$primary->safe_psql('postgres', sprintf($advance, $end));
	$standby->safe_psql('postgres', $sync,
		timeout => $PostgreSQL::Test::Utils::timeout_default);
	is( $standby->safe_psql('postgres', $state),
		$primary->safe_psql('postgres', $state),
		'the next synchronization copies the newer state');

	$primary->safe_psql('postgres', $log_snapshot);
	$end = $primary->lsn('insert');
	archive_and_confirm();
	$primary->safe_psql('postgres', sprintf($advance, $end));
	$standby->safe_psql('postgres', $sync,
		timeout => $PostgreSQL::Test::Utils::timeout_default);
	is( $standby->safe_psql('postgres', $state),
		$primary->safe_psql('postgres', $state),
		'old candidates do not move the synchronized slot backwards');
}

# Let the slot sync worker catch up, then promote with one unconsumed row.
$primary->safe_psql(
	'postgres', qq{
	SELECT count(*) FROM pg_logical_slot_get_changes('failover_slot', '$target', NULL)}
);
$standby->append_conf('postgresql.conf', 'sync_replication_slots = on');
$standby->reload;
$standby->poll_query_until(
	'postgres', qq{
	SELECT confirmed_flush_lsn >= '$target' AND synced AND NOT temporary
		AND invalidation_reason IS NULL $logical}
) or die 'slot sync worker did not catch up';

# First observe the newer horizon.  Then check that the same receiver
# passes the downstream slot's older catalog_xmin to the primary.
$primary->poll_query_until('postgres',
	"SELECT catalog_xmin::text::bigint > $cascade_drop $physical")
  or die 'catalog horizon did not advance past the drop';
cmp_ok($primary->safe_psql('postgres', "SELECT catalog_xmin $logical"),
	'>', $cascade_drop,
	'the primary failover slot has released the dropped row');
$cascade->append_conf('postgresql.conf',
	"wal_receiver_status_interval = '1s'");
$cascade->reload;
my $cascade_slot = "FROM pg_replication_slots WHERE slot_name = 'cascade'";
$standby->poll_query_until('postgres',
	"SELECT active AND catalog_xmin = '$older' $cascade_slot")
  or die 'downstream standby did not report its catalog horizon';
ok( $primary->poll_query_until(
		'postgres',
		"SELECT xmin::text::bigint > $cascade_drop AND catalog_xmin = '$older' $physical"
	),
	'feedback moves only the catalog horizon back for a cascading standby');
is($standby->safe_psql('postgres', 'SELECT pid FROM pg_stat_wal_receiver'),
	$receiver, 'the intermediate standby stayed connected');
$primary->safe_psql(
	'postgres', q{
	SELECT pg_drop_replication_slot('guard');
	VACUUM pg_class;
});
$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (6)');
archive_and_confirm();
$replayed = $standby->lsn('replay');
$cascade->poll_query_until('postgres',
	"SELECT pg_last_wal_replay_lsn() >= '$replayed'")
  or die 'downstream standby did not replay catalog VACUUM';
is($cascade->safe_psql('postgres', $downstream),
	$older, 'the downstream slot survives replay of catalog VACUUM');

# Control: release only the downstream horizon.  The same VACUUM can now
# invalidate the downstream slot, but the synchronized copy must survive.
$cascade->append_conf('postgresql.conf', 'hot_standby_feedback = off');
$cascade->reload;
$primary->poll_query_until('postgres',
	"SELECT catalog_xmin::text::bigint > $cascade_drop $physical")
  or die 'primary still holds the downstream catalog horizon';
$primary->safe_psql('postgres',
	'VACUUM pg_class; SELECT pg_log_standby_snapshot()');
archive_and_confirm();
ok( $cascade->poll_query_until(
		'postgres', q{
	SELECT invalidation_reason = 'rows_removed' FROM pg_replication_slots
	WHERE slot_name = 'local_slot'}),
	'without feedback the same VACUUM invalidates the downstream slot');
like($standby->safe_psql('postgres', $synced),
	qr/^\d+$/, 'the synchronized slot remains valid');
$cascade->stop;
is( $primary->safe_psql(
		'postgres', q{
	SELECT sync_state, sync_priority FROM pg_stat_replication WHERE state = 'feedback'}
	),
	'async|0',
	'feedback connection cannot be a synchronous standby');
ok( !$primary->log_contains(
		qr/received replication command: START_REPLICATION/, $offset),
	'neither feedback nor slot synchronization requested WAL streaming');
$standby->promote;
is( $standby->safe_psql(
		'postgres', q{
	SELECT data FROM pg_logical_slot_get_changes('failover_slot', NULL, NULL)
	WHERE data LIKE 'table %'}),
	'table public.test_data: INSERT: i[integer]:6',
	'promoted slot decodes only the unconsumed change');
$standby->stop;
$primary->stop;
done_testing();
