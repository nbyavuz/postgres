# Copyright (c) 2026, PostgreSQL Global Development Group

# Check when an archive-replaying standby starts feedback after losing a stream.
use strict;
use warnings FATAL => 'all';

use File::Copy qw(copy);
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(allows_streaming => 'logical', has_archiving => 1);
$primary->append_conf(
	'postgresql.conf', qq(
wal_keep_size = '128MB'
wal_sender_timeout = 0
autovacuum = off
synchronized_standby_slots = 'feedback'
));
$primary->start;
$primary->safe_psql('postgres', 'CREATE TABLE t (i integer)');
$primary->safe_psql('postgres',
	"SELECT pg_create_physical_replication_slot('feedback', true)");

# A normal end of timeline must not start feedback, even if there is more
# WAL to replay locally.
$primary->backup('old_timeline');
$primary->safe_psql('postgres',
	"SELECT pg_create_restore_point('old_timeline'); SELECT pg_switch_wal()");
$primary->set_standby_mode;
$primary->restart;
$primary->promote;

$primary->safe_psql('postgres',
	"SELECT pg_create_restore_point('new_timeline')");
archive_segment();
$primary->safe_psql('postgres', 'INSERT INTO t VALUES (1)');
archive_segment();

# Put the new timeline's segments in local pg_wal, but leave out its history
# file. The standby must first stream the old timeline. At its end, the WAL
# receiver waits for instructions and startup can use the local segments.
my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'old_timeline', has_streaming => 1);
for my $file (grep { /^00000002[0-9A-F]{16}$/ }
	slurp_dir($primary->archive_dir))
{
	copy($primary->archive_dir . "/$file", $standby->data_dir . '/pg_wal')
	  or die "copy $file: $!";
}
my $connstr = $primary->connstr;
$standby->append_conf(
	'postgresql.conf', qq(
primary_conninfo = '$connstr dbname=postgres application_name=standby'
primary_slot_name = 'feedback'
hot_standby_feedback = off
recovery_min_apply_delay = '1d'
max_standby_archive_delay = -1
wal_receiver_status_interval = 1
archive_replay_feedback_interval = 1
));
$standby->start;
$standby->wait_for_event('startup', 'RecoveryApplyDelay');
is( $standby->safe_psql(
		'postgres',
		'SELECT pg_last_wal_receive_lsn() < pg_last_wal_replay_lsn()'),
	't',
	'local replay passed the end of the old WAL stream');
is( $standby->safe_psql(
		'postgres', 'SELECT status FROM pg_stat_wal_receiver'),
	'waiting',
	'normal end of a timeline does not trigger feedback');

# Enable archive restore for the next streaming failure. This insert is
# not archived, so the standby must first catch up by streaming.
$standby->enable_restoring($primary, 1);
$standby->append_conf('postgresql.conf', 'recovery_min_apply_delay = 0');
$standby->reload;
$primary->safe_psql('postgres', 'INSERT INTO t VALUES (2)');
$primary->wait_for_catchup('standby', 'replay');
is($standby->safe_psql('postgres', 'SELECT sum(i) FROM t'),
	'3', 'streaming resumed and delivered new WAL');
is( $standby->safe_psql(
		'postgres', 'SELECT status FROM pg_stat_wal_receiver'),
	'streaming',
	'caught-up stream is still streaming');

# Make the failover slot available to sync, but leave hot standby feedback
# off until streaming has stopped. No XIDs should be consumed before sync.
$primary->safe_psql(
	'postgres', q{
	SELECT pg_create_logical_replication_slot('failover', 'test_decoding', failover => true);
	SELECT pg_log_standby_snapshot();
});
$primary->wait_for_catchup('standby', 'replay');

# Keep startup paused until the stream is gone and the transaction is archived.
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');
$standby->wait_for_event('startup', 'RecoveryPause');
$primary->safe_psql('postgres',
	"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = 'feedback'"
);
$standby->poll_query_until('postgres',
	'SELECT count(*) = 0 FROM pg_stat_wal_receiver')
  or die 'standby did not lose the stream';
my $received = $standby->lsn('receive');
my $slot_floor = $primary->slot('feedback')->{restart_lsn};

# Sync the logical slot after the disconnect, then hold archive replay at the
# next commit while checking feedback and reloads.
$standby->append_conf(
	'postgresql.conf', qq(
hot_standby_feedback = on
archive_replay_feedback_interval = 0
wal_receiver_status_interval = 0
wal_receiver_timeout = 0
recovery_min_apply_delay = '1d'
));
$standby->reload;
$standby->safe_psql('postgres', 'SELECT pg_sync_replication_slots()');
my $catalog_xmin = $standby->slot('failover')->{catalog_xmin};

$primary->safe_psql('postgres', 'INSERT INTO t VALUES (3)');
archive_segment();
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');
$standby->wait_for_event('startup', 'RecoveryApplyDelay');
my $delayed_lsn = $standby->lsn('replay');
is( $primary->safe_psql(
		'postgres', q{SELECT count(*) FROM pg_stat_replication
  WHERE application_name = 'standby'}),
	'0',
	'disabled feedback uses no sender during archive replay');
$standby->append_conf('postgresql.conf',
	'archive_replay_feedback_interval = 1');
$standby->reload;
# The slot is normally inactive between reports. Observe command completion
# on the receiver, then read the persistent position by slot name.
my $reporter = q{FROM pg_stat_wal_receiver WHERE status = 'feedback'
  AND slot_name = 'feedback' AND last_msg_receipt_time IS NOT NULL};
my $feedback_slot = q{FROM pg_replication_slots WHERE slot_name = 'feedback'};
my $feedback_at_delayed_lsn =
  "SELECT restart_lsn = GREATEST('$slot_floor'::pg_lsn, '$delayed_lsn'::pg_lsn) $feedback_slot";
$standby->poll_query_until('postgres', "SELECT count(*) = 1 $reporter")
  or die 'no feedback receiver completed a report';
$primary->poll_query_until('postgres', $feedback_at_delayed_lsn)
  or die 'standby did not report archive replay';

for my $setting (
	qw(primary_conninfo primary_slot_name archive_replay_feedback_interval))
{
	my $value = $standby->safe_psql('postgres', "SHOW $setting");
	my $disabled = $setting eq 'archive_replay_feedback_interval' ? '0' : '';
	$standby->append_conf('postgresql.conf', "$setting = '$disabled'");
	$standby->reload;
	$standby->poll_query_until('postgres',
		'SELECT count(*) = 0 FROM pg_stat_wal_receiver')
	  or die "clearing $setting did not stop the reporter";
	$standby->append_conf('postgresql.conf', "$setting = '$value'");
	$standby->reload;
	ok( $standby->poll_query_until('postgres',
			"SELECT count(*) = 1 $reporter")
		  && $primary->poll_query_until('postgres', $feedback_at_delayed_lsn),
		"feedback reconnected after restoring $setting");
}
my $sender = q{FROM pg_stat_replication WHERE application_name = 'standby'};
my $feedback_pid = $primary->safe_psql('postgres', "SELECT pid $sender");
my $reply_time =
  $standby->safe_psql('postgres', "SELECT last_msg_receipt_time $reporter");
ok( $standby->poll_query_until(
		'postgres', "SELECT last_msg_receipt_time > '$reply_time' $reporter"),
	'archive feedback reports periodically with all streaming timers disabled'
);

# Once the apply delay is lifted, let startup pass the restore point but
# block it on the next lock record. Otherwise it could run out of archive
# and switch to streaming before we observe the sender's next report.
my $blocker = $standby->background_psql('postgres');
$blocker->query_safe('BEGIN; LOCK t IN ACCESS SHARE MODE');
$primary->safe_psql(
	'postgres', q{
	CREATE TABLE churn (i integer);
	DROP TABLE churn;
	SELECT pg_log_standby_snapshot();
});
my $marker = $primary->safe_psql('postgres',
	"SELECT pg_create_restore_point('archive_target')");
$primary->safe_psql('postgres',
	'BEGIN; LOCK t IN ACCESS EXCLUSIVE MODE; COMMIT');
archive_segment();
$standby->append_conf('postgresql.conf', 'recovery_min_apply_delay = 0');
$standby->reload;
ok( $primary->poll_query_until(
		'postgres',
		"SELECT restart_lsn >= '$marker' $feedback_slot AND EXISTS (SELECT 1 $sender AND pid = $feedback_pid)"
	),
	'the same feedback sender advanced the slot to the archived restore point'
);
is( $standby->safe_psql(
		'postgres', qq[SELECT pg_last_wal_receive_lsn() = '$received'
		AND pg_last_wal_replay_lsn() >= '$marker']),
	't',
	'standby replayed the restore point without streaming');

# Consume the primary slot past the catalog change. Only the physical slot
# should still protect the standby slot's older catalog horizon at VACUUM.
like(
	$primary->safe_psql(
		'postgres',
		"SELECT data FROM pg_logical_slot_get_changes('failover', '$marker', NULL)"
	),
	qr/table public\.t: INSERT: i\[integer\]:3/,
	'archive feedback allowed the primary to decode the insert');
isnt($primary->slot('failover')->{catalog_xmin},
	$catalog_xmin,
	'the primary logical slot released its old catalog horizon');
is($primary->slot('feedback')->{catalog_xmin},
	$catalog_xmin, 'the physical slot protects the standby logical slot');
$primary->safe_psql('postgres', 'VACUUM pg_class');
archive_segment();

# This insert is in the next, unarchived segment.
$standby->append_conf('postgresql.conf', 'wal_receiver_status_interval = 1');
$standby->reload;
$primary->safe_psql('postgres', 'INSERT INTO t VALUES (4)');
$blocker->quit;
$primary->wait_for_catchup('standby', 'replay');
is($standby->safe_psql('postgres', 'SELECT max(i) FROM t'),
	'4', 'streaming delivered new WAL');
is( $standby->safe_psql(
		'postgres', q{
	SELECT synced AND NOT temporary AND invalidation_reason IS NULL
	FROM pg_replication_slots WHERE slot_name = 'failover'}),
	't',
	'the synced failover slot survived replay of catalog cleanup');

done_testing();

sub archive_segment
{
	my $seg = $primary->safe_psql('postgres',
		'SELECT pg_walfile_name(pg_switch_wal())');
	$primary->poll_query_until('postgres',
		"SELECT last_archived_wal >= '$seg' FROM pg_stat_archiver")
	  or die "WAL segment $seg was not archived";
}
