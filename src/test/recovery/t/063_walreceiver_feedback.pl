# Copyright (c) 2026, PostgreSQL Global Development Group

# Test a standby that gets WAL from the archive and reports replay over a
# separate physical replication connection.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(
	allows_streaming => 1,
	has_archiving => 1,
	extra => ['--wal-segsize=1']);
$primary->append_conf('postgresql.conf', 'log_replication_commands = on');
$primary->start;
is($primary->safe_psql('postgres', 'SHOW wal_receiver_mode'),
	'normal', 'normal mode by default');
my (undef, undef, $stderr) = $primary->psql('postgres',
	"ALTER SYSTEM SET wal_receiver_mode = 'invalid'");
like(
	$stderr,
	qr/invalid value for parameter "wal_receiver_mode"/,
	'reject invalid mode');
$primary->safe_psql(
	'postgres', q{
	CREATE TABLE test_data (i int);
	INSERT INTO test_data VALUES (1);
	SELECT pg_create_physical_replication_slot('archive_slot', true);
	SELECT pg_create_physical_replication_slot('other_slot', true);
});
$primary->backup('backup');
my $log_offset = -s $primary->logfile;

my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'backup', has_restoring => 1);
my $conninfo = $primary->connstr . ' application_name=feedback_standby';
$standby->append_conf(
	'postgresql.conf', qq{
wal_receiver_mode = feedback_only
primary_conninfo = '$conninfo'
primary_slot_name = 'archive_slot'
wal_retrieve_retry_interval = '200ms'
wal_receiver_status_interval = '1s'
});

sub wait_for_feedback
{
	my ($slot) = @_;
	$standby->poll_query_until(
		'postgres', qq{
		SELECT status = 'feedback' AND slot_name = '$slot'
		FROM pg_stat_wal_receiver}) or die "no feedback receiver for $slot";
	$primary->poll_query_until(
		'postgres', qq{
		SELECT state = 'feedback' AND replay_lsn IS NOT NULL
		FROM pg_stat_replication JOIN pg_replication_slots ON active_pid = pid
		WHERE slot_name = '$slot'}) or die "no feedback sender for $slot";
}

sub archive_and_replay
{
	my $target = $primary->lsn('insert');
	$primary->safe_psql('postgres', 'SELECT pg_switch_wal()');
	$standby->poll_query_until('postgres',
		"SELECT pg_last_wal_replay_lsn() >= '$target'")
	  or die "archive replay did not reach $target";
	return $target;
}

$standby->start;
wait_for_feedback('archive_slot');
is( $standby->safe_psql(
		'postgres', q{
	SELECT setting, context FROM pg_settings WHERE name = 'wal_receiver_mode'}),
	'feedback_only|postmaster',
	'feedback mode is set at server start');

# A record in an incomplete segment is available for streaming but cannot
# be replayed yet. Wait for another report to exercise archive exhaustion.
my $receiver_pid =
  $standby->safe_psql('postgres', 'SELECT pid FROM pg_stat_wal_receiver');
$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (2)');
my $reply = $primary->safe_psql(
	'postgres', q{
	SELECT reply_time FROM pg_stat_replication WHERE state = 'feedback'});
$primary->poll_query_until('postgres',
	"SELECT reply_time > '$reply' FROM pg_stat_replication WHERE state = 'feedback'"
) or die 'no periodic feedback while waiting for WAL';
is($standby->safe_psql('postgres', 'SELECT count(*) FROM test_data'),
	'1', 'standby waits for the archive');
my $lsn = archive_and_replay();
$primary->poll_query_until(
	'postgres', qq{
	SELECT restart_lsn >= '$lsn' AND xmin IS NULL AND catalog_xmin IS NULL
	FROM pg_replication_slots WHERE slot_name = 'archive_slot'}
) or die 'physical slot did not advance';
is($standby->safe_psql('postgres', 'SELECT count(*) FROM test_data'),
	'2', 'replay resumes when the segment arrives');
is($standby->safe_psql('postgres', 'SELECT pid FROM pg_stat_wal_receiver'),
	$receiver_pid, 'the receiver stays connected across archive retries');

# Changing modes needs a restart.  The running standby must still only use
# the archive, including after a connection failure.
$standby->append_conf('postgresql.conf', 'wal_receiver_mode = normal');
$standby->reload;
$standby->poll_query_until(
	'postgres', q{
	SELECT pending_restart AND setting = 'feedback_only'
	FROM pg_settings WHERE name = 'wal_receiver_mode'}
) or die 'mode changed on reload';
$standby->append_conf('postgresql.conf', 'wal_receiver_mode = feedback_only');
$standby->reload;

# No replay is needed to recover from connection loss or change slots.
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');
$standby->poll_query_until('postgres',
	"SELECT pg_get_wal_replay_pause_state() = 'paused'")
  or die 'standby did not pause replay';
my $paused_lsn = $standby->lsn('replay');
$primary->stop;
$standby->wait_for_log(qr/feedback-only WAL receiver .* could not connect/);
$primary->start;
wait_for_feedback('archive_slot');

# Hold the old sender open across a conninfo change.  The replacement will
# find the slot busy and must retry without needing another WAL record.
SKIP:
{
	skip 'SIGSTOP is not available on Windows', 1
	  if $PostgreSQL::Test::Utils::windows_os;
	my $sender = $primary->safe_psql(
		'postgres', q{
		SELECT active_pid FROM pg_replication_slots WHERE slot_name = 'archive_slot'}
	);
	my $offset = -s $standby->logfile;
	kill 'STOP', $sender or die "could not stop sender: $!";
	my $ok = eval {
		$standby->append_conf('postgresql.conf',
			"primary_conninfo = '$conninfo application_name=reloaded'");
		$standby->reload;
		$standby->wait_for_log(
			qr/replication slot "archive_slot" is active for PID $sender/,
			$offset);
		1;
	};
	my $error = $@;
	kill 'CONT', $sender or die "could not resume sender: $!";
	die $error unless $ok;
	ok( $primary->poll_query_until(
			'postgres', q{
		SELECT state = 'feedback' AND replay_lsn IS NOT NULL
		FROM pg_stat_replication WHERE application_name = 'reloaded'}),
		'retry after the previous sender releases the slot');
}

$standby->append_conf('postgresql.conf', "primary_slot_name = 'other_slot'");
$standby->reload;
wait_for_feedback('other_slot');
is($standby->lsn('replay'),
	$paused_lsn, 'reconnected while replay was paused');

$standby->append_conf('postgresql.conf', 'wal_receiver_status_interval = 0');
$standby->reload;
$primary->poll_query_until(
	'postgres', q{
	SELECT NOT active FROM pg_replication_slots WHERE slot_name = 'other_slot'}
) or die 'disabled reporting did not release the slot';
$standby->poll_query_until('postgres',
	'SELECT count(*) = 0 FROM pg_stat_wal_receiver')
  or die 'receiver still running';
$standby->append_conf('postgresql.conf',
	"wal_receiver_status_interval = '1s'");
$standby->reload;
wait_for_feedback('other_slot');
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');

$standby->restart;
wait_for_feedback('other_slot');
is( $standby->safe_psql(
		'postgres', 'SELECT pg_last_wal_receive_lsn() IS NULL'),
	't',
	'no WAL receipt after restart');
$standby->promote;
$primary->poll_query_until(
	'postgres', q{
	SELECT NOT active FROM pg_replication_slots WHERE slot_name = 'other_slot'}
) or die 'promotion did not release the slot';
ok( !$primary->log_contains(
		qr/received replication command: (?:START_REPLICATION|TIMELINE_HISTORY|CREATE_REPLICATION_SLOT)/,
		$log_offset),
	'no streaming, timeline history or temporary slot requests');
$standby->stop;
$primary->stop;
done_testing();
