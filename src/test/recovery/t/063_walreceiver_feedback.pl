# Copyright (c) 2026, PostgreSQL Global Development Group

# Test a standby that gets WAL from the archive and reports replay over a
# separate physical replication connection.

use strict;
use warnings FATAL => 'all';

use File::Copy qw(copy);
use FindBin;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(
	allows_streaming => 1,
	has_archiving => 1,
	extra => ['--wal-segsize=1']);
$primary->append_conf(
	'postgresql.conf', q{
log_replication_commands = on
wal_sender_timeout = 0
});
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
	CREATE ROLE observer;
	INSERT INTO test_data VALUES (1);
	SELECT pg_create_physical_replication_slot('archive_slot', true);
	SELECT pg_create_physical_replication_slot('other_slot', true);
});
my $use_injection_points = $ENV{enable_injection_points} eq 'yes'
  && $primary->check_extension('injection_points');
$primary->safe_psql('postgres', 'CREATE EXTENSION injection_points')
  if $use_injection_points;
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
wal_receiver_timeout = '6s'
archive_mode = off
});

sub wait_for_feedback
{
	my ($slot, $receiver, $sender) = @_;
	$receiver //= $standby;
	$sender   //= $primary;
	$receiver->poll_query_until(
		'postgres', qq{
		SELECT status = 'feedback' AND slot_name = '$slot'
		FROM pg_stat_wal_receiver}) or die "no feedback receiver for $slot";
	$sender->poll_query_until(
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

# Keepalives supply message times, but no WAL positions. Only a privileged
# observer should see the connection details.
$standby->poll_query_until(
	'postgres', q{
	SELECT last_msg_send_time IS NOT NULL AND last_msg_receipt_time IS NOT NULL
	FROM pg_stat_wal_receiver}) or die 'no reply to receiver ping';
is( $standby->safe_psql(
		'postgres', q{
	SELECT receive_start_lsn IS NULL AND receive_start_tli IS NULL
		AND written_lsn IS NULL AND flushed_lsn IS NULL AND received_tli IS NULL
		AND latest_end_lsn IS NULL AND latest_end_time IS NULL
		AND sender_host IS NOT NULL AND sender_port IS NOT NULL
		AND conninfo IS NOT NULL AND pg_last_wal_receive_lsn() IS NULL
	FROM pg_stat_wal_receiver}),
	't',
	'feedback does not imply WAL receipt');
is( $standby->safe_psql(
		'postgres', q{
	SET ROLE observer;
	SELECT pid IS NOT NULL AND status IS NULL AND slot_name IS NULL
		AND sender_host IS NULL AND sender_port IS NULL AND conninfo IS NULL
	FROM pg_stat_wal_receiver}),
	't',
	'receiver details are masked');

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

# A second standby has no restore_command. Give it complete segments in
# pg_wal, out of order. Start with reporting disabled, then remove the slot
# name to check that even with wal_receiver_create_temp_slot we never stream.
my $local = PostgreSQL::Test::Cluster->new('local');
$local->init_from_backup($primary, 'backup', has_streaming => 1);
$local->append_conf(
	'postgresql.conf', q{
wal_receiver_mode = feedback_only
primary_slot_name = 'other_slot'
wal_receiver_create_temp_slot = on
wal_receiver_status_interval = 0
wal_retrieve_retry_interval = '200ms'
recovery_min_apply_delay = '1h'
archive_mode = off
});
$local->start;
is( $local->safe_psql(
		'postgres', 'SELECT count(*) FROM pg_stat_wal_receiver'),
	'0',
	'no receiver when reporting is disabled at startup');
ok( $local->log_contains(
		qr/"restore_command" is not set, but "wal_receiver_mode" is "feedback_only"/
	),
	'warn when pg_wal is the only WAL source');
$local->append_conf(
	'postgresql.conf', q{
primary_slot_name = ''
wal_receiver_status_interval = '1s'
});
$local->reload;
$local->wait_for_log(
	qr/cannot start feedback-only WAL receiver because "primary_slot_name" is not set/
);
$local->append_conf('postgresql.conf', "primary_slot_name = 'other_slot'");
$local->reload;
wait_for_feedback('other_slot', $local);

sub deliver_segment
{
	my ($target) = @_;
	my $file =
	  $primary->safe_psql('postgres', "SELECT pg_walfile_name('$target')");
	my $dir = $local->data_dir . '/pg_wal';
	copy($primary->archive_dir . "/$file", "$dir/incoming")
	  or die "could not copy $file: $!";
	rename("$dir/incoming", "$dir/$file")
	  or die "could not install $file: $!";
}

$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (3)');
my $next_lsn = archive_and_replay();
deliver_segment($next_lsn);
my $local_reply = $primary->safe_psql(
	'postgres', q{
	SELECT reply_time FROM pg_stat_replication JOIN pg_replication_slots
	ON active_pid = pid WHERE slot_name = 'other_slot'});
$primary->poll_query_until(
	'postgres', qq{
	SELECT reply_time > '$local_reply' AND replay_lsn < '$lsn'
	FROM pg_stat_replication JOIN pg_replication_slots ON active_pid = pid
	WHERE slot_name = 'other_slot'}) or die 'no feedback during the WAL gap';
is($local->safe_psql('postgres', 'SELECT count(*) FROM test_data'),
	'1', 'local recovery waits for the missing segment');
deliver_segment($lsn);
$local->wait_for_event('startup', 'RecoveryApplyDelay');
my $old_sender = $primary->safe_psql(
	'postgres', q{
	SELECT active_pid FROM pg_replication_slots WHERE slot_name = 'other_slot'});
$primary->safe_psql('postgres', "SELECT pg_terminate_backend($old_sender)");
$primary->poll_query_until(
	'postgres', qq{
	SELECT pid <> $old_sender AND replay_lsn < '$lsn' AND restart_lsn < '$lsn'
	FROM pg_stat_replication JOIN pg_replication_slots ON active_pid = pid
	WHERE slot_name = 'other_slot'}) or die 'no reconnection during apply delay';
$local->append_conf('postgresql.conf', 'recovery_min_apply_delay = 0');
$local->reload;
$primary->poll_query_until(
	'postgres', qq{
	SELECT restart_lsn >= '$next_lsn' FROM pg_replication_slots
	WHERE slot_name = 'other_slot'}
) or die 'local replay did not advance the slot';
is($local->safe_psql('postgres', 'SELECT count(*) FROM test_data'),
	'3', 'local recovery replays both segments in order');

# Keep startup inside restore_command across two reloads.  Feedback must
# resume even though startup never sees the intermediate zero interval.
my $perlbin = $^X;
my $logfile = $local->logfile;
my $timeout = 2 * $PostgreSQL::Test::Utils::timeout_default;
$perlbin =~ s!\\!/!g if $windows_os;
$logfile =~ s!\\!/!g if $windows_os;
$local->append_conf(
	'postgresql.conf', qq{
restore_command = '"$perlbin" "$FindBin::RealBin/wait_for_shutdown" "$logfile" $timeout'
});
$local->reload;
$local->wait_for_log(qr/restore_command waiting for shutdown/);
$local->append_conf('postgresql.conf', 'wal_receiver_status_interval = 0');
$local->reload;
$primary->poll_query_until('postgres',
	"SELECT NOT active FROM pg_replication_slots WHERE slot_name = 'other_slot'"
) or die 'feedback stayed connected while disabled';
my $retry_conninfo =
  $primary->connstr . ' application_name=retry_after_reload';
$local->append_conf(
	'postgresql.conf', qq{
wal_receiver_status_interval = '1s'
primary_conninfo = '$retry_conninfo'
});
$local->reload;
ok( $primary->poll_query_until(
		'postgres', q{
	SELECT state = 'feedback' AND replay_lsn IS NOT NULL
	FROM pg_stat_replication WHERE application_name = 'retry_after_reload'}),
	'feedback resumes with the new settings while restore_command is blocked'
);
$local->wait_for_event('startup', 'RestoreCommand');

# Change the slot while startup is still blocked.  Correcting a failed
# attempt should not require waiting for the previous retry interval.
$local->append_conf(
	'postgresql.conf', q{
primary_slot_name = 'missing_slot'
wal_retrieve_retry_interval = '1h'
});
$local->reload;
$local->wait_for_log(qr/replication slot "missing_slot" does not exist/);
$local->poll_query_until('postgres',
	'SELECT count(*) = 0 FROM pg_stat_wal_receiver')
  or die 'failed connection did not exit';
$local->append_conf(
	'postgresql.conf', q{
primary_slot_name = 'other_slot'
wal_retrieve_retry_interval = '200ms'
});
$local->reload;
wait_for_feedback('other_slot', $local);
ok( !$local->log_contains(
		qr/terminating walreceiver process due to administrator command/),
	'reloads do not interrupt a replacement feedback receiver');

# Smart shutdown can wait for an existing read-only session.  Terminate
# the sender while it waits and check that the replacement sends a report.
my $client = $local->background_psql('postgres');
$client->query_safe('SELECT 1');
$local->command_ok(
	[
		'pg_ctl', '--pgdata', $local->data_dir, '--mode=smart',
		'--no-wait', 'stop'
	],
	'request smart shutdown');
$local->wait_for_log(qr/received smart shutdown request/);
$old_sender = $primary->safe_psql('postgres',
	"SELECT active_pid FROM pg_replication_slots WHERE slot_name = 'other_slot'"
);
$primary->safe_psql('postgres', "SELECT pg_terminate_backend($old_sender)");
ok( $primary->poll_query_until(
		'postgres', qq{
	SELECT pid <> $old_sender AND state = 'feedback' AND replay_lsn IS NOT NULL
	FROM pg_stat_replication WHERE application_name = 'retry_after_reload'}),
	'feedback reconnects while smart shutdown waits for a client');
$local->stop('fast');
$client->quit;
ok(!$local->log_contains(qr/timed out waiting for shutdown request/),
	'restore_command stayed blocked until shutdown');

# Changing modes needs a restart.  The running standby must still only use
# the archive, including after a connection failure.
my $mode_offset = -s $standby->logfile;
$standby->append_conf('postgresql.conf', 'wal_receiver_mode = normal');
$standby->reload;
$standby->wait_for_log(
	qr/parameter "wal_receiver_mode" cannot be changed without restarting the server/,
	$mode_offset);
is($standby->safe_psql('postgres', 'SHOW wal_receiver_mode'),
	'feedback_only', 'the mode does not change on reload');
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

# A different cluster temporarily answers at the primary's address.  A
# system identifier mismatch must not prevent a later retry.
my $other = PostgreSQL::Test::Cluster->new('other', port => $primary->port);
$other->init(allows_streaming => 1, force_initdb => 1);
$other->start;
$standby->wait_for_log(qr/database system identifier differs/);
$other->stop;
$primary->start;
wait_for_feedback('archive_slot');
is($standby->lsn('replay'),
	$paused_lsn,
	'feedback resumes after a system identifier mismatch without a reload');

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

# Let the next receiver fail before it updates the shared memory state.  The
# postmaster must launch another one without a reload.
$standby->safe_psql('postgres',
	"SELECT injection_points_attach('walreceiver-start', 'error')")
  if $use_injection_points;
$standby->reload;
if ($use_injection_points)
{
	$standby->wait_for_log(
		qr/error triggered for injection point walreceiver-start/);
	$standby->safe_psql('postgres',
		"SELECT injection_points_detach('walreceiver-start')");
}
wait_for_feedback('other_slot');
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');

$standby->restart;
wait_for_feedback('other_slot');
is( $standby->safe_psql(
		'postgres', 'SELECT pg_last_wal_receive_lsn() IS NULL'),
	't',
	'no WAL receipt after restart');
ok( !$primary->log_contains(
		qr/received replication command: (?:START_REPLICATION|TIMELINE_HISTORY|CREATE_REPLICATION_SLOT)/,
		$log_offset),
	'no streaming, timeline history or temporary slot requests');

# Promote a streaming sibling. While the archive standby is paused, point
# it at the new primary, then follow the timeline switch via the archive.
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');
$standby->poll_query_until('postgres',
	"SELECT pg_get_wal_replay_pause_state() = 'paused'")
  or die 'replay did not pause';
my $branch = PostgreSQL::Test::Cluster->new('branch');
$branch->init_from_backup(
	$primary, 'backup',
	has_restoring => 1,
	has_streaming => 1);
$branch->start;
$primary->wait_for_replay_catchup($branch);
$branch->poll_query_until('postgres',
	"SELECT status = 'streaming' FROM pg_stat_wal_receiver")
  or die 'normal standby did not switch to streaming';
$branch->promote;
$branch->safe_psql(
	'postgres', q{
	SELECT pg_create_physical_replication_slot('other_slot', true);
	INSERT INTO test_data VALUES (4);
});
my $branch_lsn = $branch->lsn('flush');
$branch->safe_psql('postgres', 'SELECT pg_switch_wal()');
my $branch_conninfo = $branch->connstr;
$standby->append_conf('postgresql.conf',
	"primary_conninfo = '$branch_conninfo'");
$standby->reload;
wait_for_feedback('other_slot', $standby, $branch);
ok( $branch->log_contains(
		qr/received replication command: START_FEEDBACK SLOT "other_slot" TIMELINE 1/
	),
	'feedback on the ancestor timeline');
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');
$branch->wait_for_log(
	qr/received replication command: START_FEEDBACK SLOT "other_slot" TIMELINE 2/
);
$branch->poll_query_until(
	'postgres', qq{
	SELECT restart_lsn >= '$branch_lsn' FROM pg_replication_slots
	WHERE slot_name = 'other_slot'}) or die 'no feedback after timeline switch';
is($standby->safe_psql('postgres', 'SELECT count(*) FROM test_data'),
	'4', 'followed the new timeline through the archive');
ok( !$branch->log_contains(
		qr/received replication command: (?:START_REPLICATION|TIMELINE_HISTORY)/
	),
	'no WAL or timeline history requests after failover');
$standby->promote;
$branch->poll_query_until(
	'postgres', q{
	SELECT NOT active FROM pg_replication_slots WHERE slot_name = 'other_slot'}
) or die 'promotion did not release the slot';
ok( !$standby->log_contains(
		qr/terminating walreceiver process due to administrator command/),
	'no administrative FATAL during normal feedback shutdown');
$standby->stop;
$branch->stop;
$primary->stop;
done_testing();
