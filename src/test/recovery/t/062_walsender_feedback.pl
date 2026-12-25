# Copyright (c) 2026, PostgreSQL Global Development Group

# Exercise START_FEEDBACK directly so we can control the messages sent by
# the standby and check that the sender never transmits WAL.

use strict;
use warnings FATAL => 'all';

use IO::Select;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time);

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(
	allows_streaming => 'logical',
	has_archiving => 1,
	extra => ['--wal-segsize=1']);
$primary->append_conf(
	'postgresql.conf', qq{
max_slot_wal_keep_size = 0
autovacuum = off
wal_keep_size = 0
wal_sender_timeout = 0
synchronous_standby_names = 'feedback_client'
synchronous_commit = local
});
$primary->start;

# Invalidate a slot, then remove the retention limit for the remaining tests.
$primary->safe_psql('postgres',
	"SELECT pg_create_physical_replication_slot('lost', true)");
$primary->advance_wal(3);
$primary->safe_psql('postgres', 'CHECKPOINT');
$primary->append_conf('postgresql.conf', 'max_slot_wal_keep_size = -1');
$primary->reload;

$primary->safe_psql(
	'postgres',
	'CREATE_REPLICATION_SLOT start_feedback PHYSICAL (RESERVE_WAL)',
	replication => 'true');
$primary->safe_psql(
	'postgres', q{
	SELECT pg_create_physical_replication_slot('unreserved');
	SELECT pg_create_logical_replication_slot('logical_slot', 'pgoutput');
	CREATE TABLE test_data (i int);
});

my $start = 'START_FEEDBACK SLOT start_feedback TIMELINE 1';
my $idle_slots = q{
	SELECT slot_name, inactive_since FROM pg_replication_slots
	WHERE slot_name IN ('start_feedback', 'unreserved', 'logical_slot')
	ORDER BY slot_name};
my $before = $primary->safe_psql('postgres', $idle_slots);

sub rejected
{
	my ($cmd, $error, $mode) = @_;
	local $Test::Builder::Level = $Test::Builder::Level + 1;
	my (undef, undef, $stderr) =
	  $primary->psql('postgres', $cmd, replication => $mode // 'true');
	like($stderr, $error, "reject $cmd");
}

rejected('START_FEEDBACK TIMELINE 1', qr/syntax error/);
rejected('START_FEEDBACK SLOT s', qr/syntax error/);
rejected('START_FEEDBACK SLOT s TIMELINE 0', qr/invalid timeline 0/);
rejected('START_FEEDBACK SLOT s TIMELINE 4294967297',
	qr/integer out of range/);
rejected('START_FEEDBACK SLOT s TIMELINE 18446744073709551616',
	qr/integer out of range/);
rejected('TIMELINE_HISTORY 4294967297', qr/integer out of range/);
rejected('START_REPLICATION 0/0 TIMELINE 4294967297',
	qr/integer out of range/);
rejected(
	'START_FEEDBACK SLOT start_feedback TIMELINE 2',
	qr/requested timeline 2 is not in this server's history/);
rejected($start, qr/requires a physical replication connection/, 'database');
rejected('START_FEEDBACK SLOT missing TIMELINE 1', qr/does not exist/);
rejected('START_FEEDBACK SLOT lost TIMELINE 1', qr/has been invalidated/);
rejected('START_FEEDBACK SLOT unreserved TIMELINE 1',
	qr/has not reserved WAL/);
rejected('START_FEEDBACK SLOT logical_slot TIMELINE 1',
	qr/cannot use START_FEEDBACK with a logical replication slot/);
my $owner = $primary->background_psql('postgres');
$owner->query_safe(
	"SELECT pg_create_physical_replication_slot('temp_slot', true, true)");
rejected('START_FEEDBACK SLOT temp_slot TIMELINE 1',
	qr/cannot use START_FEEDBACK with a temporary replication slot/);
$owner->quit;
is($primary->safe_psql('postgres', $idle_slots),
	$before, 'rejected requests preserve slot inactivity timestamps');

# The raw client relies on local authentication without a password.
if (   !$PostgreSQL::Test::Utils::use_unix_sockets
	|| !$primary->raw_connect_works())
{
	note 'skipping COPY tests: raw local connections unavailable';
	$primary->stop;
	done_testing();
	exit;
}

# Bound the entire read, including short reads of the header or payload.
sub read_bytes
{
	my ($sock, $length, $deadline) = @_;
	my $data = '';
	my $select = IO::Select->new($sock);
	while (length($data) < $length)
	{
		my $left = $deadline - time();
		die 'timeout reading replication message'
		  unless $left > 0 && $select->can_read($left);
		my $n = sysread($sock, $data, $length - length($data), length($data));
		die "read failed: $!" unless defined $n;
		die 'unexpected EOF from walsender' unless $n;
	}
	return $data;
}

sub receive_message
{
	my ($sock, $expected, $allow_data) = @_;
	my $deadline = time() + $PostgreSQL::Test::Utils::timeout_default;
	while (1)
	{
		my ($type, $len) = unpack('aN', read_bytes($sock, 5, $deadline));
		my $body = read_bytes($sock, $len - 4, $deadline);
		# ParameterStatus can also arrive after promotion (in_hot_standby).
		next if $type eq 'S';
		next if $allow_data && $type eq 'd';
		return $body if $type eq $expected;
		die "unexpected error response: $body" if $type eq 'E';
		die "expected $expected, got $type";
	}
}

sub send_message
{
	my ($sock, $type, $body) = @_;
	print $sock $type, pack('N', length($body) + 4), $body
	  or die "could not send $type: $!";
}

sub connect_replication
{
	my ($node, $logical) = @_;
	my $user = $node->safe_psql('postgres', 'SELECT current_user');
	my $sock = $node->raw_connect();
	binmode $sock;
	my $params = join("\0",
		'user', $user,
		'database', 'postgres',
		'replication', $logical      ? 'database'       : 'true',
		'application_name', $logical ? 'logical_client' : 'feedback_client',
		'', '');
	send_message($sock, '', pack('nn', 3, 0) . $params);
	receive_message($sock, 'R');    # AuthenticationOk
	receive_message($sock, 'K');    # BackendKeyData
	receive_message($sock, 'Z');    # ReadyForQuery
	return $sock;
}

sub start_feedback
{
	my ($sock, $cmd) = @_;
	send_message($sock, 'Q', "$cmd\0");
	is(receive_message($sock, 'W'),
		"\0\0\0", "$cmd enters bidirectional COPY");
}

sub finish_copy
{
	my ($sock, $cmd) = @_;
	send_message($sock, 'c', '');
	# Only a real WAL stream may have CopyData in flight here.
	receive_message($sock, 'c', $cmd eq 'START_REPLICATION');
	receive_message($sock, 'C');
	is(receive_message($sock, 'C'), "$cmd\0", "$cmd complete");
	receive_message($sock, 'Z');
}

# Pack each LSN as two 32-bit halves. Request an immediate keepalive so we
# know the server has processed this update before inspecting its state.
sub status_update
{
	my ($lsn) = @_;
	my ($hi, $lo) = split m{/}, $lsn;
	return pack('aN8C', 'r', 0, 0, 0, 0, hex($hi), hex($lo), 0, 1, 1);
}

sub report_replay
{
	my ($sock, $lsn) = @_;
	send_message($sock, 'd', status_update($lsn));
	my $reply = receive_message($sock, 'd');
	like($reply, qr/^k\x00{8}.{8}\x00\z/s,
		"keepalive without WAL after $lsn");
}

# The test clusters start in epoch zero.
sub send_horizons
{
	my ($sock, $xmin, $catalog_xmin, $epoch, $catalog_epoch) = @_;
	send_message(
		$sock, 'd',
		pack('aN6',
			'h', 0, 1, $xmin, $epoch // 0,
			$catalog_xmin, $catalog_epoch // 0));
}

sub reject_message
{
	my ($sock, $data, $error) = @_;
	send_message($sock, 'd', $data);
	like(receive_message($sock, 'E'), $error, "reject feedback: $error");
	receive_message($sock, 'Z');
}

my $sock = connect_replication($primary);

# Start with a physical stream on the same connection. Its sent position
# must not appear in the feedback session's keepalives or statistics.
my $lsn = $primary->lsn('flush');
send_message($sock, 'Q', "START_REPLICATION $lsn\0");
receive_message($sock, 'W');
finish_copy($sock, 'START_REPLICATION');

my $slot_state = q{
	SELECT restart_lsn, xmin, catalog_xmin FROM pg_replication_slots
	WHERE slot_name = 'start_feedback'};
my $initial = $primary->safe_psql('postgres', $slot_state);
start_feedback($sock, $start);
rejected($start, qr/is active for PID/);

# A real synchronous standby with this name could release this writer.
my $writer = $primary->background_psql('postgres');
$writer->query_safe('SET synchronous_commit = remote_apply');
$writer->query_until(qr/starting/,
	"\\echo starting\nINSERT INTO test_data VALUES (1);\n");
$primary->wait_for_event('client backend', 'SyncRep');
$lsn = $primary->lsn('flush');
report_replay($sock, $lsn);
is( $primary->safe_psql(
		'postgres', qq{
	SELECT state, sync_state, sync_priority, replay_lsn = '$lsn',
		sent_lsn IS NULL, write_lsn IS NULL, flush_lsn IS NULL,
		write_lag IS NULL, flush_lag IS NULL, replay_lag IS NULL,
		reply_time IS NOT NULL
	FROM pg_stat_replication WHERE application_name = 'feedback_client'}),
	'feedback|async|0|t|t|t|t|t|t|t|t',
	'only replay and reply time are reported');
is($primary->safe_psql('postgres', $slot_state),
	$initial, 'status update leaves slot progress and horizons unchanged');
send_horizons($sock, 0, 0);
report_replay($sock, $lsn);
is($primary->safe_psql('postgres', $slot_state),
	"$lsn||", 'advance the physical slot without hot standby feedback');
is( $primary->safe_psql(
		'postgres', q{
	SELECT count(*) FROM pg_stat_activity
	WHERE backend_type = 'client backend' AND wait_event = 'SyncRep'}),
	'1',
	'feedback does not release the synchronous commit');
$primary->append_conf('postgresql.conf', "synchronous_standby_names = ''");
$primary->reload;
$writer->quit;
finish_copy($sock, 'START_FEEDBACK');
is( $primary->safe_psql(
		'postgres', q{
	SELECT active FROM pg_replication_slots WHERE slot_name = 'start_feedback'}),
	'f',
	'CopyDone releases the slot');

# A slot previously used for streaming may already be ahead of replay.
my ($older_lsn) = split /\|/, $initial;
my $xmin = $primary->safe_psql('postgres', 'SELECT pg_current_xact_id()');
my $catalog_xmin = $xmin - 1;
start_feedback($sock, $start);
send_horizons($sock, $xmin, $catalog_xmin);
report_replay($sock, $older_lsn);
my $protected = "$lsn|$xmin|$catalog_xmin";
is($primary->safe_psql('postgres', $slot_state),
	$protected, 'install both horizons without moving restart_lsn backwards');
is( $primary->safe_psql(
		'postgres', q{
	SELECT replay_lsn FROM pg_stat_replication WHERE state = 'feedback'}),
	$older_lsn,
	'show the actual replay position even when the slot is ahead');

# Neither an incomplete pair nor a rejected message may release protection.
send_horizons($sock, 0, 0);
finish_copy($sock, 'START_FEEDBACK');
start_feedback($sock, $start);
$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (10)');
my $later_lsn = $primary->lsn('flush');
report_replay($sock, $later_lsn);
is($primary->safe_psql('postgres', $slot_state),
	$protected,
	'incomplete feedback does not carry over to the next session');
send_horizons($sock, 0, 0);
reject_message($sock, status_update('FFFFFFFF/FFFFFFFF'), qr/is ahead of/);

for my $bad (
	[ $xmin, $catalog_xmin, 1, 0 ],
	[ $xmin, $catalog_xmin, 0, 1 ],
	[ 0, $catalog_xmin ],
	[ 2, 0 ],
	[ $xmin, 1 ],
	[ $xmin + 100000, 0 ],
	[ 0xFFFFFFFF, 0, 0xFFFFFFFF, 0 ])
{
	start_feedback($sock, $start);
	send_horizons($sock, @$bad);
	reject_message(
		$sock,
		status_update($later_lsn),
		qr/invalid hot standby feedback horizons/);
}
is($primary->safe_psql('postgres', $slot_state),
	$protected, 'rejected pairs leave the slot and both horizons unchanged');

# Check the first report before another session can save the slot again.
send_message($sock, 'X', '');
$sock->close();
$primary->stop('immediate');
$primary->start;
is($primary->safe_psql('postgres', $slot_state),
	$protected,
	'the initial horizons are durable before the next checkpoint');
$sock = connect_replication($primary);

# A standby can need older rows than before, for example if it restarts from
# an earlier position or a cascading standby connects to it.  Protect whatever
# VACUUM has not removed yet.
start_feedback($sock, $start);
send_horizons($sock, $xmin, $catalog_xmin);
report_replay($sock, $older_lsn);
my ($older_xmin, $older_catalog_xmin) = ($xmin - 1, $catalog_xmin - 1);
send_horizons($sock, $older_xmin, $older_catalog_xmin);
report_replay($sock, $older_lsn);
$protected = "$lsn|$older_xmin|$older_catalog_xmin";
is($primary->safe_psql('postgres', $slot_state),
	$protected, 'both horizons move back as requested');

# The older horizon must survive a crash even without a checkpoint.
send_message($sock, 'X', '');
$sock->close();
$primary->stop('immediate');
$primary->start;
is($primary->safe_psql('postgres', $slot_state),
	$protected, 'the older horizon is durable before the next checkpoint');
$sock = connect_replication($primary);
start_feedback($sock, $start);
send_horizons($sock, $xmin, 0);
report_replay($sock, $lsn);
is($primary->safe_psql('postgres', $slot_state),
	"$lsn|$xmin|", 'release only the catalog horizon while replay is paused');
send_horizons($sock, 0, 0);
report_replay($sock, $lsn);
is($primary->safe_psql('postgres', $slot_state),
	"$lsn||", 'disabling feedback releases the remaining horizon');

# A logical sender can use a new position as soon as it is set, so both
# horizons must be in place first.  Stop the sender between the two steps.
SKIP:
{
	skip 'Injection points not supported by this build', 3
	  if $ENV{enable_injection_points} ne 'yes';
	skip 'Extension injection_points not installed', 3
	  unless $primary->check_extension('injection_points');

	my $point = 'confirm-feedback-before-advance';
	$primary->safe_psql(
		'postgres', qq{
		CREATE EXTENSION injection_points;
		SELECT injection_points_attach('$point', 'wait');
	});
	$later_lsn = $primary->lsn('flush');
	send_horizons($sock, $xmin, $catalog_xmin);
	send_message($sock, 'd', status_update($later_lsn));
	$primary->wait_for_event('walsender', $point);
	is($primary->safe_psql('postgres', $slot_state),
		"$lsn|$xmin|$catalog_xmin",
		'both horizons are in place before the position moves');
	$primary->safe_psql(
		'postgres', qq{
		SELECT injection_points_detach('$point');
		SELECT injection_points_wakeup('$point');
	});
	receive_message($sock, 'd');
	is( $primary->safe_psql('postgres', $slot_state),
		"$later_lsn|$xmin|$catalog_xmin",
		'the position moves last');
	send_horizons($sock, 0, 0);
	report_replay($sock, $later_lsn);
}

# Reuse the same connection after COPY completion and after errors.
reject_message($sock, 'p' . ("\0" x 8), qr/unexpected message type/);
start_feedback($sock, $start);
send_horizons($sock, 0, 0);
reject_message($sock, 'h' . ("\0" x 24),
	qr/expected a standby status update/);
start_feedback($sock, $start);
reject_message($sock, status_update($lsn) . 'x', qr/invalid message format/);
start_feedback($sock, $start);
my $wrong = status_update($lsn);
substr($wrong, 16, 1) = "\x01";
reject_message($sock, $wrong, qr/write and flush positions must be zero/);
start_feedback($sock, $start);
reject_message($sock, status_update('0/0'), qr/is not on timeline 1/);
start_feedback($sock, $start);
reject_message($sock, status_update('FFFFFFFF/FFFFFFFF'), qr/is ahead of/);

# A standby reading the archive can overtake a cascading server.  The slot
# must still advance, but only as far as the cascading server has replayed.
$primary->backup('backup');
my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'backup', has_streaming => 1);
# Keep the promotion below out of the primary's archive.
$standby->append_conf('postgresql.conf', 'archive_mode = off');
$standby->start;
$primary->wait_for_replay_catchup($standby);
$standby->safe_psql('postgres',
	"SELECT pg_create_physical_replication_slot('start_feedback', true)");
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');
$standby->poll_query_until('postgres',
	"SELECT pg_get_wal_replay_pause_state() = 'paused'")
  or die 'standby did not pause replay';
my $paused_lsn = $standby->lsn('replay');
my $next_xid = $primary->safe_psql('postgres', 'SELECT pg_current_xact_id()');
$lsn = $primary->lsn('flush');
$primary->wait_for_catchup($standby, 'flush', $lsn);
my $cascade = connect_replication($standby);
my $before_cascade = $standby->safe_psql('postgres', $slot_state);

# An incorrect epoch must not turn an older horizon into the server's next
# XID.  Even in the same epoch, a distance of half the XID space is ambiguous.
for my $bad (
	[ $next_xid - 1, 0, 1, 0 ],
	[ $next_xid + 1, $next_xid - 1, 0, 1 ],
	[ 0xFFFFFFFF, 0, 0xFFFFFFFF, 0 ],
	[ $next_xid + 0x80000000, 0 ])
{
	start_feedback($cascade, $start);
	send_horizons($cascade, @$bad);
	reject_message($cascade, status_update($lsn),
		qr/invalid hot standby feedback horizons/);
}
is($standby->safe_psql('postgres', $slot_state),
	$before_cascade, 'invalid horizons leave the cascading slot unchanged');

start_feedback($cascade, $start);
send_horizons($cascade, $next_xid + 1, $next_xid - 1);
report_replay($cascade, $lsn);
is( $standby->safe_psql('postgres', $slot_state),
	join('|', $paused_lsn, $next_xid, $next_xid - 1),
	'a cascading server limits replay and xmin but keeps an older catalog_xmin'
);
is( $standby->safe_psql(
		'postgres',
		"SELECT replay_lsn FROM pg_stat_replication WHERE state = 'feedback'"
	),
	$lsn,
	'monitoring shows the downstream replay position');
send_horizons($cascade, $next_xid + 0x7FFFFFFF, $next_xid + 1);
report_replay($cascade, $lsn);
is( $standby->safe_psql('postgres', $slot_state),
	"$paused_lsn|$next_xid|$next_xid",
	'a cascading server limits both future horizons to its next XID');
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');
$primary->wait_for_replay_catchup($standby);
send_horizons($cascade, 0, 0);
report_replay($cascade, $lsn);
is($standby->safe_psql('postgres', $slot_state),
	"$lsn||", 'the slot advances once the cascading server has caught up');

# Promotion changes the upper bound even for a report already in progress.
send_horizons($cascade, $next_xid, 0);
$standby->promote;
$standby->safe_psql('postgres', 'INSERT INTO test_data VALUES (3)');
my $new_lsn = $standby->lsn('flush');
reject_message($cascade, status_update($new_lsn), qr/is not on timeline 1/);
start_feedback($cascade, $start);
send_horizons($cascade, $next_xid + 100000, 0);
reject_message($cascade, status_update($lsn),
	qr/invalid hot standby feedback horizons/);
is($standby->safe_psql('postgres', $slot_state),
	"$lsn||", 'promotion rejects reports past the fork and future horizons');
start_feedback($cascade, $start);
report_replay($cascade, $lsn);
finish_copy($cascade, 'START_FEEDBACK');
start_feedback($cascade, 'START_FEEDBACK SLOT start_feedback TIMELINE 2');
reject_message($cascade, status_update($lsn), qr/is not on timeline 2/);
send_message($cascade, 'X', '');
$cascade->close();
$standby->stop;

# Feed an archive standby's actual replay positions through the raw client.
# Keep the regular walreceiver out of the test: primary_conninfo is needed
# only while replay is paused for the manual slot synchronization.
sub archive_and_replay
{
	my ($node) = @_;
	my $target = $primary->lsn('insert');
	$primary->safe_psql('postgres', 'SELECT pg_switch_wal()');
	$node->poll_query_until('postgres',
		"SELECT pg_last_wal_replay_lsn() >= '$target'")
	  or die "archive replay did not reach $target";
	return $node->lsn('replay');
}

# No unrelated logical slot should protect the catalog rows below.
$primary->safe_psql('postgres',
	"SELECT pg_drop_replication_slot('logical_slot')");
$primary->backup('archive_backup');
my $archive = PostgreSQL::Test::Cluster->new('archive');
$archive->init_from_backup($primary, 'archive_backup', has_restoring => 1);
$archive->append_conf(
	'postgresql.conf', q{
wal_retrieve_retry_interval = '100ms'
max_standby_archive_delay = 0
primary_slot_name = 'start_feedback'
hot_standby_feedback = on
});
$archive->start;
start_feedback($sock, $start);
my $before_sync = $primary->safe_psql('postgres', $slot_state);
$primary->append_conf('postgresql.conf',
	"synchronized_standby_slots = 'start_feedback'");
$primary->reload;
$primary->poll_query_until('postgres',
	"SELECT current_setting('synchronized_standby_slots') = 'start_feedback'")
  or die 'synchronized_standby_slots not reloaded';
$primary->safe_psql(
	'postgres', q{
	SELECT pg_create_logical_replication_slot('failover_slot', 'test_decoding', false, false, true);
	SELECT pg_log_standby_snapshot();
});
$lsn = archive_and_replay($archive);
report_replay($sock, $lsn);
send_horizons($sock, 0, 0);
reject_message($sock, status_update($lsn),
	qr/cannot disable hot standby feedback/);
is( $primary->safe_psql('postgres', $slot_state),
	$before_sync,
	'no unprotected advancement after adding the slot to synchronized_standby_slots'
);
start_feedback($sock, $start);

# Sample xmin before the standby has a logical slot.  Synchronize the slot
# between the two messages, when no catalog_xmin has been reported yet.
$archive->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');
$archive->poll_query_until('postgres',
	"SELECT pg_get_wal_replay_pause_state() = 'paused'")
  or die 'archive standby did not pause';
my $conninfo = $primary->connstr . ' dbname=postgres';
$archive->append_conf('postgresql.conf', "primary_conninfo = '$conninfo'");
$archive->reload;
$archive->poll_query_until('postgres',
	"SELECT current_setting('primary_conninfo') <> ''")
  or die 'primary_conninfo not set';
my $get_xmin = 'SELECT pg_snapshot_xmin(pg_current_snapshot())';
my $reader = $archive->background_psql('postgres');
$reader->query_safe('BEGIN ISOLATION LEVEL REPEATABLE READ');
$xmin = $reader->query_safe($get_xmin);
send_horizons($sock, $xmin, 0);
$archive->safe_psql(
	'postgres',
	'SELECT pg_sync_replication_slots()',
	timeout => $PostgreSQL::Test::Utils::timeout_default);
my $synced_slot = q{
	SELECT catalog_xmin FROM pg_replication_slots
	WHERE slot_name = 'failover_slot' AND synced AND NOT temporary
	AND invalidation_reason IS NULL};
$catalog_xmin = $archive->safe_psql('postgres', $synced_slot);
cmp_ok($catalog_xmin, '>=', $xmin,
	'the sampled xmin covers the new synchronized slot');
report_replay($sock, $lsn);
is($primary->safe_psql('postgres', $slot_state),
	"$lsn|$xmin|", 'initial feedback protects the new slot with xmin');
$archive->append_conf('postgresql.conf', "primary_conninfo = ''");
$archive->reload;
$archive->poll_query_until('postgres',
	"SELECT current_setting('primary_conninfo') = ''")
  or die 'primary_conninfo not cleared';
$archive->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');

# Generate both a catalog deletion and a data deletion. The reader's
# snapshot must survive the first VACUUM even with no standby delay.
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
	DELETE FROM test_data WHERE i = 10;
	VACUUM test_data;
	SELECT pg_log_standby_snapshot();
	INSERT INTO test_data VALUES (77);
	SELECT pg_log_standby_snapshot();
	INSERT INTO test_data VALUES (78);
});
$lsn = archive_and_replay($archive);
is($reader->query_safe('SELECT count(*) FROM test_data WHERE i = 10'),
	'1', 'xmin protects a standby snapshot from VACUUM');
$reader->query_safe('COMMIT');
$reader->quit;

# Now the data horizon can advance beyond the DROP, but the synchronized
# slot still needs catalog rows that the primary's logical slot will release.
$xmin = $archive->safe_psql('postgres', $get_xmin);
cmp_ok($xmin, '>', $drop_xid,
	'data xmin no longer protects the dropped relation');
my $decoder = $primary->background_psql('postgres');
$decoder->query_until(
	qr/decoding/, qq{
	\\echo decoding
	SELECT count(*) FROM pg_logical_slot_get_changes('failover_slot', '$lsn', NULL);
	\\echo decoded
});
$primary->wait_for_event('client backend', 'WaitForStandbyConfirmation');
report_replay($sock, $lsn);
is( $primary->safe_psql(
		'postgres', q{
	SELECT count(*) FROM pg_stat_activity
	WHERE wait_event = 'WaitForStandbyConfirmation'}),
	'1',
	'one horizon sample cannot confirm a second replay position');
send_horizons($sock, $xmin, $catalog_xmin);
report_replay($sock, $lsn);
$decoder->query_until(qr/decoded/, '');
$decoder->quit;
is($primary->safe_psql('postgres', $slot_state),
	"$lsn|$xmin|$catalog_xmin",
	'physical slot retains the standby catalog horizon after decoding');
cmp_ok(
	$primary->safe_psql(
		'postgres', q{
	SELECT catalog_xmin FROM pg_replication_slots WHERE slot_name = 'failover_slot'}
	),
	'>',
	$drop_xid,
	'primary logical slot no longer protects the dropped relation');
$primary->safe_psql('postgres', 'VACUUM pg_class');
$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (80)');
archive_and_replay($archive);
is($archive->safe_psql('postgres', $synced_slot),
	$catalog_xmin,
	'synchronized failover slot survives replay of catalog VACUUM');

# Control: remove the synchronization requirement and release the horizons.
# The same VACUUM can now remove the catalog row the standby still needs.
$primary->append_conf('postgresql.conf', "synchronized_standby_slots = ''");
$primary->reload;
$primary->poll_query_until('postgres',
	"SELECT current_setting('synchronized_standby_slots') = ''")
  or die 'synchronized_standby_slots not cleared';
report_replay($sock, $lsn);
send_horizons($sock, 0, 0);
report_replay($sock, $lsn);
is($primary->safe_psql('postgres', $slot_state),
	"$lsn||",
	'release both horizons after removing the synchronization requirement');
$primary->safe_psql('postgres', 'VACUUM pg_class');
$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (81)');
archive_and_replay($archive);
is( $archive->safe_psql(
		'postgres', q{
	SELECT invalidation_reason FROM pg_replication_slots
	WHERE slot_name = 'failover_slot'}),
	'rows_removed',
	'without feedback the same VACUUM invalidates the synchronized slot');
$archive->stop;
finish_copy($sock, 'START_FEEDBACK');

# Start a logical sender waiting for WAL that the feedback connection
# cannot deliver.  Keep the sender's timeout from masking a missed wakeup.
$primary->append_conf('postgresql.conf',
	"synchronized_standby_slots = 'start_feedback'\nwal_sender_timeout = '1h'"
);
$primary->reload;
$primary->poll_query_until('postgres',
	"SELECT current_setting('synchronized_standby_slots') = 'start_feedback'")
  or die 'synchronized_standby_slots not restored';
start_feedback($sock, $start);
$primary->wait_for_event('walsender', 'WalSenderMain');
my $logical = connect_replication($primary, 1);
send_message($logical, 'Q',
	"START_REPLICATION SLOT failover_slot LOGICAL 0/0\0");
receive_message($logical, 'W');
$primary->wait_for_event('walsender', 'WaitForStandbyConfirmation');

# The logical sender must notice that the slot became inactive even if
# the physical connection stays open.  During shutdown the same check
# raises an error instead of a warning.
for my $end ('CopyDone', 'error')
{
	my $offset = -s $primary->logfile;
	if ($end eq 'CopyDone')
	{
		finish_copy($sock, 'START_FEEDBACK');
	}
	else
	{
		reject_message($sock, status_update('0/0'), qr/is not on timeline 1/);
	}
	$primary->wait_for_log(
		qr/replication slot "start_feedback" .* does not have active_pid/,
		$offset);
	$primary->wait_for_event('walsender', 'WaitForStandbyConfirmation');
	start_feedback($sock, $start);
}

# Shutdown must not wait for the standby to confirm any more WAL.
$primary->stop('fast');
$logical->close();
unlike(
	slurp_file($primary->logfile),
	qr/feedback_client FATAL:/,
	'idle feedback sender exits cleanly at shutdown');
$sock->close();
done_testing();
