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
$primary->init(allows_streaming => 'logical', extra => ['--wal-segsize=1']);
$primary->append_conf(
	'postgresql.conf', qq{
max_slot_wal_keep_size = 0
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
	my ($node) = @_;
	my $user = $node->safe_psql('postgres', 'SELECT current_user');
	my $sock = $node->raw_connect();
	binmode $sock;
	my $params = join("\0",
		'user', $user, 'replication', 'true',
		'application_name', 'feedback_client', '', '');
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

# Reuse the same connection after COPY completion and after errors.
start_feedback($sock, $start);
reject_message($sock, 'p' . ("\0" x 8), qr/unexpected message type/);
start_feedback($sock, $start);
reject_message($sock, 'h' . ("\0" x 24), qr/unexpected message type/);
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

# A cascading server may have received WAL that it has not replayed.
$primary->backup('backup');
my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'backup', has_streaming => 1);
$standby->start;
$primary->wait_for_replay_catchup($standby);
$standby->safe_psql('postgres',
	"SELECT pg_create_physical_replication_slot('start_feedback', true)");
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');
$standby->poll_query_until('postgres',
	"SELECT pg_get_wal_replay_pause_state() = 'paused'")
  or die 'standby did not pause replay';
$primary->safe_psql('postgres', 'INSERT INTO test_data VALUES (2)');
$lsn = $primary->lsn('flush');
$primary->wait_for_catchup($standby, 'flush', $lsn);
my $cascade = connect_replication($standby);
start_feedback($cascade, $start);
reject_message($cascade, status_update($lsn), qr/is ahead of/);
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');
$primary->wait_for_replay_catchup($standby);
start_feedback($cascade, $start);
report_replay($cascade, $lsn);

# Promotion changes the upper bound of this already-open session.
$standby->promote;
$standby->safe_psql('postgres', 'INSERT INTO test_data VALUES (3)');
my $new_lsn = $standby->lsn('flush');
reject_message($cascade, status_update($new_lsn), qr/is not on timeline 1/);
start_feedback($cascade, $start);
report_replay($cascade, $lsn);
finish_copy($cascade, 'START_FEEDBACK');
start_feedback($cascade, 'START_FEEDBACK SLOT start_feedback TIMELINE 2');
reject_message($cascade, status_update($lsn), qr/is not on timeline 2/);
send_message($cascade, 'X', '');
$cascade->close();
$standby->stop;

# Leave the client idle. Shutdown must not wait for the checkpoint to be
# confirmed by a standby that cannot receive it over this connection.
start_feedback($sock, $start);
$primary->wait_for_event('walsender', 'WalSenderMain');
$primary->stop('fast');
unlike(
	slurp_file($primary->logfile),
	qr/feedback_client FATAL:/,
	'idle feedback sender exits cleanly at shutdown');
$sock->close();
done_testing();
