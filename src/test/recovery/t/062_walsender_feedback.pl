# Copyright (c) 2026, PostgreSQL Global Development Group

# A feedback-only walsender can advance a physical slot to a valid replay
# position, but must not send WAL or release a synchronous commit.
# Act as the standby so we can choose which messages the walsender receives.

use strict;
use warnings FATAL => 'all';

use IO::Select;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time);

# The wire client below relies on local authentication without a password.
plan skip_all =>
  'raw replication connection requires local socket authentication'
  unless $PostgreSQL::Test::Utils::use_unix_sockets;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(allows_streaming => 'logical');

# Use the same name for synchronous_standby_names and the feedback client:
# a streaming standby with that name could release the writer.  Disable
# timed keepalives (0) so we only see the one requested by the client.  Use
# local commits for setup; only the writer below should wait for a standby.
# Logical decoding on the failover slot must wait for feedback_slot.
my $standby_name = 'feedback_standby';
$primary->append_conf(
	'postgresql.conf', qq(
synchronous_standby_names = '$standby_name'
synchronous_commit = local
synchronized_standby_slots = 'feedback_slot'
wal_sender_timeout = 0
));
$primary->start;
plan skip_all => 'this test requires working raw_connect()'
  unless $primary->raw_connect_works();

my $create_feedback_slot = q[
	SELECT lsn FROM pg_create_physical_replication_slot('feedback_slot', immediately_reserve => true)];
my $initial_lsn = $primary->safe_psql('postgres', $create_feedback_slot);
$primary->safe_psql(
	'postgres', q[
	CREATE TABLE feedback_test (i integer);
	SELECT pg_create_physical_replication_slot('unreserved');
	SELECT pg_create_logical_replication_slot('decode_slot', 'test_decoding', failover => true);
]);

# Feedback requires both a slot and a timeline.  This primary is on timeline
# 1 and has never been promoted, so timeline 2 is not in its history.
my $idle_time_query = q{SELECT inactive_since FROM pg_replication_slots
  WHERE slot_name = 'feedback_slot'};
my $inactive_since = $primary->safe_psql('postgres', $idle_time_query);
for my $case (
	[ 'START_FEEDBACK', qr/syntax error/ ],
	[ 'START_FEEDBACK SLOT feedback_slot', qr/syntax error/ ],
	[
		'START_FEEDBACK SLOT feedback_slot TIMELINE 4294967297',
		qr/out of range/
	],
	[
		'START_REPLICATION PHYSICAL 0/0 TIMELINE 4294967297',
		qr/out of range/
	],
	[
		'START_FEEDBACK SLOT unreserved TIMELINE 1',
		qr/has never previously reserved WAL/
	],
	[
		'START_FEEDBACK SLOT decode_slot TIMELINE 1',
		qr/cannot use a logical replication slot/
	],
	[
		'START_FEEDBACK SLOT feedback_slot TIMELINE 2',
		qr/timeline 2 is not in this server's history/
	])
{
	my ($command, $expected) = @$case;
	my (undef, undef, $stderr) =
	  $primary->psql('postgres', $command, replication => 'true');
	like($stderr, $expected, "rejected $command");
}
is($primary->safe_psql('postgres', $idle_time_query),
	$inactive_since, 'rejecting a timeline did not reset the idle clock');

# Pause replay so the standby can receive both inserts without applying them.
$primary->backup('base');
my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'base', has_streaming => 1);
$standby->start;
my $standby_initial_lsn =
  $standby->safe_psql('postgres', $create_feedback_slot);
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');

my $socket;
my $start_feedback = "START_FEEDBACK SLOT feedback_slot TIMELINE 1\0";
connect_feedback($primary);
is($primary->slot('feedback_slot')->{active},
	't', 'feedback acquired the physical slot');

# Row 0 commits locally; row 1 waits for synchronous replication.
$primary->safe_psql('postgres', 'INSERT INTO feedback_test VALUES (0)');
my $row0_lsn = $primary->lsn('flush');

my $writer = $primary->background_psql('postgres');
$writer->query_safe('SET synchronous_commit = on');
my $writer_pid = $writer->query_safe('SELECT pg_backend_pid()');
my $writer_wait =
  "SELECT wait_event FROM pg_stat_activity WHERE pid = $writer_pid";
$writer->query_until(qr/starting write/,
	"\\echo starting write\nINSERT INTO feedback_test VALUES (1);\n");
$primary->poll_query_until('postgres', $writer_wait, 'SyncRep')
  or die 'commit did not start waiting for a synchronous standby';

# A zero timestamp would show up as NULL in pg_stat_replication.reply_time.
my $report_time = pack('NN', 0, 1);
my $row1_lsn = $primary->lsn('flush');
my $catalog_xmin;
my $xmin;

is(restart_lsn_after_report($primary, $row0_lsn),
	$initial_lsn, 'ignored replay for a synchronized slot without a horizon');
$catalog_xmin = $primary->slot('decode_slot')->{catalog_xmin};
$xmin = $catalog_xmin - 1;

is(restart_lsn_after_report($primary, 'FFFFFFFF/FFFFFFFF'),
	$initial_lsn, 'ignored replay ahead of the primary');
is(restart_lsn_after_report($primary, $row1_lsn, $row0_lsn, $row1_lsn),
	$initial_lsn, 'ignored replay ahead of standby flush');
is(restart_lsn_after_report($primary, $row1_lsn, $row1_lsn, $row0_lsn),
	$row0_lsn, 'advanced only to replay');
is(restart_lsn_after_report($primary, $initial_lsn),
	$row0_lsn, 'stale report did not rewind the slot');

# Move the older request from xmin to catalog_xmin. The physical slot
# won't move its catalog_xmin backwards, so it must keep its old xmin.
$xmin = $catalog_xmin;
$catalog_xmin--;
is(restart_lsn_after_report($primary, $row1_lsn),
	$row0_lsn,
	'ignored replay when the slot could not protect the requested horizon');
is($primary->slot('feedback_slot')->{xmin},
	$catalog_xmin, 'rejecting the horizon pair kept the old xmin');
$catalog_xmin++;

my $wal_end = report_progress($row1_lsn);
is( $primary->safe_psql(
		'postgres', "SELECT '$wal_end'::pg_lsn >= '$row1_lsn'::pg_lsn"),
	't',
	'keepalive covers the waiting commit');
is($primary->slot('feedback_slot')->{restart_lsn},
	$row1_lsn, 'advanced to the replayed commit');

# Decode only through the reported LSN; newer WAL has not been confirmed.
like(
	$primary->safe_psql(
		'postgres',
		"SELECT data FROM pg_logical_slot_peek_changes('decode_slot', '$row1_lsn', NULL)",
		timeout => $PostgreSQL::Test::Utils::timeout_default),
	qr/^table public\.feedback_test: INSERT: i\[integer\]:0$/m,
	'logical decoding returned row 0 after feedback advanced the slot');
is($primary->safe_psql('postgres', $writer_wait),
	'SyncRep', 'feedback did not release the synchronous commit');

# The primary records the reply time.  Even though this standby is named in
# synchronous_standby_names, its sender is asynchronous and has sent no WAL.
is( $primary->safe_psql(
		'postgres', qq[
	SELECT state = 'feedback' AND sync_state = 'async'
	       AND sent_lsn IS NULL AND write_lsn IS NULL AND flush_lsn IS NULL
	       AND replay_lsn IS NULL AND reply_time IS NOT NULL
	FROM pg_stat_replication WHERE application_name = '$standby_name']),
	't',
	'primary shows an asynchronous feedback sender that has sent no WAL');

# Release the writer by clearing the list of synchronous standbys.
$primary->adjust_conf('postgresql.conf', 'synchronous_standby_names', "''");
$primary->reload;
$writer->quit;

# CopyDone ('c') has no body.  Before sending another query, expect CopyDone,
# CommandComplete ('C') and ReadyForQuery ('Z'), in that order.
send_message('c', '');
expect_message('c', 'server replied with CopyDone');
expect_message('C', 'server sent CommandComplete for START_FEEDBACK');
expect_message('Z', 'server sent ReadyForQuery');
is($primary->slot('feedback_slot')->{active},
	'f', 'CopyDone released the physical slot');
send_message('Q', $start_feedback);
expect_message('W', 'same connection accepted a second START_FEEDBACK');
is($primary->slot('feedback_slot')->{active},
	't', 'second START_FEEDBACK reacquired the same slot');

# 'p' (PqReplMsg_PrimaryStatusRequest) asks the primary to send its status.
# It is valid during streaming but not during feedback.  Keep the socket open
# so only the server can end the session.
my $log_offset = -s $primary->logfile;
send_message('d', 'p' . $report_time);    # 'd' is CopyData.
$primary->wait_for_log(qr/unexpected message type "p"/, $log_offset);
ok( $primary->poll_query_until(
		'postgres', qq[
	SELECT NOT EXISTS (SELECT * FROM pg_stat_activity
	                   WHERE application_name = '$standby_name')]),
	'walsender closed the connection after a disallowed message');

$socket->close;

# Report the same LSN before and after the standby replays the inserts.
connect_feedback($standby);
$primary->wait_for_catchup($standby, 'flush', $row0_lsn);
is(restart_lsn_after_report($standby, $row0_lsn),
	$standby_initial_lsn,
	'cascading sender ignored WAL it received but has not replayed');

$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');
$primary->wait_for_catchup($standby, 'replay', $row1_lsn);
is(restart_lsn_after_report($standby, $row0_lsn),
	$row0_lsn, 'cascading sender accepted the same report after replay');
$standby->promote;

# This session still reports on timeline 1. The last record replayed
# before promotion ends at the fork.
my $fork = $standby->lsn('replay');
is(restart_lsn_after_report($standby, $standby->lsn('flush')),
	$row0_lsn, 'ignored replay past the fork');
is(restart_lsn_after_report($standby, $fork),
	$fork, 'accepted replay exactly to the fork');
$standby->stop;
$socket->close;
$primary->stop;
done_testing();

sub connect_feedback
{
	my ($node) = @_;
	my $user = $node->safe_psql('postgres', 'SELECT current_user');
	$socket = $node->raw_connect();
	binmode $socket;
	my $version = pack('nn', 3, 0);
	my $parameters = join("\0",
		'user', $user, 'replication', 'true',
		'application_name', $standby_name, '', '');
	send_message('', $version . $parameters);
	# Allow one timeout for the whole startup exchange, including partial reads.
	my $deadline = time() + $PostgreSQL::Test::Utils::timeout_default;
	while (1)
	{
		my ($type) = receive_message($deadline);
		last if $type eq 'Z';    # ReadyForQuery ends the startup exchange.
	}
	send_message('Q', $start_feedback);
	expect_message('W',
		'START_FEEDBACK entered bidirectional COPY on ' . $node->name);
}

# Send one standby status update, then read the requested keepalive.  Once
# it arrives we know that the walsender has processed this particular report.
# A single LSN means that write, flush, and replay are all at that position.
sub report_progress
{
	my ($write, $flush, $replay) = @_;
	$flush  //= $write;
	$replay //= $flush;
	# Pack each half of the LSN separately to support 32-bit Perl.
	my $positions = '';
	foreach my $lsn ($write, $flush, $replay)
	{
		my ($high, $low) = split(m{/}, $lsn);
		$positions .= pack('NN', hex($high), hex($low));
	}
	# This fresh cluster is in epoch zero. Report the logical slot's horizon
	# before asking the sender to release decoding through this position.
	send_message('d',
		'h' . $report_time . pack('NNNN', $xmin, 0, $catalog_xmin, 0))
	  if defined $catalog_xmin;
	send_message('d', 'r' . $positions . $report_time . pack('C', 1));

	my ($type, $body) = receive_message();
	die "expected CopyData after reporting replay $replay, got '$type'"
	  unless $type eq 'd';
	die "expected a keepalive after reporting replay $replay"
	  unless length($body) == 18 && substr($body, 0, 1) eq 'k';
	my ($wal_end_high, $wal_end_low) = unpack('xNN', $body);
	return sprintf('%X/%X', $wal_end_high, $wal_end_low);
}

sub restart_lsn_after_report
{
	my ($node, @positions) = @_;
	report_progress(@positions);
	return $node->slot('feedback_slot')->{restart_lsn};
}

sub send_message
{
	my ($type, $body) = @_;
	print {$socket} $type, pack('N', 4 + length($body)), $body or die $!;
}

sub receive_message
{
	my ($deadline) = @_;
	$deadline //= time() + $PostgreSQL::Test::Utils::timeout_default;
	# The five-byte header is one type byte followed by the four-byte length.
	my ($type, $length) = unpack('aN', read_bytes(5, $deadline));
	my $body = read_bytes($length - 4, $deadline);
	die "walsender returned an error: $body" if $type eq 'E';
	return ($type, $body);
}

sub expect_message
{
	local $Test::Builder::Level = $Test::Builder::Level + 1;
	my ($expected, $description) = @_;
	my ($type) = receive_message();
	is($type, $expected, $description) or die 'unexpected walsender response';
}

# A socket read may return only part of the requested header or body.
sub read_bytes
{
	my ($length, $deadline) = @_;
	my $bytes = '';
	while (length($bytes) < $length)
	{
		my $remaining = $deadline - time();
		die "timed out reading from walsender\n" if $remaining <= 0;
		next unless IO::Select->new($socket)->can_read($remaining);
		# Don't buffer input in Perl: can_read() checks the socket itself.
		sysread($socket, $bytes, $length - length($bytes), length($bytes))
		  or die 'unexpected EOF on replication connection';
	}
	return $bytes;
}
