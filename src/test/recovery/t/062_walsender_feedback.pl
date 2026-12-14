# Copyright (c) 2026, PostgreSQL Global Development Group

# REPORT_REPLAY owns the slot for one command, even when the physical
# connection is reused.  No report may acknowledge a synchronous commit.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(allows_streaming => 'logical');
$primary->append_conf(
	'postgresql.conf', qq(
synchronous_standby_names = 'reporter'
synchronous_commit = local
synchronized_standby_slots = 'feedback_slot'
autovacuum = off
));
$primary->start;
my $create_slot =
  q{SELECT lsn FROM pg_create_physical_replication_slot('feedback_slot', true)};
my $floor = $primary->safe_psql('postgres', $create_slot);
$primary->safe_psql(
	'postgres', q{
	CREATE TABLE t(i integer);
	SELECT pg_create_physical_replication_slot('unreserved');
	SELECT pg_create_logical_replication_slot('decode_slot', 'test_decoding', failover => true);
});

my $report = 'REPORT_REPLAY SLOT feedback_slot TIMELINE 1';
my $idle_time_query =
  q{SELECT inactive_since FROM pg_replication_slots WHERE slot_name='feedback_slot'};
my $idle_time = $primary->safe_psql('postgres', $idle_time_query);
for my $case (
	[ 'REPORT_REPLAY SLOT feedback_slot TIMELINE 1', qr/syntax error/ ],
	[
		"REPORT_REPLAY SLOT feedback_slot TIMELINE 4294967297 $floor",
		qr/out of range/
	],
	[
		"REPORT_REPLAY SLOT feedback_slot TIMELINE 2 $floor",
		qr/not in this server's history/
	],
	[
		"REPORT_REPLAY SLOT unreserved TIMELINE 1 $floor",
		qr/never previously reserved WAL/
	],
	[
		"REPORT_REPLAY SLOT decode_slot TIMELINE 1 $floor",
		qr/cannot use a logical replication slot/
	])
{
	my ($cmd, $expected) = @$case;
	my (undef, undef, $stderr) =
	  $primary->psql('postgres', $cmd, replication => 'true');
	like($stderr, $expected, "rejected $cmd");
}
is($primary->safe_psql('postgres', $idle_time_query),
	$idle_time, 'rejecting the timeline did not reset the idle clock');
my (undef, undef, $db_error) =
  $primary->psql('postgres', "$report $floor", replication => 'database');
like(
	$db_error,
	qr/requires a physical replication connection/,
	'database-bound connection rejected');

$primary->backup('base');
my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, 'base', has_streaming => 1);
$standby->append_conf('postgresql.conf', "synchronized_standby_slots = ''");
$standby->start;
$standby->safe_psql('postgres', $create_slot);
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_pause()');
$standby->wait_for_event('startup', 'RecoveryPause');

my $client = $primary->background_psql(
	'postgres',
	replication => 'true',
	connstr => $primary->connstr . ' application_name=reporter');
$primary->safe_psql('postgres', 'INSERT INTO t VALUES (1)');
my $row1 = $primary->lsn('flush');
my $writer = $primary->background_psql('postgres');
$writer->query_safe('SET synchronous_commit = on');
my $pid = $writer->query_safe('SELECT pg_backend_pid()');
$writer->query_until(qr/starting write/,
	"\\echo starting write\nINSERT INTO t VALUES (2);\n");
my $wait = "SELECT wait_event FROM pg_stat_activity WHERE pid = $pid";
$primary->poll_query_until('postgres', $wait, 'SyncRep')
  or die 'writer did not wait';
my $row2 = $primary->lsn('flush');
my $cx = $primary->slot('decode_slot')->{catalog_xmin};
my $xmin = $cx - 1;

is($client->query_safe("$report $row1"),
	'ignored', 'synchronized slot needs a horizon');
is($client->query_safe("$report $row1 (4294967295:4294967294,0:$cx)"),
	'ignored', 'a future full transaction ID cannot wrap to an older epoch');
is($client->query_safe("$report FFFFFFFF/FFFFFFFF (0:$xmin,0:$cx)"),
	'ignored', 'report ahead of primary ignored');
is($primary->slot('feedback_slot')->{restart_lsn},
	$floor, 'ignored reports left slot at original position');
is($client->query_safe("$report $row1 (0:$xmin,0:$cx)"),
	'ok', 'accepted protected replay');
is($primary->slot('feedback_slot')->{restart_lsn},
	$row1, 'slot advanced to replay');
is($client->query_safe("$report $floor (0:0,0:0)"),
	'ignored', 'stale report cannot rewind slot or clear protection');
is($client->query_safe("$report $row2 (0:$cx,0:$xmin)"),
	'ignored', 'unattainable horizon pair ignored');
is($primary->slot('feedback_slot')->{xmin},
	$xmin, 'rejecting the report kept the old xmin');
is($client->query_safe("$report $row2 (0:$cx,0:$cx)"),
	'ok', 'accepted next report on same connection');
is($primary->slot('feedback_slot')->{active},
	'f', 'slot released before report returned');
is($primary->slot('feedback_slot')->{catalog_xmin},
	$cx, 'catalog horizon survived slot release');
like(
	$primary->safe_psql(
		'postgres',
		"SELECT data FROM pg_logical_slot_peek_changes('decode_slot','$row2',NULL)"
	),
	qr/table public\.t: INSERT: i\[integer\]:1/,
	'report released logical decoding');
is($primary->safe_psql('postgres', $wait),
	'SyncRep', 'report did not release a synchronous commit');
$primary->adjust_conf('postgresql.conf', 'synchronous_standby_names', "''");
$primary->reload;
$writer->quit;

my $cascade = $standby->background_psql('postgres', replication => 'true');
$primary->wait_for_catchup($standby, 'flush', $row2);
is($cascade->query_safe("$report $row2"),
	'ignored', 'cascade rejects replay beyond its own replay');
$standby->safe_psql('postgres', 'SELECT pg_wal_replay_resume()');
$primary->wait_for_catchup($standby, 'replay', $row2);
is($cascade->query_safe("$report $row2"),
	'ok', 'cascade accepts same report after replay');

# Start an actual WAL stream on the same slot while the reporting connection
# stays open. Busy is a normal result and must not disturb that stream.
$standby->append_conf('postgresql.conf',
	"primary_slot_name = 'feedback_slot'");
$standby->reload;
$primary->poll_query_until(
	'postgres', q{
	SELECT r.state = 'streaming' AND s.xmin IS NULL AND s.catalog_xmin IS NULL
	FROM pg_replication_slots s JOIN pg_stat_replication r ON r.pid = s.active_pid
	WHERE s.slot_name = 'feedback_slot'}
) or die 'stream did not acquire slot and withdraw horizons';
my $owner = $primary->slot('feedback_slot')->{active_pid};
is($client->query_safe("$report $row2 (0:$cx,0:$cx)"),
	'busy', 'report yielded to streaming');
is( $primary->safe_psql(
		'postgres', qq{
	SELECT active_pid = $owner AND xmin IS NULL AND catalog_xmin IS NULL
	FROM pg_replication_slots WHERE slot_name = 'feedback_slot'}),
	't',
	'busy report left the stream and its horizons alone');
$standby->append_conf('postgresql.conf', "primary_slot_name = ''");
$standby->reload;
$primary->poll_query_until('postgres',
	q{SELECT NOT active FROM pg_replication_slots WHERE slot_name='feedback_slot'}
) or die 'stream did not release slot';
my $latest = $primary->lsn('flush');
is($client->query_safe("$report $latest (0:$cx,0:$cx)"),
	'ok', 'same reporting connection can retry');
$client->quit;

$standby->promote;
my $fork = $standby->lsn('replay');
is($cascade->query_safe("$report " . $standby->lsn('flush')),
	'ignored', 'old timeline cannot report beyond fork');
is($cascade->query_safe("$report $fork"),
	'ok', 'old timeline can report exactly the fork');
$cascade->quit;
done_testing();
