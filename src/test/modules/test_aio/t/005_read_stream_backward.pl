# Copyright (c) 2025-2026, PostgreSQL Global Development Group
#
# Correctness tests for read-stream backward I/O combining
#
# The read stream combines a run of descending block numbers into one forward
# read, then hands the buffers back in reverse order.
#
# Compare the returned blocks to the callback order, and check their optional
# per-buffer data.  Use the stream's own statistics to verify I/O combining
# and pin usage, including when another pin holder limits the reverse range.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use FindBin;
use lib $FindBin::RealBin;

use TestAio;


my $node = PostgreSQL::Test::Cluster->new('test');
$node->init();

TestAio::configure($node);

# Leave room for full reverse ranges, but keep the queue smaller than the
# relation so that the full scan wraps around it.
$node->append_conf(
	'postgresql.conf', qq(
max_connections=8
shared_buffers=2048
effective_io_concurrency=4
io_method=worker
io_max_combine_limit=16
));

$node->start();

my $nblocks = 512;
my $last = $nblocks - 1;
$node->safe_psql(
	'postgres', qq(
CREATE EXTENSION test_aio;
CREATE TABLE largeish(k int);
SELECT grow_rel('largeish', $nblocks);
));

test_backward_main($node);
test_backward_pin_pressure($node);

SKIP:
{
	skip 'Injection points not supported by this build', 2
	  unless $ENV{enable_injection_points} eq 'yes';

	# With sync, each I/O's completion hook runs in the reader itself when
	# WaitReadBuffers() reaches it.  This makes the wait location observable.
	$node->adjust_conf('postgresql.conf', 'io_method', 'sync');
	$node->restart();
	test_backward_first_buffer($node);
	$node->adjust_conf('postgresql.conf', 'io_method', 'worker');
}
$node->stop();

test_backward_low_buffers($node);

done_testing();


# Build the [ label => \@blocks ] access patterns, sized to the relation.
# Covers ascending, descending, mixed, gapped, repeated, boundary and
# queue-wrapping cases).
sub access_patterns
{
	my ($want) = @_;

	my @patterns = (
		[ 'single' => [5] ],
		[ 'asc_pair' => [ 0, 1 ] ],
		[ 'desc_pair' => [ 1, 0 ] ],
		# full-region backward scan
		[ 'full_backward' => [ reverse(0 .. $last) ] ],
		# Direction changes: ascending, descending, then ascending
		[ 'mixed_dir' => [ 0 .. 6, reverse(0 .. 5), 0 .. 6 ] ],
		# Zig-zag flipping direction every block
		[ 'zigzag' => [ 5, 4, 5, 4, 5, 4 ] ],
		# Descending run near block 0 then another at the relation's end
		[ 'desc_two_regions' => [ 3, 2, 1, 0, $last, $last - 1, $last - 2 ] ],
	);

	return @patterns unless defined $want;

	my ($p) = grep { $_->[0] eq $want } @patterns;
	die "unknown access pattern '$want'" unless $p;
	return $p;
}


# Run one access pattern and return the block numbers the stream handed back,
# in order, as a "{...}" array literal.  The caller compares this against the
# requested blocks, confirming the stream yields exactly those blocks in the
# expected order.
sub stream_blocks
{
	my ($node, $rel, $blocks, $icl, $check_pbd) = @_;

	my $arr = 'ARRAY[' . join(',', @$blocks) . ']::int4[]';
	$check_pbd = $check_pbd ? 'true' : 'false';

	# Start each pattern with the relation out of shared buffers.
	return $node->safe_psql(
		'postgres', qq{
SET io_combine_limit = $icl;
DO \$\$ BEGIN PERFORM evict_rel('$rel'); END \$\$;
SELECT array_agg(blocknum ORDER BY blockoff)::text
FROM read_stream_for_blocks('$rel', $arr, $check_pbd, use_batching => true);
});
}


sub test_backward_main
{
	my ($node) = @_;
	local $Test::Builder::Level = $Test::Builder::Level + 1;

	my @patterns = access_patterns();

	foreach my $icl (1, 8, 16)
	{
		foreach my $pattern (@patterns)
		{
			my ($label, $blocks) = @$pattern;
			my $want = '{' . join(',', @$blocks) . '}';

			my $res = stream_blocks($node, 'largeish', $blocks, $icl, 1);
			is($res, $want, "icl=$icl $label");
		}
	}

	my $log_start = -s $node->logfile;
	is( $node->safe_psql(
			'postgres', q{
SET io_combine_limit = 4;
DO $$ BEGIN PERFORM evict_rel('largeish'); END $$;
SELECT count(*) FROM read_stream_for_blocks('largeish', ARRAY[3,2,1,0],
    check_per_buffer_data => true, skip_data_at => 1, use_batching => true);
}),
		'4',
		'skipping one metadata pointer preserves subsequent pairings');
	ok( $node->log_contains(
			qr/read stream: total distance 10, maximum distance 4\b/,
			$log_start),
		'reverse range samples pin depths 4, 3, 2, 1');
	# A combined I/O cannot cross a relation segment boundary.
	my $segment_blocks = $node->safe_psql('postgres',
		q{SELECT setting FROM pg_settings WHERE name = 'segment_size'});
	my $requests = 1 + int(3 / $segment_blocks);
	ok( $node->log_contains(
			qr/blocks read 4, I\/O requests $requests\b/, $log_start),
		'four cold descending blocks use one I/O per segment');
}


# Even when the shared pin limit is zero, a one-block stream makes progress.
sub test_backward_low_buffers
{
	my ($node) = @_;
	local $Test::Builder::Level = $Test::Builder::Level + 1;

	$node->adjust_conf('postgresql.conf', 'shared_buffers', '16');
	$node->start();

	my ($label, $blocks) = @{ access_patterns('full_backward') };
	my $want = '{' . join(',', @$blocks) . '}';

	foreach my $icl (8, 16)
	{
		my $res = stream_blocks($node, 'largeish', $blocks, $icl);
		is($res, $want,
			"low shared_buffers icl=$icl long backward scan completes");
	}

	$node->stop();
}

# A temporary relation gives us an exact local pin budget, independent of
# block size, max_connections, and any shared catalog buffers we have pinned.
sub test_backward_pin_pressure
{
	my ($node) = @_;
	local $Test::Builder::Level = $Test::Builder::Level + 1;

	my $psql = $node->background_psql('postgres');
	$psql->query_safe(
		q{
SET temp_buffers = 100;
SET io_combine_limit = 8;
CREATE TEMP TABLE pin_test(k int);
SELECT grow_rel('pin_test', 40);
});

	# The stream has room for eight blocks.  Other pins leave it the full
	# budget, three pins, or only the one-pin progress exception.
	for my $case ([ 0, 8 ], [ 22, 3 ], [ 25, 1 ])
	{
		my ($held, $depth) = @$case;
		$psql->query_safe(q{SELECT evict_rel('pin_test')});
		my $log_start = -s $node->logfile;
		is( $psql->query_safe(
				qq{
SELECT array_agg(blocknum ORDER BY blockoff)
FROM read_stream_for_blocks('pin_test', ARRAY[39,38,37,36,35,34,33,32],
                            check_per_buffer_data => true, hold_pins => $held,
                            use_batching => true);
}),
			'{39,38,37,36,35,34,33,32}',
			"callback order with $held other pins");
		ok( $node->log_contains(
				qr/read stream: .*maximum distance $depth,/, $log_start),
			"stream uses at most $depth pins with $held other pins");
	}

	$psql->quit();
}

# Block 3 is ready, but the first return must wait for both reads (0 and 2).
sub test_backward_first_buffer
{
	my ($node) = @_;
	local $Test::Builder::Level = $Test::Builder::Level + 1;

	my $reader = $node->background_psql('postgres');
	my $pid = $reader->query_safe('SELECT pg_backend_pid()');
	$reader->query_safe(
		q{
SET io_combine_limit = 4;
SELECT evict_rel('largeish');
SELECT count(*) FROM read_stream_for_blocks('largeish', ARRAY[1,3]);
SELECT inj_io_completion_wait(pid => pg_backend_pid(),
    relfilenode => pg_relation_filenode('largeish'), blockno => 2);
});

	# Try to evict all four blocks after read_stream_end(), in the same SQL
	# statement so resource-owner cleanup cannot mask a leaked pin.
	$reader->query_until(
		qr/starting reverse read/,
		"\\echo starting reverse read\n" . q{
SELECT blocknum, count(invalidate_rel_block('largeish', blk))
FROM read_stream_for_blocks('largeish', ARRAY[3,2,1,0],
                            use_batching => true, first_only => true),
     generate_series(0,3) AS blk
GROUP BY blocknum;
});
	$node->poll_query_until('postgres',
		"SELECT wait_event = 'completion_wait' FROM pg_stat_activity WHERE pid = $pid"
	) or die 'reader did not reach the second I/O completion';
	my $log_while_waiting = -s $node->logfile;
	$node->safe_psql('postgres', 'SELECT inj_io_completion_continue()');
	is($reader->query_safe(''),
		'3|4', 'ending after the highest block releases all four pins');
	ok( $node->log_contains(
			qr/read stream: returned first buffer/,
			$log_while_waiting),
		'first buffer is returned only after the second I/O completes');
	$reader->quit();
}
