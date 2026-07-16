# Copyright (c) 2025-2026, PostgreSQL Global Development Group
#
# Correctness tests for read-stream backward I/O combining
#
# The buffer manager can combine descending block numbers into one forward
# disk read while keeping the stream's buffers in callback order.
#
# Compare the returned blocks to the callback order, and check their optional
# per-buffer data.  Use the stream's own statistics to verify I/O combining
# and pin usage, including when another pin holder limits the reverse range.

use strict;
use warnings FATAL => 'all';

use List::Util qw(min);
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
my $segment_blocks = $node->safe_psql('postgres',
	q{SELECT setting FROM pg_settings WHERE name = 'segment_size'});
$node->safe_psql(
	'postgres', qq(
CREATE EXTENSION test_aio;
CREATE TABLE largeish(k int);
SELECT grow_rel('largeish', $nblocks);
));

test_backward_segment_boundaries($node);
test_backward_main($node);
test_backward_pin_pressure($node);

SKIP:
{
	skip 'Injection points not supported by this build', 8
	  unless $ENV{enable_injection_points} eq 'yes';

	test_backward_short_read($node, 'worker');

	# With sync, each I/O's completion hook runs in the reader itself when
	# WaitReadBuffers() reaches it.  This makes the wait location observable.
	$node->adjust_conf('postgresql.conf', 'io_method', 'sync');
	$node->restart();
	test_backward_short_read($node, 'sync');
	test_backward_first_buffer($node, [ 3, 2, 1, 0 ], [ 1, 3 ], 2);
	test_backward_first_buffer(
		$node,
		[ 100, 31, 30, 29, 28 ],
		[ 100, 31, 29 ], 30);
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
FROM read_stream_for_blocks('$rel', $arr, use_batching => true,
                            check_per_buffer_data => $check_pbd);
});
}


# Check both an uneven split at one boundary and a run spanning three
# segments.  Each should use one I/O per segment.
sub test_backward_segment_boundaries
{
	my ($node) = @_;
	local $Test::Builder::Level = $Test::Builder::Level + 1;
	my $combine_limit = 16;

	foreach my $case ([ $segment_blocks - 1, $segment_blocks + 1, 2 ],
		[ 0, 2 * $segment_blocks, 3 ])
	{
		my ($low, $high, $segments) = @$case;
		my $count = $high - $low + 1;

	  SKIP:
		{
			skip "need a $count-block run spanning $segments segments", 2
			  if $segment_blocks < 2
			  || $high > $last
			  || $count > $combine_limit;

			my @blocks = reverse($low .. $high);
			my $log_start = -s $node->logfile;
			is( stream_blocks($node, 'largeish', \@blocks, $combine_limit, 1),
				'{' . join(',', @blocks) . '}',
				"callback order across $segments segments");
			ok( $node->log_contains(
					qr/blocks read $count, I\/O requests $segments\b/,
					$log_start),
				"one I/O per segment across $segments segments");
		}
	}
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
	my $requests = 1 + int(3 / $segment_blocks);
	ok( $node->log_contains(
			qr/blocks read 4, I\/O requests $requests\b/, $log_start),
		'four cold descending blocks use one I/O per segment');

	# A combined I/O cannot cross a relation segment boundary.  Only a
	# single I/O needs all four blocks pinned before returning the first.
  SKIP:
	{
		skip 'four-block read spans segments', 2 if $segment_blocks < 4;
		ok( $node->log_contains(
				qr/read stream: total distance 10, maximum distance 4\b/,
				$log_start),
			'one combined read samples pin depths 4, 3, 2, 1');

		# Verify block 2 before block 1, but report block 1 in the error.
		my (undef, undef, $stderr) = $node->psql(
			'postgres', q{
SET io_combine_limit = 4;
CREATE TEMP TABLE bad_pages(k int);
SELECT grow_rel('bad_pages', 4);
SELECT modify_rel_block('bad_pages', 1, corrupt_header => true);
SELECT modify_rel_block('bad_pages', 2, corrupt_header => true);
SELECT evict_rel('bad_pages');
SELECT * FROM read_stream_for_blocks('bad_pages', ARRAY[3,2,1,0]);
});
		like(
			$stderr,
			qr/2 invalid pages among blocks 0\.\.3 .*\nDETAIL:  Block 1 held the first invalid page\./,
			'backward read reports the lowest invalid block');
	}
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
		# The first read should use its whole pin budget unless a segment
		# boundary intervenes.  Later reads may overlap it, up to the budget.
		my $first_read = min($depth, 1 + (39 % $segment_blocks));
		my ($observed) = slurp_file($node->logfile, $log_start) =~
		  /read stream: .*maximum distance (\d+),/;
		ok( defined($observed)
			  && $observed >= $first_read
			  && $observed <= $depth,
			"pin depth in $first_read..$depth with $held other pins");
	}

	# Sampling the maximum pin depth cannot distinguish three single reads
	# from one combined read.  Stop after the first buffer while all three
	# pins are still in use, so no further read can start during look-ahead.
  SKIP:
	{
		skip 'blocks 37 through 39 span segments', 2
		  if 39 % $segment_blocks < 2;

		$psql->query_safe(q{SELECT evict_rel('pin_test')});
		my $log_start = -s $node->logfile;
		is( $psql->query_safe(
				q{
SELECT blocknum
FROM read_stream_for_blocks('pin_test', ARRAY[39,38,37,36,35,34,33,32],
                            hold_pins => 22, use_batching => true, first_only => true);
}),
			'39',
			'the first read returns the high end of the run');
		ok( $node->log_contains(
				qr/blocks read 3, I\/O requests 1\b/, $log_start),
			'three available pins combine blocks 37 through 39');
	}

	$psql->quit();
}

# After a partial disk read, the lowest blocks have completed even though
# they are at the end of the buffer array.  Compare tuples, not just buffer
# tags: a misplaced page can still be in the requested buffer.
sub test_backward_short_read
{
	my ($node, $method) = @_;
	local $Test::Builder::Level = $Test::Builder::Level + 1;
	my $log_start = -s $node->logfile;

	is( $node->safe_psql(
			'postgres', q{
SET io_combine_limit = 8;
CREATE TABLE partial_read (k int, pad text);
ALTER TABLE partial_read ALTER COLUMN pad SET STORAGE PLAIN;
INSERT INTO partial_read SELECT g, repeat('x', current_setting('block_size')::int / 2)
    FROM generate_series(1, 32) g;
DO $$ BEGIN
    PERFORM evict_rel('partial_read');
    PERFORM inj_io_short_read_attach(current_setting('block_size')::int, pg_backend_pid(),
                                     pg_relation_filenode('partial_read'));
END $$;
SELECT count(*) FROM read_stream_for_blocks('partial_read',
    ARRAY(SELECT generate_series(31,0,-1)), check_per_buffer_data => true);
DO $$ BEGIN PERFORM inj_io_short_read_detach(); END $$;
SELECT count(*) FROM partial_read WHERE ctid = format('(%s,1)', k - 1)::tid;
DROP TABLE partial_read;
}),
		"32\n32",
		"$method: partial backward reads put each tuple on its own page");

	# Single-block reads also return the right tuples, but the injection
	# hook only changes the result of a longer read.
  SKIP:
	{
		skip 'need a multi-block segment', 1 if $segment_blocks < 2;
		ok( $node->log_contains(
				qr/short read inject point, changing result from \d+ to \d+/,
				$log_start),
			"$method: the injection hook shortened a backward read");
	}
}

# Delay a later I/O that must be waited for during cleanup.  It must not
# prevent the helper from returning its first (cached) buffer.
sub test_backward_first_buffer
{
	my ($node, $blocks, $cached, $delayed) = @_;
	local $Test::Builder::Level = $Test::Builder::Level + 1;

	my $requested = join(',', @$blocks);
	my $warm = join(',', @$cached);
	my $reader = $node->background_psql('postgres');
	my $pid = $reader->query_safe('SELECT pg_backend_pid()');
	$reader->query_safe(
		qq{
SET io_combine_limit = 8;
SET effective_io_concurrency = 1;
SELECT evict_rel('largeish');
SELECT count(*) FROM read_stream_for_blocks('largeish', ARRAY[$warm]);
SELECT inj_io_completion_wait(pid => pg_backend_pid(),
    relfilenode => pg_relation_filenode('largeish'), blockno => $delayed);
});

	# Try to evict the requested blocks after read_stream_end(), in the same SQL
	# statement so resource-owner cleanup cannot mask a leaked pin.
	my $log_start = -s $node->logfile;
	$reader->query_until(
		qr/starting reverse read/,
		"\\echo starting reverse read\n" . qq{
SELECT blocknum, count(invalidate_rel_block('largeish', blk))
FROM read_stream_for_blocks('largeish', ARRAY[$requested],
                            use_batching => true, first_only => true),
     unnest(ARRAY[$requested]) AS blk
GROUP BY blocknum;
});
	$node->poll_query_until('postgres',
		"SELECT wait_event = 'completion_wait' FROM pg_stat_activity WHERE pid = $pid"
	) or die 'reader did not reach the delayed I/O completion';
	ok( $node->log_contains(
			qr/read stream: returned first buffer/, $log_start),
		"cached block $blocks->[0] returned before waiting for block $delayed"
	);
	$node->safe_psql('postgres', 'SELECT inj_io_completion_continue()');
	is( $reader->query_safe(''),
		$blocks->[0] . '|' . scalar @$blocks,
		"ending after block $blocks->[0] releases all pins");
	$reader->quit();
}
