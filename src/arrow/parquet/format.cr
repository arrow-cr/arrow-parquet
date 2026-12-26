require "arrow-file"
require "./parquet"

module Arrow
  module Parquet
    # Streaming `Arrow::BatchStream` that lazily reads surviving Parquet row
    # groups one at a time, honoring projection, predicates, cancellation,
    # and read metrics. Wrap in `Arrow::File::LimitedBatchStream` to apply
    # row limits and post-slice row accounting.
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # stream = Arrow::Parquet::RowGroupBatchStream.new(
    #   io: io,
    #   meta: meta,
    #   full_schema: meta.to_arrow_schema,
    #   projection: [0],
    #   predicates: [Arrow::Predicate.gte("id", 10_i64)],
    #   pool: pool,
    # )
    # begin
    #   while batch = stream.next_batch
    #     begin
    #       batch.row_count
    #     ensure
    #       batch.release
    #     end
    #   end
    # ensure
    #   stream.close
    # end
    # ```
    class RowGroupBatchStream
      include Arrow::BatchStream

      # Projected output `Arrow::Schema` produced by `#next_batch`.
      getter schema : Arrow::Schema

      @io : IO
      @meta : FileMetaData
      @full_schema : Arrow::Schema
      @projection : Array(Int32)?
      @predicates : Array(RowGroupPredicate)
      @pool : Arrow::MemoryPool
      @cancellation : Arrow::CancellationToken?
      @metrics : ReadMetrics?
      @bloom_cache : BloomFilterCache?
      @cache_key : String
      @record_rows : Bool
      @rg_idx : Int32 = 0
      @scratch : Reader::Scratch? = nil
      @closed : Bool = false
      @failure : Exception?

      # Creates a lazy row-group stream over `io` using decoded footer `meta`
      # and `full_schema`, with optional column `projection`, row-group
      # `predicates`, `pool`, `cancellation`, `metrics`, and `bloom_cache`. The latter
      # is only used with a `cache_key` that says which file `io` is. A `tree`
      # from `SchemaTree#project` reads only parts of nested columns, and makes
      # `projection` refer to its fields.
      #
      # With `prune_pages`, rows of pages that cannot match `predicates` according to
      # the page index of the file are left out, so that a batch may have fewer rows
      # than its row group.
      def initialize(
        @io : IO,
        @meta : FileMetaData,
        @full_schema : Arrow::Schema,
        @projection : Array(Int32)? = nil,
        @predicates : Array(RowGroupPredicate) = [] of RowGroupPredicate,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @cancellation : Arrow::CancellationToken? = nil,
        @metrics : ReadMetrics? = nil,
        @bloom_cache : BloomFilterCache? = nil,
        @cache_key : String = "",
        @record_rows : Bool = true,
        @tree : SchemaTree? = nil,
        @prune_pages : Bool = true,
      )
        read_schema = @tree.try(&.to_arrow_schema) || @full_schema
        @schema = if proj = @projection
                    read_schema.project(proj)
                  else
                    read_schema
                  end
        @scratch = Reader::Scratch.acquire
      end

      # Decodes and returns the next surviving row group as an `Arrow::RecordBatch`,
      # or `nil` when all row groups have been consumed or the stream is closed.
      # Caller owns the returned batch and must call `#release` on it. After an error,
      # all further calls raise the same.
      def next_batch : Arrow::RecordBatch?
        # Going on after an error would leave out rows.
        @failure.try { |error| raise error }
        begin
          read_batch
        rescue ex
          @failure = ex
          close
          raise ex
        end
      end

      private def read_batch : Arrow::RecordBatch?
        return nil if @closed

        sc = @scratch || (@scratch = Reader::Scratch.acquire)
        rgs = @meta.row_groups
        while @rg_idx < rgs.size
          @cancellation.try(&.check!)
          idx = @rg_idx
          @rg_idx += 1
          rg = rgs[idx]

          unless @predicates.empty?
            pruned, via_bloom = RowGroupPruner.prune_leaves(rg, @full_schema, @predicates) do |chunk, leaf|
              if (cache = @bloom_cache) && !@cache_key.empty?
                cache.fetch(@cache_key, idx, leaf) { Reader.read_bloom_filter(@io, chunk) }
              else
                Reader.read_bloom_filter(@io, chunk)
              end
            end
            if pruned
              @metrics.try do |m|
                m.record_row_group_pruned
                m.record_bloom_pruned if via_bloom
              end
              next
            end
          end

          selection = nil
          if @prune_pages && !@predicates.empty? && (ranges = RowGroupPruner.row_ranges(@io, rg, @full_schema, @predicates))
            if ranges.empty?
              @metrics.try(&.record_row_group_pruned)
              next
            end
            selection = Reader.rows_in(ranges)
          end
          batch = Reader.read_row_group(@io, @meta, idx, @projection, @pool, sc, @full_schema, @tree, selection)
          @metrics.try do |m|
            m.record_row_group_read
            m.record_rows_read(batch.row_count) if @record_rows
          end
          return batch
        end

        close
        nil
      end

      # Marks the stream closed and returns any pooled decompression scratch
      # buffers to the internal pool.
      def close : Nil
        return if @closed
        @closed = true
        if sc = @scratch
          @scratch = nil
          sc.close
        end
      end
    end

    # `Arrow::File::Format` implementation for Apache Parquet files (`.parquet`).
    #
    # ```
    # registry = Arrow::File::Registry.new
    # format = Arrow::Parquet::Format.new(
    #   writer_options: Arrow::Parquet::WriterOptions.new(compression: Arrow::Parquet::Compression::Zstd),
    # )
    # registry.register(format)
    #
    # io = IO::Memory.new
    # format.write_batches(io, schema, [batch])
    # meta = format.read_metadata(io)
    # batches = format.read_all(io, Arrow::File::ReadOptions.new(projection: [0], limit: 10_i64))
    # begin
    #   batches.sum(&.row_count)
    # ensure
    #   batches.each(&.release)
    # end
    # ```
    class Format
      include Arrow::File::Format

      # Default `WriterOptions` used by `#write_batches` and `#write_stream`.
      getter writer_options : WriterOptions

      # `Arrow::MemoryPool` used for temporary allocations during writes.
      getter pool : Arrow::MemoryPool

      # Keys of the encrypted files to read.
      getter decryption : Decryption?

      # Creates a Parquet format handler with the given default `writer_options`
      # and memory `pool`. Reading encrypted files takes a `decryption`.
      def initialize(
        @writer_options : WriterOptions = WriterOptions.new,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @decryption : Decryption? = nil,
      )
      end

      # Returns the canonical format name (`"parquet"`).
      def name : String
        "parquet"
      end

      # Returns the supported file extensions (`[".parquet"]`).
      def file_extensions : Array(String)
        [".parquet"]
      end

      # Reads and returns Parquet footer metadata from `io` as an `Arrow::File::Metadata`.
      def read_metadata(io : IO) : Arrow::File::Metadata
        Reader.read_metadata(io, @decryption)
      end

      # Opens a streaming `Arrow::BatchStream` over Parquet data in `io`,
      # honoring projection, predicates, row limit, cancellation, and metrics in `options`.
      def open_stream(io : IO, options : Arrow::File::ReadOptions = Arrow::File::ReadOptions.new) : Arrow::BatchStream
        options.cancellation.try(&.check!)
        meta = Reader.read_metadata(io, @decryption)
        full_schema = meta.to_arrow_schema
        if early = preflight_stream(full_schema, options)
          return early
        end
        options.metrics.try(&.record_files_read)
        raw = RowGroupBatchStream.new(
          io: io,
          meta: meta,
          full_schema: full_schema,
          projection: options.projection,
          predicates: options.predicates,
          pool: options.pool,
          cancellation: options.cancellation,
          metrics: options.metrics,
          record_rows: false,
        )
        Arrow::File::LimitedBatchStream.new(
          raw,
          limit: options.limit,
          cancellation: options.cancellation,
          metrics: options.metrics,
        )
      end

      # Writes in-memory `batches` with `schema` to `io` using `#writer_options`.
      def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
        Writer.write_batches(batches, schema, io, @pool, @writer_options)
      end

      # Streams batches from `stream` into `io` using `#writer_options`, returning
      # total rows written.
      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        Writer.write_stream(stream, io, @pool, @writer_options)
      end
    end
  end
end
