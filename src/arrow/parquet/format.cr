require "arrow-file"
require "./parquet"

module Arrow
  module Parquet
    # Streaming `Arrow::BatchStream` that lazily reads surviving Parquet row
    # groups one at a time, honoring projection, predicates, cancellation,
    # and read metrics. Wrap in `Arrow::File::LimitedBatchStream` to apply
    # row limits and post-slice row accounting.
    class RowGroupBatchStream
      include Arrow::BatchStream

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
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
        @scratch = Reader::Scratch.acquire
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed

        sc = @scratch || (@scratch = Reader::Scratch.acquire)
        rgs = @meta.row_groups
        while @rg_idx < rgs.size
          @cancellation.try(&.check!)
          idx = @rg_idx
          @rg_idx += 1
          rg = rgs[idx]

          unless @predicates.empty?
            pruned, via_bloom = RowGroupPruner.prune_row_group(rg, @full_schema, @predicates) do |col_idx|
              if cache = @bloom_cache
                cache.fetch(@cache_key, idx, col_idx) { Reader.read_bloom_filter(@io, rg.columns[col_idx]) }
              else
                Reader.read_bloom_filter(@io, rg.columns[col_idx])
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

          batch = Reader.read_row_group(@io, @meta, idx, @projection, @pool, sc, @full_schema)
          @metrics.try do |m|
            m.record_row_group_read
            m.record_rows_read(batch.row_count) if @record_rows
          end
          return batch
        end

        close
        nil
      end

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

      getter writer_options : WriterOptions
      getter pool : Arrow::MemoryPool

      def initialize(
        @writer_options : WriterOptions = WriterOptions.new,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
      end

      def name : String
        "parquet"
      end

      def file_extensions : Array(String)
        [".parquet"]
      end

      def read_metadata(io : IO) : Arrow::File::Metadata
        Reader.read_metadata(io)
      end

      def open_stream(io : IO, options : Arrow::File::ReadOptions = Arrow::File::ReadOptions.new) : Arrow::BatchStream
        options.cancellation.try(&.check!)
        meta = Reader.read_metadata(io)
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

      def write_batches(io : IO, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
        Writer.write_batches(batches, schema, io, @pool, @writer_options)
      end

      def write_stream(io : IO, stream : Arrow::BatchStream) : Int64
        Writer.write_stream(stream, io, @pool, @writer_options)
      end
    end
  end
end
