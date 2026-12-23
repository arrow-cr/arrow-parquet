require "arrow-file"
require "./parquet"

module Arrow
  module Parquet
    # Streaming `Arrow::BatchStream` that lazily reads surviving Parquet row
    # groups one at a time, honoring projection, predicates, limit,
    # cancellation, and read metrics.
    class RowGroupBatchStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema

      @io : IO
      @meta : FileMetaData
      @full_schema : Arrow::Schema
      @projection : Array(Int32)?
      @predicates : Array(RowGroupPredicate)
      @limit : Int64?
      @pool : Arrow::MemoryPool
      @cancellation : Arrow::CancellationToken?
      @metrics : ReadMetrics?
      @bloom_cache : BloomFilterCache?
      @cache_key : String
      @rg_idx : Int32 = 0
      @emitted : Int64 = 0_i64
      @scratch : Reader::Scratch? = nil
      @closed : Bool = false

      def initialize(
        @io : IO,
        @meta : FileMetaData,
        @full_schema : Arrow::Schema,
        @projection : Array(Int32)? = nil,
        @predicates : Array(RowGroupPredicate) = [] of RowGroupPredicate,
        @limit : Int64? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @cancellation : Arrow::CancellationToken? = nil,
        @metrics : ReadMetrics? = nil,
        @bloom_cache : BloomFilterCache? = nil,
        @cache_key : String = "",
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
        if lim = @limit
          return nil if @emitted >= lim
        end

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
          if lim = @limit
            rem = (lim - @emitted).to_i32
            if batch.row_count > rem
              sliced = batch.slice(0, rem)
              batch.release
              batch = sliced
            end
          end
          @emitted += batch.row_count.to_i64
          @metrics.try do |m|
            m.record_row_group_read
            m.record_rows_read(batch.row_count)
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

    # `Arrow::File::Format` implementation for Apache Parquet files.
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
        out_schema = if proj = options.projection
                       full_schema.project(proj)
                     else
                       full_schema
                     end
        if (lim = options.limit) && lim <= 0_i64
          return Arrow::EmptyBatchStream.new(out_schema)
        end
        options.metrics.try(&.record_file_read)
        RowGroupBatchStream.new(
          io: io,
          meta: meta,
          full_schema: full_schema,
          projection: options.projection,
          predicates: options.predicates,
          limit: options.limit,
          pool: options.pool,
          cancellation: options.cancellation,
          metrics: options.metrics,
        )
      end

      def read_all(io : IO, options : Arrow::File::ReadOptions = Arrow::File::ReadOptions.new) : Array(Arrow::RecordBatch)
        stream = open_stream(io, options)
        begin
          stream.collect_batches
        ensure
          stream.close
        end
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
