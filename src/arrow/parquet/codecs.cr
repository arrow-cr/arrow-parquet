require "arrow-array"
require "snappy"
require "zstd"

module Arrow
  module Parquet
    module ZstdCodec
      extend self

      @[AlwaysInline]
      def compress_bound(src_size : Int32) : Int32
        ::Zstd.compress_bound(src_size)
      end

      @[AlwaysInline]
      def acquire_cctx : ::LibZstd::CCtx
        ::Zstd.acquire_cctx
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      @[AlwaysInline]
      def release_cctx(cctx : ::LibZstd::CCtx) : Nil
        ::Zstd.release_cctx(cctx)
      end

      @[AlwaysInline]
      def acquire_dctx : ::LibZstd::DCtx
        ::Zstd.acquire_dctx
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      @[AlwaysInline]
      def release_dctx(dctx : ::LibZstd::DCtx) : Nil
        ::Zstd.release_dctx(dctx)
      end

      def compress_with_ctx(cctx : ::LibZstd::CCtx, src : Bytes, dst : Bytes, level : Int32 = 1) : Int32
        res = ::LibZstd.compress_cctx(
          cctx,
          dst.to_unsafe.as(Void*),
          LibC::SizeT.new(dst.size),
          src.to_unsafe.as(Void*),
          LibC::SizeT.new(src.size),
          level
        )
        if ::LibZstd.is_error(res) != 0_u32
          msg = String.new(::LibZstd.get_error_name(res))
          raise Error.new("Parquet Zstd compression failed: #{msg}")
        end
        res.to_i32
      end

      def decompress_with_ctx(dctx : ::LibZstd::DCtx, src : Bytes, dst : Bytes) : Int32
        return 0 if dst.empty?
        res = ::LibZstd.decompress_dctx(
          dctx,
          dst.to_unsafe.as(Void*),
          LibC::SizeT.new(dst.size),
          src.to_unsafe.as(Void*),
          LibC::SizeT.new(src.size)
        )
        if ::LibZstd.is_error(res) != 0_u32
          msg = String.new(::LibZstd.get_error_name(res))
          raise Error.new("Parquet Zstd decompression failed: #{msg}")
        end
        res.to_i32
      end

      def compress(src : Bytes, level : Int32 = 1) : Bytes
        ::Zstd.compress(src, level)
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      def decompress(src : Bytes, expected_size : Int32) : Bytes
        return Bytes.empty if expected_size == 0
        ::Zstd.decompress(src, expected_size)
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end
    end

    # Thin delegation to `compress-cr/snappy` (`::Snappy`), matching the
    # official Google Snappy format used by Apache Parquet, Spark, DuckDB, and Arrow.
    module SnappyCodec
      extend self

      HASH_BITS          = ::Snappy::HASH_BITS
      HASH_SIZE          = ::Snappy::HASH_SIZE
      MAX_BLOCK_SIZE     = ::Snappy::MAX_BLOCK_SIZE
      INPUT_MARGIN_BYTES = ::Snappy::INPUT_MARGIN_BYTES
      MAX_COPY_OFFSET    = ::Snappy::MAX_COPY_OFFSET

      @[AlwaysInline]
      def max_compressed_length(src_size : Int32) : Int32
        ::Snappy.max_compressed_length(src_size)
      end

      @[AlwaysInline]
      def uncompressed_length(src : Bytes) : Int32
        ::Snappy.uncompressed_length(src)
      rescue ex : ::Snappy::Error
        raise Error.new(ex.message)
      end

      def decompress(src : Bytes) : Bytes
        ::Snappy.decompress(src)
      rescue ex : ::Snappy::Error
        raise Error.new(ex.message)
      end

      # Decompresses a Snappy block directly into `dst_ptr` (capacity >= `dst_cap`).
      # Returns the exact number of uncompressed bytes written.
      def decompress_into(src : Bytes, dst_ptr : Pointer(UInt8), dst_cap : Int32) : Int32
        ::Snappy.decompress_into(src, dst_ptr, dst_cap)
      rescue ex : ::Snappy::Error
        raise Error.new(ex.message)
      end

      def compress(src : Bytes) : Bytes
        ::Snappy.compress(src)
      rescue ex : ::Snappy::Error
        raise Error.new(ex.message)
      end

      # Compresses `src` directly into `dst_ptr` (which must have capacity >= `max_compressed_length(src.size)`).
      # Optional `hash_table` (size >= `HASH_SIZE`) avoids per-call hash table allocations.
      def compress_into(
        src : Bytes,
        dst_ptr : Pointer(UInt8),
        hash_table : Slice(UInt16)? = nil,
      ) : Int32
        ::Snappy.compress_into(src, dst_ptr, hash_table)
      rescue ex : ::Snappy::Error
        raise Error.new(ex.message)
      end
    end
  end
end
