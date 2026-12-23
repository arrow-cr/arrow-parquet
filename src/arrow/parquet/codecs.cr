require "arrow-array"
require "snappy"
require "zstd"

module Arrow
  module Parquet
    # Backwards-compatible alias delegating directly to `::Snappy`.
    alias SnappyCodec = ::Snappy

    # Minimal backwards-compatible wrapper over `::Zstd`.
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

      @[AlwaysInline]
      def compress_with_ctx(cctx : ::LibZstd::CCtx, src : Bytes, dst : Bytes, level : Int32 = 1) : Int32
        ::Zstd.compress_into_with_ctx(cctx, src, dst, level)
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      @[AlwaysInline]
      def decompress_with_ctx(dctx : ::LibZstd::DCtx, src : Bytes, dst : Bytes) : Int32
        return 0 if dst.empty?
        ::Zstd.decompress_into_with_ctx(dctx, src, dst)
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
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
  end
end
