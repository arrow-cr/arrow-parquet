require "arrow-array"
require "snappy"
require "zstd"

module Arrow
  module Parquet
    # Backwards-compatible alias delegating directly to `::Snappy`.
    #
    # ```
    # raw = "hello parquet".to_slice
    # compressed = Arrow::Parquet::SnappyCodec.compress(raw)
    # Arrow::Parquet::SnappyCodec.decompress(compressed) # => raw
    # ```
    alias SnappyCodec = ::Snappy

    # Backwards-compatible Zstandard compression wrapper over `::Zstd` that
    # normalizes `::Zstd::Error` exceptions into `Arrow::Error`.
    #
    # ```
    # raw = ("parquet-page-payload-" * 32).to_slice
    # compressed = Arrow::Parquet::ZstdCodec.compress(raw, level: 1)
    # restored = Arrow::Parquet::ZstdCodec.decompress(compressed, raw.size)
    # restored == raw # => true
    # ```
    module ZstdCodec
      extend self

      # Returns the maximum compressed byte size required for an input of `src_size` bytes.
      @[AlwaysInline]
      def compress_bound(src_size : Int32) : Int32
        ::Zstd.compress_bound(src_size)
      end

      # Acquires a reusable Zstandard compression context (`LibZstd::CCtx`).
      # Pair every call with `#release_cctx`.
      @[AlwaysInline]
      def acquire_cctx : ::LibZstd::CCtx
        ::Zstd.acquire_cctx
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      # Releases a Zstandard compression context acquired via `#acquire_cctx`.
      @[AlwaysInline]
      def release_cctx(cctx : ::LibZstd::CCtx) : Nil
        ::Zstd.release_cctx(cctx)
      end

      # Acquires a reusable Zstandard decompression context (`LibZstd::DCtx`).
      # Pair every call with `#release_dctx`.
      @[AlwaysInline]
      def acquire_dctx : ::LibZstd::DCtx
        ::Zstd.acquire_dctx
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      # Releases a Zstandard decompression context acquired via `#acquire_dctx`.
      @[AlwaysInline]
      def release_dctx(dctx : ::LibZstd::DCtx) : Nil
        ::Zstd.release_dctx(dctx)
      end

      # Compresses `src` into `dst` using the reusable compression context `cctx`
      # at `level`, returning the number of compressed bytes written.
      @[AlwaysInline]
      def compress_with_ctx(cctx : ::LibZstd::CCtx, src : Bytes, dst : Bytes, level : Int32 = 1) : Int32
        ::Zstd.compress_into_with_ctx(cctx, src, dst, level)
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      # Decompresses `src` into `dst` using the reusable decompression context `dctx`,
      # returning the number of uncompressed bytes written.
      @[AlwaysInline]
      def decompress_with_ctx(dctx : ::LibZstd::DCtx, src : Bytes, dst : Bytes) : Int32
        return 0 if dst.empty?
        ::Zstd.decompress_into_with_ctx(dctx, src, dst)
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      # Compresses `src` at Zstandard compression `level` and returns a newly allocated byte slice.
      def compress(src : Bytes, level : Int32 = 1) : Bytes
        ::Zstd.compress(src, level)
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end

      # Decompresses `src` into a newly allocated byte slice of `expected_size` bytes.
      def decompress(src : Bytes, expected_size : Int32) : Bytes
        return Bytes.empty if expected_size == 0
        ::Zstd.decompress(src, expected_size)
      rescue ex : ::Zstd::Error
        raise Error.new(ex.message)
      end
    end
  end
end
