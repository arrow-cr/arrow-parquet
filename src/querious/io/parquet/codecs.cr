module Querious
  module IOFormat
    module Parquet
      @[Link("zstd", pkg_config: "libzstd")]
      lib LibParquetZstd
        alias CCtx = Void*
        alias DCtx = Void*

        fun create_cctx = ZSTD_createCCtx : CCtx
        fun free_cctx = ZSTD_freeCCtx(cctx : CCtx) : LibC::SizeT
        fun compress_cctx = ZSTD_compressCCtx(
          cctx : CCtx,
          dst : Void*,
          dst_capacity : LibC::SizeT,
          src : Void*,
          src_size : LibC::SizeT,
          compression_level : LibC::Int,
        ) : LibC::SizeT

        fun create_dctx = ZSTD_createDCtx : DCtx
        fun free_dctx = ZSTD_freeDCtx(dctx : DCtx) : LibC::SizeT
        fun decompress_dctx = ZSTD_decompressDCtx(
          dctx : DCtx,
          dst : Void*,
          dst_capacity : LibC::SizeT,
          src : Void*,
          src_size : LibC::SizeT,
        ) : LibC::SizeT

        fun compress = ZSTD_compress(
          dst : Void*,
          dst_capacity : LibC::SizeT,
          src : Void*,
          src_size : LibC::SizeT,
          compression_level : LibC::Int,
        ) : LibC::SizeT
        fun compress_bound = ZSTD_compressBound(src_size : LibC::SizeT) : LibC::SizeT
        fun decompress = ZSTD_decompress(
          dst : Void*,
          dst_capacity : LibC::SizeT,
          src : Void*,
          src_size : LibC::SizeT,
        ) : LibC::SizeT
        fun is_error = ZSTD_isError(code : LibC::SizeT) : LibC::UInt
        fun get_error_name = ZSTD_getErrorName(code : LibC::SizeT) : LibC::Char*
      end

      module ZstdCodec
        extend self

        MAX_POOLED_CTXS = 32
        @@cctx_mutex = Mutex.new
        @@cctx_pool = [] of LibParquetZstd::CCtx
        @@dctx_mutex = Mutex.new
        @@dctx_pool = [] of LibParquetZstd::DCtx

        @[AlwaysInline]
        def compress_bound(src_size : Int32) : Int32
          LibParquetZstd.compress_bound(src_size.to_u64).to_i32
        end

        def acquire_cctx : LibParquetZstd::CCtx
          cctx = @@cctx_mutex.synchronize { @@cctx_pool.pop? }
          cctx || LibParquetZstd.create_cctx
        end

        def release_cctx(cctx : LibParquetZstd::CCtx) : Nil
          kept = @@cctx_mutex.synchronize do
            if @@cctx_pool.size < MAX_POOLED_CTXS
              @@cctx_pool << cctx
              true
            else
              false
            end
          end
          LibParquetZstd.free_cctx(cctx) unless kept
        end

        def acquire_dctx : LibParquetZstd::DCtx
          dctx = @@dctx_mutex.synchronize { @@dctx_pool.pop? }
          dctx || LibParquetZstd.create_dctx
        end

        def release_dctx(dctx : LibParquetZstd::DCtx) : Nil
          kept = @@dctx_mutex.synchronize do
            if @@dctx_pool.size < MAX_POOLED_CTXS
              @@dctx_pool << dctx
              true
            else
              false
            end
          end
          LibParquetZstd.free_dctx(dctx) unless kept
        end

        def compress_with_ctx(cctx : LibParquetZstd::CCtx, src : Bytes, dst : Bytes, level : Int32 = 1) : Int32
          res = LibParquetZstd.compress_cctx(
            cctx,
            dst.to_unsafe.as(Void*),
            dst.size.to_u64,
            src.to_unsafe.as(Void*),
            src.size.to_u64,
            level
          )
          if LibParquetZstd.is_error(res) != 0
            msg = String.new(LibParquetZstd.get_error_name(res))
            raise Error.new("Parquet Zstd compression failed: #{msg}")
          end
          res.to_i32
        end

        def decompress_with_ctx(dctx : LibParquetZstd::DCtx, src : Bytes, dst : Bytes) : Int32
          return 0 if dst.empty?
          res = LibParquetZstd.decompress_dctx(
            dctx,
            dst.to_unsafe.as(Void*),
            dst.size.to_u64,
            src.to_unsafe.as(Void*),
            src.size.to_u64
          )
          if LibParquetZstd.is_error(res) != 0
            msg = String.new(LibParquetZstd.get_error_name(res))
            raise Error.new("Parquet Zstd decompression failed: #{msg}")
          end
          res.to_i32
        end

        def compress(src : Bytes, level : Int32 = 1) : Bytes
          bound = compress_bound(src.size)
          dst = Bytes.new(bound)
          cctx = acquire_cctx
          begin
            written = compress_with_ctx(cctx, src, dst, level)
            dst[0, written]
          ensure
            release_cctx(cctx)
          end
        end

        def decompress(src : Bytes, expected_size : Int32) : Bytes
          return Bytes.empty if expected_size == 0
          dst = Bytes.new(expected_size)
          dctx = acquire_dctx
          begin
            written = decompress_with_ctx(dctx, src, dst)
            dst[0, written]
          ensure
            release_dctx(dctx)
          end
        end
      end

      # Pure-Crystal Snappy block compressor & decompressor matching the
      # official Google Snappy format used by Apache Parquet, Spark, DuckDB, and Arrow.
      module SnappyCodec
        extend self

        HASH_BITS       = 14
        HASH_SIZE       = 1 << HASH_BITS
        MAX_COPY_OFFSET = 65_535

        def decompress(src : Bytes) : Bytes
          return Bytes.empty if src.empty?

          pos = 0
          uncompressed_len, pos = read_uvarint(src, pos)
          return Bytes.empty if uncompressed_len == 0

          dst = Bytes.new(uncompressed_len.to_i32)
          out_pos = 0
          src_len = src.size

          while pos < src_len
            tag = src[pos]
            pos += 1
            tag_type = tag & 0x03_u8

            case tag_type
            when 0_u8
              # Literal
              len_code = (tag >> 2).to_i32
              lit_len = if len_code < 60
                          len_code + 1
                        else
                          extra_bytes = len_code - 59
                          raise Error.new("Truncated Snappy literal length") if pos + extra_bytes > src_len
                          val = 0
                          extra_bytes.times do |k|
                            val |= src[pos + k].to_i32 << (k * 8)
                          end
                          pos += extra_bytes
                          val + 1
                        end
              raise Error.new("Truncated Snappy literal payload") if pos + lit_len > src_len
              raise Error.new("Snappy literal exceeds uncompressed size") if out_pos + lit_len > dst.size
              src[pos, lit_len].copy_to(dst[out_pos, lit_len])
              pos += lit_len
              out_pos += lit_len
            when 1_u8
              # Copy with 1-byte offset
              raise Error.new("Truncated Snappy copy-1") if pos >= src_len
              copy_len = ((tag >> 2) & 0x07_u8).to_i32 + 4
              offset = (((tag & 0xE0_u8).to_i32) << 3) | src[pos].to_i32
              pos += 1
              out_pos = copy_match(dst, out_pos, offset, copy_len)
            when 2_u8
              # Copy with 2-byte offset
              raise Error.new("Truncated Snappy copy-2") if pos + 2 > src_len
              copy_len = (tag >> 2).to_i32 + 1
              offset = src[pos].to_i32 | (src[pos + 1].to_i32 << 8)
              pos += 2
              out_pos = copy_match(dst, out_pos, offset, copy_len)
            else
              # Copy with 4-byte offset
              raise Error.new("Truncated Snappy copy-4") if pos + 4 > src_len
              copy_len = (tag >> 2).to_i32 + 1
              offset = (src[pos].to_u32 |
                        (src[pos + 1].to_u32 << 8) |
                        (src[pos + 2].to_u32 << 16) |
                        (src[pos + 3].to_u32 << 24)).to_i32
              pos += 4
              out_pos = copy_match(dst, out_pos, offset, copy_len)
            end
          end

          raise Error.new("Snappy output size mismatch: expected #{dst.size}, got #{out_pos}") unless out_pos == dst.size
          dst
        end

        def compress(src : Bytes) : Bytes
          io = IO::Memory.new(src.size + 32)
          write_uvarint(io, src.size.to_u64)
          return io.to_slice if src.empty?

          n = src.size
          if n < 8
            emit_literal(io, src)
            return io.to_slice
          end

          table = Slice(Int32).new(HASH_SIZE, -1)
          ip = 0
          next_emit = 0
          ip_limit = n - 4

          while ip <= ip_limit
            h = hash4(src, ip)
            candidate = table[h]
            table[h] = ip

            if candidate >= 0 && (ip - candidate) <= MAX_COPY_OFFSET &&
               src[candidate] == src[ip] &&
               src[candidate + 1] == src[ip + 1] &&
               src[candidate + 2] == src[ip + 2] &&
               src[candidate + 3] == src[ip + 3]
              # Emit preceding literal run if any
              if ip > next_emit
                emit_literal(io, src[next_emit, ip - next_emit])
              end

              # Extend match length
              match_len = 4
              while ip + match_len < n && src[candidate + match_len] == src[ip + match_len]
                match_len += 1
              end

              emit_copy(io, ip - candidate, match_len)
              ip += match_len
              next_emit = ip
              if ip <= ip_limit
                table[hash4(src, ip - 1)] = ip - 1
              end
            else
              ip += 1
            end
          end

          if next_emit < n
            emit_literal(io, src[next_emit, n - next_emit])
          end

          io.to_slice
        end

        @[AlwaysInline]
        private def hash4(src : Bytes, pos : Int32) : Int32
          v = src[pos].to_u32 |
              (src[pos + 1].to_u32 << 8) |
              (src[pos + 2].to_u32 << 16) |
              (src[pos + 3].to_u32 << 24)
          ((v &* 0x1e35a7bd_u32) >> (32 - HASH_BITS)).to_i32
        end

        @[AlwaysInline]
        private def copy_match(dst : Bytes, out_pos : Int32, offset : Int32, copy_len : Int32) : Int32
          raise Error.new("Invalid Snappy copy offset #{offset} at pos #{out_pos}") if offset <= 0 || offset > out_pos
          raise Error.new("Snappy copy exceeds uncompressed size") if out_pos + copy_len > dst.size
          src_pos = out_pos - offset
          if offset >= copy_len
            dst[src_pos, copy_len].copy_to(dst[out_pos, copy_len])
          else
            copy_len.times do |k|
              dst[out_pos + k] = dst[src_pos + k]
            end
          end
          out_pos + copy_len
        end

        private def emit_literal(io : IO, lit : Bytes) : Nil
          len = lit.size
          return if len == 0
          n = len - 1
          if n < 60
            io.write_byte((n << 2).to_u8)
          elsif n < (1 << 8)
            io.write_byte((60 << 2).to_u8)
            io.write_byte(n.to_u8)
          elsif n < (1 << 16)
            io.write_byte((61 << 2).to_u8)
            io.write_byte((n & 0xFF).to_u8)
            io.write_byte(((n >> 8) & 0xFF).to_u8)
          elsif n < (1 << 24)
            io.write_byte((62 << 2).to_u8)
            io.write_byte((n & 0xFF).to_u8)
            io.write_byte(((n >> 8) & 0xFF).to_u8)
            io.write_byte(((n >> 16) & 0xFF).to_u8)
          else
            io.write_byte((63 << 2).to_u8)
            io.write_bytes(n.to_u32, IO::ByteFormat::LittleEndian)
          end
          io.write(lit)
        end

        private def emit_copy(io : IO, offset : Int32, length : Int32) : Nil
          rem = length
          while rem >= 68
            emit_copy_2(io, offset, 64)
            rem -= 64
          end
          if rem > 64
            emit_copy_2(io, offset, 60)
            rem -= 60
          end
          if rem >= 4 && rem <= 11 && offset < 2048
            tag = 1_u8 | (((rem - 4) << 2).to_u8) | (((offset >> 8) << 5).to_u8)
            io.write_byte(tag)
            io.write_byte((offset & 0xFF).to_u8)
          else
            emit_copy_2(io, offset, rem)
          end
        end

        private def emit_copy_2(io : IO, offset : Int32, length : Int32) : Nil
          tag = 2_u8 | (((length - 1) << 2).to_u8)
          io.write_byte(tag)
          io.write_byte((offset & 0xFF).to_u8)
          io.write_byte(((offset >> 8) & 0xFF).to_u8)
        end

        private def read_uvarint(src : Bytes, pos : Int32) : {UInt64, Int32}
          res = 0_u64
          shift = 0
          i = pos
          loop do
            raise Error.new("Unexpected EOF in Snappy varint") if i >= src.size
            b = src[i]
            i += 1
            res |= ((b & 0x7F_u8).to_u64 << shift)
            break if (b & 0x80_u8) == 0_u8
            shift += 7
            raise Error.new("Snappy varint overflow") if shift >= 64
          end
          {res, i}
        end

        private def write_uvarint(io : IO, v : UInt64) : Nil
          n = v
          loop do
            b = (n & 0x7F_u64).to_u8
            n >>= 7
            if n != 0_u64
              io.write_byte(b | 0x80_u8)
            else
              io.write_byte(b)
              break
            end
          end
        end
      end
    end
  end
end
