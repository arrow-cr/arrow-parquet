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

        HASH_BITS          = 14
        HASH_SIZE          = 1 << HASH_BITS
        MAX_BLOCK_SIZE     = 65_536
        INPUT_MARGIN_BYTES =     15
        MAX_COPY_OFFSET    = 65_535

        @[AlwaysInline]
        def max_compressed_length(src_size : Int32) : Int32
          32 + src_size + (src_size // 6)
        end

        @[AlwaysInline]
        def uncompressed_length(src : Bytes) : Int32
          return 0 if src.empty?
          len, _ = read_uvarint_ptr(src.to_unsafe, src.to_unsafe + src.size)
          len.to_i32
        end

        def decompress(src : Bytes) : Bytes
          return Bytes.empty if src.empty?
          s = src.to_unsafe
          s_end = s + src.size
          uncompressed_len, s = read_uvarint_ptr(s, s_end)
          return Bytes.empty if uncompressed_len == 0_u64

          ulen = uncompressed_len.to_i32
          dst = Bytes.new(ulen)
          decompress_body(s, s_end, dst.to_unsafe, ulen)
          dst
        end

        # Decompresses a Snappy block directly into `dst_ptr` (capacity >= `dst_cap`).
        # Returns the exact number of uncompressed bytes written.
        def decompress_into(src : Bytes, dst_ptr : Pointer(UInt8), dst_cap : Int32) : Int32
          return 0 if src.empty?
          s = src.to_unsafe
          s_end = s + src.size
          uncompressed_len, s = read_uvarint_ptr(s, s_end)
          ulen = uncompressed_len.to_i32
          return 0 if ulen == 0
          raise Error.new("Snappy output (#{ulen}) exceeds destination capacity (#{dst_cap})") if ulen > dst_cap
          decompress_body(s, s_end, dst_ptr, ulen)
          ulen
        end

        def compress(src : Bytes) : Bytes
          dst = Bytes.new(max_compressed_length(src.size))
          written = compress_into(src, dst.to_unsafe)
          dst[0, written]
        end

        # Compresses `src` directly into `dst_ptr` (which must have capacity >= `max_compressed_length(src.size)`).
        # Optional `hash_table` (size >= `HASH_SIZE`) avoids per-call hash table allocations.
        def compress_into(
          src : Bytes,
          dst_ptr : Pointer(UInt8),
          hash_table : Slice(UInt16)? = nil,
        ) : Int32
          n = src.size
          d = write_uvarint_ptr(dst_ptr, n.to_u64)
          return (d - dst_ptr).to_i32 if n == 0

          s = src.to_unsafe
          if n < 16
            d = emit_literal_slow(d, s, n)
            return (d - dst_ptr).to_i32
          end

          table_ptr = if ht = hash_table
                        ht.to_unsafe
                      else
                        first_block = n < MAX_BLOCK_SIZE ? n : MAX_BLOCK_SIZE
                        ht_bits = 8
                        while ht_bits < HASH_BITS && (1 << ht_bits) < first_block
                          ht_bits += 1
                        end
                        Slice(UInt16).new(1 << ht_bits, 0_u16).to_unsafe
                      end

          offset = 0
          while offset < n
            rem = n - offset
            block_len = rem > MAX_BLOCK_SIZE ? MAX_BLOCK_SIZE : rem
            d = compress_fragment(s + offset, block_len, d, table_ptr)
            offset += block_len
          end

          (d - dst_ptr).to_i32
        end

        @[AlwaysInline]
        private def hash_u32(v : UInt32, shift : Int32) : Int32
          ((v &* 0x1e35a7bd_u32) >> shift).to_i32
        end

        private def compress_fragment(
          s : Pointer(UInt8),
          n : Int32,
          d : Pointer(UInt8),
          table_ptr : Pointer(UInt16),
        ) : Pointer(UInt8)
          return emit_literal_slow(d, s, n) if n < 16

          ht_bits = 8
          while ht_bits < HASH_BITS && (1 << ht_bits) < n
            ht_bits += 1
          end
          ht_size = 1 << ht_bits
          shift = 32 - ht_bits
          Intrinsics.memset(table_ptr.as(Void*), 0_u8, (ht_size << 1).to_u64, false)

          ip_limit = n - INPUT_MARGIN_BYTES
          ip = 1
          next_emit = 0
          cur_u32 = load_u32_le(s + 1)
          next_hash = hash_u32(cur_u32, shift)

          loop do
            skip = 32
            candidate = 0
            found = false

            loop do
              ip_next = ip &+ (skip >> 5)
              skip &+= 1
              break if ip_next > ip_limit

              next_u32 = load_u32_le(s + ip_next)
              h = next_hash
              next_hash = hash_u32(next_u32, shift)
              candidate = table_ptr[h].to_i32
              table_ptr[h] = ip.to_u16!
              if load_u32_le(s + candidate) == cur_u32
                found = true
                break
              end
              ip = ip_next
              cur_u32 = next_u32
            end

            break unless found

            if ip > next_emit
              d = emit_literal_fast(d, s + next_emit, ip &- next_emit)
            end

            done_block = false
            loop do
              base_ip = ip
              match_len = extend_match(s, candidate, ip, n)
              ip &+= match_len
              next_emit = ip
              d = emit_copy_ptr(d, base_ip &- candidate, match_len)
              if ip >= ip_limit
                done_block = true
                break
              end

              # Single 64-bit load covers s[ip-1 .. ip+6]
              x = load_u64_le(s + (ip &- 1))
              prev_u32 = x.to_u32!
              curr_u32 = (x >> 8).to_u32!
              table_ptr[hash_u32(prev_u32, shift)] = (ip &- 1).to_u16!
              h = hash_u32(curr_u32, shift)
              candidate = table_ptr[h].to_i32
              table_ptr[h] = ip.to_u16!
              if load_u32_le(s + candidate) != curr_u32
                ip &+= 1
                cur_u32 = (x >> 16).to_u32!
                next_hash = hash_u32(cur_u32, shift)
                break
              end
            end

            break if done_block
          end

          if next_emit < n
            d = emit_literal_slow(d, s + next_emit, n - next_emit)
          end
          d
        end

        private def decompress_body(
          s : Pointer(UInt8),
          s_end : Pointer(UInt8),
          d_base : Pointer(UInt8),
          ulen : Int32,
        ) : Nil
          d = d_base
          d_end = d_base + ulen

          while s < s_end
            tag = s.value
            s += 1
            tag_type = tag & 0x03_u8

            if tag_type == 0_u8
              len_code = (tag >> 2).to_i32
              lit_len = if len_code < 60
                          len_code + 1
                        else
                          extra_bytes = len_code - 59
                          raise Error.new("Truncated Snappy literal length") if s + extra_bytes > s_end
                          val = case extra_bytes
                                when 1 then s[0].to_i32
                                when 2 then s[0].to_i32 | (s[1].to_i32 << 8)
                                when 3 then s[0].to_i32 | (s[1].to_i32 << 8) | (s[2].to_i32 << 16)
                                else        (s[0].to_u32 | (s[1].to_u32 << 8) | (s[2].to_u32 << 16) | (s[3].to_u32 << 24)).to_i32
                                end
                          s += extra_bytes
                          val + 1
                        end
              raise Error.new("Truncated Snappy literal payload") if s + lit_len > s_end
              raise Error.new("Snappy literal exceeds uncompressed size") if d + lit_len > d_end
              if lit_len <= 16 && s + 16 <= s_end && d + 16 <= d_end
                Intrinsics.memcpy(d.as(Void*), s.as(Void*), 8_u64, false)
                if lit_len > 8
                  Intrinsics.memcpy((d + 8).as(Void*), (s + 8).as(Void*), 8_u64, false)
                end
              else
                Intrinsics.memcpy(d.as(Void*), s.as(Void*), lit_len.to_u64, false)
              end
              s += lit_len
              d += lit_len
            elsif tag_type == 1_u8
              raise Error.new("Truncated Snappy copy-1") if s >= s_end
              copy_len = ((tag >> 2) & 0x07_u8).to_i32 + 4
              offset = (((tag & 0xE0_u8).to_i32) << 3) | s.value.to_i32
              s += 1
              d = copy_match_ptr(d_base, d, d_end, offset, copy_len)
            elsif tag_type == 2_u8
              raise Error.new("Truncated Snappy copy-2") if s + 2 > s_end
              copy_len = (tag >> 2).to_i32 + 1
              offset = s[0].to_i32 | (s[1].to_i32 << 8)
              s += 2
              d = copy_match_ptr(d_base, d, d_end, offset, copy_len)
            else
              raise Error.new("Truncated Snappy copy-4") if s + 4 > s_end
              copy_len = (tag >> 2).to_i32 + 1
              offset = (s[0].to_u32 |
                        (s[1].to_u32 << 8) |
                        (s[2].to_u32 << 16) |
                        (s[3].to_u32 << 24)).to_i32
              s += 4
              d = copy_match_ptr(d_base, d, d_end, offset, copy_len)
            end
          end

          out_len = (d - d_base).to_i32
          raise Error.new("Snappy output size mismatch: expected #{ulen}, got #{out_len}") unless out_len == ulen
        end

        @[AlwaysInline]
        private def copy_match_ptr(
          d_base : Pointer(UInt8),
          d : Pointer(UInt8),
          d_end : Pointer(UInt8),
          offset : Int32,
          copy_len : Int32,
        ) : Pointer(UInt8)
          raise Error.new("Invalid Snappy copy offset #{offset} at pos #{(d - d_base).to_i32}") if offset <= 0 || (d - d_base) < offset
          raise Error.new("Snappy copy exceeds uncompressed size") if d + copy_len > d_end
          src = d - offset
          if offset >= 8 && d + 16 <= d_end
            if copy_len <= 8
              Intrinsics.memcpy(d.as(Void*), src.as(Void*), 8_u64, false)
            elsif copy_len <= 16
              Intrinsics.memcpy(d.as(Void*), src.as(Void*), 8_u64, false)
              Intrinsics.memcpy((d + 8).as(Void*), (src + 8).as(Void*), 8_u64, false)
            else
              off = 0
              while off + 8 <= copy_len
                Intrinsics.memcpy((d + off).as(Void*), (src + off).as(Void*), 8_u64, false)
                off += 8
              end
              if off < copy_len
                Intrinsics.memcpy((d + copy_len - 8).as(Void*), (src + copy_len - 8).as(Void*), 8_u64, false)
              end
            end
          elsif offset >= copy_len
            Intrinsics.memcpy(d.as(Void*), src.as(Void*), copy_len.to_u64, false)
          elsif offset == 1
            Intrinsics.memset(d.as(Void*), src.value, copy_len.to_u64, false)
          else
            k = 0
            while k < copy_len
              d[k] = src[k]
              k += 1
            end
          end
          d + copy_len
        end

        @[AlwaysInline]
        private def load_u32_le(p : Pointer(UInt8)) : UInt32
          {% if flag?(:big_endian) %}
            p[0].to_u32 | (p[1].to_u32 << 8) | (p[2].to_u32 << 16) | (p[3].to_u32 << 24)
          {% else %}
            val = 0_u32
            Intrinsics.memcpy(pointerof(val).as(Void*), p.as(Void*), 4_u64, false)
            val
          {% end %}
        end

        @[AlwaysInline]
        private def load_u64_le(p : Pointer(UInt8)) : UInt64
          {% if flag?(:big_endian) %}
            load_u32_le(p).to_u64 | (load_u32_le(p + 4).to_u64 << 32)
          {% else %}
            val = 0_u64
            Intrinsics.memcpy(pointerof(val).as(Void*), p.as(Void*), 8_u64, false)
            val
          {% end %}
        end

        @[AlwaysInline]
        private def extend_match(s : Pointer(UInt8), candidate : Int32, ip : Int32, n : Int32) : Int32
          match_len = 4
          {% unless flag?(:big_endian) %}
            limit8 = n &- 8
            while (ip &+ match_len) <= limit8
              diff = load_u64_le(s + (candidate &+ match_len)) ^ load_u64_le(s + (ip &+ match_len))
              if diff == 0_u64
                match_len &+= 8
              else
                return match_len &+ (diff.trailing_zeros_count >> 3).to_i32!
              end
            end
          {% end %}
          while (ip &+ match_len) < n && s[candidate &+ match_len] == s[ip &+ match_len]
            match_len &+= 1
          end
          match_len
        end

        @[AlwaysInline]
        private def emit_literal_fast(d : Pointer(UInt8), lit : Pointer(UInt8), len : Int32) : Pointer(UInt8)
          n = len &- 1
          if n < 60
            d.value = (n << 2).to_u8!
            d += 1
            if len <= 16
              # Caller guarantees lit + 16 <= block_end and dst has >= 32 bytes margin
              Intrinsics.memcpy(d.as(Void*), lit.as(Void*), 8_u64, false)
              if len > 8
                Intrinsics.memcpy((d + 8).as(Void*), (lit + 8).as(Void*), 8_u64, false)
              end
              return d + len
            end
          elsif n < (1 << 8)
            d[0] = (60 << 2).to_u8!
            d[1] = n.to_u8!
            d += 2
          elsif n < (1 << 16)
            d[0] = (61 << 2).to_u8!
            d[1] = n.to_u8!
            d[2] = (n >> 8).to_u8!
            d += 3
          elsif n < (1 << 24)
            d[0] = (62 << 2).to_u8!
            d[1] = n.to_u8!
            d[2] = (n >> 8).to_u8!
            d[3] = (n >> 16).to_u8!
            d += 4
          else
            d[0] = (63 << 2).to_u8!
            d[1] = n.to_u8!
            d[2] = (n >> 8).to_u8!
            d[3] = (n >> 16).to_u8!
            d[4] = (n >> 24).to_u8!
            d += 5
          end
          Intrinsics.memcpy(d.as(Void*), lit.as(Void*), len.to_u64, false)
          d + len
        end

        @[AlwaysInline]
        private def emit_literal_slow(d : Pointer(UInt8), lit : Pointer(UInt8), len : Int32) : Pointer(UInt8)
          return d if len == 0
          n = len &- 1
          if n < 60
            d.value = (n << 2).to_u8!
            d += 1
          elsif n < (1 << 8)
            d[0] = (60 << 2).to_u8!
            d[1] = n.to_u8!
            d += 2
          elsif n < (1 << 16)
            d[0] = (61 << 2).to_u8!
            d[1] = n.to_u8!
            d[2] = (n >> 8).to_u8!
            d += 3
          elsif n < (1 << 24)
            d[0] = (62 << 2).to_u8!
            d[1] = n.to_u8!
            d[2] = (n >> 8).to_u8!
            d[3] = (n >> 16).to_u8!
            d += 4
          else
            d[0] = (63 << 2).to_u8!
            d[1] = n.to_u8!
            d[2] = (n >> 8).to_u8!
            d[3] = (n >> 16).to_u8!
            d[4] = (n >> 24).to_u8!
            d += 5
          end
          Intrinsics.memcpy(d.as(Void*), lit.as(Void*), len.to_u64, false)
          d + len
        end

        @[AlwaysInline]
        private def emit_copy_ptr(d : Pointer(UInt8), offset : Int32, length : Int32) : Pointer(UInt8)
          if length <= 11 && offset < 2048
            d[0] = 1_u8 | (((length &- 4) << 2).to_u8!) | (((offset >> 8) << 5).to_u8!)
            d[1] = offset.to_u8!
            return d + 2
          end
          rem = length
          while rem >= 68
            d = emit_copy_2_ptr(d, offset, 64)
            rem &-= 64
          end
          if rem > 64
            d = emit_copy_2_ptr(d, offset, 60)
            rem &-= 60
          end
          if rem >= 4 && rem <= 11 && offset < 2048
            d[0] = 1_u8 | (((rem &- 4) << 2).to_u8!) | (((offset >> 8) << 5).to_u8!)
            d[1] = offset.to_u8!
            d + 2
          else
            emit_copy_2_ptr(d, offset, rem)
          end
        end

        @[AlwaysInline]
        private def emit_copy_2_ptr(d : Pointer(UInt8), offset : Int32, length : Int32) : Pointer(UInt8)
          d[0] = 2_u8 | (((length &- 1) << 2).to_u8!)
          d[1] = offset.to_u8!
          d[2] = (offset >> 8).to_u8!
          d + 3
        end

        @[AlwaysInline]
        private def read_uvarint_ptr(s : Pointer(UInt8), s_end : Pointer(UInt8)) : {UInt64, Pointer(UInt8)}
          res = 0_u64
          shift = 0
          p = s
          loop do
            raise Error.new("Unexpected EOF in Snappy varint") if p >= s_end
            b = p.value
            p += 1
            res |= ((b & 0x7F_u8).to_u64 << shift)
            return {res, p} if (b & 0x80_u8) == 0_u8
            shift += 7
            raise Error.new("Snappy varint overflow") if shift >= 64
          end
        end

        @[AlwaysInline]
        private def write_uvarint_ptr(d : Pointer(UInt8), v : UInt64) : Pointer(UInt8)
          n = v
          p = d
          while n >= 0x80_u64
            p.value = ((n & 0x7F_u64) | 0x80_u64).to_u8
            p += 1
            n >>= 7
          end
          p.value = n.to_u8
          p + 1
        end
      end
    end
  end
end
