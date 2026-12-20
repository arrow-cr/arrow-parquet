require "compress/gzip"
require "json"
require "querious-bloom"
require "./metadata"
require "./codecs"
require "querious-engine"

module Querious
  module IOFormat
    module Parquet
      # RLE / Bit-Packed Hybrid encoder & decoder for Parquet definition levels
      # (bit_width = 1 for flat nullable columns, per Parquet format specification).
      module RleDefLevels
        extend self

        # Writes 4-byte LE length prefix + RLE-encoded definition levels (`1` = valid, `0` = null).
        def encode(col : Columnar::ColumnArray, io : IO) : Nil
          len = col.length
          if len == 0
            io.write_bytes(0_i32, IO::ByteFormat::LittleEndian)
            return
          end
          nc = col.null_count
          if nc == 0 || nc == len
            # Fast zero-allocation single RLE run
            buf = uninitialized StaticArray(UInt8, 16)
            pos = write_uvarint_buf(buf.to_unsafe, len.to_u64 << 1)
            buf[pos] = nc == 0 ? 1_u8 : 0_u8
            pos += 1
            io.write_bytes(pos.to_i32, IO::ByteFormat::LittleEndian)
            io.write(Bytes.new(buf.to_unsafe, pos))
            return
          end

          if io.is_a?(IO::Memory)
            len_pos = io.pos
            io.write_bytes(0_i32, IO::ByteFormat::LittleEndian)
            payload_start = io.pos
            encode_runs_to_io(col, io)
            payload_len = (io.pos - payload_start).to_i32
            Intrinsics.memcpy((io.buffer + len_pos).as(Void*), pointerof(payload_len).as(Void*), 4_u64, false)
            return
          end

          bytes = encode_raw(col)
          io.write_bytes(bytes.size.to_i32, IO::ByteFormat::LittleEndian)
          io.write(bytes) if bytes.size > 0
        end

        # Returns raw (unprefixed, e.g. DataPageV2) RLE-encoded definition levels (`1` = valid, `0` = null).
        def encode_raw(col : Columnar::ColumnArray) : Bytes
          len = col.length
          return Bytes.empty if len == 0
          nc = col.null_count
          if nc == 0 || nc == len
            buf = Bytes.new(12)
            pos = write_uvarint_buf(buf.to_unsafe, len.to_u64 << 1)
            buf[pos] = nc == 0 ? 1_u8 : 0_u8
            return buf[0, pos + 1]
          end

          payload = IO::Memory.new(Math.max(32, len // 4))
          encode_runs_to_io(col, payload)
          payload.to_slice
        end

        private def encode_runs_to_io(col : Columnar::ColumnArray, payload : IO) : Nil
          len = col.length
          run_buf = uninitialized StaticArray(UInt8, 512)
          rb_ptr = run_buf.to_unsafe
          rb_pos = 0
          if (v = col.validity) && v.bit_offset == 0
            words = v.buffer.as_ptr(UInt64)
            i = 0
            while i < len
              cur_bit = ((words[i >> 6] >> (i & 63)) & 1_u64) != 0_u64
              run_start = i
              while i < len
                bit_off = i & 63
                avail = Math.min(64 - bit_off, len - i)
                shifted = words[i >> 6] >> bit_off
                tz = (cur_bit ? ~shifted : shifted).trailing_zeros_count.to_i32
                if tz < avail
                  i += tz
                  break
                end
                i += avail
              end
              if rb_pos + 12 > 512
                payload.write(Bytes.new(rb_ptr, rb_pos))
                rb_pos = 0
              end
              rb_pos += write_uvarint_buf(rb_ptr + rb_pos, (i - run_start).to_u64 << 1)
              rb_ptr[rb_pos] = cur_bit ? 1_u8 : 0_u8
              rb_pos += 1
            end
          else
            cur_val = col.valid?(0) ? 1_u8 : 0_u8
            run_len = 1
            (1...len).each do |i|
              v_bit = col.valid?(i) ? 1_u8 : 0_u8
              if v_bit == cur_val
                run_len += 1
              else
                if rb_pos + 12 > 512
                  payload.write(Bytes.new(rb_ptr, rb_pos))
                  rb_pos = 0
                end
                rb_pos += write_uvarint_buf(rb_ptr + rb_pos, run_len.to_u64 << 1)
                rb_ptr[rb_pos] = cur_val
                rb_pos += 1
                cur_val = v_bit
                run_len = 1
              end
            end
            if rb_pos + 12 > 512
              payload.write(Bytes.new(rb_ptr, rb_pos))
              rb_pos = 0
            end
            rb_pos += write_uvarint_buf(rb_ptr + rb_pos, run_len.to_u64 << 1)
            rb_ptr[rb_pos] = cur_val
            rb_pos += 1
          end
          payload.write(Bytes.new(rb_ptr, rb_pos)) if rb_pos > 0
        end

        # Decodes 4-byte LE length-prefixed RLE / Bit-Packed definition levels into a `ValidityBitmap?`.
        # Returns `{validity_bitmap, non_null_count}`.
        def decode(io : IO, num_values : Int32, pool : Columnar::MemoryPool) : {Columnar::ValidityBitmap?, Int32}
          byte_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          if io.is_a?(IO::Memory)
            pos = io.pos
            raise Error.new("Unexpected EOF reading RLE def levels") if pos + byte_len > io.bytesize
            raw = Bytes.new(io.buffer + pos, byte_len)
            io.pos = pos + byte_len
            decode_raw(raw, num_values, pool)
          else
            raw = Bytes.new(byte_len)
            io.read_fully(raw) if byte_len > 0
            decode_raw(raw, num_values, pool)
          end
        end

        # Decodes 4-byte LE length-prefixed RLE / Bit-Packed definition levels directly from `data` at `offset`.
        # Returns `{validity_bitmap, non_null_count, next_offset}`.
        def decode_from_bytes(data : Bytes, offset : Int32, num_values : Int32, pool : Columnar::MemoryPool) : {Columnar::ValidityBitmap?, Int32, Int32}
          raise Error.new("Unexpected EOF reading RLE def level length") if offset + 4 > data.size
          byte_len = 0_i32
          Intrinsics.memcpy(pointerof(byte_len).as(Void*), (data.to_unsafe + offset).as(Void*), 4_u64, false)
          start = offset + 4
          raise Error.new("Unexpected EOF reading RLE def levels") if byte_len < 0 || start + byte_len > data.size
          validity, non_null = decode_raw(Bytes.new(data.to_unsafe + start, byte_len), num_values, pool)
          {validity, non_null, start + byte_len}
        end

        # Decodes raw (unprefixed, e.g. DataPageV2) RLE / Bit-Packed definition levels.
        # Returns `{validity_bitmap, non_null_count}`.
        def decode_raw(raw : Bytes, num_values : Int32, pool : Columnar::MemoryPool) : {Columnar::ValidityBitmap?, Int32}
          return {nil, 0} if num_values == 0
          byte_len = raw.size
          ptr = raw.to_unsafe
          pos = 0

          # Fast path: single RLE run covering all values (zero allocation for all-valid!)
          if pos < byte_len
            header, next_pos = read_uvarint_ptr(ptr, pos, byte_len)
            if (header & 1_u64) == 0_u64
              count = (header >> 1).to_i32
              val_byte = next_pos < byte_len ? ptr[next_pos] : 0_u8
              if count >= num_values
                if val_byte != 0_u8
                  return {nil, num_values}
                else
                  return {Columnar::ValidityBitmap.new_filled(num_values, false, pool), 0}
                end
              end
            end
          end

          words = Columnar::ValidityBitmap.words_for_bits(num_values)
          buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
          dst = buf.data_ptr
          decoded = 0
          valid_count = 0

          begin
            while decoded < num_values && pos < byte_len
              header, pos = read_uvarint_ptr(ptr, pos, byte_len)
              if (header & 1_u64) == 0_u64
                # RLE run: count = header >> 1, followed by 1 byte value (bit_width = 1)
                count = (header >> 1).to_i32
                val = (pos < byte_len ? ptr[pos] : 0_u8) != 0_u8
                pos += 1 if pos < byte_len
                take = Math.min(count, num_values - decoded)
                if val && take > 0
                  set_bits_range(dst, decoded, take)
                  valid_count += take
                end
                decoded += take
              else
                # Bit-packed run: (header >> 1) groups of 8 values
                groups = (header >> 1).to_i32
                if (decoded & 7) == 0
                  avail_bytes = Math.min(groups, byte_len - pos)
                  max_full_bytes = (num_values - decoded) >> 3
                  bulk_bytes = Math.min(avail_bytes, max_full_bytes)
                  if bulk_bytes > 0
                    Columnar::AlignedLibC.memcpy((dst + (decoded >> 3)).as(Void*), (ptr + pos).as(Void*), bulk_bytes.to_u64)
                    bulk_bytes.times do |k|
                      valid_count += ptr[pos + k].popcount.to_i32
                    end
                    decoded += bulk_bytes * 8
                    pos += bulk_bytes
                  end
                  rem_groups = groups - bulk_bytes
                  rem_groups.times do
                    byte = pos < byte_len ? ptr[pos] : 0_u8
                    pos += 1 if pos < byte_len
                    8.times do |bit|
                      break if decoded >= num_values
                      if ((byte >> bit) & 1_u8) != 0_u8
                        dst[decoded >> 3] |= (1_u8 << (decoded & 7))
                        valid_count += 1
                      end
                      decoded += 1
                    end
                  end
                else
                  groups.times do
                    byte = pos < byte_len ? ptr[pos] : 0_u8
                    pos += 1 if pos < byte_len
                    8.times do |bit|
                      break if decoded >= num_values
                      if ((byte >> bit) & 1_u8) != 0_u8
                        dst[decoded >> 3] |= (1_u8 << (decoded & 7))
                        valid_count += 1
                      end
                      decoded += 1
                    end
                  end
                end
              end
            end

            if valid_count == num_values
              buf.release
              {nil, num_values}
            else
              {Columnar::ValidityBitmap.new(buf, 0, num_values, num_values - valid_count), valid_count}
            end
          rescue ex
            buf.release
            raise ex
          end
        end

        @[AlwaysInline]
        private def set_bits_range(dst : Pointer(UInt8), start_bit : Int32, count : Int32) : Nil
          pos = start_bit
          rem = count
          # Leading partial byte
          bit_off = pos & 7
          if bit_off != 0
            n = Math.min(8 - bit_off, rem)
            mask = (((1_u32 << n) - 1_u32) << bit_off).to_u8
            dst[pos >> 3] |= mask
            pos += n
            rem -= n
          end
          # Full bytes via memset
          full_bytes = rem >> 3
          if full_bytes > 0
            Columnar::AlignedLibC.memset((dst + (pos >> 3)).as(Void*), 0xFF, full_bytes.to_u64)
            pos += full_bytes << 3
            rem -= full_bytes << 3
          end
          # Trailing partial byte
          if rem > 0
            dst[pos >> 3] |= ((1_u32 << rem) - 1_u32).to_u8
          end
        end

        @[AlwaysInline]
        private def write_uvarint_buf(dst : Pointer(UInt8), v : UInt64) : Int32
          n = v
          pos = 0
          loop do
            b = (n & 0x7F_u64).to_u8
            n >>= 7
            if n != 0_u64
              dst[pos] = b | 0x80_u8
              pos += 1
            else
              dst[pos] = b
              return pos + 1
            end
          end
        end

        @[AlwaysInline]
        private def read_uvarint_ptr(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : {UInt64, Int32}
          raise Error.new("Unexpected EOF in RLE varint") if pos >= limit
          b0 = ptr[pos]
          return {b0.to_u64, pos + 1} if (b0 & 0x80_u8) == 0_u8
          res = (b0 & 0x7F_u8).to_u64
          shift = 7
          i = pos + 1
          loop do
            raise Error.new("Unexpected EOF in RLE varint") if i >= limit
            b = ptr[i]
            i += 1
            res |= ((b & 0x7F_u8).to_u64 << shift)
            break if (b & 0x80_u8) == 0_u8
            shift += 7
          end
          {res, i}
        end

        # Decodes arbitrary bit-width RLE/Bit-Packed hybrid dictionary indices
        # (`PLAIN_DICTIONARY` / `RLE_DICTIONARY` payload after the 1-byte bit_width).
        def decode_rle_hybrid_indices(io : IO, bit_width : Int32, count : Int32) : Array(UInt32)
          result = Array(UInt32).new(count)
          return result if count <= 0
          if bit_width == 0
            count.times { result << 0_u32 }
            return result
          end

          byte_width = (bit_width + 7) // 8
          mask = bit_width == 32 ? 0xFFFF_FFFF_u64 : ((1_u64 << bit_width) - 1_u64)

          while result.size < count
            header = read_uvarint(io)
            if (header & 1_u64) == 0_u64
              # RLE run
              run_len = (header >> 1).to_i32
              val = 0_u32
              byte_width.times do |k|
                b = io.read_byte || 0_u8
                val |= (b.to_u32 << (k * 8))
              end
              take = Math.min(run_len, count - result.size)
              take.times { result << val }
            else
              # Bit-packed run: (header >> 1) groups of 8 values
              groups = (header >> 1).to_i32
              num_bytes = groups * bit_width
              buf = Bytes.new(num_bytes)
              io.read_fully(buf) if num_bytes > 0
              bit_pos = 0
              total_vals = groups * 8
              total_vals.times do
                break if result.size >= count
                val = 0_u64
                bits_read = 0
                while bits_read < bit_width
                  byte_idx = bit_pos >> 3
                  bit_off = bit_pos & 7
                  avail = Math.min(8 - bit_off, bit_width - bits_read)
                  chunk = ((buf[byte_idx].to_u64 >> bit_off) & ((1_u64 << avail) - 1_u64))
                  val |= (chunk << bits_read)
                  bit_pos += avail
                  bits_read += avail
                end
                result << (val & mask).to_u32
              end
            end
          end

          result
        end

        # Pointer-based RLE/Bit-Packed hybrid dictionary index decoder writing directly
        # into `out_ptr` (capacity >= `count`), avoiding per-run `Bytes` and `IO::Memory` allocations.
        def decode_rle_hybrid_indices_bytes(
          data : Bytes,
          offset : Int32,
          bit_width : Int32,
          count : Int32,
          out_ptr : Pointer(UInt32),
        ) : Nil
          return if count <= 0
          if bit_width == 0
            Intrinsics.memset(out_ptr.as(Void*), 0_u8, (count * sizeof(UInt32)).to_u64, false)
            return
          end

          ptr = data.to_unsafe
          limit = data.size
          pos = offset
          out_i = 0
          byte_width = (bit_width + 7) // 8
          mask = bit_width == 32 ? 0xFFFF_FFFF_u64 : ((1_u64 << bit_width) - 1_u64)

          while out_i < count
            header, pos = read_uvarint_ptr(ptr, pos, limit)
            if (header & 1_u64) == 0_u64
              # RLE run
              run_len = (header >> 1).to_i32
              val = 0_u32
              k = 0
              while k < byte_width
                b = pos < limit ? ptr[pos] : 0_u8
                pos += 1 if pos < limit
                val |= (b.to_u32 << (k * 8))
                k += 1
              end
              take = Math.min(run_len, count - out_i)
              t = 0
              while t < take
                out_ptr[out_i + t] = val
                t += 1
              end
              out_i += take
            else
              # Bit-packed run: (header >> 1) groups of 8 values
              groups = (header >> 1).to_i32
              num_bytes = groups * bit_width
              raise Error.new("Unexpected EOF in RLE bit-packed dictionary indices") if pos + num_bytes > limit
              bp = ptr + pos
              pos += num_bytes

              if bit_width <= 8
                # Each group of 8 values fits in <= 8 bytes (a single UInt64!)
                g = 0
                while g < groups && out_i < count
                  grp_ptr = bp + g * bit_width
                  word = 0_u64
                  b_i = 0
                  while b_i < bit_width
                    word |= grp_ptr[b_i].to_u64 << (b_i * 8)
                    b_i += 1
                  end
                  rem = count - out_i
                  if rem >= 8
                    out_ptr[out_i] = (word & mask).to_u32
                    out_ptr[out_i + 1] = ((word >> bit_width) & mask).to_u32
                    out_ptr[out_i + 2] = ((word >> (bit_width * 2)) & mask).to_u32
                    out_ptr[out_i + 3] = ((word >> (bit_width * 3)) & mask).to_u32
                    out_ptr[out_i + 4] = ((word >> (bit_width * 4)) & mask).to_u32
                    out_ptr[out_i + 5] = ((word >> (bit_width * 5)) & mask).to_u32
                    out_ptr[out_i + 6] = ((word >> (bit_width * 6)) & mask).to_u32
                    out_ptr[out_i + 7] = ((word >> (bit_width * 7)) & mask).to_u32
                    out_i += 8
                  else
                    v_i = 0
                    while v_i < rem
                      out_ptr[out_i + v_i] = ((word >> (bit_width * v_i)) & mask).to_u32
                      v_i += 1
                    end
                    out_i += rem
                  end
                  g += 1
                end
              else
                bit_pos = 0
                total_vals = groups * 8
                v_i = 0
                while v_i < total_vals && out_i < count
                  val = 0_u64
                  bits_read = 0
                  while bits_read < bit_width
                    byte_idx = bit_pos >> 3
                    bit_off = bit_pos & 7
                    avail = Math.min(8 - bit_off, bit_width - bits_read)
                    chunk = ((bp[byte_idx].to_u64 >> bit_off) & ((1_u64 << avail) - 1_u64))
                    val |= (chunk << bits_read)
                    bit_pos += avail
                    bits_read += avail
                  end
                  out_ptr[out_i] = (val & mask).to_u32
                  out_i += 1
                  v_i += 1
                end
              end
            end
          end
        end

        # Encodes dictionary indices in Parquet RLE/Bit-Packed hybrid format
        # (leading 1-byte `bit_width` followed by RLE runs).
        def encode_rle_hybrid_indices(indices : Array(UInt32), bit_width : Int32, io : IO) : Nil
          io.write_byte(bit_width.to_u8)
          return if indices.empty?
          byte_width = (bit_width + 7) // 8
          i = 0
          while i < indices.size
            val = indices[i]
            run_len = 1
            while i + run_len < indices.size && indices[i + run_len] == val
              run_len += 1
            end
            write_uvarint(io, run_len.to_u64 << 1)
            byte_width.times do |k|
              io.write_byte(((val >> (k * 8)) & 0xFF_u32).to_u8)
            end
            i += run_len
          end
        end

        private def write_rle_run(io : IO, count : Int32, value : UInt8) : Nil
          write_uvarint(io, (count.to_u64 << 1))
          io.write_byte(value)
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

        private def read_uvarint(io : IO) : UInt64
          res = 0_u64
          shift = 0
          loop do
            b = io.read_byte || raise Error.new("Unexpected EOF in RLE varint")
            res |= ((b & 0x7F_u8).to_u64 << shift)
            break if (b & 0x80_u8) == 0_u8
            shift += 7
          end
          res
        end
      end

      # PLAIN encoding/decoding + column min/max statistics computation.
      module PlainCodec
        extend self

        def encode_column(col : Columnar::ColumnArray, io : IO) : ColumnStatistics
          len = col.length
          null_c = col.null_count.to_i64
          case col
          when Columnar::Int8Array
            encode_int_as_i32_stats(col, io, null_c)
          when Columnar::Int16Array
            encode_int_as_i32_stats(col, io, null_c)
          when Columnar::Int32Array
            encode_prim_stats(col, Int32, io, null_c)
          when Columnar::Int64Array
            encode_prim_stats(col, Int64, io, null_c)
          when Columnar::UInt8Array
            encode_int_as_i32_stats(col, io, null_c)
          when Columnar::UInt16Array
            encode_int_as_i32_stats(col, io, null_c)
          when Columnar::UInt32Array
            encode_u32_as_i32_stats(col, io, null_c)
          when Columnar::UInt64Array
            encode_u64_as_i64_stats(col, io, null_c)
          when Columnar::Float32Array
            encode_prim_stats(col, Float32, io, null_c)
          when Columnar::Float64Array
            encode_prim_stats(col, Float64, io, null_c)
          when Columnar::ListArray
            encode_list_as_json(col, io, null_c)
          when Columnar::BooleanArray
            # PLAIN boolean = bit-packed non-null values (LSB first)
            if null_c == 0_i64 && col.values.bit_offset == 0
              byte_len = Columnar::ValidityBitmap.bytes_for_bits(len)
              io.write(Bytes.new(col.values.buffer.data_ptr, byte_len)) if byte_len > 0
              if len == 0
                ColumnStatistics.new(nil, nil, 0_i64)
              else
                tc = col.true_count
                min_b = tc == len
                max_b = tc > 0
                ColumnStatistics.new(Bytes[min_b ? 1_u8 : 0_u8], Bytes[max_b ? 1_u8 : 0_u8], 0_i64)
              end
            else
              out_buf = uninitialized StaticArray(UInt8, 512)
              out_pos = 0
              cur_byte = 0_u8
              bit_pos = 0
              has_val = false
              min_b = true
              max_b = false
              validity = col.validity
              vals = col.values
              v_zero = !validity.nil? && validity.bit_offset == 0
              v_bytes = validity ? validity.buffer.data_ptr : Pointer(UInt8).null
              val_zero = vals.bit_offset == 0
              val_bytes = vals.buffer.data_ptr
              len.times do |i|
                if validity
                  is_valid = v_zero ? (((v_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : validity.valid?(i)
                  next unless is_valid
                end
                v = val_zero ? (((val_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : vals.valid?(i)
                has_val = true
                min_b = false unless v
                max_b = true if v
                cur_byte |= (1_u8 << bit_pos) if v
                bit_pos += 1
                if bit_pos == 8
                  out_buf[out_pos] = cur_byte
                  out_pos += 1
                  cur_byte = 0_u8
                  bit_pos = 0
                  if out_pos == 512
                    io.write(out_buf.to_slice)
                    out_pos = 0
                  end
                end
              end
              if bit_pos > 0
                out_buf[out_pos] = cur_byte
                out_pos += 1
              end
              io.write(Bytes.new(out_buf.to_unsafe, out_pos)) if out_pos > 0
              ColumnStatistics.new(
                has_val ? Bytes[min_b ? 1_u8 : 0_u8] : nil,
                has_val ? Bytes[max_b ? 1_u8 : 0_u8] : nil,
                null_c
              )
            end
          when Columnar::Utf8ViewArray, Columnar::BinaryViewArray
            has_val = false
            min_ptr = Pointer(UInt8).null
            min_len = 0
            max_ptr = Pointer(UInt8).null
            max_len = 0
            vptr = col.views_ptr
            buf_ptrs = col.data_buffers.map(&.data_ptr)
            bptrs = buf_ptrs.to_unsafe
            validity = col.validity
            has_nulls = null_c > 0_i64 && !validity.nil?
            str_buf = uninitialized StaticArray(UInt8, 4096)
            out_ptr = str_buf.to_unsafe
            out_pos = 0
            if !has_nulls
              len.times do |i|
                vp = vptr + i
                slen = vp.value.length
                src = if slen <= Columnar::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end
                needed = 4 + slen
                if needed <= 4096
                  if out_pos + needed > 4096
                    io.write(Bytes.new(out_ptr, out_pos))
                    out_pos = 0
                  end
                  slen_i32 = slen.to_i32
                  Intrinsics.memcpy((out_ptr + out_pos).as(Void*), pointerof(slen_i32).as(Void*), 4_u64, false)
                  out_pos += 4
                  if slen > 0
                    Intrinsics.memcpy((out_ptr + out_pos).as(Void*), src.as(Void*), slen.to_u64, false)
                    out_pos += slen
                  end
                else
                  if out_pos > 0
                    io.write(Bytes.new(out_ptr, out_pos))
                    out_pos = 0
                  end
                  io.write_bytes(slen.to_i32, IO::ByteFormat::LittleEndian)
                  io.write(Bytes.new(src, slen))
                end
                if !has_val
                  min_ptr = src; min_len = slen
                  max_ptr = src; max_len = slen
                  has_val = true
                elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                  min_ptr = src; min_len = slen
                elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                  max_ptr = src; max_len = slen
                end
              end
            else
              val_bm = validity.not_nil!
              v_zero = val_bm.bit_offset == 0
              v_bytes = val_bm.buffer.data_ptr
              len.times do |i|
                is_valid = v_zero ? (((v_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : val_bm.valid?(i)
                next unless is_valid
                vp = vptr + i
                slen = vp.value.length
                src = if slen <= Columnar::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end
                needed = 4 + slen
                if needed <= 4096
                  if out_pos + needed > 4096
                    io.write(Bytes.new(out_ptr, out_pos))
                    out_pos = 0
                  end
                  slen_i32 = slen.to_i32
                  Intrinsics.memcpy((out_ptr + out_pos).as(Void*), pointerof(slen_i32).as(Void*), 4_u64, false)
                  out_pos += 4
                  if slen > 0
                    Intrinsics.memcpy((out_ptr + out_pos).as(Void*), src.as(Void*), slen.to_u64, false)
                    out_pos += slen
                  end
                else
                  if out_pos > 0
                    io.write(Bytes.new(out_ptr, out_pos))
                    out_pos = 0
                  end
                  io.write_bytes(slen.to_i32, IO::ByteFormat::LittleEndian)
                  io.write(Bytes.new(src, slen))
                end
                if !has_val
                  min_ptr = src; min_len = slen
                  max_ptr = src; max_len = slen
                  has_val = true
                elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                  min_ptr = src; min_len = slen
                elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                  max_ptr = src; max_len = slen
                end
              end
            end
            io.write(Bytes.new(out_ptr, out_pos)) if out_pos > 0
            ColumnStatistics.new(
              has_val ? copy_bytes(Bytes.new(min_ptr, min_len)) : nil,
              has_val ? copy_bytes(Bytes.new(max_ptr, max_len)) : nil,
              null_c
            )
          else
            raise UnsupportedError.new("Parquet PLAIN encoder does not support #{col.class}")
          end
        end

        def decode_column(
          io : IO,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::ColumnArray
          if io.is_a?(IO::Memory)
            pos = io.pos
            avail = io.bytesize - pos
            slice = avail > 0 ? Bytes.new(io.buffer + pos, avail) : Bytes.empty
            col, consumed = decode_column_bytes(slice, dt, num_values, validity, pool)
            io.pos = pos + consumed
            return col
          end

          case dt.kind
          when .int8?
            decode_i32_to_small(io, Int8, dt, num_values, validity, pool)
          when .int16?
            decode_i32_to_small(io, Int16, dt, num_values, validity, pool)
          when .int32?, .date32?
            decode_prim(io, Int32, dt, num_values, validity, pool)
          when .int64?, .timestamp?, .duration?
            decode_prim(io, Int64, dt, num_values, validity, pool)
          when .uint8?
            decode_i32_to_small(io, UInt8, dt, num_values, validity, pool)
          when .uint16?
            decode_i32_to_small(io, UInt16, dt, num_values, validity, pool)
          when .uint32?
            decode_prim(io, UInt32, dt, num_values, validity, pool)
          when .uint64?
            decode_prim(io, UInt64, dt, num_values, validity, pool)
          when .float32?
            decode_prim(io, Float32, dt, num_values, validity, pool)
          when .float64?
            decode_prim(io, Float64, dt, num_values, validity, pool)
          when .list?
            decode_list_from_json(io, dt, num_values, validity, pool)
          when .boolean?
            words = Columnar::ValidityBitmap.words_for_bits(num_values)
            val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
            dst = val_buf.data_ptr
            cur_byte = 0_u8
            bit_pos = 8
            num_values.times do |i|
              next if validity && validity.null?(i)
              if bit_pos == 8
                cur_byte = io.read_byte || 0_u8
                bit_pos = 0
              end
              if ((cur_byte >> bit_pos) & 1_u8) != 0_u8
                dst[i >> 3] |= (1_u8 << (i & 7))
              end
              bit_pos += 1
            end
            Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, num_values), validity, num_values)
          when .utf8_view?, .binary_view?
            builder = Columnar::Utf8ViewArrayBuilder.new(num_values, pool: pool)
            begin
              num_values.times do |i|
                if validity && validity.null?(i)
                  builder.append_null
                else
                  slen = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
                  if slen > 0
                    tmp = Bytes.new(slen)
                    io.read_fully(tmp)
                    builder.append_bytes(tmp)
                  else
                    builder.append_bytes(Bytes.empty)
                  end
                end
              end
              validity.try(&.release)
              utf8 = builder.finish
              if dt.kind.binary_view?
                begin
                  SchemaEvolution::BinaryViewNullArray.new(
                    utf8.views.retain,
                    utf8.data_buffers.map(&.retain),
                    utf8.length,
                    utf8.validity.try(&.retain),
                  )
                ensure
                  utf8.release
                end
              else
                utf8
              end
            rescue ex
              builder.release
              raise ex
            end
          else
            raise UnsupportedError.new("Parquet PLAIN decoder does not support #{dt}")
          end
        end

        # Direct pointer-based PLAIN column decoder avoiding per-row IO calls and GC allocations.
        # Returns `{column_array, bytes_consumed}`.
        def decode_column_bytes(
          data : Bytes,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : {Columnar::ColumnArray, Int32}
          case dt.kind
          when .int8?
            decode_i32_to_small_bytes(data, Int8, dt, num_values, validity, pool)
          when .int16?
            decode_i32_to_small_bytes(data, Int16, dt, num_values, validity, pool)
          when .int32?, .date32?
            decode_prim_bytes(data, Int32, dt, num_values, validity, pool)
          when .int64?, .timestamp?, .duration?
            decode_prim_bytes(data, Int64, dt, num_values, validity, pool)
          when .uint8?
            decode_i32_to_small_bytes(data, UInt8, dt, num_values, validity, pool)
          when .uint16?
            decode_i32_to_small_bytes(data, UInt16, dt, num_values, validity, pool)
          when .uint32?
            decode_prim_bytes(data, UInt32, dt, num_values, validity, pool)
          when .uint64?
            decode_prim_bytes(data, UInt64, dt, num_values, validity, pool)
          when .float32?
            decode_prim_bytes(data, Float32, dt, num_values, validity, pool)
          when .float64?
            decode_prim_bytes(data, Float64, dt, num_values, validity, pool)
          when .list?
            io = IO::Memory.new(data, writable: false)
            col = decode_list_from_json(io, dt, num_values, validity, pool)
            {col, io.pos}
          when .boolean?
            decode_boolean_bytes(data, num_values, validity, pool)
          when .utf8_view?, .binary_view?
            decode_utf8_view_bytes(data, dt, num_values, validity, pool)
          else
            raise UnsupportedError.new("Parquet PLAIN decoder does not support #{dt}")
          end
        end

        private def decode_prim_bytes(
          data : Bytes,
          type : T.class,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : {Columnar::PrimitiveArray(T), Int32} forall T
          elem_size = sizeof(T)
          if validity.nil?
            byte_len = num_values * elem_size
            raise IO::EOFError.new if byte_len > data.size
            buf = Columnar::AlignedBuffer.allocate(byte_len, pool: pool, zero: false)
            if byte_len > 0
              Columnar::AlignedLibC.memcpy(buf.data_ptr.as(Void*), data.to_unsafe.as(Void*), byte_len.to_u64)
            end
            {Columnar::PrimitiveArray(T).new(buf, num_values, nil, dt), byte_len}
          else
            non_null = num_values - validity.null_count
            needed_bytes = non_null * elem_size
            raise IO::EOFError.new if needed_bytes > data.size
            buf = Columnar::AlignedBuffer.allocate(num_values * elem_size, pool: pool, zero: true)
            dst = buf.as_ptr(T)
            src = data.to_unsafe
            pos = 0
            begin
              if validity.bit_offset == 0
                words = validity.buffer.as_ptr(UInt64)
                full_words = num_values >> 6
                full_words.times do |w_idx|
                  w = words[w_idx]
                  base = w_idx << 6
                  if w == 0xFFFF_FFFF_FFFF_FFFF_u64
                    chunk_bytes = 64 * elem_size
                    Columnar::AlignedLibC.memcpy((dst + base).as(Void*), (src + pos).as(Void*), chunk_bytes.to_u64)
                    pos += chunk_bytes
                  else
                    while w != 0_u64
                      tz = w.trailing_zeros_count
                      val = uninitialized T
                      Intrinsics.memcpy(pointerof(val).as(Void*), (src + pos).as(Void*), elem_size.to_u64, false)
                      dst[base + tz] = val
                      pos += elem_size
                      w &= w - 1_u64
                    end
                  end
                end
                rem_start = full_words << 6
                if rem_start < num_values
                  rem_bits = num_values - rem_start
                  w = words[full_words] & ((1_u64 << rem_bits) - 1_u64)
                  while w != 0_u64
                    tz = w.trailing_zeros_count
                    val = uninitialized T
                    Intrinsics.memcpy(pointerof(val).as(Void*), (src + pos).as(Void*), elem_size.to_u64, false)
                    dst[rem_start + tz] = val
                    pos += elem_size
                    w &= w - 1_u64
                  end
                end
              else
                num_values.times do |i|
                  next if validity.null?(i)
                  val = uninitialized T
                  Intrinsics.memcpy(pointerof(val).as(Void*), (src + pos).as(Void*), elem_size.to_u64, false)
                  dst[i] = val
                  pos += elem_size
                end
              end
              {Columnar::PrimitiveArray(T).new(buf, num_values, validity, dt), pos}
            rescue ex
              buf.release
              raise ex
            end
          end
        end

        private def decode_i32_to_small_bytes(
          data : Bytes,
          type : T.class,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : {Columnar::PrimitiveArray(T), Int32} forall T
          buf = Columnar::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
          dst = buf.as_ptr(T)
          src = data.to_unsafe
          src_len = data.size
          pos = 0
          begin
            num_values.times do |i|
              next if validity && validity.null?(i)
              raise IO::EOFError.new if pos + 4 > src_len
              raw = 0_i32
              Intrinsics.memcpy(pointerof(raw).as(Void*), (src + pos).as(Void*), 4_u64, false)
              pos += 4
              dst[i] = T.new!(raw)
            end
            {Columnar::PrimitiveArray(T).new(buf, num_values, validity, dt), pos}
          rescue ex
            buf.release
            raise ex
          end
        end

        private def decode_boolean_bytes(
          data : Bytes,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : {Columnar::BooleanArray, Int32}
          words = Columnar::ValidityBitmap.words_for_bits(num_values)
          val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
          dst = val_buf.data_ptr
          src = data.to_unsafe
          src_len = data.size
          if validity.nil?
            byte_len = Columnar::ValidityBitmap.bytes_for_bits(num_values)
            copy_len = Math.min(byte_len, src_len)
            Columnar::AlignedLibC.memcpy(dst.as(Void*), src.as(Void*), copy_len.to_u64) if copy_len > 0
            rem = num_values & 7
            if rem > 0 && byte_len > 0
              dst[byte_len - 1] &= ((1_u32 << rem) - 1_u32).to_u8
            end
            {Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, num_values), nil, num_values), copy_len}
          else
            pos = 0
            cur_byte = 0_u8
            bit_pos = 8
            v_zero = validity.bit_offset == 0
            v_bytes = validity.buffer.data_ptr
            num_values.times do |i|
              is_valid = v_zero ? (((v_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : validity.valid?(i)
              next unless is_valid
              if bit_pos == 8
                cur_byte = pos < src_len ? src[pos] : 0_u8
                pos += 1 if pos < src_len
                bit_pos = 0
              end
              if ((cur_byte >> bit_pos) & 1_u8) != 0_u8
                dst[i >> 3] |= (1_u8 << (i & 7))
              end
              bit_pos += 1
            end
            {Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, num_values), validity, num_values), pos}
          end
        end

        private def decode_utf8_view_bytes(
          data : Bytes,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : {Columnar::ColumnArray, Int32}
          views_buf = Columnar::AlignedBuffer.allocate(num_values.to_i64 * sizeof(Columnar::StringView), pool: pool, zero: false)
          views_ptr = views_buf.as_ptr(Columnar::StringView)
          out_buf : Columnar::AlignedBuffer? = nil
          out_ptr = Pointer(UInt8).null
          out_off = 0
          src = data.to_unsafe
          src_len = data.size
          pos = 0

          begin
            if validity.nil?
              i = 0
              while i < num_values
                raise IO::EOFError.new if pos + 4 > src_len
                slen = 0_i32
                Intrinsics.memcpy(pointerof(slen).as(Void*), (src + pos).as(Void*), 4_u64, false)
                pos += 4
                raise IO::EOFError.new if slen < 0 || pos + slen > src_len
                if slen <= Columnar::StringView::INLINE_MAX_LEN
                  views_ptr[i] = Columnar::StringView.make_inline(src + pos, slen)
                else
                  if out_buf.nil?
                    # All remaining out-of-line string payloads fit in `src_len - pos` bytes!
                    ob = Columnar::AlignedBuffer.allocate((src_len - pos).to_i64, pool: pool, zero: false)
                    out_buf = ob
                    out_ptr = ob.data_ptr
                  end
                  Intrinsics.memcpy((out_ptr + out_off).as(Void*), (src + pos).as(Void*), slen.to_u64, false)
                  views_ptr[i] = Columnar::StringView.make_outline(src + pos, slen, 0, out_off)
                  out_off += slen
                end
                pos += slen
                i += 1
              end
            else
              v_zero_off = validity.bit_offset == 0
              v_bytes = validity.buffer.data_ptr
              i = 0
              while i < num_values
                is_valid = v_zero_off ? (((v_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : validity.valid?(i)
                unless is_valid
                  views_ptr[i] = Columnar::StringView.new
                  i += 1
                  next
                end
                raise IO::EOFError.new if pos + 4 > src_len
                slen = 0_i32
                Intrinsics.memcpy(pointerof(slen).as(Void*), (src + pos).as(Void*), 4_u64, false)
                pos += 4
                raise IO::EOFError.new if slen < 0 || pos + slen > src_len
                if slen <= Columnar::StringView::INLINE_MAX_LEN
                  views_ptr[i] = Columnar::StringView.make_inline(src + pos, slen)
                else
                  if out_buf.nil?
                    ob = Columnar::AlignedBuffer.allocate((src_len - pos).to_i64, pool: pool, zero: false)
                    out_buf = ob
                    out_ptr = ob.data_ptr
                  end
                  Intrinsics.memcpy((out_ptr + out_off).as(Void*), (src + pos).as(Void*), slen.to_u64, false)
                  views_ptr[i] = Columnar::StringView.make_outline(src + pos, slen, 0, out_off)
                  out_off += slen
                end
                pos += slen
                i += 1
              end
            end

            data_bufs = if ob = out_buf
                          if out_off < ob.byte_length
                            sliced = ob.slice(0, out_off)
                            ob.release
                            [sliced]
                          else
                            [ob]
                          end
                        else
                          [] of Columnar::AlignedBuffer
                        end
            col : Columnar::ColumnArray = if dt.kind.binary_view?
              SchemaEvolution::BinaryViewNullArray.new(views_buf, data_bufs, num_values, validity)
            else
              Columnar::Utf8ViewArray.new(views_buf, data_bufs, num_values, validity)
            end
            {col, pos}
          rescue ex
            out_buf.try(&.release)
            views_buf.release
            raise ex
          end
        end

        private def encode_int_as_i32_stats(
          col : Columnar::PrimitiveArray(T),
          io : IO,
          null_count : Int64,
        ) : ColumnStatistics forall T
          min_v : Int32? = nil
          max_v : Int32? = nil
          ptr = col.values_ptr
          col.length.times do |i|
            next if col.null?(i)
            v = ptr[i].to_i32
            io.write_bytes(v, IO::ByteFormat::LittleEndian)
            min_v = v if min_v.nil? || v < min_v
            max_v = v if max_v.nil? || v > max_v
          end
          ColumnStatistics.new(
            min_v.nil? ? nil : encode_scalar_bytes(min_v),
            max_v.nil? ? nil : encode_scalar_bytes(max_v),
            null_count
          )
        end

        private def encode_u32_as_i32_stats(
          col : Columnar::UInt32Array,
          io : IO,
          null_count : Int64,
        ) : ColumnStatistics
          min_v : UInt32? = nil
          max_v : UInt32? = nil
          ptr = col.values_ptr
          col.length.times do |i|
            next if col.null?(i)
            v = ptr[i]
            io.write_bytes(v, IO::ByteFormat::LittleEndian)
            min_v = v if min_v.nil? || v < min_v
            max_v = v if max_v.nil? || v > max_v
          end
          ColumnStatistics.new(
            min_v.nil? ? nil : encode_scalar_bytes(min_v),
            max_v.nil? ? nil : encode_scalar_bytes(max_v),
            null_count
          )
        end

        private def encode_u64_as_i64_stats(
          col : Columnar::UInt64Array,
          io : IO,
          null_count : Int64,
        ) : ColumnStatistics
          min_v : UInt64? = nil
          max_v : UInt64? = nil
          ptr = col.values_ptr
          col.length.times do |i|
            next if col.null?(i)
            v = ptr[i]
            io.write_bytes(v, IO::ByteFormat::LittleEndian)
            min_v = v if min_v.nil? || v < min_v
            max_v = v if max_v.nil? || v > max_v
          end
          ColumnStatistics.new(
            min_v.nil? ? nil : encode_scalar_bytes(min_v),
            max_v.nil? ? nil : encode_scalar_bytes(max_v),
            null_count
          )
        end

        private def encode_list_as_json(
          col : Columnar::ListArray,
          io : IO,
          null_count : Int64,
        ) : ColumnStatistics
          vals = col.values
          col.length.times do |i|
            next if col.null?(i)
            s, e = col.value_range(i)
            json = String.build do |sb|
              sb << '['
              (s...e).each_with_index do |idx, k|
                sb << ',' if k > 0
                if vals.null?(idx)
                  sb << "null"
                else
                  case vals
                  when Columnar::UInt64Array   then sb << vals.raw_value(idx)
                  when Columnar::Int64Array    then sb << vals.raw_value(idx)
                  when Columnar::Float64Array  then sb << vals.raw_value(idx)
                  when Columnar::Utf8ViewArray then vals[idx].to_json(sb)
                  else                              sb << "null"
                  end
                end
              end
              sb << ']'
            end
            bytes = json.to_slice
            io.write_bytes(bytes.size.to_i32, IO::ByteFormat::LittleEndian)
            io.write(bytes) if bytes.size > 0
          end
          ColumnStatistics.new(nil, nil, null_count)
        end

        private def decode_i32_to_small(
          io : IO,
          type : T.class,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::PrimitiveArray(T) forall T
          buf = Columnar::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
          ptr = buf.as_ptr(T)
          begin
            num_values.times do |i|
              next if validity && validity.null?(i)
              raw = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
              ptr[i] = T.new!(raw)
            end
            Columnar::PrimitiveArray(T).new(buf, num_values, validity, dt)
          rescue ex
            buf.release
            raise ex
          end
        end

        private def decode_list_from_json(
          io : IO,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::ListArray
          raw_strings = Array(String?).new(num_values) do |i|
            if validity && validity.null?(i)
              nil
            else
              slen = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
              if slen > 0
                tmp = Bytes.new(slen)
                io.read_fully(tmp)
                String.new(tmp)
              else
                "[]"
              end
            end
          end
          validity.try(&.release)

          elem_dt = dt.list_element_type
          elem_name = dt.list_element_name
          case elem_dt.kind
          when .uint64?
            lists = raw_strings.map do |s|
              if s
                parsed = JSON.parse(s).as_a
                parsed.map { |el| el.as_i64.to_u64! }
              else
                nil
              end
            end
            Columnar::ListArray.from_uint64_lists(lists, pool: pool, element_name: elem_name)
          when .float64?
            lists = raw_strings.map do |s|
              if s
                parsed = JSON.parse(s).as_a
                parsed.map { |el| el.as_f? || el.as_i64.to_f64 }
              else
                nil
              end
            end
            Columnar::ListArray.from_float64_lists(lists, pool: pool, element_name: elem_name)
          when .int64?
            lists = raw_strings.map do |s|
              s ? JSON.parse(s).as_a.map(&.as_i64) : nil
            end
            Columnar::ListArray.from_int64_lists(lists, pool: pool)
          else
            lists = raw_strings.map do |s|
              s ? JSON.parse(s).as_a.map(&.to_s) : nil
            end
            Columnar::ListArray.from_utf8_lists(lists, pool: pool)
          end
        end

        # Fast zero-copy path for non-nullable, non-null contiguous columns:
        # returns `{raw_plain_bytes, stats}` without copying into a staging `IO::Memory`,
        # or `nil` when the column requires serialization (nullable, strings, small ints, etc.).
        def encode_column_zero_copy?(col : Columnar::ColumnArray) : {Bytes, ColumnStatistics}?
          return nil if col.null_count != 0
          {% unless flag?(:big_endian) %}
            case col
            when Columnar::Int32Array
              len = col.length
              raw = len > 0 ? Bytes.new(col.values_ptr.as(Pointer(UInt8)), len * sizeof(Int32)) : Bytes.empty
              {raw, compute_prim_stats(col, Int32)}
            when Columnar::Int64Array
              len = col.length
              raw = len > 0 ? Bytes.new(col.values_ptr.as(Pointer(UInt8)), len * sizeof(Int64)) : Bytes.empty
              {raw, compute_prim_stats(col, Int64)}
            when Columnar::Float32Array
              len = col.length
              raw = len > 0 ? Bytes.new(col.values_ptr.as(Pointer(UInt8)), len * sizeof(Float32)) : Bytes.empty
              {raw, compute_prim_stats(col, Float32)}
            when Columnar::Float64Array
              len = col.length
              raw = len > 0 ? Bytes.new(col.values_ptr.as(Pointer(UInt8)), len * sizeof(Float64)) : Bytes.empty
              {raw, compute_prim_stats(col, Float64)}
            when Columnar::BooleanArray
              return nil unless col.values.bit_offset == 0
              len = col.length
              byte_len = Columnar::ValidityBitmap.bytes_for_bits(len)
              raw = byte_len > 0 ? Bytes.new(col.values.buffer.data_ptr, byte_len) : Bytes.empty
              stats = if len == 0
                        ColumnStatistics.new(nil, nil, 0_i64)
                      else
                        tc = col.true_count
                        ColumnStatistics.new(Bytes[tc == len ? 1_u8 : 0_u8], Bytes[tc > 0 ? 1_u8 : 0_u8], 0_i64)
                      end
              {raw, stats}
            else
              nil
            end
          {% else %}
            nil
          {% end %}
        end

        def compute_prim_stats(
          col : Columnar::PrimitiveArray(T),
          type : T.class,
        ) : ColumnStatistics forall T
          len = col.length
          return ColumnStatistics.new(nil, nil, 0_i64) if len == 0
          ptr = col.values_ptr
          {% if T == Float32 || T == Float64 %}
            # Find first non-NaN element, then scan with 4x unroll (IEEE-754 compares with NaN are always false).
            i = 0
            while i < len && ptr[i].nan?
              i += 1
            end
            return ColumnStatistics.new(nil, nil, 0_i64) if i >= len
            v0 = ptr[i]
            min0 = v0; min1 = v0; min2 = v0; min3 = v0
            max0 = v0; max1 = v0; max2 = v0; max3 = v0
            i += 1
            limit = len - 3
            while i < limit
              a = ptr[i]; b = ptr[i + 1]; c = ptr[i + 2]; d = ptr[i + 3]
              min0 = a if a < min0; max0 = a if a > max0
              min1 = b if b < min1; max1 = b if b > max1
              min2 = c if c < min2; max2 = c if c > max2
              min3 = d if d < min3; max3 = d if d > max3
              i += 4
            end
            min_v = min0 < min1 ? min0 : min1
            min23 = min2 < min3 ? min2 : min3
            min_v = min23 if min23 < min_v
            max_v = max0 > max1 ? max0 : max1
            max23 = max2 > max3 ? max2 : max3
            max_v = max23 if max23 > max_v
            while i < len
              v = ptr[i]
              min_v = v if v < min_v
              max_v = v if v > max_v
              i += 1
            end
            ColumnStatistics.new(encode_scalar_bytes(min_v), encode_scalar_bytes(max_v), 0_i64)
          {% else %}
            v0 = ptr[0]
            min0 = v0; min1 = v0; min2 = v0; min3 = v0
            max0 = v0; max1 = v0; max2 = v0; max3 = v0
            i = 1
            limit = len - 3
            while i < limit
              a = ptr[i]; b = ptr[i + 1]; c = ptr[i + 2]; d = ptr[i + 3]
              min0 = a if a < min0; max0 = a if a > max0
              min1 = b if b < min1; max1 = b if b > max1
              min2 = c if c < min2; max2 = c if c > max2
              min3 = d if d < min3; max3 = d if d > max3
              i += 4
            end
            min_v = min0 < min1 ? min0 : min1
            min23 = min2 < min3 ? min2 : min3
            min_v = min23 if min23 < min_v
            max_v = max0 > max1 ? max0 : max1
            max23 = max2 > max3 ? max2 : max3
            max_v = max23 if max23 > max_v
            while i < len
              v = ptr[i]
              min_v = v if v < min_v
              max_v = v if v > max_v
              i += 1
            end
            ColumnStatistics.new(encode_scalar_bytes(min_v), encode_scalar_bytes(max_v), 0_i64)
          {% end %}
        end

        private def encode_prim_stats(
          col : Columnar::PrimitiveArray(T),
          type : T.class,
          io : IO,
          null_count : Int64,
        ) : ColumnStatistics forall T
          len = col.length
          ptr = col.values_ptr
          if null_count == 0_i64
            if len == 0
              return ColumnStatistics.new(nil, nil, 0_i64)
            end
            io.write(Bytes.new(ptr.as(Pointer(UInt8)), len * sizeof(T)))
            return compute_prim_stats(col, type)
          end

          has_val = false
          min_v = T.zero
          max_v = T.zero
          out_buf = uninitialized StaticArray(T, 512)
          out_count = 0
          validity = col.validity
          if validity && validity.bit_offset == 0
            words = validity.buffer.as_ptr(UInt64)
            full_words = len >> 6
            full_words.times do |w_idx|
              w = words[w_idx]
              base = w_idx << 6
              if w == 0xFFFF_FFFF_FFFF_FFFF_u64
                if out_count > 0
                  io.write(Bytes.new(out_buf.to_unsafe.as(Pointer(UInt8)), out_count * sizeof(T)))
                  out_count = 0
                end
                io.write(Bytes.new((ptr + base).as(Pointer(UInt8)), 64 * sizeof(T)))
                64.times do |k|
                  v = ptr[base + k]
                  {% if T == Float32 || T == Float64 %}
                    next if v.nan?
                  {% end %}
                  if !has_val
                    min_v = v
                    max_v = v
                    has_val = true
                  elsif v < min_v
                    min_v = v
                  elsif v > max_v
                    max_v = v
                  end
                end
              else
                while w != 0_u64
                  tz = w.trailing_zeros_count
                  v = ptr[base + tz]
                  out_buf[out_count] = v
                  out_count += 1
                  if out_count == 512
                    io.write(Bytes.new(out_buf.to_unsafe.as(Pointer(UInt8)), 512 * sizeof(T)))
                    out_count = 0
                  end
                  {% if T == Float32 || T == Float64 %}
                    unless v.nan?
                      if !has_val
                        min_v = v; max_v = v; has_val = true
                      elsif v < min_v
                        min_v = v
                      elsif v > max_v
                        max_v = v
                      end
                    end
                  {% else %}
                    if !has_val
                      min_v = v; max_v = v; has_val = true
                    elsif v < min_v
                      min_v = v
                    elsif v > max_v
                      max_v = v
                    end
                  {% end %}
                  w &= w - 1_u64
                end
              end
            end
            rem_start = full_words << 6
            if rem_start < len
              rem_bits = len - rem_start
              w = words[full_words] & ((1_u64 << rem_bits) - 1_u64)
              while w != 0_u64
                tz = w.trailing_zeros_count
                v = ptr[rem_start + tz]
                out_buf[out_count] = v
                out_count += 1
                if out_count == 512
                  io.write(Bytes.new(out_buf.to_unsafe.as(Pointer(UInt8)), 512 * sizeof(T)))
                  out_count = 0
                end
                {% if T == Float32 || T == Float64 %}
                  unless v.nan?
                    if !has_val
                      min_v = v; max_v = v; has_val = true
                    elsif v < min_v
                      min_v = v
                    elsif v > max_v
                      max_v = v
                    end
                  end
                {% else %}
                  if !has_val
                    min_v = v; max_v = v; has_val = true
                  elsif v < min_v
                    min_v = v
                  elsif v > max_v
                    max_v = v
                  end
                {% end %}
                w &= w - 1_u64
              end
            end
          else
            len.times do |i|
              next if validity && validity.null?(i)
              v = ptr[i]
              out_buf[out_count] = v
              out_count += 1
              if out_count == 512
                io.write(Bytes.new(out_buf.to_unsafe.as(Pointer(UInt8)), 512 * sizeof(T)))
                out_count = 0
              end
              {% if T == Float32 || T == Float64 %}
                next if v.nan?
              {% end %}
              if !has_val
                min_v = v
                max_v = v
                has_val = true
              elsif v < min_v
                min_v = v
              elsif v > max_v
                max_v = v
              end
            end
          end
          if out_count > 0
            io.write(Bytes.new(out_buf.to_unsafe.as(Pointer(UInt8)), out_count * sizeof(T)))
          end
          ColumnStatistics.new(
            has_val ? encode_scalar_bytes(min_v) : nil,
            has_val ? encode_scalar_bytes(max_v) : nil,
            null_count
          )
        end

        private def decode_prim(
          io : IO,
          type : T.class,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::PrimitiveArray(T) forall T
          buf = Columnar::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
          ptr = buf.as_ptr(T)
          begin
            if validity.nil?
              # Fast contiguous bulk read for non-null columns!
              byte_len = num_values * sizeof(T)
              io.read_fully(buf.to_slice) if byte_len > 0
            else
              num_values.times do |i|
                next if validity.null?(i)
                ptr[i] = io.read_bytes(T, IO::ByteFormat::LittleEndian)
              end
            end
            Columnar::PrimitiveArray(T).new(buf, num_values, validity, dt)
          rescue ex
            buf.release
            raise ex
          end
        end

        private def encode_scalar_bytes(v : T) : Bytes forall T
          b = Bytes.new(sizeof(T))
          IO::ByteFormat::LittleEndian.encode(v, b)
          b
        end

        private def copy_bytes(src : Bytes) : Bytes
          copy = Bytes.new(src.size)
          src.copy_to(copy)
          copy
        end

        @[AlwaysInline]
        private def compare_raw_bytes(p1 : Pointer(UInt8), l1 : Int32, p2 : Pointer(UInt8), l2 : Int32) : Int32
          min_len = l1 < l2 ? l1 : l2
          i = 0
          {% unless flag?(:big_endian) %}
            while i + 8 <= min_len
              w1 = 0_u64
              w2 = 0_u64
              Intrinsics.memcpy(pointerof(w1).as(Void*), (p1 + i).as(Void*), 8_u64, false)
              Intrinsics.memcpy(pointerof(w2).as(Void*), (p2 + i).as(Void*), 8_u64, false)
              if w1 != w2
                b1 = Intrinsics.bswap64(w1)
                b2 = Intrinsics.bswap64(w2)
                return b1 < b2 ? -1 : 1
              end
              i += 8
            end
          {% end %}
          while i < min_len
            c1 = p1[i]
            c2 = p2[i]
            return c1.to_i32 - c2.to_i32 if c1 != c2
            i += 1
          end
          l1 <=> l2
        end

        private def compare_bytes(a : Bytes, b : Bytes) : Int32
          compare_raw_bytes(a.to_unsafe, a.size, b.to_unsafe, b.size)
        end
      end

      # Thread-safe in-memory cache of decoded Parquet `SplitBlockBloomFilter`s
      # keyed by `{file_path, row_group_index, column_index}`.
      class BloomFilterCache
        private struct Entry
          getter filter : Bloom::SplitBlockBloomFilter?

          def initialize(@filter : Bloom::SplitBlockBloomFilter?)
          end
        end

        @mutex = Mutex.new
        @entries = Hash({String, Int32, Int32}, Entry).new
        @hits = Atomic(Int64).new(0_i64)
        @misses = Atomic(Int64).new(0_i64)

        def hits : Int64
          @hits.get
        end

        def misses : Int64
          @misses.get
        end

        def size : Int32
          @mutex.synchronize { @entries.size }
        end

        def clear : Nil
          @mutex.synchronize { @entries.clear }
        end

        def fetch(
          path : String,
          row_group_idx : Int32,
          col_idx : Int32,
          & : -> Bloom::SplitBlockBloomFilter?
        ) : Bloom::SplitBlockBloomFilter?
          key = {path, row_group_idx, col_idx}
          if cached = @mutex.synchronize { @entries[key]? }
            @hits.add(1_i64)
            return cached.filter
          end
          @misses.add(1_i64)
          loaded = yield
          @mutex.synchronize do
            @entries[key] = Entry.new(loaded)
          end
          loaded
        end
      end

      # Evaluates pushed-down predicates against Parquet `RowGroupMeta` min/max
      # statistics and (when present) Apache Parquet Split-Block Bloom Filters
      # to prune entire row groups before reading any column page bytes.
      module RowGroupPruner
        extend self

        # Returns `true` if the row group can be safely skipped by min/max stats alone.
        def can_prune?(
          rg : RowGroupMeta,
          schema : Columnar::Schema,
          filters : Array(LogicalExpr),
        ) : Bool
          filters.any? { |f| filter_prunes_rg?(rg, schema, f) }
        end

        # Two-stage pruning: evaluates zero-I/O min/max statistics first, then
        # consults Parquet Split-Block Bloom Filters (loaded via the yielded
        # `col_idx -> SplitBlockBloomFilter?` callback) ONLY for row groups not
        # already pruned by min/max stats.
        # Returns `{pruned, via_bloom}`.
        def prune_row_group(
          rg : RowGroupMeta,
          schema : Columnar::Schema,
          filters : Array(LogicalExpr),
          &bloom_loader : Int32 -> Bloom::SplitBlockBloomFilter?
        ) : {Bool, Bool}
          return {false, false} if filters.empty?
          return {true, false} if can_prune?(rg, schema, filters)

          filters.each do |f|
            if bloom_filter_prunes_rg?(rg, schema, f, &bloom_loader)
              return {true, true}
            end
          end
          {false, false}
        end

        private def filter_prunes_rg?(
          rg : RowGroupMeta,
          schema : Columnar::Schema,
          expr : LogicalExpr,
        ) : Bool
          case expr
          when BinaryExpr
            if expr.op.and?
              return filter_prunes_rg?(rg, schema, expr.left) || filter_prunes_rg?(rg, schema, expr.right)
            elsif expr.op.or?
              return filter_prunes_rg?(rg, schema, expr.left) && filter_prunes_rg?(rg, schema, expr.right)
            end
            return false unless expr.op.comparison?

            col_name : String? = nil
            lit : ScalarValue? = nil
            op = expr.op

            if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
              col_name = expr.left.as(ColumnExpr).name
              lit = expr.right.as(LiteralExpr).value
            elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
              col_name = expr.right.as(ColumnExpr).name
              lit = expr.left.as(LiteralExpr).value
              op = flip_op(op)
            else
              return false
            end

            return false if lit.nil? || lit.null?
            compare_stats_prunes?(rg, schema, col_name, lit, op)
          when InListExpr
            return false if expr.negated?
            col_expr = expr.expr.as?(ColumnExpr)
            return false unless col_expr
            return false if expr.list.empty?

            has_non_null = false
            expr.list.each do |item|
              lit_expr = item.as?(LiteralExpr)
              return false unless lit_expr
              lit = lit_expr.value
              next if lit.null?
              has_non_null = true
              return false unless compare_stats_prunes?(rg, schema, col_expr.name, lit, BinaryOp::Eq)
            end
            has_non_null
          else
            false
          end
        end

        private def compare_stats_prunes?(
          rg : RowGroupMeta,
          schema : Columnar::Schema,
          col_name : String,
          lit : ScalarValue,
          op : BinaryOp,
        ) : Bool
          col_idx = schema.index_of?(col_name)
          return false unless col_idx
          stats = rg.columns[col_idx].statistics
          return false unless stats
          min_b = stats.min_value
          max_b = stats.max_value
          return false unless min_b && max_b

          dt = schema[col_idx].data_type
          case dt.kind
          when .int64?, .timestamp?, .duration?
            return false if min_b.size < 8 || max_b.size < 8
            rg_min = IO::ByteFormat::LittleEndian.decode(Int64, min_b)
            rg_max = IO::ByteFormat::LittleEndian.decode(Int64, max_b)
            val = lit.cast_to(Columnar::DataType.int64).value.as(Int64)
            prune_range?(rg_min, rg_max, val, op)
          when .uint64?
            return false if min_b.size < 8 || max_b.size < 8
            rg_min = IO::ByteFormat::LittleEndian.decode(UInt64, min_b)
            rg_max = IO::ByteFormat::LittleEndian.decode(UInt64, max_b)
            val = lit.cast_to(Columnar::DataType.uint64).value.as(UInt64)
            prune_range?(rg_min, rg_max, val, op)
          when .int8?, .int16?, .int32?, .date32?
            return false if min_b.size < 4 || max_b.size < 4
            rg_min = IO::ByteFormat::LittleEndian.decode(Int32, min_b).to_i64
            rg_max = IO::ByteFormat::LittleEndian.decode(Int32, max_b).to_i64
            val = lit.cast_to(Columnar::DataType.int64).value.as(Int64)
            prune_range?(rg_min, rg_max, val, op)
          when .uint8?, .uint16?, .uint32?
            return false if min_b.size < 4 || max_b.size < 4
            rg_min = IO::ByteFormat::LittleEndian.decode(UInt32, min_b).to_u64
            rg_max = IO::ByteFormat::LittleEndian.decode(UInt32, max_b).to_u64
            val = lit.cast_to(Columnar::DataType.uint64).value.as(UInt64)
            prune_range?(rg_min, rg_max, val, op)
          when .float32?
            return false if min_b.size < 4 || max_b.size < 4
            rg_min = IO::ByteFormat::LittleEndian.decode(Float32, min_b).to_f64
            rg_max = IO::ByteFormat::LittleEndian.decode(Float32, max_b).to_f64
            return false if rg_min.nan? || rg_max.nan?
            val = lit.cast_to(Columnar::DataType.float64).value.as(Float64)
            return false if val.nan?
            prune_range?(rg_min, rg_max, val, op)
          when .float64?
            return false if min_b.size < 8 || max_b.size < 8
            rg_min = IO::ByteFormat::LittleEndian.decode(Float64, min_b)
            rg_max = IO::ByteFormat::LittleEndian.decode(Float64, max_b)
            return false if rg_min.nan? || rg_max.nan?
            val = lit.cast_to(Columnar::DataType.float64).value.as(Float64)
            return false if val.nan?
            prune_range?(rg_min, rg_max, val, op)
          when .boolean?
            return false if min_b.empty? || max_b.empty?
            rg_min = min_b[0] != 0_u8 ? 1 : 0
            rg_max = max_b[0] != 0_u8 ? 1 : 0
            bval = lit.value.as?(Bool)
            return false if bval.nil?
            prune_range?(rg_min, rg_max, bval ? 1 : 0, op)
          when .utf8_view?
            rg_min = String.new(min_b)
            rg_max = String.new(max_b)
            val = lit.value.as?(String)
            return false unless val
            prune_range?(rg_min, rg_max, val, op)
          else
            false
          end
        rescue CastError
          false
        end

        private def bloom_filter_prunes_rg?(
          rg : RowGroupMeta,
          schema : Columnar::Schema,
          expr : LogicalExpr,
          &bloom_loader : Int32 -> Bloom::SplitBlockBloomFilter?
        ) : Bool
          case expr
          when BinaryExpr
            if expr.op.and?
              return bloom_filter_prunes_rg?(rg, schema, expr.left, &bloom_loader) ||
                bloom_filter_prunes_rg?(rg, schema, expr.right, &bloom_loader)
            elsif expr.op.or?
              left_pruned = filter_prunes_rg?(rg, schema, expr.left) ||
                            bloom_filter_prunes_rg?(rg, schema, expr.left, &bloom_loader)
              return false unless left_pruned
              return filter_prunes_rg?(rg, schema, expr.right) ||
                bloom_filter_prunes_rg?(rg, schema, expr.right, &bloom_loader)
            end
            return false unless expr.op.eq?

            col_name : String? = nil
            lit : ScalarValue? = nil
            if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
              col_name = expr.left.as(ColumnExpr).name
              lit = expr.right.as(LiteralExpr).value
            elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
              col_name = expr.right.as(ColumnExpr).name
              lit = expr.left.as(LiteralExpr).value
            else
              return false
            end

            return false if lit.nil? || lit.null?
            col_idx = schema.index_of?(col_name)
            return false unless col_idx
            col_meta = rg.columns[col_idx]
            return false unless col_meta.bloom_filter_offset

            sbbf = yield col_idx
            return false unless sbbf

            dt = schema[col_idx].data_type
            !bloom_might_contain_scalar?(sbbf, lit, dt)
          when InListExpr
            return false if expr.negated?
            col_expr = expr.expr.as?(ColumnExpr)
            return false unless col_expr
            return false if expr.list.empty?

            col_idx = schema.index_of?(col_expr.name)
            return false unless col_idx
            col_meta = rg.columns[col_idx]
            return false unless col_meta.bloom_filter_offset

            # Validate every IN item is a literal before loading the Bloom filter
            lits = Array(ScalarValue).new(expr.list.size)
            expr.list.each do |item|
              lit_expr = item.as?(LiteralExpr)
              return false unless lit_expr
              lits << lit_expr.value unless lit_expr.value.null?
            end
            return false if lits.empty?

            sbbf = yield col_idx
            return false unless sbbf

            dt = schema[col_idx].data_type
            # Prune iff NO literal in the IN list might be present in this row group's SBBF
            lits.none? { |lit| bloom_might_contain_scalar?(sbbf, lit, dt) }
          else
            false
          end
        end

        # Probes `sbbf` using the exact Parquet physical-type XXH64 hash of `lit`
        # cast to `dt`. Returns `true` conservatively when casting or type is unsupported
        # so Bloom filtering never produces false negatives.
        def bloom_might_contain_scalar?(
          sbbf : Bloom::SplitBlockBloomFilter,
          lit : ScalarValue,
          dt : Columnar::DataType,
        ) : Bool
          return true if lit.null?
          case dt.kind
          when .int64?, .timestamp?, .duration?
            v = lit.cast_to(Columnar::DataType.int64).value.as(Int64)
            sbbf.might_contain_hash?(Bloom::Hasher.hash_i64(v))
          when .uint64?
            v = lit.cast_to(Columnar::DataType.uint64).value.as(UInt64)
            sbbf.might_contain_hash?(Bloom::Hasher.hash_u64(v))
          when .int8?, .int16?, .int32?, .date32?
            v64 = lit.cast_to(Columnar::DataType.int64).value.as(Int64)
            return false if v64 < Int32::MIN.to_i64 || v64 > Int32::MAX.to_i64
            sbbf.might_contain_hash?(Bloom::Hasher.hash_i32(v64.to_i32))
          when .uint8?, .uint16?, .uint32?
            v64 = lit.cast_to(Columnar::DataType.uint64).value.as(UInt64)
            return false if v64 > UInt32::MAX.to_u64
            sbbf.might_contain_hash?(Bloom::Hasher.hash_u32(v64.to_u32))
          when .float32?
            v = lit.cast_to(Columnar::DataType.float32).value.as(Float32)
            return true if v.nan?
            if v == 0.0_f32
              sbbf.might_contain_hash?(Bloom::Hasher.hash_f32(0.0_f32)) ||
                sbbf.might_contain_hash?(Bloom::Hasher.hash_f32(-0.0_f32))
            else
              sbbf.might_contain_hash?(Bloom::Hasher.hash_f32(v))
            end
          when .float64?
            v = lit.cast_to(Columnar::DataType.float64).value.as(Float64)
            return true if v.nan?
            if v == 0.0_f64
              sbbf.might_contain_hash?(Bloom::Hasher.hash_f64(0.0_f64)) ||
                sbbf.might_contain_hash?(Bloom::Hasher.hash_f64(-0.0_f64))
            else
              sbbf.might_contain_hash?(Bloom::Hasher.hash_f64(v))
            end
          when .utf8_view?
            v = lit.value.as?(String)
            return true unless v
            sbbf.might_contain_hash?(Bloom::Hasher.hash_string(v))
          when .binary_view?
            v = lit.value.as?(Bytes)
            return true unless v
            sbbf.might_contain_hash?(Bloom::Hasher.hash_slice(v))
          when .boolean?
            v = lit.value.as?(Bool)
            return true if v.nil?
            sbbf.might_contain_hash?(Bloom::Hasher.hash_u32(v ? 1_u32 : 0_u32))
          else
            true
          end
        rescue CastError | OverflowError
          true
        end

        private def flip_op(op : BinaryOp) : BinaryOp
          case op
          when .lt?  then BinaryOp::Gt
          when .lte? then BinaryOp::Gte
          when .gt?  then BinaryOp::Lt
          when .gte? then BinaryOp::Lte
          else            op
          end
        end

        private def prune_range?(rg_min, rg_max, val, op : BinaryOp) : Bool
          case op
          when .eq?  then val < rg_min || val > rg_max
          when .lt?  then rg_min >= val
          when .lte? then rg_min > val
          when .gt?  then rg_max <= val
          when .gte? then rg_max < val
          else            false
          end
        end
      end

      # Dictionary encoder returning `{dict_plain_bytes, dict_count, indices, stats}`,
      # or `nil` when dictionary encoding is not applicable (e.g., Boolean, List, or all-null).
      module DictionaryEncoder
        extend self

        def encode_column(col : Columnar::ColumnArray) : {Bytes, Int32, Array(UInt32), ColumnStatistics}?
          len = col.length
          null_c = col.null_count.to_i64
          return nil if len == 0 || null_c == len.to_i64

          case col
          when Columnar::Int8Array
            encode_int_as_i32(col, null_c)
          when Columnar::Int16Array
            encode_int_as_i32(col, null_c)
          when Columnar::Int32Array
            encode_prim(col, Int32, null_c)
          when Columnar::Int64Array
            encode_prim(col, Int64, null_c)
          when Columnar::UInt8Array
            encode_int_as_i32(col, null_c)
          when Columnar::UInt16Array
            encode_int_as_i32(col, null_c)
          when Columnar::UInt32Array
            encode_u32(col, null_c)
          when Columnar::UInt64Array
            encode_u64(col, null_c)
          when Columnar::Float32Array
            encode_float(col, Float32, UInt32, null_c)
          when Columnar::Float64Array
            encode_float(col, Float64, UInt64, null_c)
          when Columnar::Utf8ViewArray, Columnar::BinaryViewArray
            encode_byte_array(col, null_c)
          else
            # Boolean and List fall back to PLAIN per Parquet spec
            nil
          end
        end

        def bit_width_for_count(dict_count : Int32) : Int32
          return 0 if dict_count <= 1
          max_idx = (dict_count - 1).to_u32
          32 - max_idx.leading_zeros_count
        end

        private def encode_int_as_i32(col : Columnar::PrimitiveArray(T), null_count : Int64) : {Bytes, Int32, Array(UInt32), ColumnStatistics} forall T
          dict_map = Hash(Int32, UInt32).new
          dict_io = IO::Memory.new
          indices = Array(UInt32).new(col.length - null_count.to_i32)
          min_v : Int32? = nil
          max_v : Int32? = nil
          ptr = col.values_ptr
          col.length.times do |i|
            next if col.null?(i)
            v = ptr[i].to_i32
            min_v = v if min_v.nil? || v < min_v
            max_v = v if max_v.nil? || v > max_v
            idx = dict_map[v]?
            if idx.nil?
              idx = dict_map.size.to_u32
              dict_map[v] = idx
              dict_io.write_bytes(v, IO::ByteFormat::LittleEndian)
            end
            indices << idx
          end
          stats = ColumnStatistics.new(
            min_v.nil? ? nil : encode_scalar(min_v),
            max_v.nil? ? nil : encode_scalar(max_v),
            null_count,
          )
          {dict_io.to_slice, dict_map.size, indices, stats}
        end

        private def encode_prim(col : Columnar::PrimitiveArray(T), type : T.class, null_count : Int64) : {Bytes, Int32, Array(UInt32), ColumnStatistics} forall T
          dict_map = Hash(T, UInt32).new
          dict_io = IO::Memory.new
          indices = Array(UInt32).new(col.length - null_count.to_i32)
          min_v : T? = nil
          max_v : T? = nil
          ptr = col.values_ptr
          col.length.times do |i|
            next if col.null?(i)
            v = ptr[i]
            min_v = v if min_v.nil? || v < min_v
            max_v = v if max_v.nil? || v > max_v
            idx = dict_map[v]?
            if idx.nil?
              idx = dict_map.size.to_u32
              dict_map[v] = idx
              dict_io.write_bytes(v, IO::ByteFormat::LittleEndian)
            end
            indices << idx
          end
          stats = ColumnStatistics.new(
            min_v.nil? ? nil : encode_scalar(min_v),
            max_v.nil? ? nil : encode_scalar(max_v),
            null_count,
          )
          {dict_io.to_slice, dict_map.size, indices, stats}
        end

        private def encode_u32(col : Columnar::UInt32Array, null_count : Int64) : {Bytes, Int32, Array(UInt32), ColumnStatistics}
          encode_prim(col, UInt32, null_count)
        end

        private def encode_u64(col : Columnar::UInt64Array, null_count : Int64) : {Bytes, Int32, Array(UInt32), ColumnStatistics}
          encode_prim(col, UInt64, null_count)
        end

        private def encode_float(col : Columnar::PrimitiveArray(T), type : T.class, bits_type : B.class, null_count : Int64) : {Bytes, Int32, Array(UInt32), ColumnStatistics} forall T, B
          dict_map = Hash(B, UInt32).new
          dict_io = IO::Memory.new
          indices = Array(UInt32).new(col.length - null_count.to_i32)
          min_v : T? = nil
          max_v : T? = nil
          ptr = col.values_ptr
          col.length.times do |i|
            next if col.null?(i)
            v = ptr[i]
            unless v.nan?
              min_v = v if min_v.nil? || v < min_v
              max_v = v if max_v.nil? || v > max_v
            end
            key = v.unsafe_as(B)
            idx = dict_map[key]?
            if idx.nil?
              idx = dict_map.size.to_u32
              dict_map[key] = idx
              dict_io.write_bytes(v, IO::ByteFormat::LittleEndian)
            end
            indices << idx
          end
          stats = ColumnStatistics.new(
            min_v.nil? ? nil : encode_scalar(min_v),
            max_v.nil? ? nil : encode_scalar(max_v),
            null_count,
          )
          {dict_io.to_slice, dict_map.size, indices, stats}
        end

        private def encode_byte_array(col : Columnar::Utf8ViewArray | Columnar::BinaryViewArray, null_count : Int64) : {Bytes, Int32, Array(UInt32), ColumnStatistics}
          dict_map = Hash(Bytes, UInt32).new
          dict_io = IO::Memory.new
          indices = Array(UInt32).new(col.length - null_count.to_i32)
          min_s : Bytes? = nil
          max_s : Bytes? = nil
          col.length.times do |i|
            next if col.null?(i)
            bytes = col.raw_bytes(i)
            if min_s.nil? || compare_bytes(bytes, min_s.not_nil!) < 0
              min_s = copy_bytes(bytes)
            end
            if max_s.nil? || compare_bytes(bytes, max_s.not_nil!) > 0
              max_s = copy_bytes(bytes)
            end
            idx = dict_map[bytes]?
            if idx.nil?
              idx = dict_map.size.to_u32
              dict_map[copy_bytes(bytes)] = idx
              dict_io.write_bytes(bytes.size.to_i32, IO::ByteFormat::LittleEndian)
              dict_io.write(bytes) if bytes.size > 0
            end
            indices << idx
          end
          stats = ColumnStatistics.new(min_s, max_s, null_count)
          {dict_io.to_slice, dict_map.size, indices, stats}
        end

        private def encode_scalar(v : T) : Bytes forall T
          io = IO::Memory.new(sizeof(T))
          io.write_bytes(v, IO::ByteFormat::LittleEndian)
          io.to_slice
        end

        private def copy_bytes(src : Bytes) : Bytes
          copy = Bytes.new(src.size)
          src.copy_to(copy)
          copy
        end

        @[AlwaysInline]
        private def compare_raw_bytes(p1 : Pointer(UInt8), l1 : Int32, p2 : Pointer(UInt8), l2 : Int32) : Int32
          min_len = l1 < l2 ? l1 : l2
          if min_len > 0
            b1 = p1[0]
            b2 = p2[0]
            return b1.to_i32 - b2.to_i32 if b1 != b2
            if min_len > 1
              c = Columnar::AlignedLibC.memcmp((p1 + 1).as(Void*), (p2 + 1).as(Void*), (min_len - 1).to_u64)
              return c if c != 0
            end
          end
          l1 <=> l2
        end

        private def compare_bytes(a : Bytes, b : Bytes) : Int32
          compare_raw_bytes(a.to_unsafe, a.size, b.to_unsafe, b.size)
        end
      end

      struct WriterOptions
        getter compression : Compression
        getter row_group_size : Int32
        getter? use_dictionary : Bool
        getter data_page_version : Int32
        getter bloom_filter_columns : Array(String)
        getter bloom_filter_fpp : Float64

        def initialize(
          @compression : Compression = Compression::Zstd,
          @row_group_size : Int32 = 65_536,
          @use_dictionary : Bool = false,
          @data_page_version : Int32 = 1,
          @bloom_filter_columns : Array(String) = [] of String,
          @bloom_filter_fpp : Float64 = 0.01,
        )
        end
      end

      # Spec-compliant Apache Parquet 1.0/2.0 streaming writer with optional Split-Block Bloom Filters.
      class Writer
        private class Scratch
          MAX_POOLED_SCRATCH = 16
          MAX_RETAINED_BYTES = 4 * 1024 * 1024
          @@pool_mutex = Mutex.new
          @@pool = [] of Scratch

          property page_io : IO::Memory
          property header_io : IO::Memory
          property comp_buf : Bytes
          property snappy_ht : Slice(UInt16)?
          property zstd_cctx : LibParquetZstd::CCtx?
          @values_io : IO::Memory?

          def self.acquire(use_zstd : Bool) : Scratch
            s = @@pool_mutex.synchronize { @@pool.pop? }
            if s
              if use_zstd && s.zstd_cctx.nil?
                s.zstd_cctx = ZstdCodec.acquire_cctx
              end
              s
            else
              new(use_zstd)
            end
          end

          def initialize(use_zstd : Bool)
            @page_io = IO::Memory.new(65_536)
            @values_io = nil
            @header_io = IO::Memory.new(128)
            @comp_buf = Bytes.empty
            @snappy_ht = nil
            @zstd_cctx = use_zstd ? ZstdCodec.acquire_cctx : nil
          end

          def values_io : IO::Memory
            @values_io ||= IO::Memory.new(65_536)
          end

          def compress(raw : Bytes, codec : Compression) : Bytes
            case codec
            when .uncompressed?
              raw
            when .snappy?
              bound = SnappyCodec.max_compressed_length(raw.size)
              if @comp_buf.size < bound
                @comp_buf = Bytes.new(Math.max(bound, @comp_buf.size * 2))
              end
              ht = @snappy_ht ||= Slice(UInt16).new(SnappyCodec::HASH_SIZE, 0_u16)
              written = SnappyCodec.compress_into(raw, @comp_buf.to_unsafe, ht)
              @comp_buf[0, written]
            when .gzip?
              buf = IO::Memory.new
              Compress::Gzip::Writer.open(buf) { |gz| gz.write(raw) }
              buf.to_slice
            when .zstd?
              bound = ZstdCodec.compress_bound(raw.size)
              if @comp_buf.size < bound
                @comp_buf = Bytes.new(Math.max(bound, @comp_buf.size * 2))
              end
              cctx = @zstd_cctx ||= ZstdCodec.acquire_cctx
              written = ZstdCodec.compress_with_ctx(cctx, raw, @comp_buf, level: 1)
              @comp_buf[0, written]
            else
              raise UnsupportedError.new("Parquet writer compression #{codec} not supported yet")
            end
          end

          def close : Nil
            if @page_io.bytesize > MAX_RETAINED_BYTES
              @page_io = IO::Memory.new(65_536)
            else
              @page_io.clear
            end
            if vio = @values_io
              if vio.bytesize > MAX_RETAINED_BYTES
                @values_io = nil
              else
                vio.clear
              end
            end
            @header_io.clear
            @comp_buf = Bytes.empty if @comp_buf.size > MAX_RETAINED_BYTES

            kept = @@pool_mutex.synchronize do
              if @@pool.size < MAX_POOLED_SCRATCH
                @@pool << self
                true
              else
                false
              end
            end
            unless kept
              if cctx = @zstd_cctx
                @zstd_cctx = nil
                ZstdCodec.release_cctx(cctx)
              end
            end
          end
        end

        def self.write_stream(
          stream : RecordBatchStream,
          io : IO,
          pool : Columnar::MemoryPool,
          options : WriterOptions = WriterOptions.new,
        ) : Int64
          schema = stream.schema
          io.write(MAGIC)

          # Precompute SchemaElement tree once for all row groups & footer
          schema_elems = Array(SchemaElement).new(schema.size + 1)
          schema_elems << SchemaElement.new("schema", num_children: schema.size)
          schema.fields.each { |f| schema_elems << SchemaElement.from_querious_field(f) }

          row_groups = [] of RowGroupMeta
          total_rows = 0_i64
          buffered = [] of Columnar::RecordBatch
          buffered_rows = 0
          scratch = Scratch.acquire(options.compression.zstd?)

          begin
            stream.each_batch do |batch|
              if batch.empty?
                batch.release
                next
              end
              buffered << batch
              buffered_rows += batch.row_count
              if buffered_rows >= options.row_group_size
                rg = write_row_group(io, buffered, schema, schema_elems, pool, options, scratch)
                row_groups << rg
                total_rows += rg.num_rows
                buffered.each(&.release)
                buffered.clear
                buffered_rows = 0
              end
            end

            unless buffered.empty?
              rg = write_row_group(io, buffered, schema, schema_elems, pool, options, scratch)
              row_groups << rg
              total_rows += rg.num_rows
              buffered.each(&.release)
              buffered.clear
            end
          ensure
            buffered.each(&.release)
            scratch.close
          end

          write_footer(io, schema_elems, total_rows, row_groups, options)
          total_rows
        end

        # Direct in-memory batch writer avoiding fiber/channel stream overhead.
        # Does NOT take ownership of caller-supplied `batches`.
        def self.write_batches(
          batches : Array(Columnar::RecordBatch),
          schema : Columnar::Schema,
          io : IO,
          pool : Columnar::MemoryPool,
          options : WriterOptions = WriterOptions.new,
        ) : Int64
          io.write(MAGIC)

          schema_elems = Array(SchemaElement).new(schema.size + 1)
          schema_elems << SchemaElement.new("schema", num_children: schema.size)
          schema.fields.each { |f| schema_elems << SchemaElement.from_querious_field(f) }

          row_groups = [] of RowGroupMeta
          total_rows = 0_i64
          buffered = [] of Columnar::RecordBatch
          buffered_rows = 0
          scratch = Scratch.acquire(options.compression.zstd?)

          begin
            batches.each do |batch|
              next if batch.empty?
              buffered << batch
              buffered_rows += batch.row_count
              if buffered_rows >= options.row_group_size
                rg = write_row_group(io, buffered, schema, schema_elems, pool, options, scratch)
                row_groups << rg
                total_rows += rg.num_rows
                buffered.clear
                buffered_rows = 0
              end
            end

            unless buffered.empty?
              rg = write_row_group(io, buffered, schema, schema_elems, pool, options, scratch)
              row_groups << rg
              total_rows += rg.num_rows
              buffered.clear
            end
          ensure
            scratch.close
          end

          write_footer(io, schema_elems, total_rows, row_groups, options)
          total_rows
        end

        private def self.write_footer(
          io : IO,
          schema_elems : Array(SchemaElement),
          total_rows : Int64,
          row_groups : Array(RowGroupMeta),
          options : WriterOptions,
        ) : Nil
          meta_version = options.data_page_version == 2 ? 2 : 1
          meta = FileMetaData.new(schema_elems, total_rows, row_groups, version: meta_version)
          footer_io = IO::Memory.new
          meta.write_thrift(ThriftCompact::Writer.new(footer_io))
          footer_bytes = footer_io.to_slice

          io.write(footer_bytes)
          io.write_bytes(footer_bytes.size.to_i32, IO::ByteFormat::LittleEndian)
          io.write(MAGIC)
        end

        private def self.write_row_group(
          io : IO,
          chunks : Array(Columnar::RecordBatch),
          schema : Columnar::Schema,
          schema_elems : Array(SchemaElement),
          pool : Columnar::MemoryPool,
          options : WriterOptions,
          scratch : Scratch,
        ) : RowGroupMeta
          owned_dense = false
          dense = if chunks.size == 1 && chunks[0].selection.nil?
                    chunks[0]
                  else
                    owned_dense = true
                    Columnar::Kernels.concat_batches(chunks, schema, pool)
                  end
          begin
            col_metas = Array(ColumnChunkMeta).new(schema.size)
            total_uncompressed = 0_i64
            has_bloom_cols = !options.bloom_filter_columns.empty?
            pending_blooms = has_bloom_cols ? Array({Int32, Bloom::SplitBlockBloomFilter}).new : nil

            schema.fields.each_with_index do |field, idx|
              col = dense[idx]
              se = schema_elems[idx + 1]

              dict_page_offset : Int64? = nil
              dict_uncomp_total = 0_i64
              dict_comp_total = 0_i64
              page_encoding = Encoding::Plain
              encodings = [Encoding::Plain, Encoding::Rle]
              stats : ColumnStatistics

              dict_res = options.use_dictionary? ? DictionaryEncoder.encode_column(col) : nil

              if has_bloom_cols && options.bloom_filter_columns.includes?(field.name) && Bloom::Hasher.supported_type?(field.data_type)
                ndv = if dr = dict_res
                        dr[1].to_i64
                      else
                        (col.length - col.null_count).to_i64
                      end
                sbbf = Bloom::SplitBlockBloomFilter.for_expected_ndv(ndv, options.bloom_filter_fpp)
                sbbf.insert_column(col)
                pending_blooms.not_nil! << {idx, sbbf}
              end

              # Fast single-buffer path for DataPage V1 without dictionary encoding:
              # zero-copy for non-nullable contiguous primitives/booleans; otherwise
              # write definition levels + PLAIN values directly into scratch.page_io.
              if dict_res.nil? && options.data_page_version != 2
                page_offset = io.pos.to_i64
                zc = field.nullable? ? nil : PlainCodec.encode_column_zero_copy?(col)
                if zc
                  uncompressed_bytes, stats = zc
                else
                  raw_page = scratch.page_io
                  raw_page.clear
                  if field.nullable?
                    RleDefLevels.encode(col, raw_page)
                  end
                  stats = PlainCodec.encode_column(col, raw_page)
                  uncompressed_bytes = raw_page.to_slice
                end
                compressed_bytes = scratch.compress(uncompressed_bytes, options.compression)

                header = PageHeader.new(
                  uncompressed_page_size: uncompressed_bytes.size,
                  compressed_page_size: compressed_bytes.size,
                  num_values: col.length,
                  page_type: PageType::DataPage,
                  encoding: page_encoding,
                  def_level_encoding: Encoding::Rle,
                  rep_level_encoding: Encoding::Rle,
                )
                header_io = scratch.header_io
                header_io.clear
                header.write_thrift(ThriftCompact::Writer.new(header_io))
                header_bytes = header_io.to_slice

                io.write(header_bytes)
                io.write(compressed_bytes)

                chunk_uncomp = (header_bytes.size + uncompressed_bytes.size).to_i64
                chunk_comp = (header_bytes.size + compressed_bytes.size).to_i64
              else
                values_io = scratch.values_io
                values_io.clear
                if dict_res
                  dict_uncomp, dict_count, indices, d_stats = dict_res
                  stats = d_stats
                  dict_page_offset = io.pos.to_i64
                  dict_comp = scratch.compress(dict_uncomp, options.compression)
                  d_header = PageHeader.new(
                    uncompressed_page_size: dict_uncomp.size,
                    compressed_page_size: dict_comp.size,
                    num_values: dict_count,
                    page_type: PageType::DictionaryPage,
                    encoding: Encoding::Plain,
                  )
                  d_header_io = scratch.header_io
                  d_header_io.clear
                  d_header.write_thrift(ThriftCompact::Writer.new(d_header_io))
                  d_header_bytes = d_header_io.to_slice
                  io.write(d_header_bytes)
                  io.write(dict_comp)

                  dict_uncomp_total = (d_header_bytes.size + dict_uncomp.size).to_i64
                  dict_comp_total = (d_header_bytes.size + dict_comp.size).to_i64

                  bw = DictionaryEncoder.bit_width_for_count(dict_count)
                  RleDefLevels.encode_rle_hybrid_indices(indices, bw, values_io)
                  page_encoding = Encoding::RleDictionary
                  encodings = [Encoding::Plain, Encoding::RleDictionary, Encoding::Rle]
                else
                  stats = PlainCodec.encode_column(col, values_io)
                end

                page_offset = io.pos.to_i64
                values_uncomp = values_io.to_slice

                if options.data_page_version == 2
                  def_raw = field.nullable? ? RleDefLevels.encode_raw(col) : Bytes.empty
                  val_comp = scratch.compress(values_uncomp, options.compression)
                  is_comp = !options.compression.uncompressed?
                  uncomp_size = def_raw.size + values_uncomp.size
                  comp_size = def_raw.size + val_comp.size

                  header = PageHeader.new(
                    uncompressed_page_size: uncomp_size,
                    compressed_page_size: comp_size,
                    num_values: col.length,
                    page_type: PageType::DataPageV2,
                    encoding: page_encoding,
                    num_nulls: col.null_count,
                    num_rows: col.length,
                    definition_levels_byte_length: def_raw.size,
                    repetition_levels_byte_length: 0,
                    is_compressed: is_comp,
                  )
                  header_io = scratch.header_io
                  header_io.clear
                  header.write_thrift(ThriftCompact::Writer.new(header_io))
                  header_bytes = header_io.to_slice

                  io.write(header_bytes)
                  io.write(def_raw) if def_raw.size > 0
                  io.write(val_comp) if val_comp.size > 0

                  chunk_uncomp = dict_uncomp_total + (header_bytes.size + uncomp_size).to_i64
                  chunk_comp = dict_comp_total + (header_bytes.size + comp_size).to_i64
                else
                  raw_page = scratch.page_io
                  raw_page.clear
                  if field.nullable?
                    RleDefLevels.encode(col, raw_page)
                  end
                  raw_page.write(values_uncomp) if values_uncomp.size > 0
                  uncompressed_bytes = raw_page.to_slice
                  compressed_bytes = scratch.compress(uncompressed_bytes, options.compression)

                  header = PageHeader.new(
                    uncompressed_page_size: uncompressed_bytes.size,
                    compressed_page_size: compressed_bytes.size,
                    num_values: col.length,
                    page_type: PageType::DataPage,
                    encoding: page_encoding,
                    def_level_encoding: Encoding::Rle,
                    rep_level_encoding: Encoding::Rle,
                  )
                  header_io = scratch.header_io
                  header_io.clear
                  header.write_thrift(ThriftCompact::Writer.new(header_io))
                  header_bytes = header_io.to_slice

                  io.write(header_bytes)
                  io.write(compressed_bytes)

                  chunk_uncomp = dict_uncomp_total + (header_bytes.size + uncompressed_bytes.size).to_i64
                  chunk_comp = dict_comp_total + (header_bytes.size + compressed_bytes.size).to_i64
                end
              end

              total_uncompressed += chunk_uncomp

              col_metas << ColumnChunkMeta.new(
                physical_type: se.physical_type.not_nil!,
                encodings: encodings,
                path_in_schema: [field.name],
                codec: options.compression,
                num_values: col.length.to_i64,
                total_uncompressed_size: chunk_uncomp,
                total_compressed_size: chunk_comp,
                data_page_offset: page_offset,
                statistics: stats,
                dictionary_page_offset: dict_page_offset,
              )
            end

            # Write Apache Parquet BloomFilterHeader + raw SBBF bitset after the row group's
            # column chunks so column chunks remain contiguous for sequential scans.
            if blooms = pending_blooms
              blooms.each do |col_idx, sbbf|
                bf_offset = io.pos.to_i64
                bitset = sbbf.to_bytes
                bf_header = BloomFilterHeader.new(bitset.size)
                header_io = scratch.header_io
                header_io.clear
                bf_header.write_thrift(ThriftCompact::Writer.new(header_io))
                header_bytes = header_io.to_slice
                io.write(header_bytes)
                io.write(bitset)
                bf_length = header_bytes.size + bitset.size
                meta = col_metas[col_idx]
                meta.bloom_filter_offset = bf_offset
                meta.bloom_filter_length = bf_length
                col_metas[col_idx] = meta
              end
            end

            RowGroupMeta.new(col_metas, total_uncompressed, dense.row_count.to_i64)
          ensure
            dense.release if owned_dense
          end
        end
      end

      # Spec-compliant Apache Parquet footer & column-chunk reader.
      module Reader
        extend self

        MAX_FOOTER_BYTES       = 64 * 1024 * 1024
        MAX_PAGE_BYTES         = 256 * 1024 * 1024
        MAX_BLOOM_FILTER_BYTES = 128 * 1024 * 1024 + 1024
        FOOTER_TAIL_READ_BYTES = 8_192_i64

        def read_metadata(io : IO) : FileMetaData
          # Parquet layout: PAR1 ... [FileMetaData] [4-byte LE footer len] PAR1
          if io.is_a?(IO::Memory)
            return read_metadata_from_bytes(Bytes.new(io.buffer, io.bytesize))
          end

          io.seek(0, IO::Seek::End)
          file_size = io.pos.to_i64
          raise Error.new("Parquet file too small (#{file_size} bytes)") if file_size < 12_i64

          tail_len = Math.min(file_size, FOOTER_TAIL_READ_BYTES).to_i32
          io.seek(file_size - tail_len.to_i64, IO::Seek::Set)
          tail = Bytes.new(tail_len)
          io.read_fully(tail)

          footer_len = parse_footer_tail(tail, file_size)
          if footer_len + 8 <= tail_len
            footer_slice = Bytes.new(tail.to_unsafe + (tail_len - 8 - footer_len), footer_len)
            return FileMetaData.read_thrift(ThriftCompact::Reader.new(IO::Memory.new(footer_slice, writable: false)))
          end

          io.seek(file_size - 8_i64 - footer_len.to_i64, IO::Seek::Set)
          footer_bytes = Bytes.new(footer_len)
          io.read_fully(footer_bytes)
          FileMetaData.read_thrift(ThriftCompact::Reader.new(IO::Memory.new(footer_bytes, writable: false)))
        end

        # Parses Parquet `FileMetaData` directly from an in-memory byte slice
        # with zero buffer copies.
        def read_metadata_from_bytes(bytes : Bytes) : FileMetaData
          file_size = bytes.size.to_i64
          raise Error.new("Parquet file too small (#{file_size} bytes)") if file_size < 12_i64
          footer_len = parse_footer_tail(bytes, file_size)
          footer_slice = Bytes.new(bytes.to_unsafe + (bytes.size - 8 - footer_len), footer_len)
          FileMetaData.read_thrift(ThriftCompact::Reader.new(IO::Memory.new(footer_slice, writable: false)))
        end

        # Reads Parquet footer metadata using a single tail range read (8 KiB)
        # without downloading the full object.
        def read_metadata(store : IOStore::ObjectStore, path : String) : FileMetaData
          if store.is_a?(IOStore::MemoryObjectStore)
            return read_metadata_from_bytes(store.get(path))
          end

          file_size = store.head_size(path)
          raise Error.new("Parquet file too small (#{file_size} bytes)") if file_size < 12_i64

          tail_len = Math.min(file_size, FOOTER_TAIL_READ_BYTES)
          tail_off = file_size - tail_len
          tail = store.get_range(path, tail_off, tail_len)
          footer_len = parse_footer_tail(tail, file_size)

          if footer_len.to_i64 + 8_i64 <= tail.size.to_i64
            footer_slice = Bytes.new(tail.to_unsafe + (tail.size - 8 - footer_len), footer_len)
            return FileMetaData.read_thrift(ThriftCompact::Reader.new(IO::Memory.new(footer_slice, writable: false)))
          end

          footer_off = file_size - 8_i64 - footer_len.to_i64
          prefix_len = tail_off - footer_off
          prefix = store.get_range(path, footer_off, prefix_len)
          footer_bytes = Bytes.new(footer_len)
          prefix.copy_to(footer_bytes) if prefix.size > 0
          tail_footer_bytes = footer_len - prefix.size
          if tail_footer_bytes > 0
            tail[0, tail_footer_bytes].copy_to(footer_bytes[prefix.size, tail_footer_bytes])
          end
          FileMetaData.read_thrift(ThriftCompact::Reader.new(IO::Memory.new(footer_bytes, writable: false)))
        end

        private def parse_footer_tail(tail : Bytes, file_size : Int64) : Int32
          raise Error.new("Parquet footer tail too small (#{tail.size} bytes)") if tail.size < 8
          magic_off = tail.size - 4
          unless tail[magic_off] == 'P'.ord.to_u8 &&
                 tail[magic_off + 1] == 'A'.ord.to_u8 &&
                 tail[magic_off + 2] == 'R'.ord.to_u8 &&
                 tail[magic_off + 3] == '1'.ord.to_u8
            raise Error.new("Invalid Parquet trailing magic")
          end
          footer_len = 0_i32
          Intrinsics.memcpy(pointerof(footer_len).as(Void*), (tail.to_unsafe + (tail.size - 8)).as(Void*), 4_u64, false)
          if footer_len < 0 || footer_len > MAX_FOOTER_BYTES || footer_len.to_i64 > file_size - 12_i64
            raise Error.new("Invalid Parquet footer length: #{footer_len} (file_size=#{file_size})")
          end
          footer_len
        end

        # Reads and parses an Apache Parquet Split-Block Bloom Filter (`BloomFilterHeader + bitset`)
        # from `io` at `chunk.bloom_filter_offset`. Returns `nil` if absent or unsupported.
        def read_bloom_filter(io : IO, chunk : ColumnChunkMeta) : Bloom::SplitBlockBloomFilter?
          bf_off = chunk.bloom_filter_offset
          return nil unless bf_off && bf_off >= 0_i64

          if (bf_len = chunk.bloom_filter_length) && bf_len > 0 && bf_len <= MAX_BLOOM_FILTER_BYTES
            if io.is_a?(IO::Memory)
              return nil if bf_off + bf_len.to_i64 > io.bytesize.to_i64
              return parse_bloom_filter_bytes(Bytes.new(io.buffer + bf_off.to_i32, bf_len))
            end
            io.seek(bf_off, IO::Seek::Set)
            raw = Bytes.new(bf_len)
            io.read_fully(raw)
            return parse_bloom_filter_bytes(raw)
          end

          io.seek(bf_off, IO::Seek::Set)
          header = BloomFilterHeader.read_thrift(ThriftCompact::Reader.new(io))
          return nil unless header.supported?
          nb = header.num_bytes
          return nil if nb < Bloom::SplitBlockBloomFilter::MIN_BYTES ||
                        nb > Bloom::SplitBlockBloomFilter::MAX_BYTES ||
                        (nb % Bloom::SplitBlockBloomFilter::BYTES_PER_BLOCK) != 0
          bitset = Bytes.new(nb)
          io.read_fully(bitset)
          Bloom::SplitBlockBloomFilter.from_bytes(bitset)
        end

        # Reads a Parquet Split-Block Bloom Filter from `store` using a single `get_range`
        # call whenever `chunk.bloom_filter_length` is present.
        def read_bloom_filter(
          store : IOStore::ObjectStore,
          path : String,
          chunk : ColumnChunkMeta,
        ) : Bloom::SplitBlockBloomFilter?
          bf_off = chunk.bloom_filter_offset
          return nil unless bf_off && bf_off >= 0_i64

          if (bf_len = chunk.bloom_filter_length) && bf_len > 0 && bf_len <= MAX_BLOOM_FILTER_BYTES
            raw = store.get_range(path, bf_off, bf_len.to_i64)
            return parse_bloom_filter_bytes(raw)
          end

          io = store.open_read_io(path)
          begin
            read_bloom_filter(io, chunk)
          ensure
            io.close
          end
        end

        private def parse_bloom_filter_bytes(raw : Bytes) : Bloom::SplitBlockBloomFilter?
          return nil if raw.empty?
          mem = IO::Memory.new(raw, writable: false)
          header = BloomFilterHeader.read_thrift(ThriftCompact::Reader.new(mem))
          return nil unless header.supported?
          nb = header.num_bytes
          return nil if nb < Bloom::SplitBlockBloomFilter::MIN_BYTES ||
                        nb > Bloom::SplitBlockBloomFilter::MAX_BYTES ||
                        (nb % Bloom::SplitBlockBloomFilter::BYTES_PER_BLOCK) != 0
          pos = mem.pos
          return nil if pos + nb > raw.size
          Bloom::SplitBlockBloomFilter.from_bytes(Bytes.new(raw.to_unsafe + pos, nb))
        end

        # Single-RPC/cached conditional Parquet footer load: returns `nil` if
        # `path` does not exist instead of requiring a preceding `exists?` call.
        def read_metadata_if_exists(store : IOStore::ObjectStore, path : String) : FileMetaData?
          if store.is_a?(IOStore::MemoryObjectStore)
            raw = store.get_if_exists(path)
            return nil unless raw
            return read_metadata_from_bytes(raw)
          end
          read_metadata(store, path)
        rescue IOStore::NotFoundError | File::NotFoundError
          nil
        end

        class Scratch
          property comp_buf : Bytes = Bytes.empty
          property decomp_buf : Bytes = Bytes.empty
          property dict_idx_buf : Slice(UInt32) = Slice(UInt32).empty
          property zstd_dctx : LibParquetZstd::DCtx? = nil

          def ensure_dict_idx_buf(count : Int32) : Pointer(UInt32)
            if @dict_idx_buf.size < count
              @dict_idx_buf = Slice(UInt32).new(Math.max(count, @dict_idx_buf.size * 2))
            end
            @dict_idx_buf.to_unsafe
          end

          def read_slice(io : IO, len : Int32) : Bytes
            raise Error.new("Invalid Parquet page slice length: #{len}") if len < 0 || len > MAX_PAGE_BYTES
            return Bytes.empty if len == 0
            if io.is_a?(IO::Memory)
              pos = io.pos
              raise IO::EOFError.new if len.to_i64 > (io.bytesize - pos).to_i64
              io.pos = pos + len
              return Bytes.new(io.buffer + pos, len)
            end
            if @comp_buf.size < len
              doubled = Math.min(@comp_buf.size.to_i64 * 2_i64, MAX_PAGE_BYTES.to_i64).to_i32
              @comp_buf = Bytes.new(Math.max(len, doubled))
            end
            slice = @comp_buf[0, len]
            io.read_fully(slice)
            slice
          end

          def decompress(bytes : Bytes, codec : Compression, uncompressed_size : Int32) : Bytes
            if uncompressed_size < 0 || uncompressed_size > MAX_PAGE_BYTES
              raise Error.new("Invalid Parquet uncompressed page size: #{uncompressed_size}")
            end
            case codec
            when .uncompressed?
              bytes
            when .snappy?
              return Bytes.empty if bytes.empty?
              ulen = SnappyCodec.uncompressed_length(bytes)
              return Bytes.empty if ulen == 0
              if ulen < 0 || ulen > MAX_PAGE_BYTES
                raise Error.new("Invalid Snappy uncompressed page size: #{ulen}")
              end
              if @decomp_buf.size < ulen
                doubled = Math.min(@decomp_buf.size.to_i64 * 2_i64, MAX_PAGE_BYTES.to_i64).to_i32
                @decomp_buf = Bytes.new(Math.max(ulen, doubled))
              end
              written = SnappyCodec.decompress_into(bytes, @decomp_buf.to_unsafe, ulen)
              @decomp_buf[0, written]
            when .gzip?
              buf = IO::Memory.new(Math.min(uncompressed_size, 65_536))
              chunk = Bytes.new(16_384)
              total = 0_i64
              Compress::Gzip::Reader.open(IO::Memory.new(bytes, writable: false)) do |gz|
                loop do
                  n = gz.read(chunk)
                  break if n == 0
                  total += n.to_i64
                  if total > MAX_PAGE_BYTES.to_i64
                    raise Error.new("Decompressed Parquet gzip page exceeds limit #{MAX_PAGE_BYTES}")
                  end
                  buf.write(chunk[0, n])
                end
              end
              buf.to_slice
            when .zstd?
              return Bytes.empty if uncompressed_size == 0
              if @decomp_buf.size < uncompressed_size
                doubled = Math.min(@decomp_buf.size.to_i64 * 2_i64, MAX_PAGE_BYTES.to_i64).to_i32
                @decomp_buf = Bytes.new(Math.max(uncompressed_size, doubled))
              end
              dctx = @zstd_dctx ||= ZstdCodec.acquire_dctx
              written = ZstdCodec.decompress_with_ctx(dctx, bytes, @decomp_buf[0, uncompressed_size])
              @decomp_buf[0, written]
            else
              raise UnsupportedError.new("Parquet reader compression #{codec} not supported yet")
            end
          end

          def close : Nil
            if dctx = @zstd_dctx
              @zstd_dctx = nil
              ZstdCodec.release_dctx(dctx)
            end
          end
        end

        def read_column_chunk(
          io : IO,
          chunk : ColumnChunkMeta,
          field : Columnar::Field,
          pool : Columnar::MemoryPool,
          scratch : Scratch? = nil,
        ) : Columnar::ColumnArray
          owned_scratch = scratch.nil?
          sc = scratch || Scratch.new
          dict_values : Columnar::ColumnArray? = nil
          parts = [] of Columnar::ColumnArray
          total_read = 0_i64

          begin
            if dict_off = chunk.dictionary_page_offset
              if dict_off >= 0_i64 && dict_off < chunk.data_page_offset
                io.seek(dict_off, IO::Seek::Set)
                d_header = PageHeader.read_thrift(ThriftCompact::Reader.new(io))
                if d_header.page_type.dictionary_page?
                  dict_values = decode_dictionary_page(io, d_header, chunk.codec, field.data_type, pool, sc)
                end
              end
            end

            io.seek(chunk.data_page_offset, IO::Seek::Set)
            while total_read < chunk.num_values
              header = PageHeader.read_thrift(ThriftCompact::Reader.new(io))
              case header.page_type
              when .dictionary_page?
                dict_values.try(&.release)
                dict_values = decode_dictionary_page(io, header, chunk.codec, field.data_type, pool, sc)
              when .data_page?
                comp_bytes = sc.read_slice(io, header.compressed_page_size)
                page_bytes = sc.decompress(comp_bytes, chunk.codec, header.uncompressed_page_size)

                v1_validity : Columnar::ValidityBitmap? = nil
                v1_non_null = header.num_values
                val_offset = 0
                if field.nullable?
                  v1_validity, v1_non_null, val_offset = RleDefLevels.decode_from_bytes(page_bytes, 0, header.num_values, pool)
                end

                val_slice = val_offset < page_bytes.size ? Bytes.new(page_bytes.to_unsafe + val_offset, page_bytes.size - val_offset) : Bytes.empty
                parts << decode_page_values_bytes(val_slice, header.encoding, field.data_type, header.num_values, v1_non_null, v1_validity, dict_values, pool, sc)
                total_read += header.num_values.to_i64
              when .data_page_v2?
                rep_len = header.repetition_levels_byte_length
                def_len = header.definition_levels_byte_length
                if rep_len > 0
                  sc.read_slice(io, rep_len)
                end

                v2_validity : Columnar::ValidityBitmap? = nil
                v2_non_null = header.num_values
                if def_len > 0
                  def_raw = sc.read_slice(io, def_len)
                  if field.nullable?
                    v2_validity, v2_non_null = RleDefLevels.decode_raw(def_raw, header.num_values, pool)
                  end
                elsif field.nullable? && header.num_nulls > 0
                  # All-null edge case with zero-length def levels
                  v2_validity = Columnar::ValidityBitmap.new_filled(header.num_values, false, pool)
                  v2_non_null = 0
                end

                val_comp_len = header.compressed_page_size - rep_len - def_len
                val_uncomp_len = header.uncompressed_page_size - rep_len - def_len
                decoded_val_bytes = begin
                  val_bytes = sc.read_slice(io, Math.max(val_comp_len, 0))
                  if header.is_compressed? && !chunk.codec.uncompressed?
                    sc.decompress(val_bytes, chunk.codec, Math.max(val_uncomp_len, 0))
                  else
                    val_bytes
                  end
                rescue ex
                  v2_validity.try(&.release)
                  raise ex
                end

                parts << decode_page_values_bytes(decoded_val_bytes, header.encoding, field.data_type, header.num_values, v2_non_null, v2_validity, dict_values, pool, sc)
                total_read += header.num_values.to_i64
              else
                raise UnsupportedError.new("Unsupported Parquet page type #{header.page_type}")
              end
            end

            if parts.empty?
              PlainCodec.decode_column_bytes(Bytes.empty, field.data_type, 0, nil, pool)[0]
            elsif parts.size == 1
              parts.pop
            else
              merged = Columnar::Kernels.concat_arrays(parts, pool)
              parts.each(&.release)
              parts.clear
              merged
            end
          rescue ex
            parts.each(&.release)
            raise ex
          ensure
            dict_values.try(&.release)
            sc.close if owned_scratch
          end
        end

        private def decode_dictionary_page(
          io : IO,
          header : PageHeader,
          codec : Compression,
          dt : Columnar::DataType,
          pool : Columnar::MemoryPool,
          sc : Scratch,
        ) : Columnar::ColumnArray
          comp_bytes = sc.read_slice(io, header.compressed_page_size)
          raw = sc.decompress(comp_bytes, codec, header.uncompressed_page_size)
          PlainCodec.decode_column_bytes(raw, dt, header.num_values, nil, pool)[0]
        end

        private def decode_page_values_bytes(
          val_slice : Bytes,
          encoding : Encoding,
          dt : Columnar::DataType,
          num_values : Int32,
          non_null_count : Int32,
          validity : Columnar::ValidityBitmap?,
          dict_values : Columnar::ColumnArray?,
          pool : Columnar::MemoryPool,
          sc : Scratch,
        ) : Columnar::ColumnArray
          begin
            case encoding
            when .plain?
              PlainCodec.decode_column_bytes(val_slice, dt, num_values, validity, pool)[0]
            when .plain_dictionary?, .rle_dictionary?
              dict = dict_values || raise Error.new("Parquet dictionary-encoded page missing DictionaryPage")
              bit_width = val_slice.empty? ? 0 : val_slice[0].to_i32
              idx_ptr = sc.ensure_dict_idx_buf(non_null_count)
              RleDefLevels.decode_rle_hybrid_indices_bytes(val_slice, 1, bit_width, non_null_count, idx_ptr)
              gather_dictionary_values(dict, idx_ptr, dt, num_values, validity, pool)
            else
              raise UnsupportedError.new("Unsupported Parquet page encoding #{encoding}")
            end
          rescue ex
            validity.try(&.release)
            raise ex
          end
        end

        private def gather_dictionary_values(
          dict : Columnar::ColumnArray,
          indices : Pointer(UInt32),
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::ColumnArray
          case dict
          when Columnar::Int8Array    then gather_dict_prim(dict, Int8, indices, dt, num_values, validity, pool)
          when Columnar::Int16Array   then gather_dict_prim(dict, Int16, indices, dt, num_values, validity, pool)
          when Columnar::Int32Array   then gather_dict_prim(dict, Int32, indices, dt, num_values, validity, pool)
          when Columnar::Int64Array   then gather_dict_prim(dict, Int64, indices, dt, num_values, validity, pool)
          when Columnar::UInt8Array   then gather_dict_prim(dict, UInt8, indices, dt, num_values, validity, pool)
          when Columnar::UInt16Array  then gather_dict_prim(dict, UInt16, indices, dt, num_values, validity, pool)
          when Columnar::UInt32Array  then gather_dict_prim(dict, UInt32, indices, dt, num_values, validity, pool)
          when Columnar::UInt64Array  then gather_dict_prim(dict, UInt64, indices, dt, num_values, validity, pool)
          when Columnar::Float32Array then gather_dict_prim(dict, Float32, indices, dt, num_values, validity, pool)
          when Columnar::Float64Array then gather_dict_prim(dict, Float64, indices, dt, num_values, validity, pool)
          when Columnar::BooleanArray
            words = Columnar::ValidityBitmap.words_for_bits(num_values)
            val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
            dst = val_buf.data_ptr
            dict_len = dict.length
            idx_pos = 0
            begin
              num_values.times do |i|
                next if validity && validity.null?(i)
                di = indices[idx_pos].to_i32
                idx_pos += 1
                raise Error.new("Parquet dictionary index #{di} out of bounds (#{dict_len})") if di < 0 || di >= dict_len
                if dict.raw_value(di)
                  dst[i >> 3] |= (1_u8 << (i & 7))
                end
              end
              Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, num_values), validity, num_values)
            rescue ex
              val_buf.release
              raise ex
            end
          when Columnar::Utf8ViewArray, Columnar::BinaryViewArray
            # Zero-copy dictionary gather: retain dict's out-of-line data_buffers directly
            # and copy 16-byte StringView slots straight into a pre-allocated AlignedBuffer!
            views_buf = Columnar::AlignedBuffer.allocate(num_values.to_i64 * sizeof(Columnar::StringView), pool: pool, zero: false)
            dst_views = views_buf.as_ptr(Columnar::StringView)
            dict_views = dict.views_ptr
            dict_len = dict.length
            begin
              if validity.nil?
                i = 0
                while i < num_values
                  di = indices[i].to_i32
                  raise Error.new("Parquet dictionary index #{di} out of bounds (#{dict_len})") if di < 0 || di >= dict_len
                  dst_views[i] = dict_views[di]
                  i += 1
                end
              else
                v_zero = validity.bit_offset == 0
                v_bytes = validity.buffer.data_ptr
                idx_pos = 0
                i = 0
                while i < num_values
                  is_valid = v_zero ? (((v_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : validity.valid?(i)
                  if is_valid
                    di = indices[idx_pos].to_i32
                    idx_pos += 1
                    raise Error.new("Parquet dictionary index #{di} out of bounds (#{dict_len})") if di < 0 || di >= dict_len
                    dst_views[i] = dict_views[di]
                  else
                    dst_views[i] = Columnar::StringView.new
                  end
                  i += 1
                end
              end

              retained_bufs = dict.data_buffers.map(&.retain)
              if dt.kind.binary_view? || dict.is_a?(SchemaEvolution::BinaryViewNullArray)
                SchemaEvolution::BinaryViewNullArray.new(views_buf, retained_bufs, num_values, validity)
              else
                Columnar::Utf8ViewArray.new(views_buf, retained_bufs, num_values, validity)
              end
            rescue ex
              views_buf.release
              raise ex
            end
          else
            raise UnsupportedError.new("Unsupported Parquet dictionary value type #{dict.class}")
          end
        end

        private def gather_dict_prim(
          dict : Columnar::PrimitiveArray(T),
          type : T.class,
          indices : Pointer(UInt32),
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::PrimitiveArray(T) forall T
          buf = Columnar::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
          dst = buf.as_ptr(T)
          src = dict.values_ptr
          dict_len = dict.length
          begin
            if validity.nil?
              i = 0
              while i < num_values
                di = indices[i].to_i32
                raise Error.new("Parquet dictionary index #{di} out of bounds (#{dict_len})") if di < 0 || di >= dict_len
                dst[i] = src[di]
                i += 1
              end
            else
              v_zero = validity.bit_offset == 0
              v_bytes = validity.buffer.data_ptr
              idx_pos = 0
              i = 0
              while i < num_values
                is_valid = v_zero ? (((v_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : validity.valid?(i)
                if is_valid
                  di = indices[idx_pos].to_i32
                  idx_pos += 1
                  raise Error.new("Parquet dictionary index #{di} out of bounds (#{dict_len})") if di < 0 || di >= dict_len
                  dst[i] = src[di]
                end
                i += 1
              end
            end
            Columnar::PrimitiveArray(T).new(buf, num_values, validity, dt)
          rescue ex
            buf.release
            raise ex
          end
        end

        private def decompress(bytes : Bytes, codec : Compression, uncompressed_size : Int32) : Bytes
          case codec
          when .uncompressed?
            bytes
          when .snappy?
            SnappyCodec.decompress(bytes)
          when .gzip?
            buf = IO::Memory.new(uncompressed_size)
            Compress::Gzip::Reader.open(IO::Memory.new(bytes, writable: false)) do |gz|
              IO.copy(gz, buf)
            end
            buf.to_slice
          when .zstd?
            ZstdCodec.decompress(bytes, uncompressed_size)
          else
            raise UnsupportedError.new("Parquet reader compression #{codec} not supported yet")
          end
        end
      end

      alias ParquetWriter = Writer
      alias ParquetReader = Reader

      # Parquet `TableProvider` with projection pushdown, limit pushdown,
      # row-group min/max statistics pruning, and Apache Parquet Split-Block Bloom Filter pruning.
      class ParquetTable
        include TableProvider

        getter store : IOStore::ObjectStore
        getter path : String
        getter metadata : FileMetaData
        getter schema : Columnar::Schema
        getter bloom_cache : BloomFilterCache

        def initialize(
          @store : IOStore::ObjectStore,
          @path : String,
          metadata : FileMetaData? = nil,
          @bloom_cache : BloomFilterCache = BloomFilterCache.new,
        )
          @metadata = metadata || Reader.read_metadata(@store, @path)
          @schema = @metadata.to_querious_schema
        end

        def boundedness : Boundedness
          Boundedness::Bounded
        end

        def statistics : TableStatistics?
          TableStatistics.new(row_count: @metadata.num_rows)
        end

        def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
          filters.map do |f|
            if prunable_filter?(f)
              FilterPushdown::Inexact
            else
              FilterPushdown::Unsupported
            end
          end
        end

        private def prunable_filter?(expr : LogicalExpr) : Bool
          case expr
          when BinaryExpr
            return prunable_filter?(expr.left) || prunable_filter?(expr.right) if expr.op.and?
            return prunable_filter?(expr.left) && prunable_filter?(expr.right) if expr.op.or?
            expr.op.comparison? && (
              (expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)) ||
                (expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr))
            )
          when InListExpr
            !expr.negated? &&
              expr.expr.is_a?(ColumnExpr) &&
              !expr.list.empty? &&
              expr.list.all?(&.is_a?(LiteralExpr))
          else
            false
          end
        end

        def scan(
          projection : Array(Int32)?,
          filters : Array(LogicalExpr),
          fetch : Int64?,
        ) : ExecutionPlan
          ParquetScanExec.new(@store, @path, @metadata, @schema, projection, filters, fetch, bloom_cache: @bloom_cache)
        end
      end

      class ParquetScanExec < ExecutionPlan
        getter store : IOStore::ObjectStore
        getter path : String
        getter metadata : FileMetaData
        getter full_schema : Columnar::Schema
        getter schema : Columnar::Schema
        getter projection : Array(Int32)?
        getter filters : Array(LogicalExpr)
        getter fetch : Int64?
        getter pruned_row_groups : Int32
        getter bloom_pruned_row_groups : Int32
        getter partitions : Int32

        @active_row_groups : Array(RowGroupMeta)
        @bloom_cache : BloomFilterCache?

        def initialize(
          @store : IOStore::ObjectStore,
          @path : String,
          @metadata : FileMetaData,
          @full_schema : Columnar::Schema,
          @projection : Array(Int32)? = nil,
          @filters : Array(LogicalExpr) = [] of LogicalExpr,
          @fetch : Int64? = nil,
          @partitions : Int32 = 1,
          active_row_groups : Array(RowGroupMeta)? = nil,
          pruned_row_groups : Int32? = nil,
          bloom_pruned_row_groups : Int32? = nil,
          @bloom_cache : BloomFilterCache? = nil,
        )
          raise ArgumentError.new("ParquetScanExec partitions must be >= 1, got #{@partitions}") if @partitions < 1
          @schema = if proj = @projection
                      @full_schema.project(proj)
                    else
                      @full_schema
                    end
          if precomputed = active_row_groups
            @active_row_groups = precomputed
            @pruned_row_groups = pruned_row_groups || 0
            @bloom_pruned_row_groups = bloom_pruned_row_groups || 0
          else
            @active_row_groups = [] of RowGroupMeta
            pruned = 0
            bloom_pruned = 0
            cache = @bloom_cache
            @metadata.row_groups.each_with_index do |rg, rg_idx|
              is_pruned, via_bloom = RowGroupPruner.prune_row_group(rg, @full_schema, @filters) do |col_idx|
                col_meta = rg.columns[col_idx]
                if c = cache
                  c.fetch(@path, rg_idx, col_idx) do
                    Reader.read_bloom_filter(@store, @path, col_meta)
                  end
                else
                  Reader.read_bloom_filter(@store, @path, col_meta)
                end
              end
              if is_pruned
                pruned += 1
                bloom_pruned += 1 if via_bloom
              else
                @active_row_groups << rg
              end
            end
            @pruned_row_groups = pruned
            @bloom_pruned_row_groups = bloom_pruned
          end
        end

        def boundedness : Boundedness
          Boundedness::Bounded
        end

        def output_partitioning : Partitioning
          Partitioning::Unknown.new(@partitions)
        end

        def with_target_partitions(target_partitions : Int32) : ExecutionPlan
          if @partitions == 1 && @fetch.nil? && @active_row_groups.size > 1 && target_partitions > 1
            eff = Math.min(target_partitions, @active_row_groups.size)
            ParquetScanExec.new(
              @store,
              @path,
              @metadata,
              @full_schema,
              @projection,
              @filters,
              @fetch,
              partitions: eff,
              active_row_groups: @active_row_groups,
              pruned_row_groups: @pruned_row_groups,
              bloom_pruned_row_groups: @bloom_pruned_row_groups,
              bloom_cache: @bloom_cache,
            )
          else
            self
          end
        end

        def estimated_row_count : Int64?
          total = @active_row_groups.sum(&.num_rows)
          if f = @fetch
            Math.min(total, f)
          else
            total
          end
        end

        def children : Array(ExecutionPlan)
          [] of ExecutionPlan
        end

        def execute(partition : Int32, context : TaskContext) : RecordBatchStream
          if partition < 0 || partition >= @partitions
            raise ArgumentError.new("ParquetScanExec partition #{partition} out of range 0...#{@partitions}")
          end

          col_indices = @projection || (0...@full_schema.size).to_a
          pool = context.memory_pool
          store = @store
          path = @path
          rgs = if @partitions == 1
                  @active_row_groups
                else
                  total = @active_row_groups.size
                  base = total // @partitions
                  rem = total % @partitions
                  start = partition * base + Math.min(partition, rem)
                  len = base + (partition < rem ? 1 : 0)
                  len > 0 ? @active_row_groups[start, len] : [] of RowGroupMeta
                end
          full_schema = @full_schema
          out_schema = @schema
          fetch = @fetch

          ChannelBatchStream.spawn(out_schema, context) do |sender|
            emitted = 0_i64
            unless rgs.empty?
              scratch = Reader::Scratch.new
              begin
                store.open_read(path) do |io|
                  rgs.each do |rg|
                    break if sender.cancelled?
                    break if fetch && emitted >= fetch

                    cols = Array(Columnar::ColumnArray).new(col_indices.size)
                    begin
                      col_indices.each do |ci|
                        cols << Reader.read_column_chunk(io, rg.columns[ci], full_schema[ci], pool, scratch)
                      end
                      batch = Columnar::RecordBatch.new(out_schema, cols, rg.num_rows.to_i32, nil)
                    rescue ex
                      cols.each(&.release)
                      raise ex
                    end

                    if fetch
                      rem = (fetch - emitted).to_i32
                      if batch.row_count > rem
                        sliced = batch.slice(0, rem)
                        batch.release
                        batch = sliced
                      end
                    end

                    begin
                      context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
                    rescue ex
                      batch.release
                      raise ex
                    end

                    emitted += batch.row_count
                    break unless sender.send(batch)
                  end
                end
              ensure
                scratch.close
              end
            end
            sender.send(Watermark::MAX)
          end
        end

        def describe(io : IO, indent : Int32 = 0) : Nil
          parts = ["ParquetScanExec: #{@path.inspect} row_groups=#{@active_row_groups.size}/#{@metadata.row_groups.size}"]
          parts << "partitions=#{@partitions}" if @partitions > 1
          parts << "pruned=#{@pruned_row_groups}" if @pruned_row_groups > 0
          parts << "bloom_pruned=#{@bloom_pruned_row_groups}" if @bloom_pruned_row_groups > 0
          if proj = @projection
            parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
          end
          if f = @fetch
            parts << "fetch=#{f}"
          end
          write_line(io, indent, parts.join(' '))
        end
      end
    end
  end
end
