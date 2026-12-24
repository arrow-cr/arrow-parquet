require "compress/gzip"
require "json"
require "sync"
require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-file"
require "object-store"
require "./metadata"
require "./codecs"

module Arrow
  module Parquet
    # RLE / Bit-Packed Hybrid encoder & decoder for Parquet definition levels
    # (bit_width = 1 for flat nullable columns, per Parquet format specification).
    module RleDefLevels
      extend self

      # Writes 4-byte LE length prefix + RLE-encoded definition levels (`1` = valid, `0` = null).
      def encode(col : Arrow::ColumnArray, io : IO) : Nil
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
      def encode_raw(col : Arrow::ColumnArray) : Bytes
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

      private def encode_runs_to_io(col : Arrow::ColumnArray, payload : IO) : Nil
        len = col.length
        run_buf = uninitialized StaticArray(UInt8, 512)
        rb_ptr = run_buf.to_unsafe
        rb_pos = 0
        if (v = col.validity) && (v.bit_offset & 7) == 0
          v_bytes = v.buffer.data_ptr + (v.bit_offset >> 3)
          full_bytes = len >> 3
          rem_bits = len & 7
          b_idx = 0
          while b_idx < full_bytes
            b0 = v_bytes[b_idx]
            if b0 == 0xFF_u8 || b0 == 0x00_u8
              run_start = b_idx
              while b_idx < full_bytes && v_bytes[b_idx] == b0
                b_idx += 1
              end
              run_bytes = b_idx - run_start
              if run_bytes >= 8
                # RLE run of uniform bits (>= 64 bits)
                if rb_pos + 12 > 512
                  payload.write(Bytes.new(rb_ptr, rb_pos))
                  rb_pos = 0
                end
                rb_pos += write_uvarint_buf(rb_ptr + rb_pos, (run_bytes.to_u64 << 3) << 1)
                rb_ptr[rb_pos] = b0 == 0xFF_u8 ? 1_u8 : 0_u8
                rb_pos += 1
                next
              else
                b_idx = run_start
              end
            end

            # Bit-packed run: scan until we hit >= 8 consecutive uniform bytes or reach chunk limit
            bp_start = b_idx
            max_end = Math.min(full_bytes, bp_start + 504)
            while b_idx < max_end
              cur = v_bytes[b_idx]
              if (cur == 0xFF_u8 || cur == 0x00_u8) && b_idx + 8 <= full_bytes
                # Check if at least 8 uniform bytes start here
                k = 1
                while k < 8 && v_bytes[b_idx + k] == cur
                  k += 1
                end
                break if k == 8
              end
              b_idx += 1
            end
            groups = b_idx - bp_start
            if groups > 0
              if rb_pos > 0
                payload.write(Bytes.new(rb_ptr, rb_pos))
                rb_pos = 0
              end
              hdr_len = write_uvarint_buf(rb_ptr, (groups.to_u64 << 1) | 1_u64)
              payload.write(Bytes.new(rb_ptr, hdr_len))
              payload.write(Bytes.new(v_bytes + bp_start, groups))
            end
          end

          if rem_bits > 0
            last_byte = v_bytes[full_bytes] & ((1_u32 << rem_bits) - 1_u32).to_u8
            if rb_pos + 3 > 512
              payload.write(Bytes.new(rb_ptr, rb_pos))
              rb_pos = 0
            end
            rb_ptr[rb_pos] = 3_u8 # 1 bit-packed group of 8 values: (1 << 1) | 1 = 3
            rb_ptr[rb_pos + 1] = last_byte
            rb_pos += 2
          end
        else
          # General fallback for arbitrary non-byte-aligned bit_offset: pack 8 bits at a time
          i = 0
          while i < len
            groups_max = Math.min(((len - i) + 7) >> 3, 63)
            if rb_pos + 2 + groups_max > 512
              payload.write(Bytes.new(rb_ptr, rb_pos))
              rb_pos = 0
            end
            rb_pos += write_uvarint_buf(rb_ptr + rb_pos, (groups_max.to_u64 << 1) | 1_u64)
            groups_max.times do
              byte = 0_u8
              8.times do |bit|
                break if i >= len
                byte |= (1_u8 << bit) if col.valid?(i)
                i += 1
              end
              rb_ptr[rb_pos] = byte
              rb_pos += 1
            end
          end
        end
        payload.write(Bytes.new(rb_ptr, rb_pos)) if rb_pos > 0
      end

      # Decodes 4-byte LE length-prefixed RLE / Bit-Packed definition levels into a `ValidityBitmap?`.
      # Returns `{validity_bitmap, non_null_count}`.
      def decode(io : IO, num_values : Int32, pool : Arrow::MemoryPool) : {Arrow::ValidityBitmap?, Int32}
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
      def decode_from_bytes(data : Bytes, offset : Int32, num_values : Int32, pool : Arrow::MemoryPool) : {Arrow::ValidityBitmap?, Int32, Int32}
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
      def decode_raw(raw : Bytes, num_values : Int32, pool : Arrow::MemoryPool) : {Arrow::ValidityBitmap?, Int32}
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
                return {Arrow::ValidityBitmap.new_filled(num_values, false, pool), 0}
              end
            end
          end
        end

        words = Arrow::ValidityBitmap.words_for_bits(num_values)
        buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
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
                  src_bp = ptr + pos
                  Arrow::AlignedLibC.memcpy((dst + (decoded >> 3)).as(Void*), src_bp.as(Void*), bulk_bytes.to_u64)
                  k = 0
                  while k + 8 <= bulk_bytes
                    w64 = 0_u64
                    Intrinsics.memcpy(pointerof(w64).as(Void*), (src_bp + k).as(Void*), 8_u64, false)
                    valid_count += w64.popcount.to_i32
                    k += 8
                  end
                  while k < bulk_bytes
                    valid_count += src_bp[k].popcount.to_i32
                    k += 1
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
            {Arrow::ValidityBitmap.new(buf, 0, num_values, num_values - valid_count), valid_count}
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
          Arrow::AlignedLibC.memset((dst + (pos >> 3)).as(Void*), 0xFF, full_bytes.to_u64)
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

            if bit_width == 8
              total = Math.min(groups * 8, count - out_i)
              k = 0
              while k < total
                out_ptr[out_i + k] = bp[k].to_u32
                k += 1
              end
              out_i += total
            elsif bit_width == 16
              total = Math.min(groups * 8, count - out_i)
              k = 0
              while k < total
                u16 = 0_u16
                Intrinsics.memcpy(pointerof(u16).as(Void*), (bp + (k << 1)).as(Void*), 2_u64, false)
                out_ptr[out_i + k] = u16.to_u32
                k += 1
              end
              out_i += total
            elsif bit_width < 8
              # Each group of 8 values fits in < 8 bytes (a single UInt64!)
              bp_end = bp + num_bytes
              g = 0
              while g < groups && out_i < count
                grp_ptr = bp + g * bit_width
                word = 0_u64
                if grp_ptr + 8 <= bp_end
                  Intrinsics.memcpy(pointerof(word).as(Void*), grp_ptr.as(Void*), 8_u64, false)
                else
                  b_i = 0
                  while b_i < bit_width
                    word |= grp_ptr[b_i].to_u64 << (b_i * 8)
                    b_i += 1
                  end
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
            elsif bit_width < 16
              # Each group of 8 values fits in 9..15 bytes (<= 16 bytes -> two UInt64s!)
              bp_end = bp + num_bytes
              g = 0
              while g < groups && out_i < count
                grp_ptr = bp + g * bit_width
                lo = 0_u64
                hi = 0_u64
                Intrinsics.memcpy(pointerof(lo).as(Void*), grp_ptr.as(Void*), 8_u64, false)
                hi_bytes = bit_width - 8
                if grp_ptr + 16 <= bp_end
                  Intrinsics.memcpy(pointerof(hi).as(Void*), (grp_ptr + 8).as(Void*), 8_u64, false)
                else
                  Intrinsics.memcpy(pointerof(hi).as(Void*), (grp_ptr + 8).as(Void*), hi_bytes.to_u64, false)
                end
                rem = Math.min(8, count - out_i)
                v_i = 0
                bit_off = 0
                while v_i < rem
                  val = if bit_off + bit_width <= 64
                          (lo >> bit_off) & mask
                        elsif bit_off >= 64
                          (hi >> (bit_off - 64)) & mask
                        else
                          ((lo >> bit_off) | (hi << (64 - bit_off))) & mask
                        end
                  out_ptr[out_i + v_i] = val.to_u32
                  bit_off += bit_width
                  v_i += 1
                end
                out_i += rem
                g += 1
              end
            elsif bit_width == 32
              total = Math.min(groups * 8, count - out_i)
              Intrinsics.memcpy((out_ptr + out_i).as(Void*), bp.as(Void*), (total * 4).to_u64, false)
              out_i += total
            else
              # bit_width 17..31: 64-bit sliding bit accumulator
              total = Math.min(groups * 8, count - out_i)
              bp_pos = 0
              bit_buf = 0_u64
              bits_in_buf = 0
              v_i = 0
              while v_i < total
                while bits_in_buf < bit_width
                  bit_buf |= bp[bp_pos].to_u64 << bits_in_buf
                  bp_pos += 1
                  bits_in_buf += 8
                end
                out_ptr[out_i + v_i] = (bit_buf & mask).to_u32
                bit_buf >>= bit_width
                bits_in_buf -= bit_width
                v_i += 1
              end
              out_i += total
            end
          end
        end
      end

      # Encodes dictionary indices in Parquet RLE/Bit-Packed hybrid format
      # (leading 1-byte `bit_width` followed by RLE runs for repeats >= 8 and bit-packed 8-value groups otherwise).
      def encode_rle_hybrid_indices(indices : Array(UInt32) | Slice(UInt32), bit_width : Int32, io : IO) : Nil
        io.write_byte(bit_width.to_u8)
        n = indices.size
        return if n == 0

        if bit_width == 0
          hdr = uninitialized StaticArray(UInt8, 12)
          hdr_len = write_uvarint_buf(hdr.to_unsafe, n.to_u64 << 1)
          io.write(Bytes.new(hdr.to_unsafe, hdr_len))
          return
        end

        ptr = indices.to_unsafe
        byte_width = (bit_width + 7) // 8
        out_buf = uninitialized StaticArray(UInt8, 4096)
        ob_ptr = out_buf.to_unsafe
        ob_pos = 0

        i = 0
        while i < n
          # Check for RLE run of length >= 8
          val = ptr[i]
          run_len = 1
          while i + run_len < n && ptr[i + run_len] == val
            run_len += 1
          end

          if run_len >= 8
            if ob_pos + 16 > 4096
              io.write(Bytes.new(ob_ptr, ob_pos))
              ob_pos = 0
            end
            ob_pos += write_uvarint_buf(ob_ptr + ob_pos, run_len.to_u64 << 1)
            k = 0
            while k < byte_width
              ob_ptr[ob_pos] = ((val >> (k * 8)) & 0xFF_u32).to_u8
              ob_pos += 1
              k += 1
            end
            i += run_len
            next
          end

          # Gather a bit-packed run of groups of 8 values (up to 63 groups = 504 values)
          bp_start = i
          i += run_len
          while i < n && (i - bp_start) < 504
            v2 = ptr[i]
            r2 = 1
            while i + r2 < n && ptr[i + r2] == v2 && r2 < 8
              r2 += 1
            end
            if r2 >= 8
              # Align end of bit-packed run to a multiple of 8 if possible
              rem = (i - bp_start) & 7
              if rem == 0
                break
              else
                take = Math.min(8 - rem, r2)
                i += take
                break
              end
            end
            i += r2
          end

          count = i - bp_start
          groups = (count + 7) >> 3
          needed = 12 + groups * bit_width
          if ob_pos + needed > 4096
            io.write(Bytes.new(ob_ptr, ob_pos))
            ob_pos = 0
          end
          ob_pos += write_uvarint_buf(ob_ptr + ob_pos, (groups.to_u64 << 1) | 1_u64)

          g = 0
          while g < groups
            base = bp_start + (g << 3)
            if bit_width <= 8
              word = 0_u64
              rem = n - base
              if rem >= 8
                word = ptr[base].to_u64 |
                       (ptr[base + 1].to_u64 << bit_width) |
                       (ptr[base + 2].to_u64 << (bit_width * 2)) |
                       (ptr[base + 3].to_u64 << (bit_width * 3)) |
                       (ptr[base + 4].to_u64 << (bit_width * 4)) |
                       (ptr[base + 5].to_u64 << (bit_width * 5)) |
                       (ptr[base + 6].to_u64 << (bit_width * 6)) |
                       (ptr[base + 7].to_u64 << (bit_width * 7))
              else
                k = 0
                while k < rem
                  word |= ptr[base + k].to_u64 << (bit_width * k)
                  k += 1
                end
              end
              Intrinsics.memcpy((ob_ptr + ob_pos).as(Void*), pointerof(word).as(Void*), bit_width.to_u64, false)
              ob_pos += bit_width
            else
              bit_buf = 0_u64
              bits_in_buf = 0
              k = 0
              while k < 8
                v = (base + k < n) ? ptr[base + k].to_u64 : 0_u64
                bit_buf |= v << bits_in_buf
                bits_in_buf += bit_width
                while bits_in_buf >= 8
                  ob_ptr[ob_pos] = (bit_buf & 0xFF_u64).to_u8
                  ob_pos += 1
                  bit_buf >>= 8
                  bits_in_buf -= 8
                end
                k += 1
              end
            end
            g += 1
          end
        end

        io.write(Bytes.new(ob_ptr, ob_pos)) if ob_pos > 0
      end
    end

    # PLAIN encoding/decoding and column min/max statistics computation.
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # col = Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool)
    # io = IO::Memory.new
    # begin
    #   stats = Arrow::Parquet::PlainCodec.encode_column(col, io)
    #   stats.null_count # => 0_i64
    #   io.rewind
    #   decoded = Arrow::Parquet::PlainCodec.decode_column(io, Arrow::DataType.int64, 3, nil, pool)
    #   decoded.as(Arrow::Int64Array).to_a # => [10_i64, 20_i64, 30_i64]
    #   decoded.release
    # ensure
    #   col.release
    # end
    # ```
    module PlainCodec
      extend self

      # Encodes all non-null values of `col` into `io` using Parquet PLAIN encoding
      # and returns the computed `ColumnStatistics` (min, max, and null count).
      def encode_column(col : Arrow::ColumnArray, io : IO) : ColumnStatistics
        len = col.length
        null_c = col.null_count.to_i64
        case col
        when Arrow::Int8Array
          encode_int_as_i32_stats(col, io, null_c)
        when Arrow::Int16Array
          encode_int_as_i32_stats(col, io, null_c)
        when Arrow::Int32Array
          encode_prim_stats(col, Int32, io, null_c)
        when Arrow::Int64Array
          encode_prim_stats(col, Int64, io, null_c)
        when Arrow::UInt8Array
          encode_int_as_i32_stats(col, io, null_c)
        when Arrow::UInt16Array
          encode_int_as_i32_stats(col, io, null_c)
        when Arrow::UInt32Array
          encode_u32_as_i32_stats(col, io, null_c)
        when Arrow::UInt64Array
          encode_u64_as_i64_stats(col, io, null_c)
        when Arrow::Float32Array
          encode_prim_stats(col, Float32, io, null_c)
        when Arrow::Float64Array
          encode_prim_stats(col, Float64, io, null_c)
        when Arrow::ListArray
          encode_list_as_json(col, io, null_c)
        when Arrow::BooleanArray
          # PLAIN boolean = bit-packed non-null values (LSB first)
          if null_c == 0_i64 && (col.values.bit_offset & 7) == 0
            byte_len = Arrow::ValidityBitmap.bytes_for_bits(len)
            io.write(Bytes.new(col.values.buffer.data_ptr + (col.values.bit_offset >> 3), byte_len)) if byte_len > 0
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
            v_aligned = !validity.nil? && (validity.bit_offset & 7) == 0
            v_bytes = v_aligned ? (validity.not_nil!.buffer.data_ptr + (validity.not_nil!.bit_offset >> 3)) : Pointer(UInt8).null
            val_aligned = (vals.bit_offset & 7) == 0
            val_bytes = val_aligned ? (vals.buffer.data_ptr + (vals.bit_offset >> 3)) : Pointer(UInt8).null
            len.times do |i|
              if validity
                is_valid = v_aligned ? (((v_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : validity.valid?(i)
                next unless is_valid
              end
              v = val_aligned ? (((val_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : vals.valid?(i)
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
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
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
              src = if slen <= Arrow::StringView::INLINE_MAX_LEN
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
              elsif Arrow::BytesUtil.compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                min_ptr = src; min_len = slen
              elsif Arrow::BytesUtil.compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                max_ptr = src; max_len = slen
              end
            end
          else
            val_bm = validity.not_nil!
            v_aligned = (val_bm.bit_offset & 7) == 0
            v_bytes = v_aligned ? (val_bm.buffer.data_ptr + (val_bm.bit_offset >> 3)) : Pointer(UInt8).null
            len.times do |i|
              is_valid = v_aligned ? (((v_bytes[i >> 3] >> (i & 7)) & 1_u8) != 0_u8) : val_bm.valid?(i)
              next unless is_valid
              vp = vptr + i
              slen = vp.value.length
              src = if slen <= Arrow::StringView::INLINE_MAX_LEN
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
              elsif Arrow::BytesUtil.compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                min_ptr = src; min_len = slen
              elsif Arrow::BytesUtil.compare_raw_bytes(src, slen, max_ptr, max_len) > 0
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

      # Decodes `num_values` PLAIN-encoded values of Arrow data type `dt` from `io`
      # using the optional `validity` bitmap (taking ownership of `validity`) and
      # allocates output buffers from `pool`.
      def decode_column(
        io : IO,
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::ColumnArray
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
          words = Arrow::ValidityBitmap.words_for_bits(num_values)
          val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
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
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, num_values), validity, num_values)
        when .utf8_view?, .binary_view?
          builder = Arrow::Utf8ViewArrayBuilder.new(num_values, pool: pool)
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
                Arrow::BinaryViewArray.new(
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
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::ColumnArray, Int32}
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
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::PrimitiveArray(T), Int32} forall T
        elem_size = sizeof(T)
        if validity.nil?
          byte_len = num_values * elem_size
          raise IO::EOFError.new if byte_len > data.size
          buf = Arrow::AlignedBuffer.allocate(byte_len, pool: pool, zero: false)
          if byte_len > 0
            Arrow::AlignedLibC.memcpy(buf.data_ptr.as(Void*), data.to_unsafe.as(Void*), byte_len.to_u64)
          end
          {Arrow::PrimitiveArray(T).new(buf, num_values, nil, dt), byte_len}
        else
          non_null = num_values - validity.null_count
          needed_bytes = non_null * elem_size
          raise IO::EOFError.new if needed_bytes > data.size
          buf = Arrow::AlignedBuffer.allocate(num_values * elem_size, pool: pool, zero: false)
          begin
            if needed_bytes > 0
              Arrow::AlignedLibC.memcpy(buf.data_ptr.as(Void*), data.to_unsafe.as(Void*), needed_bytes.to_u64)
            end
            validity.scatter_dense_in_place(buf.as_ptr(T), num_values, non_null)
            {Arrow::PrimitiveArray(T).new(buf, num_values, validity, dt), needed_bytes}
          rescue ex
            buf.release
            raise ex
          end
        end
      end

      private def decode_i32_to_small_bytes(
        data : Bytes,
        type : T.class,
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::PrimitiveArray(T), Int32} forall T
        buf = Arrow::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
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
          {Arrow::PrimitiveArray(T).new(buf, num_values, validity, dt), pos}
        rescue ex
          buf.release
          raise ex
        end
      end

      private def decode_boolean_bytes(
        data : Bytes,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::BooleanArray, Int32}
        words = Arrow::ValidityBitmap.words_for_bits(num_values)
        val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
        dst = val_buf.data_ptr
        src = data.to_unsafe
        src_len = data.size
        if validity.nil?
          byte_len = Arrow::ValidityBitmap.bytes_for_bits(num_values)
          copy_len = Math.min(byte_len, src_len)
          Arrow::AlignedLibC.memcpy(dst.as(Void*), src.as(Void*), copy_len.to_u64) if copy_len > 0
          rem = num_values & 7
          if rem > 0 && byte_len > 0
            dst[byte_len - 1] &= ((1_u32 << rem) - 1_u32).to_u8
          end
          {Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, num_values), nil, num_values), copy_len}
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
          {Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, num_values), validity, num_values), pos}
        end
      end

      private def decode_utf8_view_bytes(
        data : Bytes,
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::ColumnArray, Int32}
        views_buf = Arrow::AlignedBuffer.allocate(num_values.to_i64 * sizeof(Arrow::StringView), pool: pool, zero: !validity.nil?)
        views_ptr = views_buf.as_ptr(Arrow::StringView)
        out_buf : Arrow::AlignedBuffer? = nil
        outline_base = 0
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
              if slen <= Arrow::StringView::INLINE_MAX_LEN
                views_ptr[i] = Arrow::StringView.make_inline_unchecked(src + pos, slen)
              else
                if out_buf.nil?
                  # Single bulk memcpy of remaining page bytes avoids per-string memcpy overhead!
                  rem_len = src_len - pos
                  ob = Arrow::AlignedBuffer.allocate(rem_len.to_i64, pool: pool, zero: false)
                  Arrow::AlignedLibC.memcpy(ob.data_ptr.as(Void*), (src + pos).as(Void*), rem_len.to_u64)
                  out_buf = ob
                  outline_base = pos
                end
                views_ptr[i] = Arrow::StringView.make_outline_unchecked(src + pos, slen, 0, pos - outline_base)
              end
              pos += slen
              i += 1
            end
          elsif validity.bit_offset == 0
            # views_buf was zero-initialized, so null slots already hold zeroed StringView!
            words = validity.buffer.as_ptr(UInt64)
            full_words = num_values >> 6
            w_idx = 0
            while w_idx < full_words
              w = words[w_idx]
              base = w_idx << 6
              if w == 0xFFFF_FFFF_FFFF_FFFF_u64
                k = 0
                while k < 64
                  raise IO::EOFError.new if pos + 4 > src_len
                  slen = 0_i32
                  Intrinsics.memcpy(pointerof(slen).as(Void*), (src + pos).as(Void*), 4_u64, false)
                  pos += 4
                  raise IO::EOFError.new if slen < 0 || pos + slen > src_len
                  if slen <= Arrow::StringView::INLINE_MAX_LEN
                    views_ptr[base + k] = Arrow::StringView.make_inline_unchecked(src + pos, slen)
                  else
                    if out_buf.nil?
                      rem_len = src_len - pos
                      ob = Arrow::AlignedBuffer.allocate(rem_len.to_i64, pool: pool, zero: false)
                      Arrow::AlignedLibC.memcpy(ob.data_ptr.as(Void*), (src + pos).as(Void*), rem_len.to_u64)
                      out_buf = ob
                      outline_base = pos
                    end
                    views_ptr[base + k] = Arrow::StringView.make_outline_unchecked(src + pos, slen, 0, pos - outline_base)
                  end
                  pos += slen
                  k += 1
                end
              else
                while w != 0_u64
                  tz = w.trailing_zeros_count
                  raise IO::EOFError.new if pos + 4 > src_len
                  slen = 0_i32
                  Intrinsics.memcpy(pointerof(slen).as(Void*), (src + pos).as(Void*), 4_u64, false)
                  pos += 4
                  raise IO::EOFError.new if slen < 0 || pos + slen > src_len
                  if slen <= Arrow::StringView::INLINE_MAX_LEN
                    views_ptr[base + tz] = Arrow::StringView.make_inline_unchecked(src + pos, slen)
                  else
                    if out_buf.nil?
                      rem_len = src_len - pos
                      ob = Arrow::AlignedBuffer.allocate(rem_len.to_i64, pool: pool, zero: false)
                      Arrow::AlignedLibC.memcpy(ob.data_ptr.as(Void*), (src + pos).as(Void*), rem_len.to_u64)
                      out_buf = ob
                      outline_base = pos
                    end
                    views_ptr[base + tz] = Arrow::StringView.make_outline_unchecked(src + pos, slen, 0, pos - outline_base)
                  end
                  pos += slen
                  w &= w - 1_u64
                end
              end
              w_idx += 1
            end
            rem_start = full_words << 6
            if rem_start < num_values
              rem_bits = num_values - rem_start
              w = words[full_words] & ((1_u64 << rem_bits) - 1_u64)
              while w != 0_u64
                tz = w.trailing_zeros_count
                raise IO::EOFError.new if pos + 4 > src_len
                slen = 0_i32
                Intrinsics.memcpy(pointerof(slen).as(Void*), (src + pos).as(Void*), 4_u64, false)
                pos += 4
                raise IO::EOFError.new if slen < 0 || pos + slen > src_len
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  views_ptr[rem_start + tz] = Arrow::StringView.make_inline_unchecked(src + pos, slen)
                else
                  if out_buf.nil?
                    rem_len = src_len - pos
                    ob = Arrow::AlignedBuffer.allocate(rem_len.to_i64, pool: pool, zero: false)
                    Arrow::AlignedLibC.memcpy(ob.data_ptr.as(Void*), (src + pos).as(Void*), rem_len.to_u64)
                    out_buf = ob
                    outline_base = pos
                  end
                  views_ptr[rem_start + tz] = Arrow::StringView.make_outline_unchecked(src + pos, slen, 0, pos - outline_base)
                end
                pos += slen
                w &= w - 1_u64
              end
            end
          else
            i = 0
            while i < num_values
              if validity.valid?(i)
                raise IO::EOFError.new if pos + 4 > src_len
                slen = 0_i32
                Intrinsics.memcpy(pointerof(slen).as(Void*), (src + pos).as(Void*), 4_u64, false)
                pos += 4
                raise IO::EOFError.new if slen < 0 || pos + slen > src_len
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  views_ptr[i] = Arrow::StringView.make_inline_unchecked(src + pos, slen)
                else
                  if out_buf.nil?
                    rem_len = src_len - pos
                    ob = Arrow::AlignedBuffer.allocate(rem_len.to_i64, pool: pool, zero: false)
                    Arrow::AlignedLibC.memcpy(ob.data_ptr.as(Void*), (src + pos).as(Void*), rem_len.to_u64)
                    out_buf = ob
                    outline_base = pos
                  end
                  views_ptr[i] = Arrow::StringView.make_outline_unchecked(src + pos, slen, 0, pos - outline_base)
                end
                pos += slen
              end
              i += 1
            end
          end

          data_bufs = if ob = out_buf
                        [ob]
                      else
                        [] of Arrow::AlignedBuffer
                      end
          col : Arrow::ColumnArray = if dt.kind.binary_view?
            Arrow::BinaryViewArray.new(views_buf, data_bufs, num_values, validity)
          else
            Arrow::Utf8ViewArray.new(views_buf, data_bufs, num_values, validity)
          end
          {col, pos}
        rescue ex
          out_buf.try(&.release)
          views_buf.release
          raise ex
        end
      end

      private def encode_int_as_i32_stats(
        col : Arrow::PrimitiveArray(T),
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
        col : Arrow::UInt32Array,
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
        col : Arrow::UInt64Array,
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
        col : Arrow::ListArray,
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
                when Arrow::UInt64Array   then sb << vals.raw_value(idx)
                when Arrow::Int64Array    then sb << vals.raw_value(idx)
                when Arrow::Float64Array  then sb << vals.raw_value(idx)
                when Arrow::Utf8ViewArray then vals[idx].to_json(sb)
                else                           sb << "null"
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
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::PrimitiveArray(T) forall T
        buf = Arrow::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
        ptr = buf.as_ptr(T)
        begin
          num_values.times do |i|
            next if validity && validity.null?(i)
            raw = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
            ptr[i] = T.new!(raw)
          end
          Arrow::PrimitiveArray(T).new(buf, num_values, validity, dt)
        rescue ex
          buf.release
          raise ex
        end
      end

      private def decode_list_from_json(
        io : IO,
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::ListArray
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
          Arrow::ListArray.from_uint64_lists(lists, pool: pool, element_name: elem_name)
        when .float64?
          lists = raw_strings.map do |s|
            if s
              parsed = JSON.parse(s).as_a
              parsed.map { |el| el.as_f? || el.as_i64.to_f64 }
            else
              nil
            end
          end
          Arrow::ListArray.from_float64_lists(lists, pool: pool, element_name: elem_name)
        when .int64?
          lists = raw_strings.map do |s|
            s ? JSON.parse(s).as_a.map(&.as_i64) : nil
          end
          Arrow::ListArray.from_int64_lists(lists, pool: pool)
        else
          lists = raw_strings.map do |s|
            s ? JSON.parse(s).as_a.map(&.to_s) : nil
          end
          Arrow::ListArray.from_utf8_lists(lists, pool: pool)
        end
      end

      # Fast zero-copy path for non-nullable, non-null contiguous columns:
      # returns `{raw_plain_bytes, stats}` without copying into a staging `IO::Memory`,
      # or `nil` when the column requires serialization (nullable, strings, small ints, etc.).
      def encode_column_zero_copy?(col : Arrow::ColumnArray) : {Bytes, ColumnStatistics}?
        return nil if col.null_count != 0
        {% unless flag?(:big_endian) %}
          case col
          when Arrow::Int32Array
            len = col.length
            raw = len > 0 ? Bytes.new(col.values_ptr.as(Pointer(UInt8)), len * sizeof(Int32)) : Bytes.empty
            {raw, compute_prim_stats(col, Int32)}
          when Arrow::Int64Array
            len = col.length
            raw = len > 0 ? Bytes.new(col.values_ptr.as(Pointer(UInt8)), len * sizeof(Int64)) : Bytes.empty
            {raw, compute_prim_stats(col, Int64)}
          when Arrow::Float32Array
            len = col.length
            raw = len > 0 ? Bytes.new(col.values_ptr.as(Pointer(UInt8)), len * sizeof(Float32)) : Bytes.empty
            {raw, compute_prim_stats(col, Float32)}
          when Arrow::Float64Array
            len = col.length
            raw = len > 0 ? Bytes.new(col.values_ptr.as(Pointer(UInt8)), len * sizeof(Float64)) : Bytes.empty
            {raw, compute_prim_stats(col, Float64)}
          when Arrow::BooleanArray
            return nil unless (col.values.bit_offset & 7) == 0
            len = col.length
            byte_len = Arrow::ValidityBitmap.bytes_for_bits(len)
            raw = byte_len > 0 ? Bytes.new(col.values.buffer.data_ptr + (col.values.bit_offset >> 3), byte_len) : Bytes.empty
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

      # Computes min/max `ColumnStatistics` over a non-null `Arrow::PrimitiveArray(T)`,
      # ignoring IEEE-754 `NaN` values for floating-point arrays.
      def compute_prim_stats(
        col : Arrow::PrimitiveArray(T),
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
        col : Arrow::PrimitiveArray(T),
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
        if validity && (validity.bit_offset & 63) == 0
          words = validity.buffer.as_ptr(UInt64) + (validity.bit_offset >> 6)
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
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::PrimitiveArray(T) forall T
        buf = Arrow::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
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
          Arrow::PrimitiveArray(T).new(buf, num_values, validity, dt)
        rescue ex
          buf.release
          raise ex
        end
      end

      # Encodes a fixed-width scalar value `v` as little-endian bytes for Parquet statistics.
      def encode_scalar_bytes(v : T) : Bytes forall T
        b = Bytes.new(sizeof(T))
        IO::ByteFormat::LittleEndian.encode(v, b)
        b
      end

      private def copy_bytes(src : Bytes) : Bytes
        copy = Bytes.new(src.size)
        src.copy_to(copy)
        copy
      end
    end

    # Alias for `Arrow::PredicateOp` comparison operators used in row-group pruning.
    alias PredicateOp = Arrow::PredicateOp
    # Alias for `Arrow::PredicateValue` scalar literal values used in row-group pruning.
    alias PredicateValue = Arrow::PredicateValue
    # Alias for `Arrow::Predicate` used to prune Parquet row groups.
    alias RowGroupPredicate = Arrow::Predicate
    # Alias for `Arrow::Stats::ReadMetrics` tracking row-group, Bloom, and row read counters.
    alias ReadMetrics = Arrow::Stats::ReadMetrics

    # Evaluates `Arrow::Predicate`s (`RowGroupPredicate`) against Parquet `RowGroupMeta`
    # min/max + null_count statistics (delegating to `Arrow::Stats::Pruner`) and,
    # when present, Apache Parquet Split-Block Bloom Filters to prune entire row
    # groups before reading any column page bytes.
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # schema = meta.to_arrow_schema
    # preds = [Arrow::Predicate.gt("price", 250.0)]
    #
    # meta.row_groups.each do |rg|
    #   next if Arrow::Parquet::RowGroupPruner.can_prune?(rg, schema, preds)
    #   # Row group may contain matching rows
    # end
    # ```
    module RowGroupPruner
      extend self

      # Returns `true` if the row group can be safely skipped by min/max & null stats alone.
      def can_prune?(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        predicates : Array(RowGroupPredicate),
      ) : Bool
        return false if predicates.empty?
        cols = build_column_stats(rg, schema, predicates)
        Arrow::Stats::Pruner.can_prune_all?(predicates, rg.num_rows, cols, schema: schema)
      end

      # Two-stage pruning: evaluates zero-I/O min/max & null statistics first, then
      # consults Parquet Split-Block Bloom Filters (loaded via the yielded
      # `col_idx -> SplitBlockBloomFilter?` callback) ONLY for row groups not
      # already pruned by min/max stats.
      # Returns `{pruned, via_bloom}`.
      def prune_row_group(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        predicates : Array(RowGroupPredicate),
        &bloom_loader : Int32 -> SplitBlockBloomFilter?
      ) : {Bool, Bool}
        return {false, false} if predicates.empty?
        cols = build_column_stats(rg, schema, predicates)
        return {true, false} if Arrow::Stats::Pruner.can_prune_all?(predicates, rg.num_rows, cols, schema: schema)

        predicates.each do |p|
          if bloom_filter_prunes_rg?(rg, schema, cols, p, &bloom_loader)
            return {true, true}
          end
        end
        {false, false}
      end

      private def collect_referenced_columns(
        pred : RowGroupPredicate,
        referenced : Set(String),
        float_neq : Set(String),
        negated : Bool = false,
      ) : Nil
        case pred.kind
        when .is_null?, .is_not_null?
          referenced.add(pred.column)
        when .compare?
          referenced.add(pred.column)
          op = negated ? pred.op.negate : pred.op
          float_neq.add(pred.column) if op.neq?
        when .in_list?
          referenced.add(pred.column)
          eff_neg = negated ? !pred.negated? : pred.negated?
          float_neq.add(pred.column) if eff_neg
        when .and?, .or?
          if l = pred.left
            collect_referenced_columns(l, referenced, float_neq, negated)
          end
          if r = pred.right
            collect_referenced_columns(r, referenced, float_neq, negated)
          end
        when .not?
          if inner = pred.left
            collect_referenced_columns(inner, referenced, float_neq, !negated)
          end
        end
      end

      private def build_column_stats(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        predicates : Array(RowGroupPredicate),
      ) : Hash(String, Arrow::Stats::ColumnStats)
        referenced = Set(String).new
        float_neq = Set(String).new
        predicates.each { |p| collect_referenced_columns(p, referenced, float_neq) }

        cols = Hash(String, Arrow::Stats::ColumnStats).new(initial_capacity: referenced.size)
        referenced.each do |col_name|
          col_idx = schema.index_of?(col_name)
          next unless col_idx
          field = schema[col_idx]
          dt = field.data_type
          stats = rg.columns[col_idx].statistics

          rg_min : PredicateValue = nil
          rg_max : PredicateValue = nil
          if stats
            if (min_b = stats.min_value) && (max_b = stats.max_value)
              rg_min = decode_stat_value(min_b, dt)
              rg_max = decode_stat_value(max_b, dt)
            end
          end

          null_count : Int64? = if !field.nullable?
            0_i64
          elsif stats && (nc = stats.null_count)
            nc
          elsif !rg_min.nil? && !rg_max.nil?
            rg.num_rows == 1_i64 ? 0_i64 : 1_i64
          else
            nil
          end
          next if null_count.nil?

          # Parquet omits NaN count from column statistics. Under IEEE-754 semantics,
          # `NaN != x` is true, so set `nan_count: 1` when `!=` / `NOT IN` targets a
          # constant float column to prevent unsound NaN pruning while preserving
          # float `>`, `>=`, `<`, `<=`, `=` pruning.
          is_float = dt.kind.float32? || dt.kind.float64?
          nan_count = (is_float && float_neq.includes?(col_name) && !rg_min.nil? && rg_min == rg_max) ? 1_i64 : 0_i64

          cols[col_name] = Arrow::Stats::ColumnStats.new(
            null_count: null_count,
            min: rg_min,
            max: rg_max,
            nan_count: nan_count,
          )
        end
        cols
      end

      private def decode_stat_value(bytes : Bytes, dt : Arrow::DataType) : PredicateValue
        case dt.kind
        when .int64?, .timestamp?, .duration?
          return nil if bytes.size < 8
          IO::ByteFormat::LittleEndian.decode(Int64, bytes)
        when .uint64?
          return nil if bytes.size < 8
          IO::ByteFormat::LittleEndian.decode(UInt64, bytes)
        when .int8?, .int16?, .int32?, .date32?
          return nil if bytes.size < 4
          IO::ByteFormat::LittleEndian.decode(Int32, bytes)
        when .uint8?, .uint16?, .uint32?
          return nil if bytes.size < 4
          IO::ByteFormat::LittleEndian.decode(UInt32, bytes)
        when .float32?
          return nil if bytes.size < 4
          v = IO::ByteFormat::LittleEndian.decode(Float32, bytes)
          v.nan? ? nil : v
        when .float64?
          return nil if bytes.size < 8
          v = IO::ByteFormat::LittleEndian.decode(Float64, bytes)
          v.nan? ? nil : v
        when .boolean?
          return nil if bytes.empty?
          bytes[0] != 0_u8
        when .utf8_view?
          String.new(bytes)
        when .binary_view?
          bytes
        else
          nil
        end
      end

      private def bloom_filter_prunes_rg?(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        cols : Hash(String, Arrow::Stats::ColumnStats),
        pred : RowGroupPredicate,
        &bloom_loader : Int32 -> SplitBlockBloomFilter?
      ) : Bool
        case pred.kind
        when .and?
          l = pred.left
          r = pred.right
          (l ? bloom_filter_prunes_rg?(rg, schema, cols, l, &bloom_loader) : false) ||
            (r ? bloom_filter_prunes_rg?(rg, schema, cols, r, &bloom_loader) : false)
        when .or?
          l = pred.left
          r = pred.right
          return false unless l && r
          left_pruned = Arrow::Stats::Pruner.can_prune?(l, rg.num_rows, cols, schema: schema) ||
                        bloom_filter_prunes_rg?(rg, schema, cols, l, &bloom_loader)
          return false unless left_pruned
          Arrow::Stats::Pruner.can_prune?(r, rg.num_rows, cols, schema: schema) ||
            bloom_filter_prunes_rg?(rg, schema, cols, r, &bloom_loader)
        when .not?
          inner = pred.left || return false
          bloom_not_prunes_rg?(rg, schema, cols, inner, &bloom_loader)
        when .compare?
          return false unless pred.op.eq?
          val = pred.value
          return false if val.nil?
          bloom_eq_prunes?(rg, schema, pred.column, val, &bloom_loader)
        when .in_list?
          return false if pred.negated?
          bloom_in_list_prunes?(rg, schema, pred.column, pred.values, &bloom_loader)
        else
          false
        end
      end

      private def bloom_not_prunes_rg?(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        cols : Hash(String, Arrow::Stats::ColumnStats),
        inner : RowGroupPredicate,
        &bloom_loader : Int32 -> SplitBlockBloomFilter?
      ) : Bool
        case inner.kind
        when .not?
          inner_left = inner.left || return false
          bloom_filter_prunes_rg?(rg, schema, cols, inner_left, &bloom_loader)
        when .compare?
          return false unless inner.op.neq?
          val = inner.value
          return false if val.nil?
          bloom_eq_prunes?(rg, schema, inner.column, val, &bloom_loader)
        when .in_list?
          return false unless inner.negated?
          bloom_in_list_prunes?(rg, schema, inner.column, inner.values, &bloom_loader)
        when .or?
          # NOT (a OR b) <=> (NOT a) AND (NOT b) -> prune if either prunes
          l = inner.left
          r = inner.right
          (l ? bloom_not_prunes_rg?(rg, schema, cols, l, &bloom_loader) : false) ||
            (r ? bloom_not_prunes_rg?(rg, schema, cols, r, &bloom_loader) : false)
        when .and?
          # NOT (a AND b) <=> (NOT a) OR (NOT b) -> prune iff both prune
          l = inner.left
          r = inner.right
          return false unless l && r
          left_pruned = Arrow::Stats::Pruner.can_prune?(l.not, rg.num_rows, cols, schema: schema) ||
                        bloom_not_prunes_rg?(rg, schema, cols, l, &bloom_loader)
          return false unless left_pruned
          Arrow::Stats::Pruner.can_prune?(r.not, rg.num_rows, cols, schema: schema) ||
            bloom_not_prunes_rg?(rg, schema, cols, r, &bloom_loader)
        else
          false
        end
      end

      private def bloom_eq_prunes?(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        col_name : String,
        val : PredicateValue,
        &bloom_loader : Int32 -> SplitBlockBloomFilter?
      ) : Bool
        col_idx = schema.index_of?(col_name)
        return false unless col_idx
        col_meta = rg.columns[col_idx]
        return false unless col_meta.bloom_filter_offset

        sbbf = yield col_idx
        return false unless sbbf

        dt = schema[col_idx].data_type
        !bloom_might_contain?(sbbf, val, dt)
      end

      private def bloom_in_list_prunes?(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        col_name : String,
        vals : Array(PredicateValue)?,
        &bloom_loader : Int32 -> SplitBlockBloomFilter?
      ) : Bool
        return false if vals.nil? || vals.empty?
        col_idx = schema.index_of?(col_name)
        return false unless col_idx
        col_meta = rg.columns[col_idx]
        return false unless col_meta.bloom_filter_offset

        sbbf = yield col_idx
        return false unless sbbf

        dt = schema[col_idx].data_type
        vals.none? { |v| !v.nil? && bloom_might_contain?(sbbf, v, dt) }
      end

      # Probes `sbbf` using the exact Parquet physical-type XXH64 hash of `val`
      # for `dt`. Returns `true` conservatively when types do not match so Bloom
      # filtering never produces false negatives.
      def bloom_might_contain?(
        sbbf : SplitBlockBloomFilter,
        val : PredicateValue,
        dt : Arrow::DataType,
      ) : Bool
        return false if val.nil?
        case dt.kind
        when .int64?, .timestamp?, .duration?
          iv = to_i64?(val)
          return true unless iv
          sbbf.might_contain_hash?(Hasher.hash_i64(iv))
        when .uint64?
          uv = to_u64?(val)
          return true unless uv
          sbbf.might_contain_hash?(Hasher.hash_u64(uv))
        when .int8?, .int16?, .int32?, .date32?
          iv = to_i64?(val)
          return true unless iv
          return false if iv < Int32::MIN.to_i64 || iv > Int32::MAX.to_i64
          sbbf.might_contain_hash?(Hasher.hash_i32(iv.to_i32))
        when .uint8?, .uint16?, .uint32?
          uv = to_u64?(val)
          return true unless uv
          return false if uv > UInt32::MAX.to_u64
          sbbf.might_contain_hash?(Hasher.hash_u32(uv.to_u32))
        when .float32?
          fv = to_f64?(val)
          return true unless fv
          f32 = fv.to_f32
          return true if f32.nan?
          if f32 == 0.0_f32
            sbbf.might_contain_hash?(Hasher.hash_f32(0.0_f32)) ||
              sbbf.might_contain_hash?(Hasher.hash_f32(-0.0_f32))
          else
            sbbf.might_contain_hash?(Hasher.hash_f32(f32))
          end
        when .float64?
          fv = to_f64?(val)
          return true unless fv
          return true if fv.nan?
          if fv == 0.0_f64
            sbbf.might_contain_hash?(Hasher.hash_f64(0.0_f64)) ||
              sbbf.might_contain_hash?(Hasher.hash_f64(-0.0_f64))
          else
            sbbf.might_contain_hash?(Hasher.hash_f64(fv))
          end
        when .utf8_view?
          sv = val.as?(String)
          return true unless sv
          sbbf.might_contain_hash?(Hasher.hash_string(sv))
        when .binary_view?
          bv = val.as?(Bytes)
          return true unless bv
          sbbf.might_contain_hash?(Hasher.hash_slice(bv))
        when .boolean?
          bv = val.as?(Bool)
          return true if bv.nil?
          sbbf.might_contain_hash?(Hasher.hash_u32(bv ? 1_u32 : 0_u32))
        else
          true
        end
      end

      private def to_i64?(val : PredicateValue) : Int64?
        case val
        when Int8   then val.to_i64
        when Int16  then val.to_i64
        when Int32  then val.to_i64
        when Int64  then val
        when UInt8  then val.to_i64
        when UInt16 then val.to_i64
        when UInt32 then val.to_i64
        when UInt64 then val <= Int64::MAX.to_u64 ? val.to_i64 : nil
        when Int128 then (val >= Int64::MIN.to_i128 && val <= Int64::MAX.to_i128) ? val.to_i64 : nil
        else             nil
        end
      end

      private def to_u64?(val : PredicateValue) : UInt64?
        case val
        when UInt8  then val.to_u64
        when UInt16 then val.to_u64
        when UInt32 then val.to_u64
        when UInt64 then val
        when Int8   then val >= 0 ? val.to_u64 : nil
        when Int16  then val >= 0 ? val.to_u64 : nil
        when Int32  then val >= 0 ? val.to_u64 : nil
        when Int64  then val >= 0 ? val.to_u64 : nil
        when Int128 then (val >= 0_i128 && val <= UInt64::MAX.to_i128) ? val.to_u64 : nil
        else             nil
        end
      end

      private def to_f64?(val : PredicateValue) : Float64?
        case val
        when Float32 then val.to_f64
        when Float64 then val
        when Int8    then val.to_f64
        when Int16   then val.to_f64
        when Int32   then val.to_f64
        when Int64   then val.to_f64
        when UInt8   then val.to_f64
        when UInt16  then val.to_f64
        when UInt32  then val.to_f64
        when UInt64  then val.to_f64
        when Int128  then val.to_f64
        else              nil
        end
      end
    end

    # Dictionary encoder delegating off-GC hashing and high-cardinality pre-probing
    # to `Arrow::DictionaryEncoder` and returning `{dict_plain_bytes, dict_count,
    # indices, stats}`, or `nil` when dictionary encoding falls back to PLAIN
    # (Boolean, List, all-null, > 1 MiB dictionary page, or high cardinality).
    #
    # ```
    # pool = Arrow::MemoryPool.new
    # col = Arrow::Utf8ViewArray.from_values(["alpha", "beta", "alpha"], pool: pool)
    # begin
    #   if encoded = Arrow::Parquet::DictionaryEncoder.encode_column(col, pool)
    #     dict_bytes, dict_count, indices, stats = encoded
    #     bw = Arrow::Parquet::DictionaryEncoder.bit_width_for_count(dict_count)
    #     {dict_count, indices, bw, stats.null_count}
    #   end
    # ensure
    #   col.release
    # end
    # ```
    module DictionaryEncoder
      extend self

      # Maximum uncompressed dictionary page size in bytes (1 MiB) before falling back to PLAIN encoding.
      MAX_DICT_BYTES = 1_048_576
      # Minimum number of non-null values required before enforcing the high-cardinality abort ratio.
      ABORT_MIN_SEEN = 512

      # Attempts to dictionary-encode `col`, returning `{dict_plain_bytes, dict_count, indices, stats}`
      # on success or `nil` when the column should fall back to PLAIN encoding.
      def encode_column(
        col : Arrow::ColumnArray,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Bytes, Int32, Array(UInt32), ColumnStatistics}?
        len = col.length
        null_c = col.null_count.to_i64
        return nil if len == 0 || null_c == len.to_i64

        case col
        when Arrow::Int8Array    then encode_primitive_dict(col, null_c, pool)
        when Arrow::Int16Array   then encode_primitive_dict(col, null_c, pool)
        when Arrow::Int32Array   then encode_primitive_dict(col, null_c, pool)
        when Arrow::Int64Array   then encode_primitive_dict(col, null_c, pool)
        when Arrow::UInt8Array   then encode_primitive_dict(col, null_c, pool)
        when Arrow::UInt16Array  then encode_primitive_dict(col, null_c, pool)
        when Arrow::UInt32Array  then encode_primitive_dict(col, null_c, pool)
        when Arrow::UInt64Array  then encode_primitive_dict(col, null_c, pool)
        when Arrow::Float32Array then encode_primitive_dict(col, null_c, pool)
        when Arrow::Float64Array then encode_primitive_dict(col, null_c, pool)
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          encode_byte_array_dict(col, null_c, pool)
        else
          # Boolean and List fall back to PLAIN per Parquet spec
          nil
        end
      end

      # Returns the minimum bit width needed to encode dictionary indices in `0...dict_count`.
      def bit_width_for_count(dict_count : Int32) : Int32
        return 0 if dict_count <= 1
        max_idx = (dict_count - 1).to_u32
        32 - max_idx.leading_zeros_count
      end

      private def copy_codes_to_array(res : Arrow::DictionaryEncodingResult) : Array(UInt32)
        count = res.code_count
        src = res.codes_ptr
        Array(UInt32).build(count) do |dst|
          Intrinsics.memcpy(dst.as(Void*), src.as(Void*), (count.to_i64 * 4_i64).to_u64, false) if count > 0
          count
        end
      end

      private def encode_primitive_dict(
        col : Arrow::PrimitiveArray(T),
        null_count : Int64,
        pool : Arrow::MemoryPool,
      ) : {Bytes, Int32, Array(UInt32), ColumnStatistics}? forall T
        non_null = col.length - null_count.to_i32
        phys_size = {% if T == Int8 || T == Int16 || T == UInt8 || T == UInt16 %}
                      4
                    {% else %}
                      sizeof(T)
                    {% end %}
        max_entries = MAX_DICT_BYTES // phys_size
        max_ratio = non_null < ABORT_MIN_SEEN ? 1.0 : 0.75

        res = Arrow::DictionaryEncoder.encode_primitive?(
          col,
          pool: pool,
          max_unique_ratio: max_ratio,
          max_unique_count: max_entries,
          dense_non_null: true,
        )
        return nil unless res

        begin
          dict_arr = res.dictionary.as(Arrow::PrimitiveArray(T))
          dict_size = res.unique_count
          dict_ptr = dict_arr.values_ptr
          indices = copy_codes_to_array(res)

          {% if T == Int8 || T == Int16 || T == UInt8 || T == UInt16 %}
            dict_bytes = Bytes.new(dict_size * 4)
            dst_i32 = dict_bytes.to_unsafe.as(Pointer(Int32))
            min_v = Int32::MAX
            max_v = Int32::MIN
            k = 0
            while k < dict_size
              v = dict_ptr[k].to_i32
              {% if flag?(:big_endian) %}
                IO::ByteFormat::LittleEndian.encode(v, dict_bytes[k * 4, 4])
              {% else %}
                dst_i32[k] = v
              {% end %}
              min_v = v if v < min_v
              max_v = v if v > max_v
              k &+= 1
            end
            stats = ColumnStatistics.new(
              dict_size > 0 ? PlainCodec.encode_scalar_bytes(min_v) : nil,
              dict_size > 0 ? PlainCodec.encode_scalar_bytes(max_v) : nil,
              null_count,
            )
            {dict_bytes, dict_size, indices, stats}
          {% else %}
            dict_bytes = Bytes.new(dict_size * sizeof(T))
            if dict_size > 0
              {% if flag?(:big_endian) %}
                dict_size.times do |k|
                  IO::ByteFormat::LittleEndian.encode(dict_ptr[k], dict_bytes[k * sizeof(T), sizeof(T)])
                end
              {% else %}
                Intrinsics.memcpy(
                  dict_bytes.to_unsafe.as(Void*),
                  dict_ptr.as(Void*),
                  (dict_size.to_i64 * sizeof(T).to_i64).to_u64,
                  false,
                )
              {% end %}
            end
            stats = PlainCodec.compute_prim_stats(dict_arr, T)
            stats.null_count = null_count
            {dict_bytes, dict_size, indices, stats}
          {% end %}
        ensure
          res.release
        end
      end

      private def encode_byte_array_dict(
        col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
        null_count : Int64,
        pool : Arrow::MemoryPool,
      ) : {Bytes, Int32, Array(UInt32), ColumnStatistics}?
        non_null = col.length - null_count.to_i32
        max_ratio = non_null < ABORT_MIN_SEEN ? 1.0 : 0.75

        temp_utf8 : Arrow::Utf8ViewArray? = nil
        utf8_col = if col.is_a?(Arrow::Utf8ViewArray)
                     col
                   else
                     v_ret = col.views.retain
                     b_ret = Array(Arrow::AlignedBuffer).new(col.data_buffers.size)
                     val_ret : Arrow::ValidityBitmap? = nil
                     begin
                       col.data_buffers.each { |b| b_ret << b.retain }
                       val_ret = col.validity.try(&.retain)
                       wrapped = Arrow::Utf8ViewArray.new(v_ret, b_ret, col.length, val_ret)
                       temp_utf8 = wrapped
                       wrapped
                     rescue ex
                       val_ret.try(&.release)
                       b_ret.each(&.release)
                       v_ret.release
                       raise ex
                     end
                   end

        res : Arrow::DictionaryEncodingResult? = nil
        begin
          res = Arrow::DictionaryEncoder.encode_utf8_view?(
            utf8_col,
            pool: pool,
            max_unique_ratio: max_ratio,
            max_unique_count: MAX_DICT_BYTES // 4,
            max_dict_bytes: MAX_DICT_BYTES.to_i64,
            dense_non_null: true,
          )
          return nil unless res

          dict_arr = res.dictionary.as(Arrow::Utf8ViewArray)
          dict_size = res.unique_count
          vptr = dict_arr.views_ptr
          bptrs = dict_arr.data_buffers.map(&.data_ptr).to_unsafe

          total_plain_bytes = 0_i64
          k = 0
          while k < dict_size
            total_plain_bytes &+= 4_i64 &+ vptr[k].length.to_i64
            return nil if total_plain_bytes > MAX_DICT_BYTES.to_i64
            k &+= 1
          end

          dict_bytes = Bytes.new(total_plain_bytes.to_i32)
          out_ptr = dict_bytes.to_unsafe
          pos = 0
          has_val = false
          min_off = 0
          min_len = 0
          max_off = 0
          max_len = 0

          k = 0
          while k < dict_size
            vp = vptr + k
            slen = vp.value.length
            src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                    vp.as(Pointer(UInt8)) + 4
                  else
                    bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                  end
            slen_i32 = slen.to_i32
            {% if flag?(:big_endian) %}
              IO::ByteFormat::LittleEndian.encode(slen_i32, dict_bytes[pos, 4])
            {% else %}
              Intrinsics.memcpy((out_ptr + pos).as(Void*), pointerof(slen_i32).as(Void*), 4_u64, false)
            {% end %}
            pos &+= 4
            payload_off = pos
            if slen > 0
              Intrinsics.memcpy((out_ptr + pos).as(Void*), src.as(Void*), slen.to_u64, false)
              pos &+= slen
            end

            if !has_val
              min_off = payload_off; min_len = slen
              max_off = payload_off; max_len = slen
              has_val = true
            elsif Arrow::BytesUtil.compare_raw_bytes(out_ptr + payload_off, slen, out_ptr + min_off, min_len) < 0
              min_off = payload_off; min_len = slen
            elsif Arrow::BytesUtil.compare_raw_bytes(out_ptr + payload_off, slen, out_ptr + max_off, max_len) > 0
              max_off = payload_off; max_len = slen
            end
            k &+= 1
          end

          indices = copy_codes_to_array(res)
          stats = ColumnStatistics.new(
            has_val ? copy_bytes(Bytes.new(out_ptr + min_off, min_len)) : nil,
            has_val ? copy_bytes(Bytes.new(out_ptr + max_off, max_len)) : nil,
            null_count,
          )
          {dict_bytes, dict_size, indices, stats}
        ensure
          res.try(&.release)
          temp_utf8.try(&.release)
        end
      end

      private def copy_bytes(src : Bytes) : Bytes
        copy = Bytes.new(src.size)
        src.copy_to(copy)
        copy
      end
    end

    # Configuration options for `Arrow::Parquet::Writer` and `Arrow::Parquet::Format`.
    #
    # Controls page compression, target row-group size, dictionary encoding,
    # DataPage version (`1` or `2`), and optional Split-Block Bloom Filter emission.
    #
    # ```
    # opts = Arrow::Parquet::WriterOptions.new(
    #   compression: Arrow::Parquet::Compression::Zstd,
    #   row_group_size: 65_536,
    #   use_dictionary: true,
    #   data_page_version: 2,
    #   bloom_filter_columns: ["trace_id"],
    #   bloom_filter_fpp: 0.01,
    # )
    # ```
    struct WriterOptions
      # Compression codec applied to data and dictionary pages.
      getter compression : Compression
      # Maximum number of rows buffered per emitted Parquet row group.
      getter row_group_size : Int32
      # Whether to attempt dictionary encoding (`RLE_DICTIONARY`) for supported columns.
      getter? use_dictionary : Bool
      # Parquet data page format version (`1` for `DataPage`, `2` for `DataPageV2`).
      getter data_page_version : Int32
      # Column names for which Parquet Split-Block Bloom Filters should be written.
      getter bloom_filter_columns : Array(String)
      # Target false-positive probability for emitted Split-Block Bloom Filters.
      getter bloom_filter_fpp : Float64

      # Creates a `WriterOptions` configuration for Parquet writing.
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

    # Spec-compliant Apache Parquet 1.0/2.0 streaming writer with optional
    # dictionary encoding, DataPage V1/V2, and Split-Block Bloom Filters.
    #
    # ```
    # opts = Arrow::Parquet::WriterOptions.new(
    #   compression: Arrow::Parquet::Compression::Zstd,
    #   use_dictionary: true,
    #   data_page_version: 2,
    # )
    # io = IO::Memory.new
    # rows = Arrow::Parquet::Writer.write_batches([batch], schema, io, pool: pool, options: opts)
    # ```
    class Writer
      # :nodoc:
      private class Scratch
        MAX_POOLED_SCRATCH = 16
        MAX_RETAINED_BYTES = 4 * 1024 * 1024
        @@pool_mutex = Sync::Mutex.new
        @@pool = [] of Scratch

        property page_io : IO::Memory
        property header_io : IO::Memory
        property comp_buf : Bytes
        property snappy_ht : Slice(UInt16)?
        property zstd_cctx : ::LibZstd::CCtx?
        @values_io : IO::Memory?

        def self.acquire(use_zstd : Bool) : Scratch
          s = @@pool_mutex.synchronize { @@pool.pop? }
          if s
            if use_zstd && s.zstd_cctx.nil?
              s.zstd_cctx = ::Zstd.acquire_cctx
            end
            s
          else
            new(use_zstd)
          end
        rescue ex : ::Zstd::Error
          raise Error.new(ex.message)
        end

        def initialize(use_zstd : Bool)
          @page_io = IO::Memory.new(65_536)
          @values_io = nil
          @header_io = IO::Memory.new(128)
          @comp_buf = Bytes.empty
          @snappy_ht = nil
          @zstd_cctx = if use_zstd
                         begin
                           ::Zstd.acquire_cctx
                         rescue ex : ::Zstd::Error
                           raise Error.new(ex.message)
                         end
                       else
                         nil
                       end
        end

        def values_io : IO::Memory
          @values_io ||= IO::Memory.new(65_536)
        end

        def compress(raw : Bytes, codec : Compression) : Bytes
          case codec
          when .uncompressed?
            raw
          when .snappy?
            bound = ::Snappy.max_compressed_length(raw.size)
            if @comp_buf.size < bound
              @comp_buf = Bytes.new(Math.max(bound, @comp_buf.size * 2))
            end
            ht = @snappy_ht ||= Slice(UInt16).new(::Snappy::HASH_SIZE, 0_u16)
            written = ::Snappy.compress_into(raw, @comp_buf.to_unsafe, ht)
            @comp_buf[0, written]
          when .gzip?
            buf = IO::Memory.new
            Compress::Gzip::Writer.open(buf) { |gz| gz.write(raw) }
            buf.to_slice
          when .zstd?
            bound = ::Zstd.compress_bound(raw.size)
            if @comp_buf.size < bound
              @comp_buf = Bytes.new(Math.max(bound, @comp_buf.size * 2))
            end
            cctx = @zstd_cctx ||= ::Zstd.acquire_cctx
            written = ::Zstd.compress_into_with_ctx(cctx, raw, @comp_buf, level: 1)
            @comp_buf[0, written]
          else
            raise UnsupportedError.new("Parquet writer compression #{codec} not supported yet")
          end
        rescue ex : ::Zstd::Error | ::Snappy::Error
          raise Error.new(ex.message)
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
              ::Zstd.release_cctx(cctx)
            end
          end
        end
      end

      # Streams batches from `stream` into a Parquet file written to `io`,
      # releasing each consumed batch from `stream` and returning total rows written.
      #
      # ```
      # io = IO::Memory.new
      # stream = Arrow::ArrayBatchStream.new(schema, [batch])
      # rows = Arrow::Parquet::Writer.write_stream(stream, io, pool: pool)
      # ```
      def self.write_stream(
        stream : Arrow::BatchStream,
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriterOptions = WriterOptions.new,
      ) : Int64
        schema = stream.schema
        io.write(MAGIC)

        # Precompute SchemaElement tree once for all row groups & footer
        schema_elems = Array(SchemaElement).new(schema.size + 1)
        schema_elems << SchemaElement.new("schema", num_children: schema.size)
        schema.fields.each { |f| schema_elems << SchemaElement.from_arrow_field(f) }

        row_groups = [] of RowGroupMeta
        total_rows = 0_i64
        buffered = [] of Arrow::RecordBatch
        buffered_rows = 0
        scratch = Scratch.acquire(options.compression.zstd?)

        begin
          rg_size = options.row_group_size
          stream.each_batch do |batch|
            if batch.empty?
              batch.release
              next
            end
            if buffered.empty? && batch.row_count > rg_size
              pos = 0
              n = batch.row_count
              begin
                while pos < n
                  take = Math.min(rg_size, n - pos)
                  slice = batch.slice(pos, take)
                  if take == rg_size
                    begin
                      rg = write_row_group(io, [slice], schema, schema_elems, pool, options, scratch)
                      row_groups << rg
                      total_rows += rg.num_rows
                    ensure
                      slice.release
                    end
                  else
                    buffered << slice
                    buffered_rows += take
                  end
                  pos += take
                end
              ensure
                batch.release
              end
            else
              buffered << batch
              buffered_rows += batch.row_count
              if buffered_rows >= rg_size
                rg = write_row_group(io, buffered, schema, schema_elems, pool, options, scratch)
                row_groups << rg
                total_rows += rg.num_rows
                buffered.each(&.release)
                buffered.clear
                buffered_rows = 0
              end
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
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriterOptions = WriterOptions.new,
      ) : Int64
        io.write(MAGIC)

        schema_elems = Array(SchemaElement).new(schema.size + 1)
        schema_elems << SchemaElement.new("schema", num_children: schema.size)
        schema.fields.each { |f| schema_elems << SchemaElement.from_arrow_field(f) }

        row_groups = [] of RowGroupMeta
        total_rows = 0_i64
        buffered = [] of Arrow::RecordBatch
        owned_slices = [] of Arrow::RecordBatch
        buffered_rows = 0
        scratch = Scratch.acquire(options.compression.zstd?)
        rg_size = options.row_group_size

        begin
          batches.each do |batch|
            next if batch.empty?
            if buffered.empty? && batch.row_count > rg_size
              pos = 0
              n = batch.row_count
              while pos < n
                take = Math.min(rg_size, n - pos)
                slice = batch.slice(pos, take)
                if take == rg_size
                  begin
                    rg = write_row_group(io, [slice], schema, schema_elems, pool, options, scratch)
                    row_groups << rg
                    total_rows += rg.num_rows
                  ensure
                    slice.release
                  end
                else
                  buffered << slice
                  owned_slices << slice
                  buffered_rows += take
                end
                pos += take
              end
            else
              buffered << batch
              buffered_rows += batch.row_count
              if buffered_rows >= rg_size
                rg = write_row_group(io, buffered, schema, schema_elems, pool, options, scratch)
                row_groups << rg
                total_rows += rg.num_rows
                owned_slices.each(&.release)
                owned_slices.clear
                buffered.clear
                buffered_rows = 0
              end
            end
          end

          unless buffered.empty?
            rg = write_row_group(io, buffered, schema, schema_elems, pool, options, scratch)
            row_groups << rg
            total_rows += rg.num_rows
            owned_slices.each(&.release)
            owned_slices.clear
            buffered.clear
          end
        ensure
          owned_slices.each(&.release)
          scratch.close
        end

        write_footer(io, schema_elems, total_rows, row_groups, options)
        total_rows
      end

      # Writes `batches` to an `ObjectStore` at `path` and returns total rows written.
      #
      # ```
      # store = ObjectStore::MemoryObjectStore.new
      # rows = Arrow::Parquet::Writer.write_to_store(store, "events.parquet", [batch], schema, pool: pool)
      # ```
      def self.write_to_store(
        store : ::ObjectStore,
        path : String,
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriterOptions = WriterOptions.new,
      ) : Int64
        rows = 0_i64
        store.open_write(path) do |io|
          rows = write_batches(batches, schema, io, pool, options)
        end
        rows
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
        meta.write_thrift(Thrift::Writer.new(footer_io))
        footer_bytes = footer_io.to_slice

        io.write(footer_bytes)
        io.write_bytes(footer_bytes.size.to_i32, IO::ByteFormat::LittleEndian)
        io.write(MAGIC)
      end

      private def self.write_row_group(
        io : IO,
        chunks : Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        schema_elems : Array(SchemaElement),
        pool : Arrow::MemoryPool,
        options : WriterOptions,
        scratch : Scratch,
      ) : RowGroupMeta
        owned_dense = false
        dense = if chunks.size == 1 && chunks[0].selection.nil?
                  chunks[0]
                else
                  owned_dense = true
                  Arrow::Kernels.concat_batches(chunks, schema, pool)
                end
        begin
          col_metas = Array(ColumnChunkMeta).new(schema.size)
          total_uncompressed = 0_i64
          has_bloom_cols = !options.bloom_filter_columns.empty?
          pending_blooms = has_bloom_cols ? Array({Int32, SplitBlockBloomFilter}).new : nil

          schema.fields.each_with_index do |field, idx|
            col = dense[idx]
            se = schema_elems[idx + 1]

            dict_page_offset : Int64? = nil
            dict_uncomp_total = 0_i64
            dict_comp_total = 0_i64
            page_encoding = Encoding::Plain
            encodings = [Encoding::Plain, Encoding::Rle]
            stats : ColumnStatistics

            dict_res = options.use_dictionary? ? DictionaryEncoder.encode_column(col, pool) : nil

            if has_bloom_cols && options.bloom_filter_columns.includes?(field.name) && Hasher.supported_type?(field.data_type)
              ndv = if dr = dict_res
                      dr[1].to_i64
                    else
                      (col.length - col.null_count).to_i64
                    end
              sbbf = SplitBlockBloomFilter.for_expected_ndv(ndv, options.bloom_filter_fpp)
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
              header.write_thrift(Thrift::Writer.new(header_io))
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
                d_header.write_thrift(Thrift::Writer.new(d_header_io))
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
                header.write_thrift(Thrift::Writer.new(header_io))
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
                header.write_thrift(Thrift::Writer.new(header_io))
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
              bf_header.write_thrift(Thrift::Writer.new(header_io))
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

    # Spec-compliant Apache Parquet footer & column-chunk reader supporting
    # tail-range metadata reads, column projection pushdown, min/max & Split-Block
    # Bloom Filter pruning, and off-GC `Arrow::RecordBatch` decoding.
    #
    # ```
    # meta = Arrow::Parquet::Reader.read_metadata(io)
    # batches = Arrow::Parquet::Reader.read_all(
    #   io,
    #   pool: pool,
    #   projection: [0, 1],
    #   predicates: [Arrow::Predicate.gte("id", 10_i64)],
    # )
    # begin
    #   batches.sum(&.row_count)
    # ensure
    #   batches.each(&.release)
    # end
    # ```
    module Reader
      extend self

      # Maximum allowed Parquet footer size in bytes (64 MiB) to guard against malformed inputs.
      MAX_FOOTER_BYTES = 64 * 1024 * 1024
      # Maximum allowed compressed or uncompressed page size in bytes (256 MiB).
      MAX_PAGE_BYTES = 256 * 1024 * 1024
      # Maximum allowed Split-Block Bloom Filter section size in bytes (128 MiB + header allowance).
      MAX_BLOOM_FILTER_BYTES = 128 * 1024 * 1024 + 1024
      # Initial tail read size in bytes (8 KiB) used to fetch the Parquet footer in a single I/O request.
      FOOTER_TAIL_READ_BYTES = 8_192_i64

      # Reads and decodes the Parquet `FileMetaData` footer from `io` using a
      # tail read without scanning column data pages.
      def read_metadata(io : IO) : FileMetaData
        # Parquet layout: PAR1 ... [FileMetaData] [4-byte LE footer len] PAR1
        tail, _tail_offset, file_size = Arrow::File::IOUtils.read_tail(io, FOOTER_TAIL_READ_BYTES.to_i32)
        raise Error.new("Parquet file too small (#{file_size} bytes)") if file_size < 12_i64

        footer_len = parse_footer_tail(tail, file_size)
        if footer_len + 8 <= tail.size
          footer_slice = Bytes.new(tail.to_unsafe + (tail.size - 8 - footer_len), footer_len)
          return FileMetaData.read_thrift(Thrift::Reader.new(IO::Memory.new(footer_slice, writable: false)))
        end

        footer_bytes = Arrow::File::IOUtils.read_range(io, file_size - 8_i64 - footer_len.to_i64, footer_len)
        FileMetaData.read_thrift(Thrift::Reader.new(IO::Memory.new(footer_bytes, writable: false)))
      end

      # Parses Parquet `FileMetaData` directly from an in-memory byte slice
      # with zero buffer copies.
      def read_metadata_from_bytes(bytes : Bytes) : FileMetaData
        file_size = bytes.size.to_i64
        raise Error.new("Parquet file too small (#{file_size} bytes)") if file_size < 12_i64
        footer_len = parse_footer_tail(bytes, file_size)
        footer_slice = Bytes.new(bytes.to_unsafe + (bytes.size - 8 - footer_len), footer_len)
        FileMetaData.read_thrift(Thrift::Reader.new(IO::Memory.new(footer_slice, writable: false)))
      end

      # Reads Parquet footer metadata using a single tail range read (8 KiB)
      # without downloading the full object.
      def read_metadata(store : ::ObjectStore, path : String) : FileMetaData
        if store.is_a?(::ObjectStore::MemoryObjectStore)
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
          return FileMetaData.read_thrift(Thrift::Reader.new(IO::Memory.new(footer_slice, writable: false)))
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
        FileMetaData.read_thrift(Thrift::Reader.new(IO::Memory.new(footer_bytes, writable: false)))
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
      def read_bloom_filter(io : IO, chunk : ColumnChunkMeta) : SplitBlockBloomFilter?
        bf_off = chunk.bloom_filter_offset
        return nil unless bf_off && bf_off >= 0_i64

        if (bf_len = chunk.bloom_filter_length) && bf_len > 0 && bf_len <= MAX_BLOOM_FILTER_BYTES
          raw = begin
            Arrow::File::IOUtils.read_range(io, bf_off, bf_len)
          rescue IO::EOFError
            return nil
          end
          return parse_bloom_filter_bytes(raw)
        end

        io.seek(bf_off, IO::Seek::Set)
        header = BloomFilterHeader.read_thrift(Thrift::Reader.new(io))
        return nil unless header.supported?
        nb = header.num_bytes
        return nil if nb < SplitBlockBloomFilter::MIN_BYTES ||
                      nb > SplitBlockBloomFilter::MAX_BYTES ||
                      (nb % SplitBlockBloomFilter::BYTES_PER_BLOCK) != 0
        bitset = Bytes.new(nb)
        io.read_fully(bitset)
        SplitBlockBloomFilter.from_bytes(bitset)
      end

      # Reads a Parquet Split-Block Bloom Filter from `store` using a single `get_range`
      # call whenever `chunk.bloom_filter_length` is present.
      def read_bloom_filter(
        store : ::ObjectStore,
        path : String,
        chunk : ColumnChunkMeta,
      ) : SplitBlockBloomFilter?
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

      private def parse_bloom_filter_bytes(raw : Bytes) : SplitBlockBloomFilter?
        return nil if raw.empty?
        mem = IO::Memory.new(raw, writable: false)
        header = BloomFilterHeader.read_thrift(Thrift::Reader.new(mem))
        return nil unless header.supported?
        nb = header.num_bytes
        return nil if nb < SplitBlockBloomFilter::MIN_BYTES ||
                      nb > SplitBlockBloomFilter::MAX_BYTES ||
                      (nb % SplitBlockBloomFilter::BYTES_PER_BLOCK) != 0
        pos = mem.pos
        return nil if pos + nb > raw.size
        SplitBlockBloomFilter.from_bytes(Bytes.new(raw.to_unsafe + pos, nb))
      end

      # Single-RPC/cached conditional Parquet footer load: returns `nil` if
      # `path` does not exist instead of requiring a preceding `exists?` call.
      def read_metadata_if_exists(store : ::ObjectStore, path : String) : FileMetaData?
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          raw = store.get_if_exists(path)
          return nil unless raw
          return read_metadata_from_bytes(raw)
        end
        read_metadata(store, path)
      rescue ::ObjectStore::NotFoundError | ::File::NotFoundError
        nil
      end

      # :nodoc:
      class Scratch
        MAX_POOLED_SCRATCH = 16
        MAX_RETAINED_BYTES = 8 * 1024 * 1024
        @@pool_mutex = Sync::Mutex.new
        @@pool = [] of Scratch

        property comp_buf : Bytes = Bytes.empty
        property decomp_buf : Bytes = Bytes.empty
        property dict_idx_buf : Slice(UInt32) = Slice(UInt32).empty
        property zstd_dctx : ::LibZstd::DCtx? = nil

        def self.acquire : Scratch
          @@pool_mutex.synchronize { @@pool.pop? } || new
        end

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
            ulen = ::Snappy.uncompressed_length(bytes)
            return Bytes.empty if ulen == 0
            if ulen < 0 || ulen > MAX_PAGE_BYTES
              raise Error.new("Invalid Snappy uncompressed page size: #{ulen}")
            end
            if @decomp_buf.size < ulen
              doubled = Math.min(@decomp_buf.size.to_i64 * 2_i64, MAX_PAGE_BYTES.to_i64).to_i32
              @decomp_buf = Bytes.new(Math.max(ulen, doubled))
            end
            written = ::Snappy.decompress_into(bytes, @decomp_buf.to_unsafe, ulen)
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
            dctx = @zstd_dctx ||= ::Zstd.acquire_dctx
            written = ::Zstd.decompress_into_with_ctx(dctx, bytes, @decomp_buf[0, uncompressed_size])
            @decomp_buf[0, written]
          else
            raise UnsupportedError.new("Parquet reader compression #{codec} not supported yet")
          end
        rescue ex : ::Zstd::Error | ::Snappy::Error
          raise Error.new(ex.message)
        end

        def close : Nil
          @comp_buf = Bytes.empty if @comp_buf.size > MAX_RETAINED_BYTES
          @decomp_buf = Bytes.empty if @decomp_buf.size > MAX_RETAINED_BYTES
          @dict_idx_buf = Slice(UInt32).empty if @dict_idx_buf.size * 4 > MAX_RETAINED_BYTES

          kept = @@pool_mutex.synchronize do
            if @@pool.size < MAX_POOLED_SCRATCH
              @@pool << self
              true
            else
              false
            end
          end
          unless kept
            if dctx = @zstd_dctx
              @zstd_dctx = nil
              ::Zstd.release_dctx(dctx)
            end
          end
        end
      end

      # Decodes a single column `chunk` described by `field` from `io` into an
      # `Arrow::ColumnArray` allocated from `pool`, handling `DictionaryPage`,
      # `DataPage` (V1), and `DataPageV2` pages. Caller owns the returned array
      # and must call `#release` on it.
      def read_column_chunk(
        io : IO,
        chunk : ColumnChunkMeta,
        field : Arrow::Field,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        scratch : Scratch? = nil,
      ) : Arrow::ColumnArray
        owned_scratch = scratch.nil?
        sc = scratch || Scratch.acquire
        dict_values : Arrow::ColumnArray? = nil
        parts = [] of Arrow::ColumnArray
        total_read = 0_i64

        begin
          if dict_off = chunk.dictionary_page_offset
            if dict_off >= 0_i64 && dict_off < chunk.data_page_offset
              io.seek(dict_off, IO::Seek::Set)
              d_header = PageHeader.read_thrift(Thrift::Reader.new(io))
              if d_header.page_type.dictionary_page?
                dict_values = decode_dictionary_page(io, d_header, chunk.codec, field.data_type, pool, sc)
              end
            end
          end

          io.seek(chunk.data_page_offset, IO::Seek::Set)
          while total_read < chunk.num_values
            header = PageHeader.read_thrift(Thrift::Reader.new(io))
            case header.page_type
            when .dictionary_page?
              dict_values.try(&.release)
              dict_values = decode_dictionary_page(io, header, chunk.codec, field.data_type, pool, sc)
            when .data_page?
              comp_bytes = sc.read_slice(io, header.compressed_page_size)
              page_bytes = sc.decompress(comp_bytes, chunk.codec, header.uncompressed_page_size)

              v1_validity : Arrow::ValidityBitmap? = nil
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

              v2_validity : Arrow::ValidityBitmap? = nil
              v2_non_null = header.num_values
              if def_len > 0
                def_raw = sc.read_slice(io, def_len)
                if field.nullable?
                  v2_validity, v2_non_null = RleDefLevels.decode_raw(def_raw, header.num_values, pool)
                end
              elsif field.nullable? && header.num_nulls > 0
                # All-null edge case with zero-length def levels
                v2_validity = Arrow::ValidityBitmap.new_filled(header.num_values, false, pool)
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
            Arrow::ColumnArray.empty(field.data_type, pool)
          elsif parts.size == 1
            parts.pop
          else
            merged = Arrow::Kernels.concat_arrays(parts, pool)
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
        dt : Arrow::DataType,
        pool : Arrow::MemoryPool,
        sc : Scratch,
      ) : Arrow::ColumnArray
        comp_bytes = sc.read_slice(io, header.compressed_page_size)
        raw = sc.decompress(comp_bytes, codec, header.uncompressed_page_size)
        PlainCodec.decode_column_bytes(raw, dt, header.num_values, nil, pool)[0]
      end

      private def decode_page_values_bytes(
        val_slice : Bytes,
        encoding : Encoding,
        dt : Arrow::DataType,
        num_values : Int32,
        non_null_count : Int32,
        validity : Arrow::ValidityBitmap?,
        dict_values : Arrow::ColumnArray?,
        pool : Arrow::MemoryPool,
        sc : Scratch,
      ) : Arrow::ColumnArray
        begin
          case encoding
          when .plain?
            PlainCodec.decode_column_bytes(val_slice, dt, num_values, validity, pool)[0]
          when .plain_dictionary?, .rle_dictionary?
            dict = dict_values || raise Error.new("Parquet dictionary-encoded page missing DictionaryPage")
            bit_width = val_slice.empty? ? 0 : val_slice[0].to_i32
            idx_ptr = sc.ensure_dict_idx_buf(non_null_count)
            RleDefLevels.decode_rle_hybrid_indices_bytes(val_slice, 1, bit_width, non_null_count, idx_ptr)
            gather_dictionary_values(dict, idx_ptr, dt, num_values, non_null_count, validity, pool)
          else
            raise UnsupportedError.new("Unsupported Parquet page encoding #{encoding}")
          end
        rescue ex
          validity.try(&.release)
          raise ex
        end
      end

      @[AlwaysInline]
      private def validate_dict_indices(indices : Pointer(UInt32), count : Int32, dict_len : Int32) : Nil
        return if count <= 0
        dl = dict_len.to_u32
        max_idx = 0_u32
        i = 0
        while i < count
          v = indices[i]
          max_idx = v if v > max_idx
          i += 1
        end
        if max_idx >= dl
          raise Error.new("Parquet dictionary index #{max_idx} out of bounds (#{dict_len})")
        end
      end

      private def gather_dictionary_values(
        dict : Arrow::ColumnArray,
        indices : Pointer(UInt32),
        dt : Arrow::DataType,
        num_values : Int32,
        non_null_count : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::ColumnArray
        validate_dict_indices(indices, non_null_count, dict.length)
        case dict
        when Arrow::Int8Array    then gather_dict_prim(dict, Int8, indices, dt, num_values, validity, pool)
        when Arrow::Int16Array   then gather_dict_prim(dict, Int16, indices, dt, num_values, validity, pool)
        when Arrow::Int32Array   then gather_dict_prim(dict, Int32, indices, dt, num_values, validity, pool)
        when Arrow::Int64Array   then gather_dict_prim(dict, Int64, indices, dt, num_values, validity, pool)
        when Arrow::UInt8Array   then gather_dict_prim(dict, UInt8, indices, dt, num_values, validity, pool)
        when Arrow::UInt16Array  then gather_dict_prim(dict, UInt16, indices, dt, num_values, validity, pool)
        when Arrow::UInt32Array  then gather_dict_prim(dict, UInt32, indices, dt, num_values, validity, pool)
        when Arrow::UInt64Array  then gather_dict_prim(dict, UInt64, indices, dt, num_values, validity, pool)
        when Arrow::Float32Array then gather_dict_prim(dict, Float32, indices, dt, num_values, validity, pool)
        when Arrow::Float64Array then gather_dict_prim(dict, Float64, indices, dt, num_values, validity, pool)
        when Arrow::BooleanArray
          words = Arrow::ValidityBitmap.words_for_bits(num_values)
          val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
          dst = val_buf.data_ptr
          idx_pos = 0
          begin
            num_values.times do |i|
              next if validity && validity.null?(i)
              di = indices[idx_pos].to_i32
              idx_pos += 1
              if dict.raw_value(di)
                dst[i >> 3] |= (1_u8 << (i & 7))
              end
            end
            Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, num_values), validity, num_values)
          rescue ex
            val_buf.release
            raise ex
          end
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          # Zero-copy dictionary gather: retain dict's out-of-line data_buffers directly
          # and copy 16-byte StringView slots straight into a pre-allocated AlignedBuffer!
          views_buf = Arrow::AlignedBuffer.allocate(num_values.to_i64 * sizeof(Arrow::StringView), pool: pool, zero: false)
          dst_views = views_buf.as_ptr(Arrow::StringView)
          dict_views = dict.views_ptr
          retained_bufs = [] of Arrow::AlignedBuffer
          begin
            if validity.nil?
              i = 0
              while i < num_values
                dst_views[i] = dict_views[indices[i]]
                i &+= 1
              end
            else
              validity.gather_with_validity(dst_views, dict_views, indices, num_values, Arrow::StringView.new)
            end

            dict.data_buffers.each { |b| retained_bufs << b.retain }
            if dt.kind.binary_view? || dict.is_a?(Arrow::BinaryViewArray)
              Arrow::BinaryViewArray.new(views_buf, retained_bufs, num_values, validity)
            else
              Arrow::Utf8ViewArray.new(views_buf, retained_bufs, num_values, validity)
            end
          rescue ex
            retained_bufs.each(&.release)
            views_buf.release
            raise ex
          end
        else
          raise UnsupportedError.new("Unsupported Parquet dictionary value type #{dict.class}")
        end
      end

      private def gather_dict_prim(
        dict : Arrow::PrimitiveArray(T),
        type : T.class,
        indices : Pointer(UInt32),
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::PrimitiveArray(T) forall T
        buf = Arrow::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: false)
        dst = buf.as_ptr(T)
        src = dict.values_ptr
        begin
          if validity.nil?
            i = 0
            while i < num_values
              dst[i] = src[indices[i]]
              i &+= 1
            end
          else
            validity.gather_with_validity(dst, src, indices, num_values)
          end
          Arrow::PrimitiveArray(T).new(buf, num_values, validity, dt)
        rescue ex
          buf.release
          raise ex
        end
      end

      # Reads a single row group (`rg_idx`) from `io` into an `Arrow::RecordBatch`,
      # decoding only the columns specified by `projection` (all columns if `nil`).
      #
      # ```
      # meta = Arrow::Parquet::Reader.read_metadata(io)
      # batch = Arrow::Parquet::Reader.read_row_group(io, meta, 0, projection: [0], pool: pool)
      # begin
      #   batch.row_count
      # ensure
      #   batch.release
      # end
      # ```
      def read_row_group(
        io : IO,
        meta : FileMetaData,
        rg_idx : Int32,
        projection : Array(Int32)? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        scratch : Scratch? = nil,
        full_schema : Arrow::Schema? = nil,
      ) : Arrow::RecordBatch
        schema = full_schema || meta.to_arrow_schema
        col_indices = projection || (0...schema.size).to_a
        out_schema = projection ? schema.project(col_indices) : schema
        rg = meta.row_groups[rg_idx]
        owned_scratch = scratch.nil?
        sc = scratch || Scratch.acquire
        cols = Array(Arrow::ColumnArray).new(col_indices.size)
        begin
          col_indices.each do |ci|
            cols << read_column_chunk(io, rg.columns[ci], schema[ci], pool, sc)
          end
          Arrow::RecordBatch.new(out_schema, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        ensure
          sc.close if owned_scratch
        end
      end

      # Reads all surviving row groups from `io` into `Array(Arrow::RecordBatch)`,
      # applying min/max statistics + Split-Block Bloom Filter pruning, column
      # projection pushdown, and optional row `limit`.
      def read_all(
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        projection : Array(Int32)? = nil,
        predicates : Array(RowGroupPredicate) = [] of RowGroupPredicate,
        limit : Int64? = nil,
        bloom_cache : BloomFilterCache? = nil,
        cache_key : String = "",
        metadata : FileMetaData? = nil,
        metrics : ReadMetrics? = nil,
      ) : Array(Arrow::RecordBatch)
        meta = metadata || read_metadata(io)
        return [] of Arrow::RecordBatch if (lim = limit) && lim <= 0_i64
        full_schema = meta.to_arrow_schema
        raw = RowGroupBatchStream.new(
          io: io,
          meta: meta,
          full_schema: full_schema,
          projection: projection,
          predicates: predicates,
          pool: pool,
          metrics: metrics,
          bloom_cache: bloom_cache,
          cache_key: cache_key,
          record_rows: false,
        )
        stream = Arrow::File::LimitedBatchStream.new(raw, limit: limit, metrics: metrics)
        begin
          stream.collect_batches
        ensure
          stream.close
        end
      end

      # Reads all surviving row groups from an `ObjectStore` using tail-range
      # footer reading, single-range Bloom filter fetches, and `RangeReadIO`.
      def read_all(
        store : ::ObjectStore,
        path : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        projection : Array(Int32)? = nil,
        predicates : Array(RowGroupPredicate) = [] of RowGroupPredicate,
        limit : Int64? = nil,
        bloom_cache : BloomFilterCache? = nil,
        metadata : FileMetaData? = nil,
        metrics : ReadMetrics? = nil,
      ) : Array(Arrow::RecordBatch)
        meta = metadata || read_metadata(store, path)
        full_schema = meta.to_arrow_schema
        surviving = [] of Int32

        meta.row_groups.each_with_index do |rg, rg_idx|
          unless predicates.empty?
            pruned, via_bloom = RowGroupPruner.prune_row_group(rg, full_schema, predicates) do |col_idx|
              if cache = bloom_cache
                cache.fetch(path, rg_idx, col_idx) { read_bloom_filter(store, path, rg.columns[col_idx]) }
              else
                read_bloom_filter(store, path, rg.columns[col_idx])
              end
            end
            if pruned
              metrics.try do |m|
                m.record_row_group_pruned
                m.record_bloom_pruned if via_bloom
              end
              next
            end
          end
          surviving << rg_idx
        end

        return [] of Arrow::RecordBatch if surviving.empty?

        batches = [] of Arrow::RecordBatch
        emitted = 0_i64
        sc = Scratch.acquire
        io = store.open_read_io(path)
        begin
          surviving.each do |rg_idx|
            break if limit && emitted >= limit
            batch = read_row_group(io, meta, rg_idx, projection, pool, sc, full_schema)
            if limit
              rem = (limit - emitted).to_i32
              if batch.row_count > rem
                sliced = batch.slice(0, rem)
                batch.release
                batch = sliced
              end
            end
            emitted += batch.row_count.to_i64
            metrics.try do |m|
              m.record_row_group_read
              m.record_rows_read(batch.row_count)
            end
            batches << batch
          end
          batches
        rescue ex
          batches.each(&.release)
          raise ex
        ensure
          sc.close
          io.close
        end
      end
    end

    # Backwards-compatible alias for `Arrow::Parquet::Writer`.
    alias ParquetWriter = Writer
    # Backwards-compatible alias for `Arrow::Parquet::Reader`.
    alias ParquetReader = Reader
  end
end
