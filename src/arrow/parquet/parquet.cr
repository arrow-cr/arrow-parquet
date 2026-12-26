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
require "./bounds"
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
      ensure
        Arrow.keep_alive(col)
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
            if count >= num_values
              raise Error.new("Unexpected EOF in RLE run") if next_pos >= byte_len
              val_byte = ptr[next_pos]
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
              raise Error.new("Unexpected EOF in RLE run") if pos >= byte_len
              val = ptr[pos] != 0_u8
              pos += 1
              take = Math.min(count, num_values - decoded)
              if val && take > 0
                set_bits_range(dst, decoded, take)
                valid_count += take
              end
              decoded += take
            else
              # Bit-packed run: (header >> 1) groups of 8 values
              # of which no more count than hold the values still missing.
              groups = Math.min(header >> 1, ((num_values - decoded + 7) >> 3).to_u64).to_i32
              raise Error.new("Unexpected EOF in bit-packed run") if groups > byte_len - pos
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

          raise Error.new("Expected #{num_values} RLE values, got #{decoded}") if decoded < num_values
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

        raise Error.new("Invalid Parquet dictionary index bit width #{bit_width}") if bit_width > 32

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
            raise Error.new("Unexpected EOF in RLE run") if pos + byte_width > limit
            val = 0_u32
            k = 0
            while k < byte_width
              val |= (ptr[pos].to_u32 << (k * 8))
              pos += 1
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
            if num_bytes > limit - pos
              # A last run may be cut off after its last value, so pad it with zeros.
              if (limit - pos).to_i64 * 8 // bit_width < count - out_i
                raise Error.new("Unexpected EOF in RLE bit-packed dictionary indices")
              end
              padded = Bytes.new((limit - pos) + bit_width)
              data[pos, limit - pos].copy_to(padded)
              ptr = padded.to_unsafe
              pos = 0
              limit = padded.size
              groups = limit // bit_width
              num_bytes = groups * bit_width
            end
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
            elsif bit_width == 32
              total = Math.min(groups * 8, count - out_i)
              Intrinsics.memcpy((out_ptr + out_i).as(Void*), bp.as(Void*), (total * 4).to_u64, false)
              out_i += total
            else
              # bit_width 9..31: a value and its bit offset fit one unaligned 64-bit load
              total = Math.min(groups * 8, count - out_i)
              dst = out_ptr + out_i
              v_i = 0
              # Values whose 8-byte load stays inside the run; the rest go bytewise.
              safe = num_bytes < 8 ? 0 : Math.min(total.to_i64, (num_bytes - 7).to_i64 * 8 // bit_width)
              while v_i < safe
                bit = v_i.to_i64! &* bit_width
                word = 0_u64
                Intrinsics.memcpy(pointerof(word).as(Void*), (bp + (bit >> 3)).as(Void*), 8_u64, false)
                dst[v_i] = (word.unsafe_shr(bit & 7) & mask).to_u32!
                v_i &+= 1
              end
              while v_i < total
                bit = v_i.to_i64 * bit_width
                word = 0_u64
                first = (bit >> 3).to_i32
                Math.min(8, num_bytes - first).times { |byte| word |= bp[first + byte].to_u64 << (byte * 8) }
                dst[v_i] = ((word >> (bit & 7)) & mask).to_u32!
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

          # A repeat may step over the limit, but only the last run may be padded.
          i = bp_start + 504 if i - bp_start > 504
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
          encode_prim_stats(col, UInt32, io, null_c)
        when Arrow::UInt64Array
          encode_prim_stats(col, UInt64, io, null_c)
        when Arrow::Float32Array
          encode_prim_stats(col, Float32, io, null_c)
        when Arrow::Float64Array
          encode_prim_stats(col, Float64, io, null_c)
        when Arrow::IntervalArray
          encode_intervals(col, io)
          ColumnStatistics.new(nil, nil, null_c)
        when Arrow::NullColumnArray
          ColumnStatistics.new(nil, nil, null_c)
        when Arrow::Decimal128Array
          DecimalCodec.encode(col, io)
        when Arrow::FixedSizeBinaryArray
          encode_fixed(col, io, SchemaElement.new("", PhysicalType::FixedLenByteArray, type_length: col.byte_width))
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
      ensure
        Arrow.keep_alive(col)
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
        physical_type : PhysicalType? = nil,
        type_length : Int32? = nil,
      ) : Arrow::ColumnArray
        memory = io.is_a?(IO::Memory) ? io : IO::Memory.new(io.getb_to_end)
        rest = memory.to_slice + memory.pos
        col, consumed = decode_column_bytes(rest, dt, num_values, validity, pool, physical_type, type_length)
        memory.pos += consumed
        col
      end

      # Decodes PLAIN values in `data` like `#decode_column`. Returns
      # `{column_array, bytes_consumed}`.
      #
      # `physical_type` and `type_length` say how the values are stored; without
      # them, the layout this library writes is assumed.
      def decode_column_bytes(
        data : Bytes,
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        physical_type : PhysicalType? = nil,
        type_length : Int32? = nil,
      ) : {Arrow::ColumnArray, Int32}
        # Lists were once written as strings of JSON.
        stored = dt.list? ? Arrow::DataType.utf8_view : dt
        if physical_type.nil?
          element = SchemaElement.from_arrow_field(Arrow::Field.new("", stored))
          physical_type, type_length = element.physical_type.not_nil!, element.type_length
        end
        present = validity ? num_values - validity.null_count : num_values
        sink = Sink.for(stored, physical_type, type_length, pool, num_values)
        begin
          sink.append_plain(data, present, nil)
          sink.expand(validity, 0) if validity
          col = sink.finish(validity)
        rescue ex
          sink.release
          raise ex
        end
        {dt.list? ? JsonLists.parse(col, dt, pool) : col, plain_size(data, physical_type, type_length, present)}
      end

      # Number of bytes that `count` values at the start of `data` take up.
      private def plain_size(data : Bytes, physical : PhysicalType, type_length : Int32?, count : Int32) : Int32
        return (count + 7) // 8 if physical.boolean?
        if width = Encodings.value_width(physical, type_length)
          return count * width
        end
        pos = 0
        count.times { pos += 4 + IO::ByteFormat::LittleEndian.decode(Int32, data[pos, 4]) }
        pos
      end

      private def encode_int_as_i32_stats(
        col : Arrow::PrimitiveArray(T),
        io : IO,
        null_count : Int64,
      ) : ColumnStatistics forall T
        min_v = Int32::MAX
        max_v = Int32::MIN
        ptr = col.values_ptr
        out_buf = uninitialized StaticArray(Int32, 512)
        out_count = 0
        col.length.times do |i|
          next if null_count > 0 && col.null?(i)
          v = ptr[i].to_i32
          if out_count == 512
            io.write(out_buf.to_slice.to_unsafe_bytes)
            out_count = 0
          end
          out_buf.to_unsafe[out_count] = v
          out_count &+= 1
          min_v = v if v < min_v
          max_v = v if v > max_v
        end
        io.write(out_buf.to_slice[0, out_count].to_unsafe_bytes)
        has_val = min_v <= max_v
        ColumnStatistics.new(
          has_val ? encode_scalar_bytes(min_v) : nil,
          has_val ? encode_scalar_bytes(max_v) : nil,
          null_count
        )
      ensure
        Arrow.keep_alive(col)
      end

      # :nodoc:
      # Encodes the values of a column described by `element`, which says in which
      # order they are.
      def encode_fixed(col : Arrow::FixedSizeBinaryArray, io : IO, element : SchemaElement) : ColumnStatistics
        bounds = FixedBounds.new(element)
        nulls = col.null_count
        io.write(Bytes.new(col.values_ptr, col.length * col.byte_width)) if nulls == 0
        col.length.times do |i|
          next if nulls > 0 && col.null?(i)
          value = col.raw_bytes(i)
          io.write(value) if nulls > 0
          bounds.add(value)
        end
        bounds.statistics(nulls.to_i64)
      ensure
        Arrow.keep_alive(col)
      end

      # Writes months, days and milliseconds, which is all that Parquet has.
      private def encode_intervals(col : Arrow::IntervalArray, io : IO) : Nil
        col.length.times do |i|
          next unless value = col[i]
          millis, rest = value.nanoseconds.divmod(1_000_000)
          if value.months < 0 || value.days < 0 || rest != 0 || !(0 <= millis <= UInt32::MAX)
            raise UnsupportedError.new("Parquet intervals are whole milliseconds and not negative, got #{value}")
          end
          {value.months.to_u32, value.days.to_u32, millis.to_u32}.each { |part| io.write_bytes(part, IO::ByteFormat::LittleEndian) }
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

      # Computes min/max `ColumnStatistics` over a non-null `Arrow::PrimitiveArray(T)`.
      # There are no bounds if there is any NaN, as readers disagree about whether
      # those would cover it.
      def compute_prim_stats(
        col : Arrow::PrimitiveArray(T),
        type : T.class,
      ) : ColumnStatistics forall T
        len = col.length
        return ColumnStatistics.new(nil, nil, 0_i64) if len == 0
        ptr = col.values_ptr
        min, max = Bounds.of(ptr, len)
        {% if T == Float32 || T == Float64 %}
          # Any NaN becomes the bounds.
          return ColumnStatistics.new(nil, nil, 0_i64, nan_count: count_nans(ptr, len)) if min.nan?
          ColumnStatistics.new(lower_bound_bytes(min), upper_bound_bytes(max), 0_i64)
        {% else %}
          ColumnStatistics.new(encode_scalar_bytes(min), encode_scalar_bytes(max), 0_i64)
        {% end %}
      ensure
        Arrow.keep_alive(col)
      end

      private def count_nans(ptr : Pointer(T), len : Int32) : Int64 forall T
        count = 0
        i = 0
        while i < len
          count &+= 1 if ptr[i] != ptr[i]
          i &+= 1
        end
        count.to_i64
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
        {% if T == Float32 || T == Float64 %}
          # What is in place of a null may be NaN too, so count those exactly.
          if count_nans(ptr, len) > 0 && (nans = (0...len).count { |i| ptr[i].nan? && !col.null?(i) }) > 0
            return ColumnStatistics.new(nil, nil, null_count, nan_count: nans.to_i64)
          end
        {% end %}
        ColumnStatistics.new(
          has_val ? lower_bound_bytes(min_v) : nil,
          has_val ? upper_bound_bytes(max_v) : nil,
          null_count
        )
      ensure
        Arrow.keep_alive(col)
      end

      # A zero bound may stand for either signed zero, and other readers tell them
      # apart, so Parquet requires -0.0 as the lower and +0.0 as the upper bound.
      #
      # :nodoc:
      def lower_bound_bytes(v : T) : Bytes forall T
        {% if T == Float32 || T == Float64 %}
          v = -T.zero if v == 0
        {% end %}
        encode_scalar_bytes(v)
      end

      # :nodoc:
      def upper_bound_bytes(v : T) : Bytes forall T
        {% if T == Float32 || T == Float64 %}
          v = T.zero if v == 0
        {% end %}
        encode_scalar_bytes(v)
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

      # Returns the smallest and largest value of column `col_idx` in row group `rg`,
      # or `nil` if its statistics do not say. Not available for decimal columns.
      #
      # ```
      # meta = Arrow::Parquet::Reader.read_metadata(io)
      # range = Arrow::Parquet::RowGroupPruner.column_range(meta.row_groups[0], meta.to_arrow_schema, 0)
      # range # => {1_i64, 100_i64}
      # ```
      def column_range(rg : RowGroupMeta, schema : Arrow::Schema, col_idx : Int32) : {PredicateValue, PredicateValue}?
        dt = schema[col_idx].data_type
        chunk = rg.column?(col_idx) || return nil
        stats = chunk.statistics
        return nil if stats.nil? || dt.decimal? || !stats.exact? || !comparable_stats?(stats, chunk, dt)
        min_bytes, max_bytes = stats.min_value, stats.max_value
        return nil unless min_bytes && max_bytes
        min = decode_stat_value(min_bytes, dt)
        max = decode_stat_value(max_bytes, dt)
        min.nil? || max.nil? ? nil : {min, max}
      end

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

      # Returns which rows of row group `rg` may match all `predicates` according to
      # the page index of the file, as ascending ranges of positions in the row group,
      # or `nil` if that is every row, or very many, or the file has no page index.
      #
      # ```
      # ranges = Arrow::Parquet::RowGroupPruner.row_ranges(io, rg, schema, [Arrow::Predicate.lt("id", 100_i64)])
      # ranges # => [0_i64...20_480_i64]
      # ```
      def row_ranges(
        io : IO,
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        predicates : Array(RowGroupPredicate),
      ) : Array(Range(Int64, Int64))?
        return nil if predicates.empty? || rg.num_rows <= 0
        pages = PageRanges.new(io, rg, schema)
        ranges = predicates.reduce(pages.all) { |kept, predicate| kept.empty? ? kept : PageRanges.intersect(kept, pages.matching(predicate)) }
        return nil if ranges == pages.all || ranges.sum(0_i64) { |range| range.end - range.begin } > MAX_SELECTED_ROWS
        ranges
      end

      # With more rows than that left, skipping pages is not worth listing them all.
      private MAX_SELECTED_ROWS = 16_i64 * 1024 * 1024

      # :nodoc:
      # Finds the pages that may have rows for a predicate.
      class PageRanges
        alias Ranges = Array(Range(Int64, Int64))

        # The offset index of a chunk with two or more pages is at least this long.
        MIN_INDEX_BYTES = 17

        getter all : Ranges
        @indexes = {} of Int32 => {ColumnIndex, OffsetIndex}?

        def initialize(@io : IO, @rg : RowGroupMeta, @schema : Arrow::Schema)
          @all = [0_i64...@rg.num_rows]
        end

        def matching(predicate : RowGroupPredicate) : Ranges
          left, right = predicate.left, predicate.right
          case predicate.kind
          when .always_false? then [] of Range(Int64, Int64)
          when .and?
            return @all unless left && right
            found = matching(left)
            found.empty? ? found : PageRanges.intersect(found, matching(right))
          when .or?
            return @all unless left && right
            found = matching(left)
            found == @all ? found : PageRanges.union(found, matching(right))
          when .not?
            return @all unless left
            negated(left, predicate)
          when .compare?, .in_list?, .is_null?, .is_not_null?
            pages_of(predicate.column, predicate)
          else @all
          end
        end

        # The rows that `inner`, which `predicate` negates, may be false for.
        private def negated(inner : RowGroupPredicate, predicate : RowGroupPredicate) : Ranges
          left, right = inner.left, inner.right
          case inner.kind
          when .not? then left ? matching(left) : @all
          when .and? then left && right ? PageRanges.union(matching(left.not), matching(right.not)) : @all
          when .or?  then left && right ? PageRanges.intersect(matching(left.not), matching(right.not)) : @all
          when .compare?, .in_list?, .is_null?, .is_not_null?
            pages_of(inner.column, predicate)
          else @all
          end
        end

        private def pages_of(name : String, predicate : RowGroupPredicate) : Ranges
          leaf = RowGroupPruner.leaf?(name, @rg, @schema) || return @all
          chunk = leaf.chunk
          index = @indexes.fetch(leaf.index) { @indexes[leaf.index] = read_index(chunk) } || return @all
          bounds, offsets = index
          kept = [] of Range(Int64, Int64)
          offsets.page_locations.each_with_index do |location, page|
            first = location.first_row_index
            last = offsets.page_locations[page + 1]?.try(&.first_row_index) || @rg.num_rows
            next if first >= last || RowGroupPruner.page_excluded?(bounds.statistics(page), leaf, last - first, @schema, name, predicate)
            if (previous = kept.last?) && previous.end == first
              kept[-1] = previous.begin...last
            else
              kept << (first...last)
            end
          end
          kept
        end

        private def read_index(chunk : ColumnChunkMeta) : {ColumnIndex, OffsetIndex}?
          return nil if (chunk.offset_index_length || 0) < MIN_INDEX_BYTES
          offsets = Reader.read_offset_index(@io, chunk) || return nil
          bounds = Reader.read_column_index(@io, chunk) || return nil
          locations = offsets.page_locations
          # Never let a wrong index hide rows.
          return nil if locations.size != bounds.size || locations.empty?
          return nil if locations[0].first_row_index != 0 || locations[-1].first_row_index > @rg.num_rows
          {bounds, offsets}
        end

        def self.intersect(a : Ranges, b : Ranges) : Ranges
          found = Ranges.new
          i = j = 0
          while i < a.size && j < b.size
            first = Math.max(a[i].begin, b[j].begin)
            last = Math.min(a[i].end, b[j].end)
            found << (first...last) if first < last
            a[i].end < b[j].end ? (i += 1) : (j += 1)
          end
          found
        end

        def self.union(a : Ranges, b : Ranges) : Ranges
          found = Ranges.new
          (a + b).sort_by!(&.begin).each do |range|
            if (previous = found.last?) && previous.end >= range.begin
              found[-1] = previous.begin...Math.max(previous.end, range.end)
            else
              found << range
            end
          end
          found
        end
      end

      # :nodoc:
      def page_excluded?(
        stats : ColumnStatistics,
        leaf : Leaf,
        rows : Int64,
        schema : Arrow::Schema,
        column : String,
        predicate : RowGroupPredicate,
      ) : Bool
        cols = {column => column_stats(leaf, stats, column, [predicate])}
        Arrow::Stats::Pruner.can_prune?(predicate, rows, cols, schema: schema)
      end

      # A leaf column that a predicate is about.
      #
      # :nodoc:
      record Leaf, index : Int32, chunk : ColumnChunkMeta, data_type : Arrow::DataType, nullable : Bool

      # Returns the column that `name` stands for, which may be a field of structs, or `nil`
      # if the file does not have it or it has more than one value per row.
      #
      # :nodoc:
      def leaf?(name : String, rg : RowGroupMeta, schema : Arrow::Schema) : Leaf?
        if field_index = schema.index_of?(name)
          index = rg.leaf_index(field_index) || return nil
          chunk = rg.columns[index]? || return nil
          field = schema[field_index]
          return Leaf.new(index, chunk, field.data_type, field.nullable?)
        end
        path = Arrow::Predicate::ColumnPath.find?(name, schema) || return nil
        # Nothing is known about columns that are encrypted with a key we lack, not even this.
        index = rg.columns.index { |column| column.path_in_schema == path.names } || return nil
        Leaf.new(index, rg.columns[index], path.data_type, path.nullable?)
      end

      # Two-stage pruning: evaluates zero-I/O min/max & null statistics first, then
      # consults Parquet Split-Block Bloom Filters (loaded via the yielded
      # `col_idx -> SplitBlockBloomFilter?` callback) ONLY for row groups not
      # already pruned by min/max stats.
      # Returns `{pruned, via_bloom}`.
      #
      # The filters of fields within structs have no `col_idx`; `#prune_leaves` uses these too.
      def prune_row_group(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        predicates : Array(RowGroupPredicate),
        &bloom_loader : Int32 -> SplitBlockBloomFilter?
      ) : {Bool, Bool}
        prune_leaves(rg, schema, predicates) do |_, leaf|
          field = (0...schema.size).find { |index| rg.leaf_index(index) == leaf }
          field.try { |index| bloom_loader.call(index) }
        end
      end

      # As `#prune_row_group`, but yields the column chunk whose Bloom filter is wanted and
      # its position in `RowGroupMeta#columns`.
      #
      # ```
      # pruned, via_bloom = Arrow::Parquet::RowGroupPruner.prune_leaves(rg, schema, predicates) do |chunk, _|
      #   Arrow::Parquet::Reader.read_bloom_filter(io, chunk)
      # end
      # ```
      def prune_leaves(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        predicates : Array(RowGroupPredicate),
        &bloom_loader : ColumnChunkMeta, Int32 -> SplitBlockBloomFilter?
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

      private def build_column_stats(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        predicates : Array(RowGroupPredicate),
      ) : Hash(String, Arrow::Stats::ColumnStats)
        referenced = Arrow::Predicate.collect_columns(predicates)
        cols = Hash(String, Arrow::Stats::ColumnStats).new(initial_capacity: referenced.size)
        referenced.each do |name|
          leaf = leaf?(name, rg, schema) || next
          cols[name] = column_stats(leaf, leaf.chunk.statistics, name, predicates)
        end
        cols
      end

      # Returns what `stats` tell about the values of `leaf`, which `predicates` call `name`.
      private def column_stats(leaf : Leaf, stats : ColumnStatistics?, name : String, predicates : Array(RowGroupPredicate)) : Arrow::Stats::ColumnStats
        dt = leaf.data_type
        min : PredicateValue = nil
        max : PredicateValue = nil
        if stats && comparable_stats?(stats, leaf.chunk, dt) && (low = stats.min_value) && (high = stats.max_value)
          if !dt.decimal?
            min = decode_stat_value(low, dt)
            max = decode_stat_value(high, dt)
          elsif predicates.all? { |predicate| unscaled_decimals?(predicate, name) }
            min = DecimalCodec.decode_stat(low, leaf.chunk.physical_type, leaf.chunk.type_length)
            max = DecimalCodec.decode_stat(high, leaf.chunk.physical_type, leaf.chunk.type_length)
          end
        end
        Arrow::Stats::ColumnStats.reported(
          dt, min: min, max: max,
          null_count: leaf.nullable ? stats.try(&.null_count) : 0_i64,
          nan_count: stats.try(&.nan_count),
        )
      end

      # Decimal statistics are unscaled, so they are only comparable with unscaled
      # `Int128` values. Anything else, such as a `Float64`, must not prune.
      private def unscaled_decimals?(pred : RowGroupPredicate, column : String) : Bool
        case pred.kind
        when .and?, .or?, .not?
          (pred.left.try { |l| unscaled_decimals?(l, column) } != false) &&
            (pred.right.try { |r| unscaled_decimals?(r, column) } != false)
        when .compare?
          pred.column != column || pred.value.is_a?(Int128)
        when .in_list?
          pred.column != column || (pred.values.try(&.all?(Int128 | Nil)) != false)
        else
          true
        end
      end

      # Whether the min/max order of `stats` is the order of `dt`.
      private def comparable_stats?(stats : ColumnStatistics, chunk : ColumnChunkMeta, dt : Arrow::DataType) : Bool
        # Old and wide timestamps are neither stored nor ordered like numbers.
        return false if chunk.physical_type.int96?
        return false if chunk.physical_type.fixed_len_byte_array? && !(dt.decimal? || dt.kind.binary_view? || dt.kind.utf8_view? || dt.kind.fixed_size_binary? || dt.kind.float16?)
        return true unless stats.legacy_order?
        dt.signed_int? || dt.float? || dt.boolean? || dt.date? || dt.time? || dt.kind.timestamp? || dt.kind.duration?
      end

      private def decode_stat_value(bytes : Bytes, dt : Arrow::DataType) : PredicateValue
        case dt.kind
        when .int64?, .timestamp?, .duration?, .time64?
          return nil if bytes.size < 8
          IO::ByteFormat::LittleEndian.decode(Int64, bytes)
        when .uint64?
          return nil if bytes.size < 8
          IO::ByteFormat::LittleEndian.decode(UInt64, bytes)
        when .int8?, .int16?, .int32?, .date32?, .time32?
          return nil if bytes.size < 4
          IO::ByteFormat::LittleEndian.decode(Int32, bytes)
        when .date64?
          return nil if bytes.size < 4
          IO::ByteFormat::LittleEndian.decode(Int32, bytes).to_i64 * MILLIS_PER_DAY
        when .float16?
          return nil if bytes.size < 2
          v = Arrow::Float16.from_bits(IO::ByteFormat::LittleEndian.decode(UInt16, bytes)).to_f32
          v.nan? ? nil : v
        when .fixed_size_binary?
          # Long bounds are cut, and still ones for the order of bytes.
          bytes if 0 < bytes.size <= dt.fixed_byte_width
        when .dictionary?
          decode_stat_value(bytes, dt.dict_value_type)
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
        &bloom_loader : ColumnChunkMeta, Int32 -> SplitBlockBloomFilter?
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
        &bloom_loader : ColumnChunkMeta, Int32 -> SplitBlockBloomFilter?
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
        &bloom_loader : ColumnChunkMeta, Int32 -> SplitBlockBloomFilter?
      ) : Bool
        leaf = leaf?(col_name, rg, schema)
        return false unless leaf && leaf.chunk.bloom_filter_offset && native_hash?(leaf.chunk, leaf.data_type)
        sbbf = yield(leaf.chunk, leaf.index) || return false
        dt = leaf.data_type
        !bloom_might_contain?(sbbf, val, dt)
      end

      private def bloom_in_list_prunes?(
        rg : RowGroupMeta,
        schema : Arrow::Schema,
        col_name : String,
        vals : Array(PredicateValue)?,
        &bloom_loader : ColumnChunkMeta, Int32 -> SplitBlockBloomFilter?
      ) : Bool
        return false if vals.nil? || vals.empty?
        leaf = leaf?(col_name, rg, schema)
        return false unless leaf && leaf.chunk.bloom_filter_offset && native_hash?(leaf.chunk, leaf.data_type)
        sbbf = yield(leaf.chunk, leaf.index) || return false
        dt = leaf.data_type
        vals.none? { |v| !v.nil? && bloom_might_contain?(sbbf, v, dt) }
      end

      # Whether filters of `chunk` hash values as `#bloom_might_contain?` does.
      private def native_hash?(chunk : ColumnChunkMeta, dt : Arrow::DataType) : Bool
        case chunk.physical_type
        when .int96?                then false
        when .fixed_len_byte_array? then dt.kind.binary_view? || dt.kind.utf8_view? || dt.kind.fixed_size_binary?
        else                             true
        end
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
        dt = dt.dict_value_type if dt.dictionary?
        case dt.kind
        when .int64?, .timestamp?, .duration?, .time64?
          iv = to_i64?(val)
          return true unless iv
          sbbf.might_contain_hash?(Hasher.hash_i64(iv))
        when .uint64?
          uv = to_u64?(val)
          return true unless uv
          sbbf.might_contain_hash?(Hasher.hash_u64(uv))
        when .int8?, .int16?, .int32?, .date32?, .time32?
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
          f32 = fv.to_f32!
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
        when .binary_view?, .fixed_size_binary?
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
    # (Boolean, all-null, > 1 MiB dictionary page, or high cardinality).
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
        when Arrow::Decimal128Array
          encode_decimal_dict(col, null_c, pool)
        when Arrow::FixedSizeBinaryArray
          encode_fixed_dict(col, null_c)
        else
          # The specification allows no dictionaries for booleans.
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
      ensure
        Arrow.keep_alive(res)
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

      private def encode_decimal_dict(
        col : Arrow::Decimal128Array,
        null_count : Int64,
        pool : Arrow::MemoryPool,
      ) : {Bytes, Int32, Array(UInt32), ColumnStatistics}?
        non_null = col.length - null_count.to_i32
        max_entries = Math.min(MAX_DICT_BYTES // 16, non_null < ABORT_MIN_SEEN ? non_null : non_null * 3 // 4)
        found = {} of Int128 => UInt32
        values = [] of Int128
        indices = Array(UInt32).new(non_null)
        last = 0_i128
        last_index = 0_u32
        col.length.times do |i|
          next if null_count > 0 && col.null?(i)
          value = col.raw_value(i)
          if value != last || indices.empty?
            last = value
            last_index = found.put_if_absent(value) do
              return nil if values.size >= max_entries
              values << value
              (values.size - 1).to_u32
            end
          end
          indices << last_index
        end

        buffer = Arrow::AlignedBuffer.allocate(values.size.to_i64 * sizeof(Int128), pool: pool, zero: false)
        values.to_unsafe.copy_to(buffer.as_ptr(Int128), values.size)
        dictionary = Arrow::Decimal128Array.new(buffer, values.size, nil, col.data_type)
        begin
          io = IO::Memory.new
          stats = DecimalCodec.encode(dictionary, io)
          stats.null_count = null_count
          {io.to_slice, values.size, indices, stats}
        ensure
          dictionary.release
        end
      ensure
        Arrow.keep_alive(values)
      end

      private def encode_fixed_dict(col : Arrow::FixedSizeBinaryArray, null_count : Int64) : {Bytes, Int32, Array(UInt32), ColumnStatistics}?
        non_null = col.length - null_count.to_i32
        max_entries = Math.min(MAX_DICT_BYTES // col.byte_width, non_null < ABORT_MIN_SEEN ? non_null : non_null * 3 // 4)
        found = {} of Bytes => UInt32
        plain = IO::Memory.new
        indices = Array(UInt32).new(non_null)
        bounds = FixedBounds.new(SchemaElement.new("", PhysicalType::FixedLenByteArray, type_length: col.byte_width))
        col.length.times do |i|
          next if null_count > 0 && col.null?(i)
          # The keys stay in the memory of the column.
          value = col.raw_bytes(i)
          indices << found.put_if_absent(value) do
            return nil if found.size >= max_entries
            # Give up early on values that hardly ever repeat, such as UUIDs.
            return nil if indices.size == 4096 && found.size > 3072
            plain.write(value)
            bounds.add(value)
            found.size.to_u32
          end
        end
        {plain.to_slice, found.size, indices, bounds.statistics(null_count)}
      ensure
        Arrow.keep_alive(col)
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
      ensure
        Arrow.keep_alive(res)
      end

      private def copy_bytes(src : Bytes) : Bytes
        copy = Bytes.new(src.size)
        src.copy_to(copy)
        copy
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
      # Size in bytes (256 MiB) above which the `Writer` splits a page. The `Reader`
      # accepts any page that fits the limit of its `Arrow::MemoryPool`.
      MAX_PAGE_BYTES = 256 * 1024 * 1024
      # Maximum allowed Split-Block Bloom Filter section size in bytes (128 MiB + header allowance).
      MAX_BLOOM_FILTER_BYTES = 128 * 1024 * 1024 + 1024
      # Initial tail read size in bytes (8 KiB) used to fetch the Parquet footer in a single I/O request.
      FOOTER_TAIL_READ_BYTES = 8_192_i64

      # :nodoc:
      # Turns the errors that corrupt input causes in low-level code into `Arrow::Error`.
      def corrupt_as_error(& : -> T) : T forall T
        yield
      rescue ex : IO::EOFError | OverflowError | ArgumentError | IndexError | Compress::Gzip::Error | Compress::Deflate::Error | Compress::Zlib::Error
        raise Error.new("Corrupt Parquet data: #{ex.message}", cause: ex)
      end

      private def parse_footer(bytes : Bytes, encrypted : Bool, decryption : Decryption?) : FileMetaData
        corrupt_as_error do
          io = IO::Memory.new(bytes, writable: false)
          next open_footer(io, bytes, decryption) if encrypted
          meta = FileMetaData.read_thrift(Thrift::Reader.new(io))
          check_footer(meta, bytes[0, io.pos], bytes + io.pos, decryption) if decryption
          meta
        end
      end

      # Reads an encrypted footer, which comes after a description of the key.
      private def open_footer(io : IO::Memory, bytes : Bytes, decryption : Decryption?) : FileMetaData
        algorithm : EncryptionAlgorithm? = nil
        key_metadata : Bytes? = nil
        r = Thrift::Reader.new(io)
        r.read_struct do |fid, wt|
          case fid
          when 1 then algorithm = EncryptionAlgorithm.read_thrift(r)
          when 2 then key_metadata = r.read_binary
          else        r.skip(wt)
          end
        end
        raise Error.new("Encrypted Parquet file does not name an algorithm") if algorithm.nil?
        unless decryption
          raise UnsupportedError.new("Parquet file is encrypted; reading it takes its key, see Arrow::Parquet::FileDecryption")
        end
        cipher = decryption.start(algorithm, key_metadata)
        plain = cipher.open_footer(bytes + io.pos)
        meta = FileMetaData.read_thrift(Thrift::Reader.new(IO::Memory.new(plain, writable: false)))
        meta.unlock(cipher, decryption)
        meta
      end

      private def check_footer(meta : FileMetaData, plain : Bytes, signature : Bytes, decryption : Decryption) : Nil
        unless algorithm = meta.encryption_algorithm
          return if decryption.allow_plaintext_files?
          raise Error.new("Parquet file is not encrypted, although there are keys for it; FileDecryption#allow_plaintext_files? would permit that")
        end
        cipher = decryption.start(algorithm, meta.footer_key_metadata)
        cipher.check_footer(plain, signature) if decryption.check_footer?
        meta.unlock(cipher, decryption)
      end

      # Reads and decodes the Parquet `FileMetaData` footer from `io` using a
      # tail read without scanning column data pages. For encrypted files, `decryption`
      # has the keys, and is not needed again to read their columns.
      def read_metadata(io : IO, decryption : Decryption? = nil) : FileMetaData
        # Parquet layout: PAR1 ... [FileMetaData] [4-byte LE footer len] PAR1
        # With an encrypted footer: PARE ... [FileCryptoMetaData] [FileMetaData] [length of both] PARE
        tail, _tail_offset, file_size = Arrow::File::IOUtils.read_tail(io, FOOTER_TAIL_READ_BYTES.to_i32)
        raise Error.new("Parquet file too small (#{file_size} bytes)") if file_size < 12_i64

        footer_len, encrypted = parse_footer_tail(tail, file_size)
        if footer_len + 8 <= tail.size
          footer_slice = Bytes.new(tail.to_unsafe + (tail.size - 8 - footer_len), footer_len)
          return parse_footer(footer_slice, encrypted, decryption)
        end

        footer_bytes = Arrow::File::IOUtils.read_range(io, file_size - 8_i64 - footer_len.to_i64, footer_len)
        parse_footer(footer_bytes, encrypted, decryption)
      end

      # Parses Parquet `FileMetaData` directly from an in-memory byte slice
      # with zero buffer copies.
      def read_metadata_from_bytes(bytes : Bytes, decryption : Decryption? = nil) : FileMetaData
        file_size = bytes.size.to_i64
        raise Error.new("Parquet file too small (#{file_size} bytes)") if file_size < 12_i64
        footer_len, encrypted = parse_footer_tail(bytes, file_size)
        footer_slice = Bytes.new(bytes.to_unsafe + (bytes.size - 8 - footer_len), footer_len)
        parse_footer(footer_slice, encrypted, decryption)
      end

      # Reads Parquet footer metadata using a single tail range read (8 KiB)
      # without downloading the full object.
      def read_metadata(store : ::ObjectStore, path : String, decryption : Decryption? = nil) : FileMetaData
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          return read_metadata_from_bytes(store.get(path), decryption)
        end

        file_size = store.head_size(path)
        raise Error.new("Parquet file too small (#{file_size} bytes)") if file_size < 12_i64

        tail_len = Math.min(file_size, FOOTER_TAIL_READ_BYTES)
        tail_off = file_size - tail_len
        tail = store.get_range(path, tail_off, tail_len)
        footer_len, encrypted = parse_footer_tail(tail, file_size)

        if footer_len.to_i64 + 8_i64 <= tail.size.to_i64
          footer_slice = Bytes.new(tail.to_unsafe + (tail.size - 8 - footer_len), footer_len)
          return parse_footer(footer_slice, encrypted, decryption)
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
        parse_footer(footer_bytes, encrypted, decryption)
      end

      private def parse_footer_tail(tail : Bytes, file_size : Int64) : {Int32, Bool}
        raise Error.new("Parquet footer tail too small (#{tail.size} bytes)") if tail.size < 8
        magic = tail + (tail.size - 4)
        encrypted = magic == ENCRYPTED_MAGIC
        raise Error.new("Invalid Parquet trailing magic") unless encrypted || magic == MAGIC
        footer_len = 0_i32
        Intrinsics.memcpy(pointerof(footer_len).as(Void*), (tail.to_unsafe + (tail.size - 8)).as(Void*), 4_u64, false)
        if footer_len < 0 || footer_len > MAX_FOOTER_BYTES || footer_len.to_i64 > file_size - 12_i64
          raise Error.new("Invalid Parquet footer length: #{footer_len} (file_size=#{file_size})")
        end
        {footer_len, encrypted}
      end

      # Reads and parses an Apache Parquet Split-Block Bloom Filter (`BloomFilterHeader + bitset`)
      # from `io` at `chunk.bloom_filter_offset`. Returns `nil` if absent or unsupported.
      def read_bloom_filter(io : IO, chunk : ColumnChunkMeta) : SplitBlockBloomFilter?
        corrupt_as_error { load_bloom_filter(io, chunk) }
      end

      private def load_bloom_filter(io : IO, chunk : ColumnChunkMeta) : SplitBlockBloomFilter?
        bf_off = chunk.bloom_filter_offset
        return nil unless bf_off && bf_off >= 0_i64
        # Without the key, there might as well be no filter.
        cipher = chunk.cipher
        return nil if chunk.encrypted? && cipher.nil?

        if (bf_len = chunk.bloom_filter_length) && bf_len > 0 && bf_len <= MAX_BLOOM_FILTER_BYTES
          raw = begin
            Arrow::File::IOUtils.read_range(io, bf_off, bf_len)
          rescue IO::EOFError
            return nil
          end
          return parse_bloom_filter_bytes(raw, cipher)
        end

        io.seek(bf_off, IO::Seek::Set)
        return read_encrypted_bloom_filter(io, cipher) if cipher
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
          return nil if chunk.encrypted? && chunk.cipher.nil?
          return corrupt_as_error { parse_bloom_filter_bytes(raw, chunk.cipher) }
        end

        io = store.open_read_io(path)
        begin
          read_bloom_filter(io, chunk)
        ensure
          io.close
        end
      end

      private def read_encrypted_bloom_filter(io : IO, cipher : ColumnCipher) : SplitBlockBloomFilter?
        plain = cipher.open(:bloom_filter_header, read_encrypted(io))
        header = BloomFilterHeader.read_thrift(Thrift::Reader.new(IO::Memory.new(plain, writable: false)))
        return nil unless header.supported?
        bitset = cipher.open(:bloom_filter_bitset, read_encrypted(io))
        return nil if bitset.size != header.num_bytes || bitset.size % SplitBlockBloomFilter::BYTES_PER_BLOCK != 0 ||
                      !(SplitBlockBloomFilter::MIN_BYTES <= bitset.size <= SplitBlockBloomFilter::MAX_BYTES)
        SplitBlockBloomFilter.from_bytes(bitset)
      end

      # Reads an encrypted part with its size.
      private def read_encrypted(io : IO) : Bytes
        size = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        raise Error.new("Invalid size of an encrypted Parquet bloom filter: #{size}") unless 0 <= size <= MAX_BLOOM_FILTER_BYTES
        raise IO::EOFError.new if io.is_a?(IO::Memory) && size > io.bytesize - io.pos
        sealed = Bytes.new(size + 4)
        IO::ByteFormat::LittleEndian.encode(size, sealed)
        io.read_fully(sealed + 4)
        sealed
      end

      private def parse_bloom_filter_bytes(raw : Bytes, cipher : ColumnCipher? = nil) : SplitBlockBloomFilter?
        return nil if raw.empty?
        mem = IO::Memory.new(raw, writable: false)
        return read_encrypted_bloom_filter(mem, cipher) if cipher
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
      def read_metadata_if_exists(store : ::ObjectStore, path : String, decryption : Decryption? = nil) : FileMetaData?
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          raw = store.get_if_exists(path)
          return nil unless raw
          return read_metadata_from_bytes(raw, decryption)
        end
        read_metadata(store, path, decryption)
      rescue ::ObjectStore::NotFoundError | ::File::NotFoundError
        nil
      end

      # The rows wanted from one page: positions in the column chunk, and the
      # position there of the page's first row.
      #
      # :nodoc:
      record PageRows, positions : Slice(UInt32), page_start : UInt32 do
        def size : Int32
          @positions.size
        end

        # Position within the page of selected row `i`.
        @[AlwaysInline]
        def [](i : Int32) : Int32
          (@positions.unsafe_fetch(i) &- @page_start).to_i32!
        end
      end

      # :nodoc:
      class Scratch
        MAX_POOLED_SCRATCH = 16
        MAX_RETAINED_BYTES = 8 * 1024 * 1024
        @@pool_mutex = Sync::Mutex.new
        @@pool = [] of Scratch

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

        # Decompresses `bytes` into all of `dst`.
        def decompress_into(bytes : Bytes, codec : Compression, dst : Bytes) : Nil
          if bytes.empty? && dst.empty?
            # Some writers leave out the compressed form of nothing.
            return
          end
          written = case codec
                    when .uncompressed?
                      raise IO::EOFError.new if bytes.size < dst.size
                      dst.copy_from(bytes.to_unsafe, dst.size)
                      dst.size
                    when .snappy?
                      size = ::Snappy.uncompressed_length(bytes)
                      raise wrong_size(size, dst) if size != dst.size
                      size == 0 ? 0 : ::Snappy.decompress_into(bytes, dst.to_unsafe, size)
                    when .gzip?    then inflate(bytes, dst)
                    when .brotli?  then Brotli.decompress(bytes, dst)
                    when .lz4?     then Lz4.decompress_hadoop(bytes, dst)
                    when .lz4_raw? then Lz4.decompress(bytes, dst)
                    when .zstd?
                      return if dst.empty?
                      dctx = @zstd_dctx ||= ::Zstd.acquire_dctx
                      ::Zstd.decompress_into_with_ctx(dctx, bytes, dst)
                    else
                      raise UnsupportedError.new("Parquet compression #{codec} is not supported")
                    end
          raise wrong_size(written, dst) if written != dst.size
        rescue ex : ::Zstd::Error | ::Snappy::Error
          raise Error.new(ex.message)
        end

        private def wrong_size(size : Int32, dst : Bytes) : Error
          Error.new("Parquet page decompresses to #{size} bytes, expected #{dst.size}")
        end

        private def inflate(bytes : Bytes, dst : Bytes) : Int32
          io = IO::Memory.new(bytes, writable: false)
          # As other readers do, also accept the zlib format.
          gzip = bytes.size >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b
          reader = gzip ? Compress::Gzip::Reader.new(io) : Compress::Zlib::Reader.new(io)
          begin
            size = 0
            while size < dst.size && (count = reader.read(dst + size)) > 0
              size += count
            end
            raise Error.new("Parquet page decompresses to more than #{dst.size} bytes, expected #{dst.size}") if size == dst.size && reader.read_byte
            size
          ensure
            reader.close
          end
        end

        def close : Nil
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

      # :nodoc:
      def gather_dictionary_values(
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
        when Arrow::Decimal128Array
          buf = gather_dict_values(dict.values_ptr, indices, num_values, validity, pool)
          begin
            Arrow::Decimal128Array.new(buf, num_values, validity, dt)
          rescue ex
            buf.release
            raise ex
          end
        when Arrow::Float16Array then gather_dict_prim(dict, Arrow::Float16, indices, dt, num_values, validity, pool)
        when Arrow::Int256Array  then gather_dict_prim(dict, Arrow::Int256, indices, dt, num_values, validity, pool)
        when Arrow::FixedSizeBinaryArray
          at = 0
          rows = Array(Int32).new(num_values) do |i|
            next -1 if validity && validity.null?(i)
            indices[at].to_i32.tap { at += 1 }
          end
          col = Gather.pick(dict, rows, pool)
          validity.try(&.release)
          col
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
      ensure
        Arrow.keep_alive(dict)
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
        buf = gather_dict_values(dict.values_ptr, indices, num_values, validity, pool)
        begin
          Arrow::PrimitiveArray(T).new(buf, num_values, validity, dt)
        rescue ex
          buf.release
          raise ex
        end
      ensure
        Arrow.keep_alive(dict)
      end

      private def gather_dict_values(
        src : Pointer(T),
        indices : Pointer(UInt32),
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
      ) : Arrow::AlignedBuffer forall T
        buf = Arrow::AlignedBuffer.allocate(num_values.to_i64 * sizeof(T), pool: pool, zero: false)
        dst = buf.as_ptr(T)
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
          buf
        rescue ex
          buf.release
          raise ex
        end
      ensure
        Arrow.keep_alive(buf)
      end

      # Reads a single row group (`rg_idx`) from `io` into an `Arrow::RecordBatch`,
      # decoding only the columns specified by `projection` (all columns if `nil`).
      #
      # A `tree` from `SchemaTree#project` reads only parts of nested columns, with
      # `projection` being positions in it. With `selection`, returns only the rows
      # at those ascending positions in the row group.
      #
      # ```
      # meta = Arrow::Parquet::Reader.read_metadata(io)
      # batch = Arrow::Parquet::Reader.read_row_group(io, meta, 0, projection: [0], pool: pool)
      # begin
      #   batch.row_count
      # ensure
      #   batch.release
      # end
      #
      # tree = meta.tree.project(["address.city"])
      # Arrow::Parquet::Reader.read_row_group(io, meta, 0, tree: tree, pool: pool)
      # ```
      def read_row_group(
        io : IO,
        meta : FileMetaData,
        rg_idx : Int32,
        projection : Array(Int32)? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        scratch : Scratch? = nil,
        full_schema : Arrow::Schema? = nil,
        tree : SchemaTree? = nil,
        selection : Slice(UInt32)? = nil,
      ) : Arrow::RecordBatch
        schema = tree ? tree.to_arrow_schema : full_schema || meta.to_arrow_schema
        fields = (tree || meta.tree).fields
        col_indices = projection || (0...schema.size).to_a
        out_schema = projection ? schema.project(col_indices) : schema
        rg = meta.row_groups[rg_idx]
        if rg.num_rows > Int32::MAX
          raise UnsupportedError.new("Parquet row group of #{rg.num_rows} rows does not fit a record batch")
        end
        owned_scratch = scratch.nil?
        sc = scratch || Scratch.acquire
        cols = Array(Arrow::ColumnArray).new(col_indices.size)
        begin
          col_indices.each do |ci|
            cols << read_column(io, rg, fields[ci], pool, sc, selection, schema[ci].data_type)
          end
          Arrow::RecordBatch.new(out_schema, cols, selection ? selection.size : rg.num_rows.to_i32)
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
      #
      # `paths` selects columns by name like `projection` does by position, and may
      # also name parts of nested columns, such as `address.city`. See
      # `SchemaNode#dotted_path`.
      #
      # `bloom_cache` is only used with a `cache_key` that says which file `io` is, and
      # which version of it if that may be replaced.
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
        paths : Array(String)? = nil,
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
          tree: paths.try { |names| meta.tree.project(names) },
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
      #
      # `bloom_cache` keeps the versions of a file apart by ETag or modification time. If
      # `store` knows neither, it is only used along with `metadata`, which then has to be
      # that of the file that the cache was filled from.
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
        paths : Array(String)? = nil,
      ) : Array(Arrow::RecordBatch)
        # Look at the version first: filters of a file that replaces it are not kept as its own.
        cache_key = path
        if bloom_cache && !predicates.empty?
          current = store.head(path)
          if tag = current.e_tag || current.last_modified.try(&.to_unix_ns.to_s)
            cache_key = "#{path}##{tag}"
          elsif metadata.nil?
            bloom_cache = nil
          end
        end
        meta = metadata || read_metadata(store, path)
        full_schema = meta.to_arrow_schema
        tree = paths.try { |names| meta.tree.project(names) }
        surviving = [] of Int32

        meta.row_groups.each_with_index do |rg, rg_idx|
          unless predicates.empty?
            pruned, via_bloom = RowGroupPruner.prune_leaves(rg, full_schema, predicates) do |chunk, leaf|
              if cache = bloom_cache
                cache.fetch(cache_key, rg_idx, leaf) { read_bloom_filter(store, path, chunk) }
              else
                read_bloom_filter(store, path, chunk)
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
        io = store.open_read_io(path)
        sc = Scratch.acquire
        done = false
        begin
          surviving.each do |rg_idx|
            break if limit && emitted >= limit
            selection = nil
            if !predicates.empty? && (ranges = RowGroupPruner.row_ranges(io, meta.row_groups[rg_idx], full_schema, predicates))
              if ranges.empty?
                metrics.try(&.record_row_group_pruned)
                next
              end
              selection = rows_in(ranges)
            end
            batch = read_row_group(io, meta, rg_idx, projection, pool, sc, full_schema, tree, selection)
            if limit
              rem = limit - emitted
              if batch.row_count > rem
                sliced = batch.slice(0, rem.to_i32)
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
          done = true
          io.close
          batches
        rescue ex
          batches.each(&.release)
          raise ex
        ensure
          sc.close
          io.close unless done
        end
      end
    end

    # Backwards-compatible alias for `Arrow::Parquet::Reader`.
    alias ParquetReader = Reader
  end
end
