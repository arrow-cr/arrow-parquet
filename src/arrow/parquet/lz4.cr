module Arrow
  module Parquet
    # LZ4 block compression, as used by the `Lz4Raw` codec, and the Hadoop
    # framing around such blocks that the deprecated `Lz4` codec stands for.
    #
    # ```
    # raw = ("parquet" * 20).to_slice
    # packed = Arrow::Parquet::Lz4.compress(raw)
    # restored = Bytes.new(raw.size)
    # Arrow::Parquet::Lz4.decompress(packed, restored) # => 140
    # restored == raw                                  # => true
    # ```
    module Lz4
      extend self

      private HASH_BITS    =     13
      private MIN_MATCH    =      4
      private MAX_DISTANCE = 65_535
      # The format reserves the end of a block for literals.
      private LAST_LITERALS =  5
      private MATCH_MARGIN  = 12

      # Returns the largest possible size of `size` compressed bytes.
      def max_compressed_length(size : Int32) : Int32
        (size.to_i64 + size // 255 + 16).to_i32
      end

      # Compresses `src` into a new slice.
      def compress(src : Bytes) : Bytes
        dst = Bytes.new(max_compressed_length(src.size))
        dst[0, compress(src, dst)]
      end

      # Compresses `src` into `dst`, which must hold `max_compressed_length`
      # bytes, and returns the compressed size.
      def compress(src : Bytes, dst : Bytes) : Int32
        raise ArgumentError.new("LZ4 output buffer is too small") if dst.size < max_compressed_length(src.size)
        table = uninitialized UInt32[8192] # `1 << HASH_BITS` positions plus one, or 0
        table.to_unsafe.clear(1 << HASH_BITS)
        input = src.to_unsafe
        output = dst.to_unsafe
        out_pos = 0
        anchor = 0
        pos = 0
        match_limit = src.size - LAST_LITERALS
        search_limit = src.size - MATCH_MARGIN
        misses = 0

        while pos < search_limit
          word = load_u32(input + pos)
          slot = (word &* 2_654_435_761_u32) >> (32 - HASH_BITS)
          candidate = table.to_unsafe[slot].to_i32! - 1
          table.to_unsafe[slot] = (pos + 1).to_u32!
          if candidate < 0 || pos - candidate > MAX_DISTANCE || load_u32(input + candidate) != word
            misses += 1
            pos += 1 + (misses >> 6)
            next
          end

          misses = 0
          while pos > anchor && candidate > 0 && input[pos - 1] == input[candidate - 1]
            pos -= 1
            candidate -= 1
          end
          length = MIN_MATCH
          while pos + length + 8 <= match_limit && load_u64(input + pos + length) == load_u64(input + candidate + length)
            length += 8
          end
          while pos + length < match_limit && input[pos + length] == input[candidate + length]
            length += 1
          end
          out_pos = write_sequence(output, out_pos, input + anchor, pos - anchor, pos - candidate, length)
          pos += length
          anchor = pos
        end
        write_sequence(output, out_pos, input + anchor, src.size - anchor, 0, 0)
      end

      # Writes literals followed by a match, or only literals if `length` is 0.
      private def write_sequence(dst : UInt8*, pos : Int32, literals : UInt8*, count : Int32, distance : Int32, length : Int32) : Int32
        token = pos
        pos += 1
        dst[token] = (Math.min(count, 15) << 4).to_u8!
        pos = write_length(dst, pos, count - 15) if count >= 15
        (dst + pos).copy_from(literals, count)
        pos += count
        return pos if length == 0

        dst[pos] = distance.to_u8!
        dst[pos + 1] = (distance >> 8).to_u8!
        pos += 2
        extra = length - MIN_MATCH
        dst[token] |= Math.min(extra, 15).to_u8!
        extra >= 15 ? write_length(dst, pos, extra - 15) : pos
      end

      private def write_length(dst : UInt8*, pos : Int32, rest : Int32) : Int32
        while rest >= 255
          dst[pos] = 255_u8
          pos += 1
          rest -= 255
        end
        dst[pos] = rest.to_u8!
        pos + 1
      end

      # Decompresses the block `src` into `dst` and returns the number of bytes
      # written. Raises `Arrow::Error` if the block is corrupt or needs more room.
      def decompress(src : Bytes, dst : Bytes) : Int32
        input = src.to_unsafe
        output = dst.to_unsafe
        in_size = src.size
        out_size = dst.size
        ip = 0
        op = 0
        while ip < in_size
          token = input[ip].to_i32
          ip += 1
          count = token >> 4
          count, ip = read_length(input, ip, in_size, count) if count == 15
          corrupt if count > in_size - ip || count > out_size - op
          (output + op).copy_from(input + ip, count)
          ip += count
          op += count
          break if ip == in_size

          corrupt if in_size - ip < 2
          distance = input[ip].to_i32 | (input[ip + 1].to_i32 << 8)
          ip += 2
          length = token & 15
          length, ip = read_length(input, ip, in_size, length) if length == 15
          length += MIN_MATCH
          corrupt if distance == 0 || distance > op || length > out_size - op
          copy_match(output + op, distance, length, out_size - op)
          op += length
        end
        op
      end

      # Decompresses a page of the deprecated `Lz4` codec: Hadoop blocks, each
      # after its big-endian sizes, or a bare block as some writers produced.
      def decompress_hadoop(src : Bytes, dst : Bytes) : Int32
        decompress_blocks(src, dst) || decompress(src, dst)
      end

      # Compresses `src` with Hadoop framing into `dst`, which must hold
      # `max_compressed_length` plus 8 bytes.
      def compress_hadoop(src : Bytes, dst : Bytes) : Int32
        size = compress(src, dst + 8)
        IO::ByteFormat::BigEndian.encode(src.size.to_u32, dst[0, 4])
        IO::ByteFormat::BigEndian.encode(size.to_u32, dst[4, 4])
        size + 8
      end

      private def decompress_blocks(src : Bytes, dst : Bytes) : Int32?
        op = 0
        until src.empty?
          return nil if src.size < 8
          expected = IO::ByteFormat::BigEndian.decode(UInt32, src[0, 4]).to_i64
          src += 4
          return nil if expected > dst.size - op
          block_end = op + expected
          while op < block_end
            return nil if src.size < 4
            size = IO::ByteFormat::BigEndian.decode(UInt32, src[0, 4]).to_i64
            src += 4
            return nil if size > src.size
            written = decompress(src[0, size], dst[op, block_end - op])
            return nil if written == 0
            op += written
            src += size
          end
          # An empty block still carries its compressed size.
          src += 4 + Math.min(src.size - 4, IO::ByteFormat::BigEndian.decode(UInt32, src[0, 4]).to_i64) if expected == 0 && src.size >= 4
        end
        op
      rescue Arrow::Error
        nil
      end

      @[AlwaysInline]
      private def copy_match(dst : UInt8*, distance : Int32, length : Int32, room : Int32) : Nil
        if distance >= 8 && length + 8 <= room
          i = 0
          while i < length
            Intrinsics.memcpy((dst + i).as(Void*), (dst + i - distance).as(Void*), 8_u64, false)
            i &+= 8
          end
        elsif distance >= length
          dst.copy_from(dst - distance, length)
        else
          i = 0
          while i < length
            dst[i] = dst[i &- distance]
            i &+= 1
          end
        end
      end

      private def read_length(input : UInt8*, pos : Int32, limit : Int32, length : Int32) : {Int32, Int32}
        total = length.to_i64
        loop do
          corrupt if pos >= limit
          byte = input[pos]
          pos += 1
          total += byte
          break if byte != 255
        end
        corrupt if total > Int32::MAX - MIN_MATCH
        {total.to_i32, pos}
      end

      private def corrupt : NoReturn
        raise Error.new("Corrupt LZ4 data")
      end

      @[AlwaysInline]
      private def load_u32(ptr : UInt8*) : UInt32
        value = uninitialized UInt32
        Intrinsics.memcpy(pointerof(value).as(Void*), ptr.as(Void*), 4_u64, false)
        value
      end

      @[AlwaysInline]
      private def load_u64(ptr : UInt8*) : UInt64
        value = uninitialized UInt64
        Intrinsics.memcpy(pointerof(value).as(Void*), ptr.as(Void*), 8_u64, false)
        value
      end
    end
  end
end
