module Arrow
  module Parquet
    # Value encodings other than PLAIN and dictionaries.
    #
    # Each one is decoded to, and encoded from, the PLAIN layout of the same
    # values, so that everything else only has to deal with that.
    #
    # ```
    # plain = Slice[1_i64, 2_i64, 3_i64].to_unsafe_bytes
    # type = Arrow::Parquet::PhysicalType::Int64
    # io = IO::Memory.new
    # Arrow::Parquet::Encodings.encode(plain, :delta_binary_packed, type, nil, io)
    # buffer, size = Arrow::Parquet::Encodings.decode(io.to_slice, :delta_binary_packed, type, nil, 3)
    # buffer.to_slice[0, size] == plain # => true
    # buffer.release
    # ```
    module Encodings
      extend self

      # The number of values in a block of `DeltaBinaryPacked` integers, and in
      # each of the parts of it that have their own bit width.
      private BLOCK_VALUES     = 128
      private MINIBLOCK_VALUES =  32

      # Returns the byte width of `physical` values, or `nil` if it varies.
      def value_width(physical : PhysicalType, type_length : Int32?) : Int32?
        case physical
        when .int32?, .float?       then 4
        when .int64?, .double?      then 8
        when .int96?                then 12
        when .fixed_len_byte_array? then type_length
        end
      end

      # Whether Parquet allows `encoding` for `physical` values.
      def supported?(encoding : Encoding, physical : PhysicalType) : Bool
        case encoding
        when .plain?                              then true
        when .plain_dictionary?, .rle_dictionary? then !physical.boolean?
        when .rle?                                then physical.boolean?
        when .delta_binary_packed?                then physical.int32? || physical.int64?
        when .delta_length_byte_array?            then physical.byte_array?
        when .delta_byte_array?                   then physical.byte_array? || physical.fixed_len_byte_array?
        when .byte_stream_split?                  then !(physical.boolean? || physical.byte_array? || physical.int96?)
        when .alp?                                then physical.float? || physical.double?
        else                                           false
        end
      end

      # Decodes `count` values to the PLAIN layout. Returns a buffer from `pool`,
      # which the caller must release, and the number of bytes used in it.
      def decode(
        data : Bytes,
        encoding : Encoding,
        physical : PhysicalType,
        type_length : Int32?,
        count : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : {Arrow::AlignedBuffer, Int32}
        unless supported?(encoding, physical)
          raise UnsupportedError.new("Parquet does not allow encoding #{encoding} for #{physical} columns")
        end
        case encoding
        when .delta_binary_packed?
          with_buffer(count.to_i64 * (physical.int32? ? 4 : 8), pool) do |buffer|
            physical.int32? ? decode_delta(data, buffer.as_ptr(Int32), count) : decode_delta(data, buffer.as_ptr(Int64), count)
          end
        when .delta_length_byte_array? then decode_delta_length(data, count, pool)
        when .delta_byte_array?        then decode_delta_byte_array(data, physical.fixed_len_byte_array? ? type_length : nil, count, pool)
        when .byte_stream_split?
          width = value_width(physical, type_length)
          raise Error.new("Parquet FIXED_LEN_BYTE_ARRAY column has no valid type_length") if width.nil? || width < 1
          size = count.to_i64 * width
          raise IO::EOFError.new if size > data.size
          with_buffer(size, pool) { |buffer| join_streams(data.to_unsafe, buffer.data_ptr, count, width) }
        when .alp?
          with_buffer(count.to_i64 * (physical.float? ? 4 : 8), pool) do |buffer|
            physical.float? ? Alp.decode(data, buffer.as_ptr(Float32), count) : Alp.decode(data, buffer.as_ptr(Float64), count)
          end
        when .rle?
          size = Arrow::ValidityBitmap.bytes_for_bits(count)
          with_buffer(size.to_i64, pool) { |buffer| decode_booleans(data, buffer.data_ptr, count) }
        else
          raise UnsupportedError.new("Unsupported Parquet page encoding #{encoding}")
        end
      end

      # Encodes the values in `plain`, which are in PLAIN layout, to `io`.
      # `count` is only needed for booleans.
      def encode(
        plain : Bytes,
        encoding : Encoding,
        physical : PhysicalType,
        type_length : Int32?,
        io : IO,
        count : Int32? = nil,
      ) : Nil
        unless supported?(encoding, physical)
          raise UnsupportedError.new("Parquet does not allow encoding #{encoding} for #{physical} columns")
        end
        case encoding
        when .plain? then io.write(plain)
        when .delta_binary_packed?
          if physical.int32?
            encode_delta(Slice.new(plain.to_unsafe.as(Int32*), plain.size // 4), io)
          else
            encode_delta(Slice.new(plain.to_unsafe.as(Int64*), plain.size // 8), io)
          end
        when .delta_length_byte_array? then encode_delta_length(plain, io)
        when .delta_byte_array?        then encode_delta_byte_array(plain, physical.fixed_len_byte_array? ? type_length : nil, io)
        when .byte_stream_split?
          width = value_width(physical, type_length) || raise Error.new("Parquet FIXED_LEN_BYTE_ARRAY column has no type_length")
          split = Bytes.new(plain.size)
          split_streams(plain.to_unsafe, split.to_unsafe, plain.size // width, width)
          io.write(split)
        when .rle?
          values = count || plain.size * 8
          runs = IO::Memory.new
          Levels.encode(Bytes.new(values) { |i| plain[i >> 3].bit(i & 7) }, 1, runs)
          io.write_bytes(runs.size.to_i32, IO::ByteFormat::LittleEndian)
          io.write(runs.to_slice)
        else
          raise UnsupportedError.new("The Parquet writer does not support encoding #{encoding}")
        end
      end

      private def with_buffer(size : Int64, pool : Arrow::MemoryPool, & : Arrow::AlignedBuffer ->) : {Arrow::AlignedBuffer, Int32}
        raise Error.new("Parquet page decodes to more than 2 GiB") if size > Int32::MAX
        buffer = Arrow::AlignedBuffer.allocate(size, pool: pool, zero: false)
        begin
          yield buffer
        rescue ex
          buffer.release
          raise ex
        end
        {buffer, size.to_i32}
      end

      # Decodes `DeltaBinaryPacked` integers, returning the bytes they took up.
      def decode_delta(data : Bytes, dst : Pointer(T), count : Int32) : Int32 forall T
        ptr = data.to_unsafe
        limit = data.size
        block_size, pos = read_varint(data, 0)
        miniblocks, pos = read_varint(data, pos)
        total, pos = read_varint(data, pos)
        first, pos = read_varint(data, pos)
        valid = 0 < block_size <= 1 << 20 && miniblocks > 0 && block_size % miniblocks == 0
        per_miniblock = valid ? (block_size // miniblocks).to_i32 : 0
        if per_miniblock == 0 || per_miniblock % 8 != 0
          raise Error.new("Invalid Parquet delta block of #{block_size} values in #{miniblocks} parts")
        end
        raise Error.new("Parquet page has #{total} delta encoded values, expected #{count}") if total != count
        return pos if count == 0

        value = T.new!(unzigzag(first))
        dst[0] = value
        i = 1
        while i < count
          min_delta_raw, pos = read_varint(data, pos)
          min_delta = T.new!(unzigzag(min_delta_raw))
          widths = pos
          pos += miniblocks.to_i32
          raise IO::EOFError.new if pos > limit
          miniblocks.to_i32.times do |m|
            break if i >= count
            width = ptr[widths + m].to_i32
            raise Error.new("Invalid Parquet delta bit width #{width}") if width > sizeof(T) * 8
            wanted = Math.min(per_miniblock, count - i)
            needed = (wanted.to_i64 * width + 7) // 8
            raise IO::EOFError.new if needed > limit - pos
            if width == 0
              wanted.times do |k|
                value &+= min_delta
                dst[i + k] = value
              end
            else
              bits = BitReader.new(ptr + pos, limit - pos, width)
              k = 0
              while k < wanted
                value = value &+ min_delta &+ T.new!(bits[k])
                dst[i &+ k] = value
                k &+= 1
              end
            end
            i += wanted
            # Some writers leave out the padding of the last part.
            pos = Math.min(pos.to_i64 + per_miniblock.to_i64 * width // 8, limit.to_i64).to_i32
          end
        end
        pos
      end

      # Encodes integers as `DeltaBinaryPacked`.
      def encode_delta(values : Slice(T), io : IO) : Nil forall T
        write_varint(io, BLOCK_VALUES.to_u64)
        write_varint(io, (BLOCK_VALUES // MINIBLOCK_VALUES).to_u64)
        write_varint(io, values.size.to_u64)
        write_varint(io, values.empty? ? 0_u64 : zigzag(values[0].to_i64))
        deltas = uninitialized UInt64[BLOCK_VALUES]
        packed = uninitialized UInt8[256] # 32 values of at most 64 bits
        pos = 1
        while pos < values.size
          count = Math.min(BLOCK_VALUES, values.size - pos)
          min = T::MAX
          count.times { |k| min = Math.min(min, values[pos + k] &- values[pos + k - 1]) }
          count.times do |k|
            delta = values[pos + k] &- values[pos + k - 1] &- min
            deltas[k] = {% if T == Int32 %} delta.to_u32!.to_u64 {% else %} delta.to_u64! {% end %}
          end
          (count...BLOCK_VALUES).each { |k| deltas[k] = 0_u64 }
          write_varint(io, zigzag(min.to_i64))
          widths = StaticArray(UInt8, 4).new do |m|
            all = 0_u64
            MINIBLOCK_VALUES.times { |k| all |= deltas[m * MINIBLOCK_VALUES + k] }
            (64 - all.leading_zeros_count).to_u8
          end
          io.write(widths.to_slice)
          widths.each_with_index do |width, m|
            next if width == 0 # also true of parts without values
            size = MINIBLOCK_VALUES // 8 * width
            pack(deltas.to_slice[m * MINIBLOCK_VALUES, MINIBLOCK_VALUES], width.to_i32, packed.to_unsafe)
            io.write(packed.to_slice[0, size])
          end
          pos += count
        end
      end

      # Packs `values` into `width` bits each, starting from the lowest bit.
      private def pack(values : Slice(UInt64), width : Int32, dst : UInt8*) : Nil
        dst.clear((values.size * width + 7) // 8)
        bit = 0
        values.each do |value|
          at = bit >> 3
          shift = bit & 7
          left = width
          dst[at] |= (value << shift).to_u8!
          written = 8 - shift
          while written < left
            at += 1
            dst[at] = (value >> written).to_u8!
            written += 8
          end
          bit += width
        end
      end

      private def decode_delta_length(data : Bytes, count : Int32, pool : Arrow::MemoryPool) : {Arrow::AlignedBuffer, Int32}
        with_lengths(count, pool) do |lengths|
          pos = decode_delta(data, lengths, count)
          total = 0_i64
          count.times do |i|
            raise Error.new("Negative Parquet byte array length") if lengths[i] < 0
            total += lengths[i]
          end
          raise IO::EOFError.new if total > data.size - pos
          with_buffer(total + count.to_i64 * 4, pool) do |buffer|
            src = data.to_unsafe + pos
            dst = buffer.data_ptr
            count.times do |i|
              dst = write_length(dst, lengths[i])
              dst.copy_from(src, lengths[i])
              src += lengths[i]
              dst += lengths[i]
            end
          end
        end
      end

      private def decode_delta_byte_array(data : Bytes, width : Int32?, count : Int32, pool : Arrow::MemoryPool) : {Arrow::AlignedBuffer, Int32}
        with_lengths(count, pool) do |prefixes|
          with_lengths(count, pool) do |suffixes|
            pos = decode_delta(data, prefixes, count)
            pos += decode_delta(data + pos, suffixes, count)
            total = suffix_total = 0_i64
            previous = 0
            count.times do |i|
              raise Error.new("Invalid Parquet byte array prefix of #{prefixes[i]} bytes") unless 0 <= prefixes[i] <= previous
              raise Error.new("Negative Parquet byte array length") if suffixes[i] < 0
              previous = prefixes[i] + suffixes[i]
              raise Error.new("Parquet value has #{previous} bytes, expected #{width}") if width && previous != width
              suffix_total += suffixes[i]
              total += previous
            end
            raise IO::EOFError.new if suffix_total > data.size - pos
            with_buffer(total + (width ? 0_i64 : count.to_i64 * 4), pool) do |buffer|
              src = data.to_unsafe + pos
              dst = buffer.data_ptr
              last = dst
              count.times do |i|
                dst = write_length(dst, prefixes[i] + suffixes[i]) unless width
                dst.copy_from(last, prefixes[i])
                (dst + prefixes[i]).copy_from(src, suffixes[i])
                last = dst
                src += suffixes[i]
                dst += prefixes[i] + suffixes[i]
              end
            end
          end
        end
      end

      private def with_lengths(count : Int32, pool : Arrow::MemoryPool, & : Int32* -> T) : T forall T
        buffer = Arrow::AlignedBuffer.allocate(count.to_i64 * 4, pool: pool, zero: false)
        begin
          yield buffer.as_ptr(Int32)
        ensure
          buffer.release
        end
      end

      @[AlwaysInline]
      private def write_length(dst : UInt8*, length : Int32) : UInt8*
        Intrinsics.memcpy(dst.as(Void*), pointerof(length).as(Void*), 4_u64, false)
        dst + 4
      end

      private def each_byte_array(plain : Bytes, width : Int32?, & : Bytes ->) : Nil
        pos = 0
        while pos < plain.size
          length = width || IO::ByteFormat::LittleEndian.decode(Int32, plain[pos, 4])
          pos += 4 unless width
          yield plain[pos, length]
          pos += length
        end
      end

      private def encode_delta_length(plain : Bytes, io : IO) : Nil
        lengths = [] of Int32
        each_byte_array(plain, nil) { |value| lengths << value.size }
        encode_delta(Slice.new(lengths.to_unsafe, lengths.size), io)
        each_byte_array(plain, nil) { |value| io.write(value) }
      end

      private def encode_delta_byte_array(plain : Bytes, width : Int32?, io : IO) : Nil
        prefixes = [] of Int32
        suffixes = [] of Int32
        previous = Bytes.empty
        each_byte_array(plain, width) do |value|
          limit = Math.min(value.size, previous.size)
          shared = 0
          while shared < limit && value.unsafe_fetch(shared) == previous.unsafe_fetch(shared)
            shared += 1
          end
          prefixes << shared
          suffixes << value.size - shared
          previous = value
        end
        encode_delta(Slice.new(prefixes.to_unsafe, prefixes.size), io)
        encode_delta(Slice.new(suffixes.to_unsafe, suffixes.size), io)
        index = 0
        each_byte_array(plain, width) do |value|
          io.write(value + prefixes[index])
          index += 1
        end
      end

      private def join_streams(src : UInt8*, dst : UInt8*, count : Int32, width : Int32) : Nil
        case width
        when 4 then join_streams(src, dst, count, 4, StaticArray(UInt8, 4))
        when 8 then join_streams(src, dst, count, 8, StaticArray(UInt8, 8))
        else
          width.times do |stream|
            from = src + stream.to_i64 * count
            to = dst + stream
            count.times { |i| to[i.to_i64 * width] = from[i] }
          end
        end
      end

      # The width is known at compile time here, which makes this several times faster.
      @[AlwaysInline]
      private def join_streams(src : UInt8*, dst : UInt8*, count : Int32, width : Int32, cell : StaticArray(UInt8, N).class) : Nil forall N
        stride = count.to_i64
        i = 0_i64
        while i < stride
          {% for k in 0...N %}
            dst[i &* {{N}} &+ {{k}}] = src[stride &* {{k}} &+ i]
          {% end %}
          i &+= 1
        end
      end

      private def split_streams(src : UInt8*, dst : UInt8*, count : Int32, width : Int32) : Nil
        width.times do |stream|
          from = src + stream
          to = dst + stream.to_i64 * count
          count.times { |i| to[i] = from[i.to_i64 * width] }
        end
      end

      # Decodes RLE booleans, which follow a 4-byte length, to one bit each.
      private def decode_booleans(data : Bytes, dst : UInt8*, count : Int32) : Nil
        return if count == 0
        raise IO::EOFError.new if data.size < 4
        length = IO::ByteFormat::LittleEndian.decode(Int32, data[0, 4])
        raise IO::EOFError.new unless 0 <= length <= data.size - 4
        dst.clear(Arrow::ValidityBitmap.bytes_for_bits(count))
        runs = HybridReader.new(data[4, length], 1)
        chunk = uninitialized UInt32[1024]
        done = 0
        while done < count
          size = Math.min(1024, count - done)
          runs.read(chunk.to_unsafe, size)
          size.times { |i| dst[(done + i) >> 3] |= chunk.to_unsafe[i].to_u8! << ((done + i) & 7) }
          done += size
        end
      end

      # Reads a base 128 varint of at most 64 bits, returning the next position too.
      private def read_varint(data : Bytes, pos : Int32) : {UInt64, Int32}
        value = 0_u64
        shift = 0
        loop do
          raise IO::EOFError.new if pos >= data.size
          byte = data.unsafe_fetch(pos)
          pos += 1
          value |= (byte & 0x7F).to_u64 << shift
          return {value, pos} if byte < 0x80
          shift += 7
          raise Error.new("Invalid Parquet varint") if shift > 63
        end
      end

      private def write_varint(io : IO, value : UInt64) : Nil
        while value >= 0x80
          io.write_byte(value.to_u8! | 0x80_u8)
          value >>= 7
        end
        io.write_byte(value.to_u8!)
      end

      private def zigzag(value : Int64) : UInt64
        (value.to_u64! << 1) ^ (value >> 63).to_u64!
      end

      private def unzigzag(value : UInt64) : Int64
        (value >> 1).to_i64! ^ -((value & 1).to_i64!)
      end
    end

    # Random access to integers of a fixed bit width, packed from the lowest bit.
    #
    # :nodoc:
    struct BitReader
      @mask : UInt64

      def initialize(@ptr : UInt8*, @size : Int32, @width : Int32)
        @mask = @width == 64 ? UInt64::MAX : (1_u64 << @width) - 1
      end

      # Returns value `index`, which the caller checked to be inside the data.
      @[AlwaysInline]
      def [](index : Int32) : UInt64
        bit = index.to_i64! &* @width
        at = (bit >> 3)
        shift = (bit & 7).to_i32!
        return edge(at, shift) if at &+ 9 > @size
        word = uninitialized UInt64
        Intrinsics.memcpy(pointerof(word).as(Void*), (@ptr + at).as(Void*), 8_u64, false)
        word = word.unsafe_shr(shift)
        # Widths above 56 bits can reach into a ninth byte.
        word |= @ptr[at &+ 8].to_u64! << (64 &- shift) if shift &+ @width > 64
        word & @mask
      end

      private def edge(at : Int64, shift : Int32) : UInt64
        word = 0_u64
        ((shift + @width + 7) // 8).times do |k|
          byte = @ptr[at + k].to_u64
          word |= k == 0 ? byte >> shift : byte << (k * 8 - shift)
        end
        word & @mask
      end
    end

    # Streams integers from Parquet's mix of repeated and bit-packed runs.
    #
    # :nodoc:
    struct HybridReader
      @limit : Int32
      @ptr : UInt8*
      @pos = 0
      # The rest of the current run, which is packed unless `@repeated`.
      @left = 0
      @repeated = false
      @value = 0_u32
      # The size of the current packed run, and the index of its next value.
      @run_values = 0
      @index = 0

      def initialize(data : Bytes, @width : Int32)
        raise Error.new("Invalid Parquet bit width #{@width}") unless 0 <= @width <= 32
        @ptr = data.to_unsafe
        @limit = data.size
        # Values without any bits need no runs at all.
        if @width == 0
          @repeated = true
          @left = Int32::MAX
        end
      end

      # Reads the next `count` integers into `dst`.
      def read(dst : UInt32*, count : Int32) : Nil
        done = 0
        while done < count
          next_run if @left == 0
          take = Math.min(@left, count &- done)
          if @repeated
            value = @value
            target = dst + done
            i = 0
            while i < take
              target[i] = value
              i &+= 1
            end
            @left &-= take unless @width == 0
          else
            unpack(dst + done, take)
          end
          done &+= take
        end
      end

      # Returns the length and value of the current run if it is a repeated one,
      # and moves past up to `count` of its values.
      @[AlwaysInline]
      def repeated?(count : Int32) : {Int32, UInt32}?
        next_run if @left == 0
        return nil unless @repeated
        take = Math.min(@left, count)
        @left &-= take unless @width == 0
        {take, @value}
      end

      # Reads up to `count` integers of the current packed run.
      @[AlwaysInline]
      def packed(dst : UInt32*, count : Int32) : Int32
        take = Math.min(@left, count)
        unpack(dst, take)
        take
      end

      private def next_run : Nil
        header = 0_u64
        shift = 0
        loop do
          raise Error.new("Unexpected end of Parquet runs") if @pos >= @limit
          byte = @ptr[@pos]
          @pos &+= 1
          header |= (byte & 0x7F).to_u64 << shift
          break if byte < 0x80
          shift += 7
          raise Error.new("Invalid Parquet run length") if shift > 35
        end
        length = header >> 1
        raise Error.new("Empty Parquet run") if length == 0
        if header.even?
          bytes = (@width + 7) >> 3
          raise Error.new("Unexpected end of Parquet runs") if bytes > @limit - @pos
          value = 0_u32
          bytes.times { |k| value |= @ptr[@pos + k].to_u32 << (k * 8) }
          @pos += bytes
          @value = value
          @repeated = true
          @left = Math.min(length, Int32::MAX.to_u64).to_i32
        else
          @repeated = false
          # A last run may be cut off after its last value.
          available = (@limit - @pos).to_u64 * 8 // @width
          @left = Math.min(length * 8, available).to_i32
          raise Error.new("Unexpected end of Parquet runs") if @left == 0
          @run_values = Math.min(length * 8, Int32::MAX.to_u64).to_i32
        end
      end

      # Unpacks `count` of the `@left` packed values.
      private def unpack(dst : UInt32*, count : Int32) : Nil
        bits = BitReader.new(@ptr + @pos, @limit - @pos, @width)
        i = 0
        offset = @index
        groups = offset & 7 == 0 ? count >> 3 : 0
        if groups > 0
          i = unpack_groups(dst, @ptr + @pos + (offset.to_i64 * @width >> 3), groups, @limit - @pos - (offset.to_i64 * @width >> 3))
        end
        while i < count
          dst[i] = bits[offset &+ i].to_u32!
          i &+= 1
        end
        @index &+= count
        @left &-= count
        return unless @left == 0
        @pos = Math.min(@pos.to_i64 + (@run_values.to_i64 * @width + 7 >> 3), @limit.to_i64).to_i32
        @index = 0
      end

      # Unpacks whole groups of 8 values, as long as 8 bytes can be loaded at
      # once, and returns the number of values written.
      private def unpack_groups(dst : UInt32*, src : UInt8*, groups : Int32, size : Int64) : Int32
        {% begin %}
          case @width
          {% for width in 1..32 %}
          when {{width}} then unpack_groups(dst, src, groups, size, StaticArray(UInt8, {{width}}))
          {% end %}
          else 0
          end
        {% end %}
      end

      private def unpack_groups(dst : UInt32*, src : UInt8*, groups : Int32, size : Int64, width : StaticArray(UInt8, W).class) : Int32 forall W
        # The last load of a group starts within it and may end 7 bytes later.
        safe = Math.min(groups.to_i64, (size - 7) // W)
        return 0 if safe <= 0
        mask = (1_u64.unsafe_shl({{W}}) &- 1).to_u32!
        g = 0_i64
        while g < safe
          {% if W == 8 %}
            {% for k in 0...8 %}
              dst[g &* 8 &+ {{k}}] = src[g &* 8 &+ {{k}}].to_u32!
            {% end %}
          {% else %}
            base = src + g &* {{W}}
            {% per_load = W <= 7 ? 8 : (W <= 16 ? 4 : (W != 31 ? 2 : 1)) %}
            {% for load in 0...(8 // per_load) %}
              word{{load}} = uninitialized UInt64
              Intrinsics.memcpy(pointerof(word{{load}}).as(Void*), (base + {{(load * per_load * W) // 8}}).as(Void*), 8_u64, false)
              {% for k in 0...per_load %}
                dst[g &* 8 &+ {{load * per_load + k}}] = word{{load}}.unsafe_shr({{(load * per_load * W) % 8 + k * W}}).to_u32! & mask
              {% end %}
            {% end %}
          {% end %}
          g &+= 1
        end
        (safe * 8).to_i32
      end
    end

    # Definition and repetition levels of nested columns, one byte each.
    #
    # :nodoc:
    module Levels
      extend self

      # The deepest nesting supported, which also keeps levels within a byte.
      MAX_LEVEL = 200

      # Returns the number of bits that hold levels up to `max`.
      def bit_width(max : Int32) : Int32
        32 - max.leading_zeros_count.to_i32
      end

      # Decodes `count` levels of at most `max` from runs.
      def decode(data : Bytes, max : Int32, dst : UInt8*, count : Int32) : Nil
        return if count == 0
        runs = HybridReader.new(data, bit_width(max))
        chunk = uninitialized UInt32[512]
        done = 0
        highest = 0_u32
        while done < count
          if run = runs.repeated?(count - done)
            size, value = run
            highest = value if value > highest
            (dst + done).to_slice(size).fill(value.to_u8!)
          else
            size = runs.packed(chunk.to_unsafe, Math.min(512, count - done))
            i = 0
            while i < size
              value = chunk.to_unsafe[i]
              highest = value if value > highest
              dst[done &+ i] = value.to_u8!
              i &+= 1
            end
          end
          done += size
        end
        raise Error.new("Parquet level #{highest} exceeds #{max}") if highest > max
      end

      # Decodes `count` levels in the deprecated BIT_PACKED encoding, which packs
      # from the highest bit, and returns the number of bytes they took up.
      def decode_bit_packed(data : Bytes, max : Int32, dst : UInt8*, count : Int32) : Int32
        width = bit_width(max)
        size = (count.to_i64 * width + 7) // 8
        raise IO::EOFError.new if size > data.size
        bit = 0_i64
        count.times do |i|
          level = 0
          width.times do
            level = (level << 1) | ((data[bit >> 3] >> (7 - (bit & 7))) & 1)
            bit += 1
          end
          raise Error.new("Parquet level #{level} exceeds #{max}") if level > max
          dst[i] = level.to_u8
        end
        size.to_i32
      end

      # Encodes levels as runs of at least 8 equal values and packed ones.
      def encode(levels : Bytes, max : Int32, io : IO) : Nil
        width = bit_width(max)
        pos = 0
        while pos < levels.size
          run = run_length(levels, pos)
          if run >= 8 || pos + run == levels.size
            write_varint(io, run.to_u64 << 1)
            io.write_byte(levels[pos])
            pos += run
            next
          end

          start = pos
          # Packed runs must hold a multiple of 8 values unless they are the last.
          while pos < levels.size && pos - start < 504 && ((pos - start) & 7 != 0 || run_length(levels, pos) < 8)
            pos += 1
          end
          groups = (pos - start + 7) // 8
          write_varint(io, (groups.to_u64 << 1) | 1)
          groups.times do |g|
            word = 0_u64
            8.times do |k|
              at = start + g * 8 + k
              word |= levels.unsafe_fetch(at).to_u64 << (k * width) if at < pos
            end
            width.times { |b| io.write_byte((word >> (b * 8)).to_u8!) }
          end
        end
      end

      # Returns the number of equal levels from `pos` on.
      private def run_length(levels : Bytes, pos : Int32) : Int32
        level = levels.unsafe_fetch(pos)
        finish = pos + 1
        while finish < levels.size && levels.unsafe_fetch(finish) == level
          finish += 1
        end
        finish - pos
      end

      private def write_varint(io : IO, value : UInt64) : Nil
        while value >= 0x80
          io.write_byte(value.to_u8! | 0x80_u8)
          value >>= 7
        end
        io.write_byte(value.to_u8!)
      end
    end

    # Decodes Adaptive Lossless floating-Point values: decimals stored as packed
    # integers, with exceptions for floats that are not short decimals.
    #
    # :nodoc:
    module Alp
      extend self

      private POWERS = StaticArray[
        1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
      ]
      private INVERSES = StaticArray[
        1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16,
        1e-17, 1e-18,
      ]
      private POWERS_32   = StaticArray[1e0_f32, 1e1_f32, 1e2_f32, 1e3_f32, 1e4_f32, 1e5_f32, 1e6_f32, 1e7_f32, 1e8_f32, 1e9_f32, 1e10_f32]
      private INVERSES_32 = StaticArray[1e0_f32, 1e-1_f32, 1e-2_f32, 1e-3_f32, 1e-4_f32, 1e-5_f32, 1e-6_f32, 1e-7_f32, 1e-8_f32, 1e-9_f32, 1e-10_f32]

      def decode(data : Bytes, dst : Pointer(T), count : Int32) : Nil forall T
        return if count == 0
        raise IO::EOFError.new if data.size < 7
        le = IO::ByteFormat::LittleEndian
        raise UnsupportedError.new("Unsupported Parquet ALP mode #{data[0]}/#{data[1]}") if data[0] != 0 || data[1] != 0
        raise Error.new("Invalid Parquet ALP vector size") unless 3 <= data[2] <= 15
        total = le.decode(Int32, data[3, 4])
        raise Error.new("Parquet page has #{total} ALP values, expected #{count}") if total != count
        data += 7
        vector_size = 1 << data.to_unsafe[-5]
        vectors = (count - 1) // vector_size + 1
        raise IO::EOFError.new if vectors.to_i64 * 4 > data.size
        vectors.times do |v|
          offset = le.decode(UInt32, data[v * 4, 4])
          raise IO::EOFError.new if offset > data.size
          start = v * vector_size
          decode_vector(data + offset.to_i32, dst + start, Math.min(vector_size, count - start))
        end
      end

      private def decode_vector(data : Bytes, dst : Pointer(T), count : Int32) : Nil forall T
        le = IO::ByteFormat::LittleEndian
        powers = {% if T == Float32 %} POWERS_32 {% else %} POWERS {% end %}
        inverses = {% if T == Float32 %} INVERSES_32 {% else %} INVERSES {% end %}
        header = 4 + sizeof(T) + 1
        raise IO::EOFError.new if data.size < header
        exponent, factor = data[0], data[1]
        raise Error.new("Invalid Parquet ALP exponent") if exponent >= powers.size || factor > exponent
        exceptions = le.decode(UInt16, data[2, 2]).to_i32
        base = le.decode({% if T == Float32 %} Int32 {% else %} Int64 {% end %}, data[4, sizeof(T)])
        width = data[header - 1].to_i32
        raise Error.new("Invalid Parquet ALP bit width #{width}") if width > sizeof(T) * 8
        packed = (count.to_i64 * width + 7) // 8
        raise IO::EOFError.new if header + packed + exceptions * (2 + sizeof(T)) > data.size

        power, inverse = powers[factor], inverses[exponent]
        bits = BitReader.new(data.to_unsafe + header, packed.to_i32, width)
        count.times do |i|
          delta = width == 0 ? 0_u64 : bits[i]
          dst[i] = T.new!(base &+ typeof(base).new!(delta)) * power * inverse
        end

        positions = data + header + packed
        values = positions + exceptions * 2
        exceptions.times do |i|
          position = le.decode(UInt16, positions[i * 2, 2]).to_i32
          raise Error.new("Invalid Parquet ALP exception position") if position >= count
          dst[position] = le.decode(T, values[i * sizeof(T), sizeof(T)])
        end
      end
    end
  end
end
