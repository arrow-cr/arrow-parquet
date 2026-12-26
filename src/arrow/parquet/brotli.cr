require "base64"
require "compress/deflate"

module Arrow
  module Parquet
    # Brotli (RFC 7932) in pure Crystal: a full decoder that writes into a
    # buffer of known size, and a fast single-pass encoder.
    #
    # ```
    # raw = ("parquet" * 20).to_slice
    # packed = Arrow::Parquet::Brotli.compress(raw)
    # restored = Bytes.new(raw.size)
    # Arrow::Parquet::Brotli.decompress(packed, restored) # => 140
    # restored == raw                                     # => true
    # ```
    module Brotli
      extend self

      # Decompresses `src` into `dst` and returns the number of bytes written.
      # Raises `Arrow::Error` if the stream is corrupt or needs more room.
      def decompress(src : Bytes, dst : Bytes) : Int32
        Decoder.new(src, dst).run
      end

      # Compresses `src` into a new slice.
      def compress(src : Bytes) : Bytes
        Encoder.new(src).run
      end

      private INSERT_BASE  = StaticArray[0, 1, 2, 3, 4, 5, 6, 8, 10, 14, 18, 26, 34, 50, 66, 98, 130, 194, 322, 578, 1090, 2114, 6210, 22594]
      private INSERT_EXTRA = StaticArray[0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9, 10, 12, 14, 24]
      private COPY_BASE    = StaticArray[2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 18, 22, 30, 38, 54, 70, 102, 134, 198, 326, 582, 1094, 2118]
      private COPY_EXTRA   = StaticArray[0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9, 10, 24]
      private BLOCK_BASE   = StaticArray[1, 5, 9, 13, 17, 25, 33, 41, 49, 65, 81, 97, 113, 145, 177, 209, 241, 305, 369, 497, 753, 1265, 2289, 4337, 8433, 16625]
      private BLOCK_EXTRA  = StaticArray[2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 6, 6, 7, 8, 9, 10, 11, 12, 13, 24]
      # The insert and copy length code ranges of each 64 insert-and-copy codes.
      private INSERT_CELL = StaticArray[0, 0, 0, 0, 8, 8, 0, 16, 8, 16, 16]
      private COPY_CELL   = StaticArray[0, 8, 0, 8, 0, 8, 16, 0, 16, 8, 16]
      # The order in which code lengths of the code length alphabet are stored.
      private LENGTH_ORDER = StaticArray[1, 2, 3, 4, 0, 5, 17, 6, 16, 7, 8, 9, 10, 11, 12, 13, 14, 15]

      # A canonical prefix code, decoded with a table for short codes and by
      # walking the code lengths for the few longer ones, so that crafted input
      # cannot make it build large tables.
      private struct PrefixCode
        ROOT_BITS =  9
        MAX_BITS  = 15

        @table : Slice(UInt16)
        @symbols : Slice(UInt16)
        @counts = StaticArray(UInt16, 16).new(0_u16)
        @root_bits : Int32

        # Creates the code whose symbol `i` has length `lengths[i]`, or 0 if unused.
        def initialize(lengths : Slice(UInt8))
          longest = 0
          used = 0
          lengths.each do |length|
            next if length == 0
            @counts[length] += 1
            longest = length.to_i32 if length > longest
            used += 1
          end
          offsets = StaticArray(Int32, 17).new(0)
          (1..MAX_BITS).each { |i| offsets[i + 1] = offsets[i] + @counts[i] }
          @symbols = Slice(UInt16).new(used)
          lengths.each_with_index do |length, symbol|
            next if length == 0
            @symbols[offsets[length]] = symbol.to_u16
            offsets[length] += 1
          end

          @root_bits = used == 1 ? 0 : Math.min(longest, ROOT_BITS)
          @table = Slice(UInt16).new(1 << @root_bits)
          if used == 1
            @table[0] = @symbols[0] << 4
            return
          end
          code = 0
          index = 0
          (1..@root_bits).each do |length|
            @counts[length].times do
              slot = reverse(code, length)
              while slot < @table.size
                @table[slot] = (@symbols[index] << 4) | length.to_u16
                slot += 1 << length
              end
              code += 1
              index += 1
            end
            code <<= 1
          end
        end

        private def reverse(code : Int32, length : Int32) : Int32
          result = 0
          length.times { |i| result |= 1 << (length - 1 - i) if code.bit(i) == 1 }
          result
        end

        # Returns the symbol that the low bits of `bits` start with and its length.
        @[AlwaysInline]
        def decode(bits : UInt32) : {Int32, Int32}
          entry = @table.unsafe_fetch(bits & (@table.size - 1)).to_i32
          return {entry >> 4, entry & 15} if entry != 0 || @root_bits == 0
          decode_long(bits)
        end

        private def decode_long(bits : UInt32) : {Int32, Int32}
          code = first = index = 0
          (1..MAX_BITS).each do |length|
            code |= bits.bit(length - 1).to_i32
            count = @counts[length].to_i32
            return {@symbols[index + code - first].to_i32, length} if code - first < count
            index += count
            first = (first + count) << 1
            code <<= 1
          end
          raise Error.new("Corrupt Brotli data: invalid prefix code")
        end
      end

      # The block types and counts of literals, commands or distances.
      private class Blocks
        getter types : Int32
        getter type = 0
        property left : Int32 = 1 << 24
        @previous = 1

        def initialize(@types : Int32, @type_code : PrefixCode? = nil, @count_code : PrefixCode? = nil)
        end

        def switch(decoder : Decoder) : Nil
          type_code = @type_code || Brotli.corrupt("too many blocks")
          symbol = decoder.read_symbol(type_code)
          type = case symbol
                 when 0 then @previous
                 when 1 then (@type + 1) % @types
                 else        symbol - 2
                 end
          Brotli.corrupt("invalid block type") if type >= @types
          @previous = @type
          @type = type
          read_count(decoder)
        end

        def read_count(decoder : Decoder) : Nil
          code = @count_code || Brotli.corrupt("missing block count")
          symbol = decoder.read_symbol(code)
          @left = BLOCK_BASE[symbol] + decoder.read_bits(BLOCK_EXTRA[symbol])
        end
      end

      # :nodoc:
      def corrupt(reason : String) : NoReturn
        raise Error.new("Corrupt Brotli data: #{reason}")
      end

      private class Decoder
        @bits = 0_u64
        @bit_count = 0
        @in_pos = 0
        @out_pos = 0
        @window = 0
        # The last four distances, the most recent one at `@ring_pos - 1`.
        @ring : StaticArray(Int32, 4) = StaticArray[16, 15, 11, 4]
        @ring_pos = 0

        def initialize(@src : Bytes, @dst : Bytes)
        end

        def run : Int32
          @window = (1 << read_window_bits) - 16
          loop do
            last = read_bits(1) == 1
            break if last && read_bits(1) == 1
            nibbles = read_bits(2)
            if nibbles == 3
              skip_metadata
              break if last
              next
            end
            length = read_bits((nibbles + 4) * 4) + 1
            Brotli.corrupt("oversized length") if nibbles > 0 && (length - 1) >> ((nibbles + 3) * 4) == 0
            Brotli.corrupt("more than #{@dst.size} bytes") if length > @dst.size - @out_pos
            if !last && read_bits(1) == 1
              copy_stored(length)
            else
              decode_block(length)
            end
            break if last
          end
          # Bits are read ahead, but none past the end may have been used.
          Brotli.corrupt("unexpected end") if @in_pos - (@bit_count >> 3) > @src.size
          @out_pos
        end

        private def read_window_bits : Int32
          return 16 if read_bits(1) == 0
          bits = read_bits(3)
          return 17 + bits if bits != 0
          bits = read_bits(3)
          Brotli.corrupt("invalid window size") if bits == 1
          bits == 0 ? 17 : 8 + bits
        end

        private def skip_metadata : Nil
          Brotli.corrupt("invalid metadata") if read_bits(1) == 1
          count = read_bits(2)
          length = count == 0 ? 0 : read_bits(count * 8) + 1
          Brotli.corrupt("oversized length") if count > 1 && (length - 1) >> ((count - 1) * 8) == 0
          align
          Brotli.corrupt("unexpected end") if length > @src.size - @in_pos
          @in_pos += length
        end

        # Skips to the next whole byte and drops all buffered bits.
        private def align : Nil
          Brotli.corrupt("nonzero padding") if read_bits(@bit_count & 7) != 0
          @in_pos -= @bit_count >> 3
          @bits = 0_u64
          @bit_count = 0
          Brotli.corrupt("unexpected end") if @in_pos > @src.size
        end

        private def copy_stored(length : Int32) : Nil
          align
          Brotli.corrupt("unexpected end") if length > @src.size - @in_pos
          @src[@in_pos, length].copy_to(@dst + @out_pos)
          @in_pos += length
          @out_pos += length
        end

        # Makes at least 32 bits available, which are zeros after the end.
        @[AlwaysInline]
        private def fill : Nil
          return if @bit_count >= 32
          if @src.size - @in_pos >= 4
            word = uninitialized UInt32
            Intrinsics.memcpy(pointerof(word).as(Void*), (@src.to_unsafe + @in_pos).as(Void*), 4_u64, false)
            @bits |= word.to_u64 << @bit_count
            @in_pos &+= 4
            @bit_count &+= 32
          else
            4.times do
              @bits |= @src[@in_pos].to_u64 << @bit_count if @in_pos < @src.size
              @in_pos += 1
              @bit_count += 8
            end
            # A few bytes past the end are normal, as bits are read ahead.
            Brotli.corrupt("unexpected end") if @in_pos > @src.size.to_i64 + 8
          end
        end

        def read_bits(count : Int32) : Int32
          return 0 if count == 0
          fill
          value = (@bits & ((1_u64 << count) - 1)).to_i32!
          @bits >>= count
          @bit_count -= count
          value
        end

        @[AlwaysInline]
        def read_symbol(code : PrefixCode) : Int32
          fill
          symbol, length = code.decode(@bits.to_u32!)
          @bits = @bits.unsafe_shr(length)
          @bit_count &-= length
          symbol
        end

        # Reads a number in 1..256, stored with a variable number of bits.
        private def read_count : Int32
          return 1 if read_bits(1) == 0
          bits = read_bits(3)
          1 + (1 << bits) + read_bits(bits)
        end

        private def read_blocks : Blocks
          types = read_count
          return Blocks.new(1) if types == 1
          type_code = read_code(types + 2)
          count_code = read_code(26)
          Blocks.new(types, type_code, count_code).tap(&.read_count(self))
        end

        private def read_code(size : Int32) : PrefixCode
          skip = read_bits(2)
          lengths = Bytes.new(size)
          skip == 1 ? read_simple_lengths(lengths) : read_complex_lengths(lengths, skip)
          PrefixCode.new(lengths)
        end

        private def read_simple_lengths(lengths : Bytes) : Nil
          bits = 32 - (lengths.size - 1).leading_zeros_count
          count = read_bits(2) + 1
          symbols = StaticArray(Int32, 4).new(0)
          count.times do |i|
            symbol = read_bits(bits.to_i32)
            Brotli.corrupt("invalid symbol") if symbol >= lengths.size || symbols.to_slice[0, i].includes?(symbol)
            symbols[i] = symbol
          end
          sizes = case count
                  when 1 then {1, 0, 0, 0}
                  when 2 then {1, 1, 0, 0}
                  when 3 then {1, 2, 2, 0}
                  else        read_bits(1) == 0 ? {2, 2, 2, 2} : {1, 2, 3, 3}
                  end
          count.times { |i| lengths[symbols[i]] = sizes[i].to_u8 }
        end

        private def read_complex_lengths(lengths : Bytes, skip : Int32) : Nil
          code_lengths = Bytes.new(18)
          space = 32
          used = 0
          (skip...18).each do |i|
            length = case read_bits(2)
                     when 0 then 0
                     when 1 then 4
                     when 2 then 3
                     else        read_bits(1) == 0 ? 2 : (read_bits(1) == 0 ? 1 : 5)
                     end
            next if length == 0
            code_lengths[LENGTH_ORDER[i]] = length.to_u8
            used += 1
            space -= 32 >> length
            break if space <= 0
          end
          Brotli.corrupt("invalid code lengths") unless space == 0 || used == 1
          code = PrefixCode.new(code_lengths)

          space = 32_768
          previous = 8_u8
          repeat = 0
          repeated = 0
          pos = 0
          while pos < lengths.size && space > 0
            symbol = read_symbol(code)
            if symbol < 16
              repeat = 0
              if symbol != 0
                lengths[pos] = previous = symbol.to_u8
                space -= 32_768 >> symbol
              end
              pos += 1
              next
            end
            bits = symbol - 14
            if repeated != symbol || repeat == 0
              repeat = 0
              repeated = symbol
            end
            before = repeat
            repeat = (repeat - 2) << bits if repeat > 0
            repeat += read_bits(bits) + 3
            added = repeat - before
            Brotli.corrupt("too many code lengths") if added > lengths.size - pos
            if symbol == 16
              lengths[pos, added].fill(previous)
              space -= added * (32_768 >> previous)
            end
            pos += added
          end
          Brotli.corrupt("invalid code lengths") if space != 0
        end

        private def read_context_map(size : Int32) : {Bytes, Int32}
          map = Bytes.new(size)
          trees = read_count
          return {map, 1} if trees == 1
          max_run = read_bits(1) == 0 ? 0 : read_bits(4) + 1
          code = read_code(trees + max_run)
          pos = 0
          while pos < size
            symbol = read_symbol(code)
            if symbol == 0
              pos += 1
            elsif symbol <= max_run
              run = (1 << symbol) + read_bits(symbol)
              Brotli.corrupt("oversized context map") if run > size - pos
              pos += run
            else
              map[pos] = (symbol - max_run).to_u8
              pos += 1
            end
          end
          move_to_front(map) if read_bits(1) == 1
          {map, trees}
        end

        private def move_to_front(map : Bytes) : Nil
          order = StaticArray(UInt8, 256).new(&.to_u8)
          map.map! do |index|
            value = order[index]
            index.to_i32.downto(1) { |i| order[i] = order[i - 1] }
            order[0] = value
          end
        end

        private def decode_block(length : Int32) : Nil
          literals = read_blocks
          commands = read_blocks
          distances = read_blocks
          postfix = read_bits(2)
          direct = read_bits(4) << postfix
          modes = Bytes.new(literals.types) { read_bits(2).to_u8 }
          literal_map, literal_trees = read_context_map(64 * literals.types)
          distance_map, distance_trees = read_context_map(4 * distances.types)
          literal_codes = Array.new(literal_trees) { read_code(256) }.to_unsafe
          command_codes = Array.new(commands.types) { read_code(704) }
          distance_codes = Array.new(distance_trees) { read_code(16 + direct + (48 << postfix)) }
          simple_literals = literal_trees == 1 && literals.types == 1

          dst = @dst.to_unsafe
          pos = @out_pos
          finish = pos + length
          while pos < finish
            commands.switch(self) if commands.left == 0
            commands.left -= 1
            symbol = read_symbol(command_codes[commands.type])
            cell = symbol >> 6
            insert_code = INSERT_CELL[cell] + ((symbol >> 3) & 7)
            copy_code = COPY_CELL[cell] + (symbol & 7)
            insert = INSERT_BASE[insert_code] + read_bits(INSERT_EXTRA[insert_code])
            copy = COPY_BASE[copy_code] + read_bits(COPY_EXTRA[copy_code])
            Brotli.corrupt("block is too long") if insert > finish - pos

            if simple_literals
              code = literal_codes[0]
              insert.times do
                dst[pos] = read_symbol(code).to_u8!
                pos &+= 1
              end
            else
              insert.times do
                literals.switch(self) if literals.left == 0
                literals.left -= 1
                type = literals.type
                last = pos > 0 ? dst[pos - 1] : 0_u8
                before = pos > 1 ? dst[pos - 2] : 0_u8
                tree = literal_map[64 * type + context(modes[type], last, before)]
                dst[pos] = read_symbol(literal_codes[tree]).to_u8!
                pos += 1
              end
            end
            break if pos == finish

            reach = Math.min(pos, @window)
            if symbol < 128
              distance = @ring[(@ring_pos + 3) & 3]
              reused = true
            else
              distances.switch(self) if distances.left == 0
              distances.left -= 1
              tree = distance_map[4 * distances.type + Math.min(copy - 2, 3)]
              distance_code = read_symbol(distance_codes[tree])
              reused = distance_code == 0
              distance = read_distance(distance_code, postfix, direct)
            end

            if distance <= reach
              unless reused
                @ring[@ring_pos & 3] = distance
                @ring_pos &+= 1
              end
              Brotli.corrupt("block is too long") if copy > finish - pos
              copy_match(dst + pos, distance, copy)
              pos += copy
            else
              pos += copy_word(pos, finish, copy, distance - reach - 1)
            end
          end
          @out_pos = pos
        end

        private def context(mode : UInt8, last : UInt8, before : UInt8) : Int32
          case mode
          when 0 then (last & 0x3f).to_i32
          when 1 then (last >> 2).to_i32
          when 2 then UTF8_LAST[last].to_i32 | utf8_before(before)
          else        (signed_class(last) << 3) | signed_class(before)
          end
        end

        private def utf8_before(byte : UInt8) : Int32
          case byte
          when 0x30..0x39, 0x41..0x5a    then 2
          when 0x61..0x7a                then 3
          when 0..0x20, 0x7f, 0x80..0xdf then 0
          when 0xe0..0xff                then 2
          else                                1
          end
        end

        private def signed_class(byte : UInt8) : Int32
          case byte
          when 0        then 0
          when 1..15    then 1
          when 16..63   then 2
          when 64..127  then 3
          when 128..191 then 4
          when 192..239 then 5
          when 240..254 then 6
          else               7
          end
        end

        private def read_distance(code : Int32, postfix : Int32, direct : Int32) : Int32
          if code < 16
            distance = case code
                       when 0..3 then @ring[(@ring_pos + 3 - code) & 3]
                       when 4..9 then @ring[(@ring_pos + 3) & 3] + short_offset(code - 4)
                       else           @ring[(@ring_pos + 2) & 3] + short_offset(code - 10)
                       end
            Brotli.corrupt("invalid distance") if distance <= 0
            return distance
          end
          return code - 15 if code < 16 + direct
          code -= direct + 16
          extra = 1 + (code >> (postfix + 1))
          offset = ((2 + ((code >> postfix) & 1)) << extra) - 4
          ((offset + read_bits(extra)) << postfix) + (code & ((1 << postfix) - 1)) + direct + 1
        rescue OverflowError
          Brotli.corrupt("invalid distance")
        end

        # -1, +1, -2, +2, -3, +3
        private def short_offset(index : Int32) : Int32
          size = index // 2 + 1
          index.even? ? -size : size
        end

        @[AlwaysInline]
        private def copy_match(dst : UInt8*, distance : Int32, length : Int32) : Nil
          if distance >= length
            dst.copy_from(dst - distance, length)
          else
            i = 0
            while i < length
              dst[i] = dst[i &- distance]
              i &+= 1
            end
          end
        end

        # Writes a transformed word of the static dictionary and returns its size.
        private def copy_word(pos : Int32, finish : Int32, length : Int32, id : Int32) : Int32
          Brotli.corrupt("invalid dictionary word") unless 4 <= length <= 24
          bits = WORD_BITS[length]
          transform = id >> bits
          Brotli.corrupt("invalid dictionary word") if transform >= TRANSFORMS.size
          offset = 0
          (4...length).each { |size| offset += size << WORD_BITS[size] }
          word = DICTIONARY[offset + (id & ((1 << bits) - 1)) * length, length]

          prefix, kind, suffix = TRANSFORMS[transform]
          case kind
          when 3..11  then word += Math.min(kind - 2, length)
          when 12..20 then word = word[0, Math.max(length - (kind - 11), 0)]
          end
          size = prefix.bytesize + word.size + suffix.bytesize
          Brotli.corrupt("block is too long") if size > finish - pos
          target = @dst + pos
          target.copy_from(prefix.to_unsafe, prefix.bytesize)
          target += prefix.bytesize
          word.copy_to(target)
          case kind
          when 1 then ferment(target[0, word.size], 0)
          when 2
            at = 0
            while at < word.size
              at += ferment(target[0, word.size], at)
            end
          end
          (target + word.size).copy_from(suffix.to_unsafe, suffix.bytesize)
          size
        end

        # Turns the character at `pos` into upper case, roughly.
        private def ferment(word : Bytes, pos : Int32) : Int32
          return 1 if word.empty?
          byte = word[pos]
          if byte < 192
            word[pos] = byte ^ 32 if 97 <= byte <= 122
            1
          elsif byte < 224
            word[pos + 1] ^= 32 if pos + 1 < word.size
            2
          else
            word[pos + 2] ^= 5 if pos + 2 < word.size
            3
          end
        end
      end

      # Compresses with one prefix code each for literals, commands and distances
      # per block, and matches found through a hash of four bytes.
      private class Encoder
        WINDOW_BITS = 22
        WINDOW      = (1 << WINDOW_BITS) - 16
        BLOCK_SIZE  = 1 << 20
        HASH_BITS   = 16
        MIN_MATCH   =  4

        private record Command, start : Int32, insert : Int32, copy : Int32, distance : Int32

        @bits = 0_u64
        @bit_count = 0

        def initialize(@src : Bytes)
          @out = IO::Memory.new(@src.size // 2 + 64)
          @table = Slice(Int32).new(1 << HASH_BITS, -1)
        end

        def run : Bytes
          write(0b1011, 4) # 22 bits of window
          pos = 0
          while pos < @src.size
            size = Math.min(BLOCK_SIZE, @src.size - pos)
            write_block(pos, size)
            pos += size
          end
          write(0b11, 2) # last and empty
          write(0, 7)
          @out.to_slice
        end

        private def write(value : Int, count : Int32) : Nil
          @bits |= value.to_u64 << @bit_count
          @bit_count += count
          while @bit_count >= 8
            @out.write_byte(@bits.to_u8!)
            @bits >>= 8
            @bit_count -= 8
          end
        end

        private def write_block(start : Int32, size : Int32) : Nil
          commands = find_matches(start, size)
          literal_counts = Slice(UInt32).new(256)
          command_counts = Slice(UInt32).new(704)
          distance_counts = Slice(UInt32).new(64)
          commands.each do |command|
            command.insert.times { |i| literal_counts[@src.unsafe_fetch(command.start + i)] += 1 }
            command_counts[command_code(command)[0]] += 1
            distance_counts[distance_code(command.distance)[0]] += 1 if command.distance > 0
          end

          write(0, 1) # not the last block
          nibbles = size > 1 << 16 ? 5 : 4
          write(nibbles - 4, 2)
          write(size - 1, nibbles * 4)
          write(0, 1)
          write(0, 3)     # one block type each
          write(0, 6)     # no postfix bits or direct distances
          write(0, 2 + 2) # context mode, then one tree each
          literal_codes = write_code(literal_counts, 8)
          command_codes = write_code(command_counts, 10)
          distance_codes = write_code(distance_counts, 6)

          commands.each do |command|
            symbol, insert_code, copy_code = command_code(command)
            write_symbol(command_codes[symbol])
            write(command.insert - INSERT_BASE[insert_code], INSERT_EXTRA[insert_code])
            write(Math.max(command.copy, 2) - COPY_BASE[copy_code], COPY_EXTRA[copy_code])
            command.insert.times { |i| write_symbol(literal_codes[@src.unsafe_fetch(command.start + i)]) }
            next if command.distance == 0
            symbol, extra_bits, extra = distance_code(command.distance)
            write_symbol(distance_codes[symbol])
            write(extra, extra_bits)
          end
        end

        private def find_matches(start : Int32, size : Int32) : Array(Command)
          commands = [] of Command
          input = @src.to_unsafe
          finish = start + size
          anchor = pos = start
          misses = 0
          while pos + 8 <= finish
            word = load(input + pos)
            slot = (word &* 2_654_435_761_u32) >> (32 - HASH_BITS)
            candidate = @table.unsafe_fetch(slot)
            @table.unsafe_put(slot, pos)
            if candidate < 0 || pos - candidate > WINDOW || load(input + candidate) != word
              misses += 1
              pos += 1 + (misses >> 6)
              next
            end
            misses = 0
            length = MIN_MATCH
            while pos + length < finish && input[pos + length] == input[candidate + length]
              length += 1
            end
            commands << Command.new(anchor, pos - anchor, length, pos - candidate)
            pos += length
            anchor = pos
          end
          commands << Command.new(anchor, finish - anchor, 0, 0) if anchor < finish
          commands
        end

        @[AlwaysInline]
        private def load(ptr : UInt8*) : UInt32
          value = uninitialized UInt32
          Intrinsics.memcpy(pointerof(value).as(Void*), ptr.as(Void*), 4_u64, false)
          value
        end

        private def command_code(command : Command) : {Int32, Int32, Int32}
          insert_code = length_code(INSERT_BASE, command.insert)
          copy_code = length_code(COPY_BASE, Math.max(command.copy, 2))
          row, column = insert_code >> 3, copy_code >> 3
          cell = case {row, column}
                 when {0, 0} then 2
                 when {0, 1} then 3
                 when {0, 2} then 6
                 when {1, 0} then 4
                 when {1, 1} then 5
                 when {1, 2} then 8
                 when {2, 0} then 7
                 when {2, 1} then 9
                 else             10
                 end
          {(cell << 6) | ((insert_code & 7) << 3) | (copy_code & 7), insert_code, copy_code}
        end

        private def length_code(bases : StaticArray(Int32, 24), length : Int32) : Int32
          code = 23
          while bases[code] > length
            code -= 1
          end
          code
        end

        private def distance_code(distance : Int32) : {Int32, Int32, Int32}
          value = distance + 3
          bits = 31 - value.leading_zeros_count.to_i32 - 1
          half = (value >> bits) & 1
          {16 + (bits - 1) * 2 + half, bits, value - ((2 + half) << bits)}
        end

        private def write_symbol(code : {UInt16, UInt8}) : Nil
          write(code[0], code[1].to_i32)
        end

        # Writes the prefix code for symbols that occur `counts` times, and returns
        # the bits and length of each symbol.
        private def write_code(counts : Slice(UInt32), alphabet_bits : Int32) : Slice({UInt16, UInt8})
          used = counts.count(&.> 0)
          if used < 2
            write(1, 2) # simple code
            write(0, 2) # of one symbol
            write(counts.index(&.> 0) || 0, alphabet_bits)
            return Slice.new(counts.size, {0_u16, 0_u8})
          end

          lengths = code_lengths(counts, 15)
          symbols = [] of {Int32, Int32} # code length symbol and its extra bits
          last = lengths.rindex!(&.> 0)
          pos = 0
          while pos <= last
            zeros = 0
            while zeros < 10 && lengths[pos + zeros] == 0
              zeros += 1
            end
            if zeros >= 3 && symbols.last?.try(&.[0]) != 17
              symbols << {17, zeros - 3}
              pos += zeros
            else
              symbols << {lengths[pos].to_i32, 0}
              pos += 1
            end
          end

          length_counts = Slice(UInt32).new(18)
          symbols.each { |symbol, _| length_counts[symbol] += 1 }
          # Codes need two symbols, even if only one is of any use.
          length_counts[length_counts[0] == 0 ? 0 : 1] += 1 if length_counts.count(&.> 0) == 1
          length_lengths = code_lengths(length_counts, 5)
          length_codes = canonical_codes(length_lengths)
          write(0, 2) # no skipped lengths
          stored = LENGTH_ORDER.to_slice.rindex! { |symbol| length_lengths[symbol] > 0 }
          (0..stored).each do |i|
            case length_lengths[LENGTH_ORDER[i]]
            when 0 then write(0b00, 2)
            when 1 then write(0b0111, 4)
            when 2 then write(0b011, 3)
            when 3 then write(0b10, 2)
            when 4 then write(0b01, 2)
            else        write(0b1111, 4)
            end
          end
          symbols.each do |symbol, extra|
            write_symbol(length_codes[symbol])
            write(extra, 3) if symbol == 17
          end
          canonical_codes(lengths)
        end

        # Returns Huffman code lengths of at most `limit` for symbols with `counts`.
        private def code_lengths(counts : Slice(UInt32), limit : Int32) : Bytes
          floor = 1_u32
          loop do
            lengths = huffman_lengths(counts, floor)
            return lengths if lengths.max <= limit
            floor *= 2 # flattens the tree
          end
        end

        private def huffman_lengths(counts : Slice(UInt32), floor : UInt32) : Bytes
          leaves = [] of {UInt32, Int32}
          counts.each_with_index { |count, symbol| leaves << {Math.max(count, floor), symbol} if count > 0 }
          leaves.sort!
          # Merge the two lightest nodes from the sorted leaves and the merged nodes.
          weights = leaves.map(&.[0].to_u64)
          parents = Array(Int32).new(leaves.size * 2 - 1, 0)
          leaf = 0
          merged = leaves.size
          while weights.size < leaves.size * 2 - 1
            total = 0_u64
            2.times do
              if leaf < leaves.size && (merged >= weights.size || weights[leaf] <= weights[merged])
                node = leaf
                leaf += 1
              else
                node = merged
                merged += 1
              end
              total += weights[node]
              parents[node] = weights.size
            end
            weights << total
          end
          depths = Array(Int32).new(parents.size, 0)
          (parents.size - 2).downto(0) { |node| depths[node] = depths[parents[node]] + 1 }
          lengths = Bytes.new(counts.size)
          leaves.each_with_index { |(_, symbol), i| lengths[symbol] = Math.min(depths[i], 255).to_u8 }
          lengths
        end

        private def canonical_codes(lengths : Bytes) : Slice({UInt16, UInt8})
          code = 0
          codes = Slice.new(lengths.size, {0_u16, 0_u8})
          (1..15).each do |length|
            code <<= 1
            lengths.each_with_index do |other, symbol|
              next unless other == length
              reversed = 0
              length.times { |i| reversed |= 1 << (length - 1 - i) if code.bit(i) == 1 }
              codes[symbol] = {reversed.to_u16, length.to_u8}
              code += 1
            end
          end
          codes
        end
      end

      # The number of static dictionary words per length, as a power of two.
      private WORD_BITS = StaticArray[0, 0, 0, 0, 10, 10, 11, 11, 10, 10, 10, 10, 10, 9, 9, 8, 7, 7, 8, 7, 7, 6, 6, 5, 5]

      # The static dictionary of RFC 7932, which is stored deflated.
      private DICTIONARY = begin
        packed = Base64.decode({{ read_file("#{__DIR__}/brotli_dictionary.b64") }})
        words = Bytes.new(122_784)
        Compress::Deflate::Reader.open(IO::Memory.new(packed), &.read_fully(words))
        words
      end

      # Context of a literal in UTF-8 mode by the byte before it.
      private UTF8_LAST = begin
        table = StaticArray(UInt8, 256).new { |i| i < 0x80 ? 0_u8 : (i < 0xc0 ? i & 1 : 2 + (i & 1)).to_u8 }
        table[9] = table[10] = table[13] = 4_u8
        ascii = StaticArray[
          8, 12, 16, 12, 12, 20, 12, 16, 24, 28, 12, 12, 32, 12, 36, 12,
          44, 44, 44, 44, 44, 44, 44, 44, 44, 44, 32, 32, 24, 40, 28, 12,
          12, 48, 52, 52, 52, 48, 52, 52, 52, 48, 52, 52, 52, 52, 52, 48,
          52, 52, 52, 52, 52, 48, 52, 52, 52, 52, 52, 24, 12, 28, 12, 12,
          12, 56, 60, 60, 60, 56, 60, 60, 60, 56, 60, 60, 60, 60, 60, 56,
          60, 60, 60, 60, 60, 56, 60, 60, 60, 60, 60, 24, 12, 28, 12, 0,
        ]
        ascii.each_with_index { |context, i| table[32 + i] = context.to_u8 }
        table
      end

      # Prefix, elementary transform and suffix. Transforms are 0 to keep the word,
      # 1 and 2 to ferment its first or all characters, 3..11 to omit 1..9 leading
      # and 12..20 to omit 1..9 trailing bytes.
      private TRANSFORMS = [
        {"", 0, ""}, {"", 0, " "}, {" ", 0, " "}, {"", 3, ""}, {"", 1, " "}, {"", 0, " the "}, {" ", 0, ""},
        {"s ", 0, " "}, {"", 0, " of "}, {"", 1, ""}, {"", 0, " and "}, {"", 4, ""}, {"", 12, ""}, {", ", 0, " "},
        {"", 0, ", "}, {" ", 1, " "}, {"", 0, " in "}, {"", 0, " to "}, {"e ", 0, " "}, {"", 0, "\""}, {"", 0, "."},
        {"", 0, "\">"}, {"", 0, "\n"}, {"", 14, ""}, {"", 0, "]"}, {"", 0, " for "}, {"", 5, ""}, {"", 13, ""},
        {"", 0, " a "}, {"", 0, " that "}, {" ", 1, ""}, {"", 0, ". "}, {".", 0, ""}, {" ", 0, ", "}, {"", 6, ""},
        {"", 0, " with "}, {"", 0, "'"}, {"", 0, " from "}, {"", 0, " by "}, {"", 7, ""}, {"", 8, ""},
        {" the ", 0, ""}, {"", 15, ""}, {"", 0, ". The "}, {"", 2, ""}, {"", 0, " on "}, {"", 0, " as "},
        {"", 0, " is "}, {"", 18, ""}, {"", 12, "ing "}, {"", 0, "\n\t"}, {"", 0, ":"}, {" ", 0, ". "},
        {"", 0, "ed "}, {"", 11, ""}, {"", 9, ""}, {"", 17, ""}, {"", 0, "("}, {"", 1, ", "}, {"", 19, ""},
        {"", 0, " at "}, {"", 0, "ly "}, {" the ", 0, " of "}, {"", 16, ""}, {"", 20, ""}, {" ", 1, ", "},
        {"", 1, "\""}, {".", 0, "("}, {"", 2, " "}, {"", 1, "\">"}, {"", 0, "=\""}, {" ", 0, "."}, {".com/", 0, ""},
        {" the ", 0, " of the "}, {"", 1, "'"}, {"", 0, ". This "}, {"", 0, ","}, {".", 0, " "}, {"", 1, "("},
        {"", 1, "."}, {"", 0, " not "}, {" ", 0, "=\""}, {"", 0, "er "}, {" ", 2, " "}, {"", 0, "al "}, {" ", 2, ""},
        {"", 0, "='"}, {"", 2, "\""}, {"", 1, ". "}, {" ", 0, "("}, {"", 0, "ful "}, {" ", 1, ". "}, {"", 0, "ive "},
        {"", 0, "less "}, {"", 2, "'"}, {"", 0, "est "}, {" ", 1, "."}, {"", 2, "\">"}, {" ", 0, "='"}, {"", 1, ","},
        {"", 0, "ize "}, {"", 2, "."}, {"\u00A0", 0, ""}, {" ", 0, ","}, {"", 1, "=\""}, {"", 2, "=\""},
        {"", 0, "ous "}, {"", 2, ", "}, {"", 1, "='"}, {" ", 1, ","}, {" ", 2, "=\""}, {" ", 2, ", "}, {"", 2, ","},
        {"", 2, "("}, {"", 2, ". "}, {" ", 2, "."}, {"", 2, "='"}, {" ", 2, ". "}, {" ", 1, "=\""}, {" ", 2, "='"},
        {" ", 1, "='"},
      ]
    end
  end
end
