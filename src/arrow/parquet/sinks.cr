require "arrow-array"
require "./encodings"
require "./page_reader"

module Arrow
  module Parquet
    # Collects the values of a column, page by page, in the memory that the
    # finished array will have.
    #
    # Values are first appended without nulls. `#expand` then moves them apart to
    # make room for nulls, from any row on that has not been expanded yet.
    #
    # :nodoc:
    abstract class Sink
      # Values to decode at once, which lets indices stay in the nearest cache.
      BATCH = 1024

      # Number of values so far, including the nulls added by `#expand`.
      getter length = 0

      # Returns the sink for values of `physical` type that become a `dt` array.
      # `capacity` is the expected number of values.
      def self.for(dt : Arrow::DataType, physical : PhysicalType, type_length : Int32?, pool : Arrow::MemoryPool, capacity : Int32) : Sink
        fixed = physical.fixed_len_byte_array?
        raise Error.new("Parquet FIXED_LEN_BYTE_ARRAY column has no valid type_length") if fixed && (type_length.nil? || type_length < 0)
        case dt.kind
        when .null?                        then NullSink.new(dt, physical, type_length, pool)
        when .boolean?                     then BooleanSink.new(dt, physical, type_length, pool, capacity)
        when .int8?                        then NarrowSink(Int8).new(dt, physical, type_length, pool, capacity)
        when .int16?                       then NarrowSink(Int16).new(dt, physical, type_length, pool, capacity)
        when .uint8?                       then NarrowSink(UInt8).new(dt, physical, type_length, pool, capacity)
        when .uint16?                      then NarrowSink(UInt16).new(dt, physical, type_length, pool, capacity)
        when .int32?, .date32?, .time32?   then CopySink(Int32).new(dt, physical, type_length, pool, capacity)
        when .uint32?                      then CopySink(UInt32).new(dt, physical, type_length, pool, capacity)
        when .int64?, .duration?, .time64? then CopySink(Int64).new(dt, physical, type_length, pool, capacity)
        when .uint64?                      then CopySink(UInt64).new(dt, physical, type_length, pool, capacity)
        when .float64?                     then CopySink(Float64).new(dt, physical, type_length, pool, capacity)
        when .utf8_view?, .binary_view?    then ViewSink.new(dt, physical, type_length, pool, capacity)
        when .date64?                      then DateMillisSink.new(dt, physical, type_length, pool, capacity)
        when .decimal128?                  then DecimalSink.new(dt, physical, type_length, pool, capacity)
        when .decimal32?                   then SmallDecimalSink(Int32).new(dt, physical, type_length, pool, capacity)
        when .decimal64?                   then SmallDecimalSink(Int64).new(dt, physical, type_length, pool, capacity)
        when .decimal256?                  then WideDecimalSink.new(dt, physical, type_length, pool, capacity)
        when .fixed_size_binary?
          width = dt.fixed_byte_width
          raise UnsupportedError.new("Parquet values of #{type_length} bytes cannot be read as #{dt}") if type_length != width || width == 0
          FixedBinarySink.new(dt, physical, type_length, pool, capacity)
        when .float16?
          raise UnsupportedError.new("Parquet half floats have 2 bytes, not #{type_length}") if type_length != 2
          CopySink(Arrow::Float16).new(dt, physical, type_length, pool, capacity)
        when .interval?
          raise UnsupportedError.new("Parquet intervals have 12 bytes, not #{type_length}") if type_length != 12
          IntervalSink.new(dt, physical, type_length, pool, capacity)
        when .float32?
          return CopySink(Float32).new(dt, physical, type_length, pool, capacity) unless fixed
          raise UnsupportedError.new("Parquet half floats have 2 bytes, not #{type_length}") if type_length != 2
          HalfFloatSink.new(dt, physical, type_length, pool, capacity)
        when .timestamp?
          return Int96Sink.new(dt, physical, type_length, pool, capacity) if physical.int96?
          return CopySink(Int64).new(dt, physical, type_length, pool, capacity) unless fixed
          raise UnsupportedError.new("Parquet timestamps have 12 bytes, not #{type_length}") if type_length != 12
          WideTimestampSink.new(dt, physical, type_length, pool, capacity)
        else
          raise UnsupportedError.new("Parquet columns cannot be read as #{dt}")
        end
      end

      def initialize(@dt : Arrow::DataType, @physical : PhysicalType, @type_length : Int32?, @pool : Arrow::MemoryPool)
      end

      # Appends `count` values that are stored in `data`, which `pages` read.
      def append(data : Bytes, encoding : Encoding, count : Int32, pages : PageReader) : Nil
        return if count == 0
        case encoding
        when .plain? then append_plain(data, count, pages)
        when .plain_dictionary?, .rle_dictionary?
          raise IO::EOFError.new if data.empty?
          append_indices(HybridReader.new(data + 1, data[0].to_i32), count)
        else
          buffer, size = Encodings.decode(data, encoding, @physical, @type_length, count, @pool)
          begin
            append_plain(buffer.to_slice[0, size], count, nil)
          ensure
            buffer.release
          end
        end
      end

      # Returns where `count` PLAIN values may be written directly, followed by
      # `#commit`, or `nil` if they need a conversion.
      def direct(count : Int32) : Bytes?
        nil
      end

      # :ditto:
      def commit(count : Int32) : Nil
        @length += count
      end

      # Reads a dictionary page of `count` PLAIN values.
      abstract def load_dictionary(data : Bytes, count : Int32, pages : PageReader) : Nil
      # Appends PLAIN values, which are in a buffer of `pages` if that is given.
      abstract def append_plain(data : Bytes, count : Int32, pages : PageReader?) : Nil
      # Appends the dictionary values that `runs` refers to.
      abstract def append_indices(runs : HybridReader, count : Int32) : Nil
      # Spreads the values from `start` on over the set bits of `validity`.
      abstract def expand(validity : Arrow::ValidityBitmap, start : Int32) : Nil
      # Returns the array, which takes over `validity`.
      abstract def finish(validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
      # Frees all memory. Must not be called after `#finish`.
      abstract def release : Nil

      # Returns the highest of the `count` (at least 1) indices.
      @[AlwaysInline]
      protected def highest_of(indices : UInt32*, count : Int32) : UInt32
        highest = 0_u32
        i = 0
        while i < count
          value = indices[i]
          highest = value if value > highest
          i &+= 1
        end
        highest
      end

      @[AlwaysInline]
      protected def check_index(index : UInt32, size : Int32) : Nil
        raise Error.new("Parquet dictionary index #{index} out of bounds (#{size})") if index >= size
      end
    end

    # Keeps values that have a fixed width in memory.
    #
    # This is a module as Crystal 1.22 does not find the methods of a generic class
    # when called through `Sink` on a subclass that is not generic.
    #
    # :nodoc:
    module FixedValues(T)
      @dictionary : Arrow::AlignedBuffer? = nil
      @dictionary_size = -1

      def initialize(dt : Arrow::DataType, physical : PhysicalType, type_length : Int32?, pool : Arrow::MemoryPool, capacity : Int32)
        super(dt, physical, type_length, pool)
        @values = Arrow::BufferBuilder.new(capacity.to_i64 * sizeof(T), pool)
      end

      # Converts `count` PLAIN values.
      abstract def convert(data : Bytes, dst : T*, count : Int32) : Nil
      # Wraps the finished values in an array.
      abstract def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray

      # Makes room for `count` more values and returns where they go.
      protected def reserve(count : Int32) : T*
        @values.ensure_capacity(count.to_i64 * sizeof(T))
        @values.data_ptr.as(T*) + @length
      end

      def commit(count : Int32) : Nil
        @length += count
        @values.advance(count.to_i64 * sizeof(T))
      end

      def append_plain(data : Bytes, count : Int32, pages) : Nil
        raise IO::EOFError.new if count > data.size
        convert(data, reserve(count), count)
        commit(count)
      end

      def load_dictionary(data : Bytes, count : Int32, pages) : Nil
        @dictionary.try(&.release)
        @dictionary = nil
        # Each value takes at least one byte.
        raise IO::EOFError.new if count > data.size
        buffer = @dictionary = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(T), pool: @pool, zero: false)
        convert(data, buffer.as_ptr(T), count)
        @dictionary_size = count
      end

      def append_indices(runs : HybridReader, count : Int32) : Nil
        dictionary = @dictionary || raise Error.new("Parquet dictionary-encoded page missing DictionaryPage")
        src = dictionary.as_ptr(T)
        dst = reserve(count)
        left = count
        chunk = uninitialized UInt32[Sink::BATCH]
        while left > 0
          if run = runs.repeated?(left)
            taken, index = run
            check_index(index, @dictionary_size)
            # `Slice#fill` would turn -0.0 into 0.0.
            value = src[index]
            i = 0
            while i < taken
              dst[i] = value
              i &+= 1
            end
          else
            taken = runs.packed(chunk.to_unsafe, Math.min(left, Sink::BATCH))
            check_index(highest_of(chunk.to_unsafe, taken), @dictionary_size)
            i = 0
            while i < taken
              dst[i] = src[chunk.to_unsafe[i]]
              i &+= 1
            end
          end
          dst += taken
          left -= taken
        end
        commit(count)
      end

      def expand(validity : Arrow::ValidityBitmap, start : Int32) : Nil
        dense = @length - start
        missing = validity.length - dense
        return if missing == 0
        @values.ensure_capacity(missing.to_i64 * sizeof(T))
        validity.scatter_dense_in_place(@values.data_ptr.as(T*) + start, validity.length, dense, zero)
        commit(missing)
      end

      protected def zero : T
        T.zero
      end

      def finish(validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        @dictionary.try(&.release)
        @dictionary = nil
        values = @values.finish
        begin
          wrap(values, @length, validity)
        rescue ex
          values.release
          raise ex
        end
      end

      def release : Nil
        @dictionary.try(&.release)
        @dictionary = nil
        @values.release
      end
    end

    # Numbers that memory and file store in the same way.
    private class CopySink(T) < Sink
      include FixedValues(T)

      def direct(count : Int32) : Bytes?
        Bytes.new(reserve(count).as(UInt8*), count.to_i64 * sizeof(T))
      end

      def convert(data : Bytes, dst : T*, count : Int32) : Nil
        size = count.to_i64 * sizeof(T)
        raise IO::EOFError.new if size > data.size
        dst.as(UInt8*).copy_from(data.to_unsafe, size)
      end

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::PrimitiveArray(T).new(values, length, validity, @dt)
      end
    end

    # Small integers, which Parquet stores in 32 bits.
    private class NarrowSink(T) < Sink
      include FixedValues(T)

      def convert(data : Bytes, dst : T*, count : Int32) : Nil
        raise IO::EOFError.new if count.to_i64 * 4 > data.size
        src = data.to_unsafe
        i = 0
        while i < count
          value = uninitialized Int32
          Intrinsics.memcpy(pointerof(value).as(Void*), (src + i.to_i64! &* 4).as(Void*), 4_u64, false)
          dst[i] = T.new!(value)
          i &+= 1
        end
      end

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::PrimitiveArray(T).new(values, length, validity, @dt)
      end
    end

    private class DecimalSink < Sink
      include FixedValues(Int128)

      def convert(data : Bytes, dst : Int128*, count : Int32) : Nil
        DecimalCodec.decode_values(data, dst, count, @physical, @type_length)
      end

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::Decimal128Array.new(values, length, validity, @dt)
      end
    end

    # Decimals that take 32 or 64 bits in memory.
    private class SmallDecimalSink(T) < Sink
      include FixedValues(T)

      def convert(data : Bytes, dst : T*, count : Int32) : Nil
        same = T == Int32 ? @physical.int32? : @physical.int64?
        if same
          size = count.to_i64 * sizeof(T)
          raise IO::EOFError.new if size > data.size
          dst.as(UInt8*).copy_from(data.to_unsafe, size)
          return
        end
        # Each value takes at least one byte.
        raise IO::EOFError.new if count > data.size
        wide = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(Int128), pool: @pool, zero: false)
        begin
          values = wide.as_ptr(Int128)
          DecimalCodec.decode_values(data, values, count, @physical, @type_length)
          count.times do |i|
            value = values[i]
            raise Error.new("Parquet DECIMAL value #{value} does not fit #{@dt}") unless T::MIN <= value <= T::MAX
            dst[i] = T.new!(value)
          end
        ensure
          wide.release
        end
      end

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::PrimitiveArray(T).new(values, length, validity, @dt)
      end
    end

    # Decimals of more than 38 digits.
    private class WideDecimalSink < Sink
      include FixedValues(Arrow::Int256)

      def convert(data : Bytes, dst : Arrow::Int256*, count : Int32) : Nil
        DecimalCodec.decode_wide(data, dst, count, @physical, @type_length)
      end

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::Int256Array.new(values, length, validity, @dt)
      end
    end

    # Values of a fixed number of bytes that are converted one at a time.
    #
    # :nodoc:
    module ConvertedValues(T)
      abstract def convert_value(src : UInt8*) : T

      def convert(data : Bytes, dst : T*, count : Int32) : Nil
        width = Encodings.value_width(@physical, @type_length).not_nil!
        raise IO::EOFError.new if count.to_i64 * width > data.size
        src = data.to_unsafe
        count.times { |i| dst[i] = convert_value(src + i.to_i64 * width) }
      end

      protected def load(src : UInt8*, type : V.class) : V forall V
        value = uninitialized V
        Intrinsics.memcpy(pointerof(value).as(Void*), src.as(Void*), sizeof(V).to_u64, false)
        value
      end
    end

    # Days that become milliseconds.
    private class DateMillisSink < Sink
      include FixedValues(Int64)
      include ConvertedValues(Int64)

      def convert_value(src : UInt8*) : Int64
        load(src, Int32).to_i64 * MILLIS_PER_DAY
      end

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::PrimitiveArray(Int64).new(values, length, validity, @dt)
      end
    end

    # :nodoc:
    MILLIS_PER_DAY = 86_400_000_i64

    private abstract class TimestampSink < Sink
      include FixedValues(Int64)
      include ConvertedValues(Int64)

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::PrimitiveArray(Int64).new(values, length, validity, @dt)
      end

      protected def out_of_range : NoReturn
        raise Error.new("Parquet timestamp does not fit 64 bits of #{@dt}#{hint}")
      end

      private def hint : String?
      end
    end

    # Timestamps of old writers: the nanosecond of the day and the Julian day.
    private class Int96Sink < TimestampSink
      # The Julian day number of 1970-01-01.
      EPOCH = 2_440_588_i64

      @per_day : Int64
      @nanos_per_unit : Int64

      def initialize(dt : Arrow::DataType, physical : PhysicalType, type_length : Int32?, pool : Arrow::MemoryPool, capacity : Int32)
        super
        @nanos_per_unit = case dt.time_unit
                          when Arrow::TimeUnit::Second      then 1_000_000_000_i64
                          when Arrow::TimeUnit::Millisecond then 1_000_000_i64
                          when Arrow::TimeUnit::Microsecond then 1_000_i64
                          else                                   1_i64
                          end
        @per_day = 86_400_000_000_000_i64 // @nanos_per_unit
      end

      private def hint : String?
        "; a larger FileMetaData#int96_unit may help"
      end

      def convert_value(src : UInt8*) : Int64
        nanos = load(src, Int64)
        julian = load(src + 8, Int32)
        day = julian.to_i64 - EPOCH
        begin
          return day * @per_day + nanos // @nanos_per_unit if julian >= 0
          # Spark counts microseconds from Julian day 0 first, which overflows for the
          # latest timestamps it has. Overflowing once more restores them.
          micros = day &* 86_400_000_000_i64 &+ nanos // 1_000
          @nanos_per_unit < 1_000 ? micros * 1_000 : micros // (@nanos_per_unit // 1_000)
        rescue OverflowError
          out_of_range
        end
      end
    end

    # Timestamps with 96 bits, of which only 64 can be kept.
    private class WideTimestampSink < TimestampSink
      def convert_value(src : UInt8*) : Int64
        low = load(src, Int64)
        out_of_range if load(src + 8, Int32) != (low < 0 ? -1 : 0)
        low
      end
    end

    private class HalfFloatSink < Sink
      include FixedValues(Float32)
      include ConvertedValues(Float32)

      def convert_value(src : UInt8*) : Float32
        Arrow::Float16.from_bits(load(src, UInt16)).to_f32
      end

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::PrimitiveArray(Float32).new(values, length, validity, @dt)
      end
    end

    # Months, days and milliseconds.
    private class IntervalSink < Sink
      include FixedValues(Arrow::IntervalMonthDayNano)
      include ConvertedValues(Arrow::IntervalMonthDayNano)

      def convert_value(src : UInt8*) : Arrow::IntervalMonthDayNano
        months, days, millis = load(src, UInt32), load(src + 4, UInt32), load(src + 8, UInt32)
        raise Error.new("Parquet interval is out of range") if months > Int32::MAX || days > Int32::MAX
        Arrow::IntervalMonthDayNano.new(months.to_i32, days.to_i32, millis.to_i64 * 1_000_000)
      end

      def wrap(values : Arrow::AlignedBuffer, length : Int32, validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::IntervalArray.new(values, length, validity, @dt)
      end
    end

    # Binary values that all have the same size and stay next to each other.
    private class FixedBinarySink < Sink
      @width : Int32
      @dictionary : Arrow::AlignedBuffer? = nil
      @dictionary_size = 0

      def initialize(dt : Arrow::DataType, physical : PhysicalType, type_length : Int32?, pool : Arrow::MemoryPool, capacity : Int32)
        super(dt, physical, type_length, pool)
        @width = dt.fixed_byte_width
        # Only trust the size of the file for so much at once.
        @values = Arrow::BufferBuilder.new(Math.min(capacity.to_i64 * @width, 1_i64 << 24), pool)
      end

      private def reserve(count : Int32) : UInt8*
        @values.ensure_capacity(count.to_i64 * @width)
        @values.data_ptr + @length.to_i64 * @width
      end

      def direct(count : Int32) : Bytes?
        size = count.to_i64 * @width
        size > Int32::MAX ? nil : Bytes.new(reserve(count), size)
      end

      def commit(count : Int32) : Nil
        @length += count
        @values.advance(count.to_i64 * @width)
      end

      def append_plain(data : Bytes, count : Int32, pages : PageReader?) : Nil
        size = count.to_i64 * @width
        raise IO::EOFError.new if size > data.size
        reserve(count).copy_from(data.to_unsafe, size)
        commit(count)
      end

      def load_dictionary(data : Bytes, count : Int32, pages : PageReader) : Nil
        @dictionary.try(&.release)
        @dictionary = nil
        size = count.to_i64 * @width
        raise IO::EOFError.new if size > data.size
        buffer = @dictionary = Arrow::AlignedBuffer.allocate(size, pool: @pool, zero: false)
        buffer.data_ptr.copy_from(data.to_unsafe, size)
        @dictionary_size = count
      end

      def append_indices(runs : HybridReader, count : Int32) : Nil
        dictionary = @dictionary || raise Error.new("Parquet dictionary-encoded page missing DictionaryPage")
        src = dictionary.data_ptr
        dst = reserve(count)
        left = count
        chunk = uninitialized UInt32[Sink::BATCH]
        while left > 0
          taken = Math.min(left, Sink::BATCH)
          runs.read(chunk.to_unsafe, taken)
          check_index(highest_of(chunk.to_unsafe, taken), @dictionary_size)
          i = 0
          while i < taken
            dst.copy_from(src + chunk.to_unsafe[i].to_i64! &* @width, @width)
            dst += @width
            i &+= 1
          end
          left -= taken
        end
        commit(count)
      end

      def expand(validity : Arrow::ValidityBitmap, start : Int32) : Nil
        dense = @length - start
        missing = validity.length - dense
        return if missing == 0
        base = reserve(missing) - dense.to_i64 * @width
        from = dense
        # Backwards, as each value moves to the same or a later row.
        (validity.length - 1).downto(0) do |row|
          if validity.null?(row)
            (base + row.to_i64 * @width).clear(@width)
          else
            from -= 1
            break if from == row
            (base + row.to_i64 * @width).move_from(base + from.to_i64 * @width, @width)
          end
        end
        commit(missing)
      end

      def finish(validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        @dictionary.try(&.release)
        @dictionary = nil
        values = @values.finish
        begin
          Arrow::FixedSizeBinaryArray.new(values, @length, validity, @dt)
        rescue ex
          values.release
          raise ex
        end
      end

      def release : Nil
        @dictionary.try(&.release)
        @dictionary = nil
        @values.release
      end
    end

    # Columns without any type, which only have nulls.
    #
    # :nodoc:
    class NullSink < Sink
      def append(data : Bytes, encoding : Encoding, count : Int32, pages : PageReader) : Nil
        @length += count
      end

      def append_plain(data : Bytes, count : Int32, pages : PageReader?) : Nil
        @length += count
      end

      def append_indices(runs : HybridReader, count : Int32) : Nil
        @length += count
      end

      def load_dictionary(data : Bytes, count : Int32, pages : PageReader) : Nil
      end

      def expand(validity : Arrow::ValidityBitmap, start : Int32) : Nil
        @length = start + validity.length
      end

      def finish(validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        validity.try(&.release)
        Arrow::NullColumnArray.new(@length)
      end

      def release : Nil
      end
    end

    private class BooleanSink < Sink
      @bits : Arrow::AlignedBuffer
      # Bits that are allocated, all of which are 0 from `@length` on.
      @capacity : Int64

      def initialize(dt : Arrow::DataType, physical : PhysicalType, type_length : Int32?, pool : Arrow::MemoryPool, capacity : Int32)
        super(dt, physical, type_length, pool)
        @bits = Arrow::AlignedBuffer.allocate((capacity.to_i64 + 63) // 64 * 8, pool: pool, zero: true)
        @capacity = @bits.byte_length * 8
      end

      private def reserve(count : Int32) : Nil
        needed = @length.to_i64 + count
        return if needed <= @capacity
        grown = Arrow::AlignedBuffer.allocate((Math.max(needed, @capacity * 2) + 63) // 64 * 8, pool: @pool, zero: true)
        grown.data_ptr.copy_from(@bits.data_ptr, (@length + 7) // 8)
        @bits.release
        @bits = grown
        @capacity = grown.byte_length * 8
      end

      def append_plain(data : Bytes, count : Int32, pages : PageReader?) : Nil
        raise IO::EOFError.new if (count.to_i64 + 7) // 8 > data.size
        reserve(count)
        done = 0
        while done < count
          take = Math.min(count - done, 64)
          or_bits(@length + done, Arrow::ValidityBitmap.read_word_at(data.to_unsafe, data.size.to_i64, done.to_i64) & low_mask(take), take)
          done += take
        end
        @length += count
      end

      # Sets the bits of `word` from bit `at` on.
      private def or_bits(at : Int32, word : UInt64, count : Int32) : Nil
        words = @bits.as_ptr(UInt64)
        index, shift = at >> 6, at & 63
        words[index] |= word << shift
        words[index + 1] |= word >> (64 - shift) if shift + count > 64
      end

      private def low_mask(count : Int32) : UInt64
        count == 64 ? UInt64::MAX : (1_u64 << count) - 1
      end

      def append_indices(runs : HybridReader, count : Int32) : Nil
        raise UnsupportedError.new("Parquet does not allow dictionaries for BOOLEAN columns")
      end

      def load_dictionary(data : Bytes, count : Int32, pages : PageReader) : Nil
        raise UnsupportedError.new("Parquet does not allow dictionaries for BOOLEAN columns")
      end

      def expand(validity : Arrow::ValidityBitmap, start : Int32) : Nil
        dense = @length - start
        size = validity.length
        return if dense == size
        # Work backwards, as each value moves to the same or a later row.
        reserve(size - dense)
        source = start + dense
        at = size
        while at > 0
          take = at & 63 == 0 ? 64 : at & 63
          at -= take
          valid = Arrow::ValidityBitmap.read_word_at(validity.buffer.data_ptr, validity.buffer.byte_length, validity.bit_offset.to_i64 + at) & low_mask(take)
          source -= valid.popcount.to_i32
          word = Arrow::ValidityBitmap.read_word_at(@bits.data_ptr, @bits.byte_length, source.to_i64)
          spread = 0_u64
          while valid != 0
            lowest = valid & (0_u64 &- valid)
            spread |= lowest & (0_u64 &- (word & 1))
            word >>= 1
            valid ^= lowest
          end
          replace_bits(start + at, spread, take)
        end
        @length = start + size
      end

      private def replace_bits(at : Int32, word : UInt64, count : Int32) : Nil
        words = @bits.as_ptr(UInt64)
        index, shift = at >> 6, at & 63
        mask = low_mask(count)
        words[index] = (words[index] & ~(mask << shift)) | (word << shift)
        words[index + 1] = (words[index + 1] & ~(mask >> (64 - shift))) | (word >> (64 - shift)) if shift + count > 64
      end

      def finish(validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(@bits, 0, @length), validity, @length)
      end

      def release : Nil
        @bits.release
      end
    end

    # Strings and binaries. Long ones stay in the page they were read from.
    private class ViewSink < Sink
      # The bytes of a view that an inline value of each size uses.
      private INLINE_MASKS = StaticArray({UInt64, UInt64}, 13).new do |size|
        low = size >= 4 ? UInt64::MAX : (1_u64 << (32 + size * 8)) - 1
        high = size <= 4 ? 0_u64 : (size == 12 ? UInt64::MAX : (1_u64 << ((size - 4) * 8)) - 1)
        {low, high}
      end

      # Bytes per value, for those of the same size.
      @width : Int32?
      @dictionary : Arrow::AlignedBuffer? = nil
      @dictionary_size = 0

      def initialize(dt : Arrow::DataType, physical : PhysicalType, type_length : Int32?, pool : Arrow::MemoryPool, capacity : Int32)
        super(dt, physical, type_length, pool)
        @width = physical.fixed_len_byte_array? ? type_length : nil
        @buffers = [] of Arrow::AlignedBuffer
        @views = Arrow::BufferBuilder.new(capacity.to_i64 * sizeof(Arrow::StringView), pool)
      end

      private def reserve(count : Int32) : Arrow::StringView*
        @views.ensure_capacity(count.to_i64 * sizeof(Arrow::StringView))
        @views.data_ptr.as(Arrow::StringView*) + @length
      end

      def commit(count : Int32) : Nil
        @length += count
        @views.advance(count.to_i64 * sizeof(Arrow::StringView))
      end

      def append_plain(data : Bytes, count : Int32, pages : PageReader?) : Nil
        make_views(data, count, reserve(count), pages)
        commit(count)
      end

      def load_dictionary(data : Bytes, count : Int32, pages : PageReader) : Nil
        @dictionary.try(&.release)
        @dictionary = nil
        # There is no value without 4 bytes for its length, or its fixed size.
        raise IO::EOFError.new if count.to_i64 * (@width || 4) > data.size
        buffer = @dictionary = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(Arrow::StringView), pool: @pool, zero: false)
        make_views(data, count, buffer.as_ptr(Arrow::StringView), pages)
        @dictionary_size = count
      end

      private def make_views(data : Bytes, count : Int32, dst : Arrow::StringView*, pages : PageReader?) : Nil
        index = @buffers.size
        long = if width = @width
                 raise IO::EOFError.new if count.to_i64 * width > data.size
                 make_fixed_views(data, width, count, dst, index)
               else
                 make_variable_views(data, count, dst, index)
               end
        return unless long

        if pages && (taken = pages.take_page(data))
          page, offset = taken
          @buffers << page.slice(offset, data.size)
          page.release
        else
          # The bytes are not ours to keep.
          buffer = Arrow::AlignedBuffer.allocate(data.size.to_i64, pool: @pool, zero: false)
          buffer.data_ptr.copy_from(data.to_unsafe, data.size)
          @buffers << buffer
        end
      end

      # Returns whether any view refers to `data`.
      private def make_variable_views(data : Bytes, count : Int32, dst : Arrow::StringView*, index : Int32) : Bool
        ptr = data.to_unsafe
        limit = data.size
        target = dst.as(UInt64*)
        long = false
        pos = 0
        i = 0
        # A view starts with the length and first bytes, just like the value here.
        while i < count && pos <= limit - 16
          low = load(ptr + pos)
          size = low.to_i32!
          raise IO::EOFError.new if size < 0 || size > limit &- pos &- 4
          if size <= Arrow::StringView::INLINE_MAX_LEN
            masks = INLINE_MASKS.to_unsafe[size]
            target[0] = low & masks[0]
            target[1] = load(ptr + (pos &+ 8)) & masks[1]
          else
            target[0] = low
            target[1] = index.to_u64! | ((pos &+ 4).to_u64! << 32)
            long = true
          end
          pos &+= size &+ 4
          target += 2
          i &+= 1
        end
        while i < count
          raise IO::EOFError.new if limit - pos < 4
          size = IO::ByteFormat::LittleEndian.decode(Int32, data[pos, 4])
          pos += 4
          raise IO::EOFError.new if size < 0 || size > limit - pos
          if size <= Arrow::StringView::INLINE_MAX_LEN
            dst[i] = Arrow::StringView.make_inline_unchecked(ptr + pos, size)
          else
            dst[i] = Arrow::StringView.make_outline_unchecked(ptr + pos, size, index, pos)
            long = true
          end
          pos += size
          i += 1
        end
        long
      end

      private def make_fixed_views(data : Bytes, width : Int32, count : Int32, dst : Arrow::StringView*, index : Int32) : Bool
        ptr = data.to_unsafe
        if width <= Arrow::StringView::INLINE_MAX_LEN
          count.times { |i| dst[i] = Arrow::StringView.make_inline_unchecked(ptr + i * width, width) }
          return false
        end
        count.times { |i| dst[i] = Arrow::StringView.make_outline_unchecked(ptr + i * width, width, index, i * width) }
        count > 0
      end

      @[AlwaysInline]
      private def load(src : UInt8*) : UInt64
        value = uninitialized UInt64
        Intrinsics.memcpy(pointerof(value).as(Void*), src.as(Void*), 8_u64, false)
        value
      end

      def append_indices(runs : HybridReader, count : Int32) : Nil
        dictionary = @dictionary || raise Error.new("Parquet dictionary-encoded page missing DictionaryPage")
        src = dictionary.as_ptr(Arrow::StringView)
        dst = reserve(count)
        left = count
        chunk = uninitialized UInt32[Sink::BATCH]
        while left > 0
          if run = runs.repeated?(left)
            taken, index = run
            check_index(index, @dictionary_size)
            Slice.new(dst, taken).fill(src[index])
          else
            taken = runs.packed(chunk.to_unsafe, Math.min(left, Sink::BATCH))
            check_index(highest_of(chunk.to_unsafe, taken), @dictionary_size)
            i = 0
            while i < taken
              dst[i] = src[chunk.to_unsafe[i]]
              i &+= 1
            end
          end
          dst += taken
          left -= taken
        end
        commit(count)
      end

      def expand(validity : Arrow::ValidityBitmap, start : Int32) : Nil
        dense = @length - start
        missing = validity.length - dense
        return if missing == 0
        reserve(missing)
        validity.scatter_dense_in_place(@views.data_ptr.as(Arrow::StringView*) + start, validity.length, dense, Arrow::StringView.new)
        commit(missing)
      end

      def finish(validity : Arrow::ValidityBitmap?) : Arrow::ColumnArray
        @dictionary.try(&.release)
        @dictionary = nil
        views = @views.finish
        begin
          if @dt.kind.binary_view?
            Arrow::BinaryViewArray.new(views, @buffers, @length, validity)
          else
            Arrow::Utf8ViewArray.new(views, @buffers, @length, validity)
          end
        rescue ex
          views.release
          raise ex
        end
      end

      def release : Nil
        @dictionary.try(&.release)
        @dictionary = nil
        @buffers.each(&.release)
        @buffers.clear
        @views.release
      end
    end
  end
end
