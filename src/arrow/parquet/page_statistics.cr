require "./metadata"
require "./page_index"

module Arrow
  module Parquet
    # What the statistics of a page say, and how many values it has that are not null.
    #
    # :nodoc:
    record PageSummary, statistics : ColumnStatistics, values : Int32

    # Puts together the bounds of several pages.
    #
    # :nodoc:
    struct BoundOrder
      # Longer bounds are shortened in a `ColumnIndex`.
      SHORTENED_BYTES = 64

      def initialize(@element : SchemaElement)
        @unsigned = case @element.converted_type
                    when ConvertedType::UInt8, ConvertedType::UInt16, ConvertedType::UInt32, ConvertedType::UInt64 then true
                    else                                                                                                false
                    end
      end

      getter? unsigned : Bool

      # Compares two bounds in the order that Parquet defines for the column.
      def compare(a : Bytes, b : Bytes) : Int32
        case @element.physical_type
        when PhysicalType::Int32
          @unsigned ? compare(a, b, UInt32) : compare(a, b, Int32)
        when PhysicalType::Int64
          @unsigned ? compare(a, b, UInt64) : compare(a, b, Int64)
        when PhysicalType::Float  then compare(a, b, Float32)
        when PhysicalType::Double then compare(a, b, Float64)
        when PhysicalType::FixedLenByteArray
          if @element.decimal_precision
            # These start with their sign.
            first = a[0].to_i8! <=> b[0].to_i8!
            first == 0 ? a <=> b : first
          elsif half_float?
            (half_float(a) <=> half_float(b)) || 0
          else
            a <=> b
          end
        else
          a <=> b
        end
      end

      # Whether the values are of 16 bits, which have no type in Parquet.
      def half_float? : Bool
        @element.logical_kind == LogicalKind::Float16
      end

      # :nodoc:
      def half_float(bytes : Bytes) : Arrow::Float16
        Arrow::Float16.from_bits(IO::ByteFormat::LittleEndian.decode(UInt16, bytes))
      end

      private def compare(a : Bytes, b : Bytes, type : T.class) : Int32 forall T
        (IO::ByteFormat::LittleEndian.decode(T, a) <=> IO::ByteFormat::LittleEndian.decode(T, b)) || 0
      end

      # Returns the statistics of a column chunk from those of its pages.
      def merge(pages : Array(PageSummary)) : ColumnStatistics
        return pages[0].statistics if pages.size == 1
        min = max = nil.as(Bytes?)
        nulls = 0_i64
        nans = 0_i64
        complete = true
        pages.each do |page|
          stats = page.statistics
          nulls += stats.null_count || 0_i64
          nans += stats.nan_count || 0_i64
          low, high = stats.min_value, stats.max_value
          if low && high
            min = low if min.nil? || compare(low, min) < 0
            max = high if max.nil? || compare(high, max) > 0
          elsif page.values > 0
            complete = false
          end
        end
        min = max = nil unless complete
        ColumnStatistics.new(min, max, nulls, nan_count: nans > 0 ? nans : nil)
      end

      # Returns the index for `pages`, or `nil` if there are no bounds for some.
      def index(pages : Array(PageSummary)) : ColumnIndex?
        null_pages = [] of Bool
        mins = [] of Bytes
        maxs = [] of Bytes
        ascending = descending = true
        last : {Bytes, Bytes}? = nil
        pages.each do |page|
          low, high = page.statistics.min_value, page.statistics.max_value
          if low.nil? || high.nil?
            return nil if page.values > 0
            null_pages << true
            mins << Bytes.empty
            maxs << Bytes.empty
            next
          end
          low, high = shorten_lower(low), shorten_upper(high)
          if last
            ascending = false if compare(last[0], low) > 0 || compare(last[1], high) > 0
            descending = false if compare(last[0], low) < 0 || compare(last[1], high) < 0
          end
          last = {low, high}
          null_pages << false
          mins << low
          maxs << high
        end
        order = ascending ? ColumnIndex::BoundaryOrder::Ascending : descending ? ColumnIndex::BoundaryOrder::Descending : ColumnIndex::BoundaryOrder::Unordered
        ColumnIndex.new(null_pages, mins, maxs, order, pages.map { |page| page.statistics.null_count || 0_i64 }, nil)
      end

      private def text? : Bool
        @element.converted_type == ConvertedType::Utf8
      end

      private def shorten_lower(bound : Bytes) : Bytes
        bound.size > SHORTENED_BYTES ? bound[0, cut(bound)] : bound
      end

      # Returns a value that is not lower than `bound`, by adding one to a prefix.
      private def shorten_upper(bound : Bytes) : Bytes
        return bound if bound.size <= SHORTENED_BYTES
        if text? && (prefix = String.new(bound[0, cut(bound)])).valid_encoding?
          chars = prefix.chars
          while last = chars.pop?
            code = last.ord + 1
            code = 0xE000 if code == 0xD800
            next if code > Char::MAX_CODEPOINT
            return (chars.join + code.chr).to_slice
          end
          return bound
        end

        shortened = bound[0, SHORTENED_BYTES].dup
        (SHORTENED_BYTES - 1).downto(0) do |i|
          next if shortened[i] == 0xFF
          shortened[i] += 1
          return shortened[0, i + 1]
        end
        bound
      end

      # Where to shorten `bound`: for text, not within a character.
      private def cut(bound : Bytes) : Int32
        size = SHORTENED_BYTES
        if text?
          while size > SHORTENED_BYTES - 4 && bound[size] & 0xC0 == 0x80
            size -= 1
          end
        end
        size
      end
    end

    # Finds the bounds of values that all have the same number of bytes.
    #
    # :nodoc:
    struct FixedBounds
      @min : Bytes? = nil
      @max : Bytes? = nil
      @nans = 0_i64

      def initialize(element : SchemaElement)
        @order = BoundOrder.new(element)
        @half_float = @order.half_float?.as(Bool)
      end

      # Takes `value` into account, which must stay in place until `#statistics`.
      def add(value : Bytes) : Nil
        if @half_float && @order.half_float(value).nan?
          @nans += 1
        elsif (min = @min).nil? || (max = @max).nil?
          @min = @max = value
        elsif @order.compare(value, min) < 0
          @min = value
        elsif @order.compare(value, max) > 0
          @max = value
        end
      end

      # Whether there was any NaN.
      def nan? : Bool
        @nans > 0
      end

      def statistics(nulls : Int64) : ColumnStatistics
        return ColumnStatistics.new(nil, nil, nulls, nan_count: @nans) if nan?
        min, max = @min.try(&.dup), @max.try(&.dup)
        if @half_float && min && max
          # As for other floating point numbers, a zero may stand for either.
          min = Bytes[0, 0x80] if @order.half_float(min) == Arrow::Float16.zero
          max = Bytes[0, 0] if @order.half_float(max) == Arrow::Float16.zero
        end
        ColumnStatistics.new(min, max, nulls)
      end
    end

    # Finds the bounds of pages that refer to a dictionary, by looking at each of
    # the values that a page uses once.
    #
    # :nodoc:
    class DictionaryBounds
      @offsets : Array(Int32)?

      def initialize(@values : Bytes, @count : Int32, @element : SchemaElement)
        @seen = Slice(UInt32).new(@count)
        @page = 0_u32
        if @element.physical_type == PhysicalType::ByteArray
          pos = 0
          @offsets = Array.new(@count) { pos.tap { pos += 4 + IO::ByteFormat::LittleEndian.decode(Int32, @values[pos, 4]) } }
        end
      end

      # Returns the statistics of a page with these `indices` and number of nulls.
      def page(indices : Slice(UInt32), nulls : Int64) : ColumnStatistics
        return ColumnStatistics.new(nil, nil, nulls) if indices.empty?
        @page += 1
        unsigned = BoundOrder.new(@element).unsigned?
        case @element.physical_type
        when PhysicalType::Int32  then unsigned ? fixed(UInt32, indices, nulls) : fixed(Int32, indices, nulls)
        when PhysicalType::Int64  then unsigned ? fixed(UInt64, indices, nulls) : fixed(Int64, indices, nulls)
        when PhysicalType::Float  then fixed(Float32, indices, nulls)
        when PhysicalType::Double then fixed(Float64, indices, nulls)
        else                           bytes(indices, nulls)
        end
      end

      private def each_new(indices : Slice(UInt32), & : Int32 ->) : Nil
        page, seen = @page, @seen.to_unsafe
        ptr = indices.to_unsafe
        i = 0
        while i < indices.size
          index = ptr[i]
          if seen[index] != page
            seen[index] = page
            yield index.to_i32!
          end
          i &+= 1
        end
      end

      private def fixed(type : T.class, indices : Slice(UInt32), nulls : Int64) : ColumnStatistics forall T
        values = @values.to_unsafe.as(T*)
        min = max = values[indices[0]]
        nan = false
        each_new(indices) do |index|
          value = values[index]
          nan ||= value != value
          min = value if value < min
          max = value if value > max
        end
        if nan
          nans = indices.count { |index| values[index] != values[index] }
          return ColumnStatistics.new(nil, nil, nulls, nan_count: nans.to_i64)
        end
        ColumnStatistics.new(PlainCodec.lower_bound_bytes(min), PlainCodec.upper_bound_bytes(max), nulls)
      end

      private def bytes(indices : Slice(UInt32), nulls : Int64) : ColumnStatistics
        if @element.physical_type == PhysicalType::FixedLenByteArray
          bounds = FixedBounds.new(@element)
          each_new(indices) { |index| bounds.add(value(index)) }
          stats = bounds.statistics(nulls)
          if bounds.nan?
            order = BoundOrder.new(@element)
            stats.nan_count = indices.count { |index| order.half_float(value(index.to_i32)).nan? }.to_i64
          end
          return stats
        end
        order = BoundOrder.new(@element)
        min = max = value(indices[0].to_i32)
        each_new(indices) do |index|
          candidate = value(index)
          if order.compare(candidate, min) < 0
            min = candidate
          elsif order.compare(candidate, max) > 0
            max = candidate
          end
        end
        ColumnStatistics.new(min.dup, max.dup, nulls)
      end

      private def value(index : Int32) : Bytes
        if offsets = @offsets
          start = offsets[index]
          return @values[start + 4, IO::ByteFormat::LittleEndian.decode(Int32, @values[start, 4])]
        end
        width = @element.type_length || 0
        @values[index * width, width]
      end
    end
  end
end
