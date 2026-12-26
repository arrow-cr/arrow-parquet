module Arrow
  module Parquet
    # Reads and writes Parquet `DECIMAL` values, which are stored as unscaled
    # integers in one of four physical types: little-endian `Int32` / `Int64`, or
    # big-endian two's complement `FixedLenByteArray` / `ByteArray`.
    #
    # :nodoc:
    module DecimalCodec
      extend self

      # Returns the physical type and `FixedLenByteArray` width used to write
      # decimals of the given precision, as required by the Iceberg and Delta specs.
      def storage_for(precision : Int32) : {PhysicalType, Int32?}
        case precision
        when ..9  then {PhysicalType::Int32, nil}
        when ..18 then {PhysicalType::Int64, nil}
        else           {PhysicalType::FixedLenByteArray, fixed_width(precision)}
        end
      end

      # Returns the fewest bytes that hold every signed value of `precision` digits.
      def fixed_width(precision : Int32) : Int32
        max = Arrow::Int256.pow10(precision) - Arrow::Int256.new(1)
        bits = max.hi == 0 ? 128 - max.lo.leading_zeros_count.to_i32 : 256 - max.hi.leading_zeros_count.to_i32
        (bits + 8) // 8
      end

      # Decodes PLAIN values into a `Decimal128Array` of type `dt`, taking
      # ownership of `validity` on success. Returns the array and bytes consumed.
      # Without `physical`, assumes the layout that this library writes.
      def decode(
        data : Bytes,
        dt : Arrow::DataType,
        num_values : Int32,
        validity : Arrow::ValidityBitmap?,
        pool : Arrow::MemoryPool,
        physical : PhysicalType?,
        type_length : Int32?,
      ) : {Arrow::Decimal128Array, Int32}
        physical, type_length = storage_for(dt.decimal_precision.to_i32) if physical.nil?
        count = validity ? num_values - validity.null_count : num_values

        buf = Arrow::AlignedBuffer.allocate(num_values.to_i64 * Arrow::Decimal128Array::BYTE_WIDTH, pool: pool, zero: false)
        begin
          dst = buf.as_ptr(Int128)
          consumed = decode_values(data, dst, count, physical, type_length)
          validity.try(&.scatter_dense_in_place(dst, num_values, count))
          {Arrow::Decimal128Array.new(buf, num_values, validity, dt), consumed}
        rescue ex
          buf.release
          raise ex
        end
      end

      # Decodes `count` PLAIN values to `dst` and returns the bytes consumed.
      def decode_values(data : Bytes, dst : Pointer(Int128), count : Int32, physical : PhysicalType, type_length : Int32?) : Int32
        case physical
        when .int32?                then widen(data, Int32, dst, count)
        when .int64?                then widen(data, Int64, dst, count)
        when .fixed_len_byte_array? then decode_fixed(data, type_length, dst, count)
        when .byte_array?           then decode_variable(data, dst, count)
        else
          raise UnsupportedError.new("Parquet DECIMAL cannot be stored as #{physical}")
        end
      end

      # Writes the non-null values of `col` in PLAIN encoding and returns its statistics.
      def encode(col : Arrow::Decimal128Array, io : IO) : ColumnStatistics
        physical, width = storage_for(col.precision.to_i32)
        size = width || (physical.int32? ? 4 : 8)
        limit = 1_i128 << (size * 8 - 1) if size < 16

        cell = uninitialized UInt8[16]
        bytes = cell.to_slice[0, size]
        min = max = nil.as(Int128?)
        col.length.times do |i|
          next if col.null?(i)
          v = col.raw_value(i)
          if limit && (v >= limit || v < -limit)
            raise Error.new("Value #{col.format_value(i)} does not fit #{col.data_type}")
          end
          write_value(v, physical, bytes)
          io.write(bytes)
          min = v if min.nil? || v < min
          max = v if max.nil? || v > max
        end

        ColumnStatistics.new(
          min.try { |v| stat_bytes(v, physical, size) },
          max.try { |v| stat_bytes(v, physical, size) },
          col.null_count.to_i64,
        )
      end

      # Decodes a min/max statistic, or returns `nil` if it cannot be trusted.
      def decode_stat(bytes : Bytes, physical : PhysicalType, type_length : Int32?) : Int128?
        case physical
        when .int32?
          IO::ByteFormat::LittleEndian.decode(Int32, bytes).to_i128 if bytes.size == 4
        when .int64?
          IO::ByteFormat::LittleEndian.decode(Int64, bytes).to_i128 if bytes.size == 8
        when .fixed_len_byte_array?
          # Writers may shorten long statistics, which would change the value.
          return nil if bytes.empty? || bytes.size != type_length
          return big_endian(bytes.to_unsafe, bytes.size) if bytes.size <= 16
          # Bounds beyond 128 bits have no predicate value to compare with.
          wide = wide_value(bytes)
          wide.lo.to_i128! if wide.hi == (wide.lo >> 127 == 0 ? 0 : -1)
        end
      end

      # Like `#decode_values`, but for up to 76 digits.
      def decode_wide(data : Bytes, dst : Pointer(Arrow::Int256), count : Int32, physical : PhysicalType, type_length : Int32?) : Nil
        width = Encodings.value_width(physical, type_length)
        raise IO::EOFError.new if width && count.to_i64 * width > data.size
        case physical
        when .int32?
          count.times { |i| dst[i] = Arrow::Int256.new(IO::ByteFormat::LittleEndian.decode(Int32, data[i * 4, 4])) }
        when .int64?
          count.times { |i| dst[i] = Arrow::Int256.new(IO::ByteFormat::LittleEndian.decode(Int64, data[i * 8, 8])) }
        when .fixed_len_byte_array?
          raise Error.new("Parquet FIXED_LEN_BYTE_ARRAY column has no valid type_length") if width.nil? || width < 1
          count.times { |i| dst[i] = wide_value(Bytes.new(data.to_unsafe + i.to_i64 * width, width)) }
        when .byte_array?
          pos = 0
          count.times do |i|
            raise IO::EOFError.new if data.size - pos < 4
            size = IO::ByteFormat::LittleEndian.decode(Int32, data[pos, 4])
            pos += 4
            raise Error.new("Invalid Parquet DECIMAL byte length #{size}") if size < 1
            raise IO::EOFError.new if data.size - pos < size
            dst[i] = wide_value(data[pos, size])
            pos += size
          end
        else
          raise UnsupportedError.new("Parquet DECIMAL cannot be stored as #{physical}")
        end
      end

      private def wide_value(bytes : Bytes) : Arrow::Int256
        Arrow::Int256.from_big_endian(bytes)
      rescue ArgumentError
        raise Error.new("Parquet DECIMAL value does not fit 256 bits")
      end

      # Returns the values of a decimal array as `type`, which has up to 38 digits.
      # Raises `Arrow::Error` for a value with more digits than that.
      def as_decimal128(array : Arrow::ColumnArray, type : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::Decimal128Array
        own = array.data_type.decimal_precision
        limit = type.decimal_precision < own || own > 38 ? Arrow::Decimal128Array::POW10_U128[type.decimal_precision] : nil
        if limit.nil? && array.is_a?(Arrow::Decimal128Array)
          return array if array.data_type == type
        end
        buffer = Arrow::AlignedBuffer.allocate(array.length.to_i64 * sizeof(Int128), pool: pool, zero: false)
        begin
          dst = buffer.as_ptr(Int128)
          array.length.times do |i|
            if array.null?(i)
              dst[i] = 0_i128
              next
            end
            value = case array
                    when Arrow::Decimal128Array then array.raw_value(i)
                    when Arrow::Int32Array      then array.raw_value(i).to_i128
                    when Arrow::Int64Array      then array.raw_value(i).to_i128
                    when Arrow::Int256Array
                      wide = array.raw_value(i)
                      raise too_many_digits(type) if wide.hi != (wide.lo >> 127 == 0 ? 0 : -1)
                      wide.lo.to_i128!
                    else raise UnsupportedError.new("#{array.data_type} is no decimal type")
                    end
            raise too_many_digits(type) if limit && (value < 0 ? 0_u128 &- value.to_u128! : value.to_u128!) >= limit
            dst[i] = value
          end
          Arrow::Handles.collect do |handles|
            Arrow::Decimal128Array.new(buffer, array.length, handles.add(array.validity.try(&.retain)), type)
          end
        rescue ex
          buffer.release
          raise ex
        end
      ensure
        Arrow.keep_alive(buffer)
      end

      # Returns the big-endian bytes of a decimal array with more than 38 digits, as
      # Parquet stores them.
      def as_bytes(array : Arrow::Int256Array, width : Int32, pool : Arrow::MemoryPool) : Arrow::FixedSizeBinaryArray
        buffer = Arrow::AlignedBuffer.allocate(array.length.to_i64 * width, pool: pool, zero: false)
        begin
          limit = Arrow::Int256.new(1_i128 << (width * 8 - 129), 0_u128)
          array.length.times do |i|
            value = array.null?(i) ? Arrow::Int256.zero : array.raw_value(i)
            raise too_many_digits(array.data_type) if width < 32 && (value >= limit || value < -limit)
            bytes = value.to_big_endian
            (buffer.data_ptr + i.to_i64 * width).copy_from(bytes.to_unsafe + (32 - width), width)
          end
          Arrow::Handles.collect do |handles|
            validity = handles.add(array.validity.try(&.retain))
            Arrow::FixedSizeBinaryArray.new(buffer, array.length, validity, Arrow::DataType.fixed_size_binary(width))
          end
        rescue ex
          buffer.release
          raise ex
        end
      end

      private def too_many_digits(type : Arrow::DataType) : Error
        Error.new("Value does not fit #{type}")
      end

      # Returns the hash of a value as it is stored, for Bloom filters.
      def bloom_hash(value : Int128, physical : PhysicalType?, type_length : Int32?) : UInt64
        case physical
        when PhysicalType::Int32 then Hasher.hash_i32(value.to_i32)
        when PhysicalType::Int64 then Hasher.hash_i64(value.to_i64)
        else
          cell = uninitialized UInt8[16]
          bytes = cell.to_slice[0, type_length || 16]
          write_value(value, PhysicalType::FixedLenByteArray, bytes)
          Hasher.hash_slice(bytes)
        end
      end

      private def stat_bytes(v : Int128, physical : PhysicalType, size : Int32) : Bytes
        Bytes.new(size).tap { |bytes| write_value(v, physical, bytes) }
      end

      private def write_value(v : Int128, physical : PhysicalType, bytes : Bytes) : Nil
        case physical
        when .int32? then IO::ByteFormat::LittleEndian.encode(v.to_i32!, bytes)
        when .int64? then IO::ByteFormat::LittleEndian.encode(v.to_i64!, bytes)
        else
          # Work in 64-bit halves, which is much cheaper than 128-bit shifts.
          low = v.to_u64!
          high = (v >> 64).to_u64!
          last = bytes.size - 1
          bytes.size.times do |i|
            bytes[last - i] = i < 8 ? (low >> (i * 8)).to_u8! : (high >> ((i - 8) * 8)).to_u8!
          end
        end
      end

      private def widen(data : Bytes, type : T.class, dst : Pointer(Int128), count : Int32) : Int32 forall T
        size = count.to_i64 * sizeof(T)
        raise IO::EOFError.new if size > data.size
        src = data.to_unsafe
        i = 0
        while i < count
          v = uninitialized T
          Intrinsics.memcpy(pointerof(v).as(Void*), (src + i * sizeof(T)).as(Void*), sizeof(T).to_u64, false)
          dst[i] = v.to_i128
          i += 1
        end
        size.to_i32
      end

      private def decode_fixed(data : Bytes, width : Int32?, dst : Pointer(Int128), count : Int32) : Int32
        raise Error.new("Parquet FIXED_LEN_BYTE_ARRAY column has no valid type_length") if width.nil? || width < 1
        size = count.to_i64 * width
        raise IO::EOFError.new if size > data.size
        src = data.to_unsafe
        i = 0
        while i < count
          dst[i] = big_endian(src + i.to_i64 * width, width)
          i += 1
        end
        size.to_i32
      end

      private def decode_variable(data : Bytes, dst : Pointer(Int128), count : Int32) : Int32
        pos = 0
        count.times do |i|
          raise IO::EOFError.new if data.size - pos < 4
          len = IO::ByteFormat::LittleEndian.decode(Int32, data[pos, 4])
          pos += 4
          raise Error.new("Invalid Parquet DECIMAL byte length #{len}") if len < 1
          raise IO::EOFError.new if data.size - pos < len
          dst[i] = big_endian(data.to_unsafe + pos, len)
          pos += len
        end
        pos
      end

      # Reads a big-endian two's complement integer of `len` (>= 1) bytes.
      @[AlwaysInline]
      private def big_endian(src : Pointer(UInt8), len : Int32) : Int128
        if len > 16
          # Wider storage is fine as long as the extra bytes only repeat the sign.
          sign = src[len - 16] >= 0x80_u8 ? 0xFF_u8 : 0_u8
          (len - 16).times do |i|
            raise Error.new("Parquet DECIMAL value does not fit 128 bits") if src[i] != sign
          end
          src += len - 16
          len = 16
        end

        # Work in 64-bit halves, which is much cheaper than 128-bit shifts.
        split = Math.max(len - 8, 0)
        high = src[0] >= 0x80_u8 ? -1_i64 : 0_i64
        low = high.to_u64!
        i = 0
        while i < split
          high = (high << 8) | src[i]
          i += 1
        end
        while i < len
          low = (low << 8) | src[i]
          i += 1
        end
        (high.to_i128 << 64) | low.to_i128!
      end
    end
  end
end
