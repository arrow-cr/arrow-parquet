require "base64"
require "arrow-array"

module Arrow
  module Parquet
    # The Arrow schema that Arrow writers store in the `ARROW:schema` entry of a
    # Parquet footer, which holds what Parquet types cannot express, such as the
    # names of time zones. It is a base64 encoded Arrow IPC schema message.
    #
    # ```
    # schema = Arrow::Schema.new([Arrow::Field.new("at", Arrow::DataType.timestamp(:microsecond, "Asia/Tokyo"))])
    # text = Arrow::Parquet::ArrowSchema.encode(schema)
    # Arrow::Parquet::ArrowSchema.decode(text).not_nil!.fields[0].timezone # => "Asia/Tokyo"
    # ```
    module ArrowSchema
      extend self

      # Key of the footer metadata entry.
      KEY = "ARROW:schema"

      # Identifiers of `union Type` in Arrow's Schema.fbs.
      enum TypeId : UInt8
        None            =  0
        Null            =  1
        Int             =  2
        FloatingPoint   =  3
        Binary          =  4
        Utf8            =  5
        Bool            =  6
        Decimal         =  7
        Date            =  8
        Time            =  9
        Timestamp       = 10
        Interval        = 11
        List            = 12
        Struct          = 13
        Union           = 14
        FixedSizeBinary = 15
        FixedSizeList   = 16
        Map             = 17
        Duration        = 18
        LargeBinary     = 19
        LargeUtf8       = 20
        LargeList       = 21
        RunEndEncoded   = 22
        BinaryView      = 23
        Utf8View        = 24
        ListView        = 25
        LargeListView   = 26
      end

      # What a stored field says beyond its Parquet type.
      class StoredField
        # Name of the field.
        getter name : String
        # Which Arrow type it has.
        getter type_id : TypeId
        # The complete Arrow type if it has no children, or `nil` for nested types and
        # those that this library does not have. For a dictionary, that of its values.
        getter data_type : Arrow::DataType?
        # Type of the indices, if the values are in a dictionary.
        getter dictionary_index : Arrow::DataType?
        # Which dictionary they are in. Only columns of the same type may share one.
        getter dictionary_id : Int64?
        # Number of elements in each `FixedSizeList` value.
        getter list_size : Int32?
        # Whether it may contain nulls.
        getter? nullable : Bool
        # Unit of a `Timestamp`, `Time` or `Duration`.
        getter time_unit : Arrow::TimeUnit?
        # Time zone of a `Timestamp`, if any.
        getter timezone : String?
        # Whether the keys of each `Map` value are in order.
        getter? keys_sorted : Bool
        # Fields of a nested type.
        getter children : Array(StoredField)
        # Custom metadata, if any.
        getter metadata : Hash(String, String)?

        # :nodoc:
        def initialize(
          @name, @type_id, @nullable = true, @time_unit = nil, @timezone = nil, @keys_sorted = false,
          @children = [] of StoredField, @metadata = nil, @data_type = nil, @dictionary_index = nil, @list_size = nil,
          @dictionary_id = nil,
        )
        end
      end

      # A stored schema: its fields and custom metadata.
      record StoredSchema, fields : Array(StoredField), metadata : Hash(String, String)?

      # Returns the footer entry for `schema`.
      def encode(schema : Arrow::Schema) : String
        builder = FlatBuilder.new
        fields = schema.fields.map do |field|
          write_field(builder, field.name, field.data_type, field.nullable?, field.metadata)
        end
        body = builder.table([
          {0, 2, 0_i64}, # little endian
          {1, -4, builder.offsets(fields).to_i64},
          {2, -4, write_metadata(builder, schema.metadata)},
        ])
        message = builder.finish(builder.table([
          {0, 2, 4_i64}, # metadata version 5
          {1, 1, 1_i64}, # a schema follows
          {2, -4, body.to_i64},
          {3, 8, 0_i64},
        ]))
        io = IO::Memory.new
        io.write_bytes(UInt32::MAX, IO::ByteFormat::LittleEndian)
        padded = (message.size + 7) // 8 * 8
        io.write_bytes(padded.to_i32, IO::ByteFormat::LittleEndian)
        io.write(message)
        (padded - message.size).times { io.write_byte(0_u8) }
        Base64.strict_encode(io.to_slice)
      end

      # Parses a footer entry, or returns `nil` if it is malformed, as the schema of
      # the file is complete without it.
      def decode(text : String) : StoredSchema?
        data = Base64.decode(text)
        size = IO::ByteFormat::LittleEndian.decode(UInt32, data[0, 4])
        data += size == UInt32::MAX ? 8 : 4
        message = FlatTable.root(data)
        return nil unless message.scalar(1, UInt8, 0_u8) == 1
        schema = message.table?(2) || return nil
        budget = Budget.new
        fields = schema.tables(1).map { |field| read_field(field, budget, 0) }
        StoredSchema.new(fields, read_metadata(schema, 2))
      rescue IndexError | ArgumentError | OverflowError | Base64::Error
        nil
      end

      # Limits the number of fields, as crafted offsets can point many of them at
      # the same children.
      private class Budget
        @left = 100_000

        def spend : Nil
          @left -= 1
          raise ArgumentError.new("Too many fields") if @left < 0
        end
      end

      private def write_metadata(builder : FlatBuilder, metadata : Hash(String, String)?) : Int64
        return 0_i64 if metadata.nil? || metadata.empty?
        pairs = metadata.map do |key, value|
          key_at, value_at = builder.string(key), builder.string(value)
          builder.table([{0, -4, key_at.to_i64}, {1, -4, value_at.to_i64}])
        end
        builder.offsets(pairs).to_i64
      end

      private def write_field(
        builder : FlatBuilder,
        name : String,
        dt : Arrow::DataType,
        nullable : Bool,
        metadata : Hash(String, String)? = nil,
      ) : Int32
        # Run-end encoded values are stored one by one, so readers would not find runs.
        return write_field(builder, name, dt.run_value_type, nullable, metadata) if dt.run_end_encoded?
        dictionary = 0
        if dt.dictionary?
          index = write_type(builder, dt.dict_index_type)[1]
          # Readers take fields with the same number for users of one dictionary.
          dictionary = builder.table([{0, 8, builder.dictionary_id}, {1, -4, index.to_i64}])
          dt = dt.dict_value_type
        end
        # The Parquet schema already has these.
        metadata = metadata.try(&.reject(SchemaElement::ANNOTATION_KEYS))
        children = (dt.child_fields || [] of Arrow::Field).map do |child|
          write_field(builder, child.name, child.data_type, child.nullable?, child.metadata)
        end
        if dt.map?
          type = builder.table([] of {Int32, Int32, Int64})
          children = [builder.table([
            {0, -4, builder.string("entries").to_i64}, {1, 1, 0_i64}, {2, 1, TypeId::Struct.value.to_i64},
            {3, -4, type.to_i64}, {5, -4, builder.offsets(children).to_i64},
          ])]
        end
        type_id, type = write_type(builder, dt)
        name_at = builder.string(name)
        children_at = builder.offsets(children)
        builder.table([
          {0, -4, name_at.to_i64},
          {1, 1, nullable ? 1_i64 : 0_i64},
          {2, 1, type_id.value.to_i64},
          {3, -4, type.to_i64},
          {4, -4, dictionary.to_i64},
          {5, -4, children_at.to_i64},
          {6, -4, write_metadata(builder, metadata)},
        ])
      end

      private def write_type(builder : FlatBuilder, dt : Arrow::DataType) : {TypeId, Int32}
        none = [] of {Int32, Int32, Int64}
        id, fields = case dt.kind
                     when .null?        then {TypeId::Null, none}
                     when .boolean?     then {TypeId::Bool, none}
                     when .utf8_view?   then {TypeId::Utf8, none}
                     when .binary_view? then {TypeId::Binary, none}
                     when .float16?     then {TypeId::FloatingPoint, none}
                     when .float32?     then {TypeId::FloatingPoint, [{0, 2, 1_i64}]}
                     when .float64?     then {TypeId::FloatingPoint, [{0, 2, 2_i64}]}
                     when .date32?      then {TypeId::Date, [{0, 2, 0_i64}]}
                     when .date64?      then {TypeId::Date, [{0, 2, 1_i64}]}
                     when .duration?    then {TypeId::Duration, [{0, 2, unit_id(dt)}]}
                     when .interval?    then {TypeId::Interval, [{0, 2, 2_i64}]}
                     when .list?        then {TypeId::List, none}
                     when .list_view?   then {TypeId::ListView, none}
                     when .struct?      then {TypeId::Struct, none}
                     when .map?         then {TypeId::Map, [{0, 1, dt.keys_sorted? ? 1_i64 : 0_i64}]}
                     when .timestamp?
                       zone = dt.timezone.try { |name| builder.string(name) } || 0
                       # Seconds are stored as milliseconds.
                       {TypeId::Timestamp, [{0, 2, Math.max(unit_id(dt), 1_i64)}, {1, -4, zone.to_i64}]}
                     when .time32?, .time64?
                       {TypeId::Time, [{0, 2, Math.max(unit_id(dt), 1_i64)}, {1, 4, dt.kind.time32? ? 32_i64 : 64_i64}]}
                     when .fixed_size_binary? then {TypeId::FixedSizeBinary, [{0, 4, dt.fixed_byte_width.to_i64}]}
                     when .fixed_size_list?   then {TypeId::FixedSizeList, [{0, 4, dt.fixed_list_size.to_i64}]}
                     when .decimal32?, .decimal64?, .decimal128?, .decimal256?
                       bits = dt.primitive_byte_width.not_nil!.to_i64 * 8
                       {TypeId::Decimal, [{0, 4, dt.decimal_precision.to_i64}, {1, 4, dt.decimal_scale.to_i64}, {2, 4, bits}]}
                     else
                       raise UnsupportedError.new("Parquet writer does not support #{dt}") unless dt.integer?
                       {TypeId::Int, [{0, 4, dt.primitive_byte_width.not_nil!.to_i64 * 8}, {1, 1, dt.signed_int? ? 1_i64 : 0_i64}]}
                     end
        {id, builder.table(fields)}
      end

      private def unit_id(dt : Arrow::DataType) : Int64
        case dt.time_unit
        when Arrow::TimeUnit::Second      then 0_i64
        when Arrow::TimeUnit::Millisecond then 1_i64
        when Arrow::TimeUnit::Microsecond then 2_i64
        else                                   3_i64
        end
      end

      private def read_field(table : FlatTable, budget : Budget, depth : Int32) : StoredField
        budget.spend
        raise ArgumentError.new("Nested too deeply") if depth > 256
        type_id = TypeId.from_value?(table.scalar(2, UInt8, 0_u8)) || TypeId::None
        unit = zone = list_size = data_type = nil
        keys_sorted = false
        if type = table.table?(3)
          case type_id
          when .timestamp?
            unit = time_unit(type.scalar(0, Int16, 0_i16))
            zone = type.string?(1)
          when .duration?, .time? then unit = time_unit(type.scalar(0, Int16, 1_i16))
          when .map?              then keys_sorted = type.scalar(0, UInt8, 0_u8) != 0
          when .fixed_size_list?  then list_size = type.scalar(0, Int32, 0_i32)
          end
          data_type = leaf_type(type_id, type, unit, zone)
        end
        if dictionary = table.table?(4)
          index = dictionary.table?(1)
          dictionary_id = dictionary.scalar(0, Int64, 0_i64)
          dictionary_index = index ? leaf_type(TypeId::Int, index, nil, nil) : Arrow::DataType.int32
        end
        StoredField.new(
          table.string?(0) || "", type_id, table.scalar(1, UInt8, 0_u8) != 0, unit, zone, keys_sorted,
          table.tables(5).map { |child| read_field(child, budget, depth + 1) }, read_metadata(table, 6),
          data_type, dictionary_index, list_size, dictionary_id,
        )
      end

      # Returns the Arrow type of a field without children, or `nil` if there is none here.
      private def leaf_type(id : TypeId, type : FlatTable, unit : Arrow::TimeUnit?, zone : String?) : Arrow::DataType?
        case id
        when .null?                                  then Arrow::DataType.null
        when .bool?                                  then Arrow::DataType.boolean
        when .utf8?, .large_utf8?, .utf8_view?       then Arrow::DataType.utf8_view
        when .binary?, .large_binary?, .binary_view? then Arrow::DataType.binary_view
        when .timestamp?                             then Arrow::DataType.timestamp(unit, zone) if unit
        when .duration?                              then Arrow::DataType.duration(unit) if unit
        when .time?                                  then Arrow::DataType.time(unit) if unit
        when .date?                                  then type.scalar(0, Int16, 1_i16) == 0 ? Arrow::DataType.date32 : Arrow::DataType.date64
        when .fixed_size_binary?                     then Arrow::DataType.fixed_size_binary(type.scalar(0, Int32, 0_i32))
        when .floating_point?
          case type.scalar(0, Int16, 0_i16)
          when 0 then Arrow::DataType.float16
          when 1 then Arrow::DataType.float32
          when 2 then Arrow::DataType.float64
          end
        when .int?
          signed = type.scalar(1, UInt8, 0_u8) != 0
          case type.scalar(0, Int32, 0_i32)
          when  8 then signed ? Arrow::DataType.int8 : Arrow::DataType.uint8
          when 16 then signed ? Arrow::DataType.int16 : Arrow::DataType.uint16
          when 32 then signed ? Arrow::DataType.int32 : Arrow::DataType.uint32
          when 64 then signed ? Arrow::DataType.int64 : Arrow::DataType.uint64
          end
        when .decimal?
          precision, scale = type.scalar(0, Int32, 0_i32), type.scalar(1, Int32, 0_i32)
          case type.scalar(2, Int32, 128_i32)
          when  32 then Arrow::DataType.decimal32(precision, scale)
          when  64 then Arrow::DataType.decimal64(precision, scale)
          when 128 then Arrow::DataType.decimal128(precision, scale)
          when 256 then Arrow::DataType.decimal256(precision, scale)
          end
        end
      rescue ArgumentError
        # The rest of the schema is still of use.
      end

      private def time_unit(id : Int16) : Arrow::TimeUnit?
        case id
        when 0 then Arrow::TimeUnit::Second
        when 1 then Arrow::TimeUnit::Millisecond
        when 2 then Arrow::TimeUnit::Microsecond
        when 3 then Arrow::TimeUnit::Nanosecond
        end
      end

      private def read_metadata(table : FlatTable, slot : Int32) : Hash(String, String)?
        pairs = table.tables(slot)
        return nil if pairs.empty?
        pairs.to_h { |pair| {pair.string?(0) || "", pair.string?(1) || ""} }
      end

      # Builds a FlatBuffer from its end to its start, so that offsets, which only
      # point forwards, are known when they are written. Positions are distances
      # from the end.
      private class FlatBuilder
        @data = Bytes.new(1024)
        @used = 0
        @dictionaries = 0_i64

        # Returns a number that no other dictionary has.
        def dictionary_id : Int64
          @dictionaries.tap { @dictionaries += 1 }
        end

        # Writes a table with `{slot, size, value}` fields. The size is the bytes of
        # a scalar, or -4 for an offset, which is left out if 0.
        def table(fields : Array({Int32, Int32, Int64})) : Int32
          start = @used
          slots = [] of Int32
          fields.sort_by { |field| -field[1].abs }.each do |slot, size, value|
            next if size < 0 && value == 0
            size < 0 ? write_offset(value.to_i32) : scalar(value, size)
            while slots.size <= slot
              slots << 0
            end
            slots[slot] = @used
          end
          scalar(0, 4)
          table = @used
          slots.reverse_each { |at| scalar(at == 0 ? 0 : table - at, 2) }
          scalar(table - start, 2)
          scalar(slots.size * 2 + 4, 2)
          IO::ByteFormat::LittleEndian.encode(@used - table, @data[@data.size - table, 4])
          table
        end

        def string(text : String) : Int32
          bytes = text.to_slice
          align(4, bytes.size + 1)
          reserve(bytes.size + 1)
          bytes.copy_to(@data[@data.size - @used, bytes.size])
          @data[@data.size - @used + bytes.size] = 0_u8
          scalar(bytes.size, 4)
          @used
        end

        def offsets(targets : Array(Int32)) : Int32
          targets.reverse_each { |target| write_offset(target) }
          scalar(targets.size, 4)
          @used
        end

        def finish(root : Int32) : Bytes
          align(8, 4)
          write_offset(root)
          @data[@data.size - @used, @used]
        end

        private def write_offset(target : Int32) : Nil
          align(4, 4)
          scalar(@used + 4 - target, 4)
        end

        private def scalar(value : Int, size : Int32) : Nil
          align(size, size)
          reserve(size)
          at = @data.size - @used
          size.times { |i| @data[at + i] = (value >> (i * 8)).to_u8! }
        end

        private def align(size : Int32, upcoming : Int32) : Nil
          padding = -(@used + upcoming) % size
          reserve(padding)
          @data[@data.size - @used, padding].fill(0_u8)
        end

        private def reserve(size : Int32) : Nil
          if @used + size > @data.size
            grown = Bytes.new(Math.max(@data.size * 2, @used + size))
            @data[@data.size - @used, @used].copy_to(grown + (grown.size - @used))
            @data = grown
          end
          @used += size
        end
      end

      # Reads a table of a FlatBuffer, raising `IndexError` for anything outside it.
      private struct FlatTable
        def self.root(data : Bytes) : FlatTable
          new(data, IO::ByteFormat::LittleEndian.decode(UInt32, data[0, 4]).to_i32)
        end

        def initialize(@data : Bytes, @pos : Int32)
        end

        def scalar(slot : Int32, type : T.class, default : T) : T forall T
          at = field(slot)
          at ? read(at, T) : default
        end

        def table?(slot : Int32) : FlatTable?
          at = field(slot)
          at ? FlatTable.new(@data, target(at)) : nil
        end

        def string?(slot : Int32) : String?
          at = field(slot) || return nil
          at = target(at)
          String.new(@data[at + 4, read(at, UInt32).to_i32])
        end

        def tables(slot : Int32) : Array(FlatTable)
          at = field(slot) || return [] of FlatTable
          at = target(at)
          count = read(at, UInt32).to_i32
          raise IndexError.new if count > @data.size // 4
          Array.new(count) { |i| FlatTable.new(@data, target(at + 4 + i * 4)) }
        end

        private def field(slot : Int32) : Int32?
          vtable = @pos - read(@pos, Int32)
          entry = 4 + slot * 2
          return nil if entry >= read(vtable, UInt16)
          offset = read(vtable + entry, UInt16)
          offset == 0 ? nil : @pos + offset
        end

        private def target(at : Int32) : Int32
          at + read(at, UInt32).to_i32
        end

        private def read(at : Int32, type : T.class) : T forall T
          raise IndexError.new if at < 0
          IO::ByteFormat::LittleEndian.decode(T, @data[at, sizeof(T)])
        end
      end
    end
  end
end
