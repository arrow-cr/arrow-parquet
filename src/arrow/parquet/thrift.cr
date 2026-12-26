require "arrow-array"

module Arrow
  module Parquet
    # :nodoc:
    module Thrift
      # Compact protocol wire types
      STOP          =  0_u8
      BOOLEAN_TRUE  =  1_u8
      BOOLEAN_FALSE =  2_u8
      BYTE          =  3_u8
      I16           =  4_u8
      I32           =  5_u8
      I64           =  6_u8
      DOUBLE        =  7_u8
      BINARY        =  8_u8
      LIST          =  9_u8
      SET           = 10_u8
      MAP           = 11_u8
      STRUCT        = 12_u8

      # Streaming encoder for Apache Thrift Compact Protocol (`TCompactProtocol`).
      #
      # Maintains a nested field-ID delta stack so structs can be written without
      # intermediate allocations.
      class Writer
        @io : IO
        @last_field_stack = uninitialized StaticArray(Int16, 16)
        @stack_depth : Int32 = 0
        @overflow_stack : Array(Int16)? = nil
        @last_field_id : Int16 = 0_i16

        def initialize(@io : IO)
        end

        def write_struct_begin : Nil
          if @stack_depth < 16
            @last_field_stack[@stack_depth] = @last_field_id
          else
            (@overflow_stack ||= [] of Int16) << @last_field_id
          end
          @stack_depth += 1
          @last_field_id = 0_i16
        end

        def write_struct_end : Nil
          @io.write_byte(STOP)
          @stack_depth -= 1
          @last_field_id = if @stack_depth < 16
                             @last_field_stack[@stack_depth]
                           else
                             @overflow_stack.not_nil!.pop
                           end
        end

        def write_field_header(field_id : Int16, wire_type : UInt8) : Nil
          delta = field_id - @last_field_id
          if delta > 0 && delta <= 15
            @io.write_byte(((delta.to_u8 << 4) | (wire_type & 0x0F_u8)))
          else
            @io.write_byte(wire_type & 0x0F_u8)
            write_zigzag_i32(field_id.to_i32)
          end
          @last_field_id = field_id
        end

        def write_bool_field(field_id : Int16, value : Bool) : Nil
          write_field_header(field_id, value ? BOOLEAN_TRUE : BOOLEAN_FALSE)
        end

        def write_i32_field(field_id : Int16, value : Int32) : Nil
          write_field_header(field_id, I32)
          write_zigzag_i32(value)
        end

        def write_i64_field(field_id : Int16, value : Int64) : Nil
          write_field_header(field_id, I64)
          write_zigzag_i64(value)
        end

        def write_string_field(field_id : Int16, value : String) : Nil
          write_binary_field(field_id, value.to_slice)
        end

        def write_binary_field(field_id : Int16, bytes : Bytes) : Nil
          write_field_header(field_id, BINARY)
          write_varint(bytes.size.to_u64)
          @io.write(bytes) if bytes.size > 0
        end

        def write_list_field_begin(field_id : Int16, elem_type : UInt8, size : Int32) : Nil
          write_field_header(field_id, LIST)
          if size < 15
            @io.write_byte(((size.to_u8 << 4) | (elem_type & 0x0F_u8)))
          else
            @io.write_byte(0xF0_u8 | (elem_type & 0x0F_u8))
            write_varint(size.to_u64)
          end
        end

        def write_struct_field_begin(field_id : Int16) : Nil
          write_field_header(field_id, STRUCT)
          write_struct_begin
        end

        def write_string_value(value : String) : Nil
          bytes = value.to_slice
          write_varint(bytes.size.to_u64)
          @io.write(bytes) if bytes.size > 0
        end

        def write_byte_value(value : Int8) : Nil
          @io.write_byte(value.to_u8!)
        end

        def write_bool_value(value : Bool) : Nil
          @io.write_byte(value ? BOOLEAN_TRUE : BOOLEAN_FALSE)
        end

        def write_binary_value(value : Bytes) : Nil
          write_varint(value.size.to_u64)
          @io.write(value)
        end

        def write_i64_value(value : Int64) : Nil
          write_zigzag_i64(value)
        end

        def write_i32_value(value : Int32) : Nil
          write_zigzag_i32(value)
        end

        def write_varint(value : UInt64) : Nil
          v = value
          loop do
            byte = (v & 0x7F_u64).to_u8
            v >>= 7
            if v != 0_u64
              @io.write_byte(byte | 0x80_u8)
            else
              @io.write_byte(byte)
              break
            end
          end
        end

        def write_zigzag_i32(value : Int32) : Nil
          zz = ((value.to_u32! << 1) ^ (value >> 31).to_u32!).to_u64
          write_varint(zz)
        end

        def write_zigzag_i64(value : Int64) : Nil
          zz = ((value.to_u64! << 1) ^ (value >> 63).to_u64!)
          write_varint(zz)
        end
      end

      # Streaming decoder for Apache Thrift Compact Protocol (`TCompactProtocol`).
      #
      # Maintains a nested field-ID delta stack and supports skipping arbitrary
      # unknown fields via `#skip` for forward compatibility with other Parquet engines.
      class Reader
        # Maximum struct and collection nesting, so that crafted input cannot
        # overflow the stack. Parquet metadata nests fewer than 10 levels.
        MAX_DEPTH = 64
        # Maximum length of a single string or binary value (64 MiB).
        MAX_BINARY_BYTES = 64_u64 * 1024 * 1024

        @io : IO
        @last_field_stack = uninitialized StaticArray(Int16, 16)
        @stack_depth : Int32 = 0
        @overflow_stack : Array(Int16)? = nil
        @last_field_id : Int16 = 0_i16

        def initialize(@io : IO)
        end

        def read_struct(&) : Nil
          raise Error.new("Thrift structs are nested too deeply") if @stack_depth >= MAX_DEPTH
          if @stack_depth < 16
            @last_field_stack[@stack_depth] = @last_field_id
          else
            (@overflow_stack ||= [] of Int16) << @last_field_id
          end
          @stack_depth += 1
          @last_field_id = 0_i16
          begin
            loop do
              header = read_byte
              break if header == STOP

              wire_type = header & 0x0F_u8
              delta = (header >> 4).to_i16
              field_id = if delta == 0
                           read_zigzag_i32.to_i16
                         else
                           @last_field_id + delta
                         end
              @last_field_id = field_id
              yield field_id, wire_type
            end
          ensure
            @stack_depth -= 1
            @last_field_id = if @stack_depth < 16
                               @last_field_stack[@stack_depth]
                             else
                               @overflow_stack.not_nil!.pop
                             end
          end
        end

        def read_byte_val : Int8
          read_byte.to_i8!
        end

        def read_i16 : Int16
          read_zigzag_i32.to_i16
        end

        def read_i32 : Int32
          read_zigzag_i32
        end

        def read_i64 : Int64
          read_zigzag_i64
        end

        # Reads a boolean inside a collection, which takes a byte of its own.
        def read_bool_value : Bool
          read_byte == BOOLEAN_TRUE
        end

        def read_binary : Bytes
          len = read_varint
          return Bytes.empty if len == 0
          io = @io
          limit = io.is_a?(IO::Memory) ? (io.bytesize - io.pos).to_u64 : MAX_BINARY_BYTES
          raise Error.new("Thrift binary length #{len} exceeds #{limit} available bytes") if len > limit
          buf = Bytes.new(len)
          @io.read_fully(buf)
          buf
        end

        def read_string : String
          String.new(read_binary)
        end

        def read_list_header : {UInt8, Int32}
          header = read_byte
          size = (header >> 4).to_i32
          elem_type = header & 0x0F_u8
          size = read_varint.to_i32 if size == 15
          {elem_type, size}
        end

        def read_varint : UInt64
          result = 0_u64
          shift = 0
          loop do
            b = read_byte
            result |= ((b & 0x7F_u8).to_u64 << shift)
            break if (b & 0x80_u8) == 0_u8
            shift += 7
            raise Error.new("Thrift varint overflow") if shift > 63
          end
          result
        end

        def read_zigzag_i32 : Int32
          n = read_varint.to_u32
          ((n >> 1).to_i32) ^ -((n & 1_u32).to_i32)
        end

        def read_zigzag_i64 : Int64
          n = read_varint
          ((n >> 1).to_i64) ^ -((n & 1_u64).to_i64)
        end

        # Skips any unknown Thrift field cleanly for forward compatibility with
        # Parquet files written by other engines (Spark, DuckDB, Arrow C++, etc.).
        def skip(wire_type : UInt8, depth : Int32 = 0) : Nil
          raise Error.new("Thrift collections are nested too deeply") if depth >= MAX_DEPTH
          case wire_type
          when BOOLEAN_TRUE, BOOLEAN_FALSE
            # value encoded in wire_type
          when BYTE
            read_byte
          when I16, I32
            read_zigzag_i32
          when I64
            read_zigzag_i64
          when DOUBLE
            buf = uninitialized UInt8[8]
            @io.read_fully(buf.to_slice)
          when BINARY
            read_binary
          when STRUCT
            read_struct { |_, wt| skip(wt, depth + 1) }
          when LIST, SET
            et, sz = read_list_header
            sz.times { skip_element(et, depth + 1) }
          when MAP
            sz = read_varint.to_i32
            if sz > 0
              kv = read_byte
              kt = (kv >> 4) & 0x0F_u8
              vt = kv & 0x0F_u8
              sz.times do
                skip_element(kt, depth + 1)
                skip_element(vt, depth + 1)
              end
            end
          else
            raise Error.new("Unknown Thrift Compact wire type: #{wire_type}")
          end
        end

        # Unlike a boolean field, a boolean inside a collection takes one byte.
        private def skip_element(wire_type : UInt8, depth : Int32) : Nil
          if wire_type == BOOLEAN_TRUE || wire_type == BOOLEAN_FALSE
            read_byte
          else
            skip(wire_type, depth)
          end
        end

        private def read_byte : UInt8
          @io.read_byte || raise Error.new("Unexpected EOF in Thrift Compact stream")
        end
      end
    end

    # :nodoc:
    alias ThriftCompact = Thrift
  end
end
