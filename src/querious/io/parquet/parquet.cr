require "compress/gzip"
require "json"
require "./metadata"
require "querious-engine"

module Querious
  module IOFormat
    module Parquet
      # RLE / Bit-Packed Hybrid encoder & decoder for Parquet definition levels
      # (bit_width = 1 for flat nullable columns, per Parquet format specification).
      module RleDefLevels
        extend self

        # Writes 4-byte LE length prefix + RLE-encoded definition levels (`1` = valid, `0` = null).
        def encode(col : Columnar::ColumnArray, io : IO) : Nil
          len = col.length
          payload = IO::Memory.new
          if len > 0
            if col.null_count == 0
              write_rle_run(payload, len, 1_u8)
            elsif col.null_count == len
              write_rle_run(payload, len, 0_u8)
            else
              cur_val = col.valid?(0) ? 1_u8 : 0_u8
              run_len = 1
              (1...len).each do |i|
                v = col.valid?(i) ? 1_u8 : 0_u8
                if v == cur_val
                  run_len += 1
                else
                  write_rle_run(payload, run_len, cur_val)
                  cur_val = v
                  run_len = 1
                end
              end
              write_rle_run(payload, run_len, cur_val)
            end
          end

          bytes = payload.to_slice
          io.write_bytes(bytes.size.to_i32, IO::ByteFormat::LittleEndian)
          io.write(bytes) if bytes.size > 0
        end

        # Decodes 4-byte LE length-prefixed RLE / Bit-Packed definition levels into a `ValidityBitmap?`.
        # Returns `{validity_bitmap, non_null_count}`.
        def decode(io : IO, num_values : Int32, pool : Columnar::MemoryPool) : {Columnar::ValidityBitmap?, Int32}
          byte_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          raw = Bytes.new(byte_len)
          io.read_fully(raw) if byte_len > 0

          r = IO::Memory.new(raw, writable: false)
          vb = Columnar::ValidityBitmapBuilder.new(num_values, pool: pool)
          decoded = 0
          valid_count = 0

          begin
            while decoded < num_values && r.pos < byte_len
              header = read_uvarint(r)
              if (header & 1_u64) == 0_u64
                # RLE run: count = header >> 1, followed by 1 byte value (bit_width = 1)
                count = (header >> 1).to_i32
                val = (r.read_byte || 0_u8) != 0_u8
                take = Math.min(count, num_values - decoded)
                take.times do
                  vb.append(val)
                  valid_count += 1 if val
                end
                decoded += take
              else
                # Bit-packed run: (header >> 1) groups of 8 values
                groups = (header >> 1).to_i32
                groups.times do
                  byte = r.read_byte || 0_u8
                  8.times do |bit|
                    break if decoded >= num_values
                    val = ((byte >> bit) & 1_u8) != 0_u8
                    vb.append(val)
                    valid_count += 1 if val
                    decoded += 1
                  end
                end
              end
            end

            {vb.finish, valid_count}
          rescue ex
            vb.release
            raise ex
          end
        end

        private def write_rle_run(io : IO, count : Int32, value : UInt8) : Nil
          write_uvarint(io, (count.to_u64 << 1))
          io.write_byte(value)
        end

        private def write_uvarint(io : IO, v : UInt64) : Nil
          n = v
          loop do
            b = (n & 0x7F_u64).to_u8
            n >>= 7
            if n != 0_u64
              io.write_byte(b | 0x80_u8)
            else
              io.write_byte(b)
              break
            end
          end
        end

        private def read_uvarint(io : IO) : UInt64
          res = 0_u64
          shift = 0
          loop do
            b = io.read_byte || raise Error.new("Unexpected EOF in RLE varint")
            res |= ((b & 0x7F_u8).to_u64 << shift)
            break if (b & 0x80_u8) == 0_u8
            shift += 7
          end
          res
        end
      end

      # PLAIN encoding/decoding + column min/max statistics computation.
      module PlainCodec
        extend self

        def encode_column(col : Columnar::ColumnArray, io : IO) : ColumnStatistics
          len = col.length
          null_c = col.null_count.to_i64
          case col
          when Columnar::Int8Array
            encode_int_as_i32_stats(col, io, null_c)
          when Columnar::Int16Array
            encode_int_as_i32_stats(col, io, null_c)
          when Columnar::Int32Array
            encode_prim_stats(col, Int32, io, null_c)
          when Columnar::Int64Array
            encode_prim_stats(col, Int64, io, null_c)
          when Columnar::UInt8Array
            encode_int_as_i32_stats(col, io, null_c)
          when Columnar::UInt16Array
            encode_int_as_i32_stats(col, io, null_c)
          when Columnar::UInt32Array
            encode_u32_as_i32_stats(col, io, null_c)
          when Columnar::UInt64Array
            encode_u64_as_i64_stats(col, io, null_c)
          when Columnar::Float32Array
            encode_prim_stats(col, Float32, io, null_c)
          when Columnar::Float64Array
            encode_prim_stats(col, Float64, io, null_c)
          when Columnar::ListArray
            encode_list_as_json(col, io, null_c)
          when Columnar::BooleanArray
            # PLAIN boolean = bit-packed non-null values (LSB first)
            cur_byte = 0_u8
            bit_pos = 0
            min_b : Bool? = nil
            max_b : Bool? = nil
            len.times do |i|
              next if col.null?(i)
              v = col.raw_value(i)
              min_b = v if min_b.nil? || (!v && min_b)
              max_b = v if max_b.nil? || (v && !max_b)
              cur_byte |= (1_u8 << bit_pos) if v
              bit_pos += 1
              if bit_pos == 8
                io.write_byte(cur_byte)
                cur_byte = 0_u8
                bit_pos = 0
              end
            end
            io.write_byte(cur_byte) if bit_pos > 0
            ColumnStatistics.new(
              min_b.nil? ? nil : Bytes[min_b ? 1_u8 : 0_u8],
              max_b.nil? ? nil : Bytes[max_b ? 1_u8 : 0_u8],
              null_c
            )
          when Columnar::Utf8ViewArray
            min_s : Bytes? = nil
            max_s : Bytes? = nil
            len.times do |i|
              next if col.null?(i)
              bytes = col.raw_bytes(i)
              io.write_bytes(bytes.size.to_i32, IO::ByteFormat::LittleEndian)
              io.write(bytes) if bytes.size > 0
              if min_s.nil? || compare_bytes(bytes, min_s.not_nil!) < 0
                min_s = copy_bytes(bytes)
              end
              if max_s.nil? || compare_bytes(bytes, max_s.not_nil!) > 0
                max_s = copy_bytes(bytes)
              end
            end
            ColumnStatistics.new(min_s, max_s, null_c)
          else
            raise UnsupportedError.new("Parquet PLAIN encoder does not support #{col.class}")
          end
        end

        def decode_column(
          io : IO,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::ColumnArray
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
            words = Columnar::ValidityBitmap.words_for_bits(num_values)
            val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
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
            Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, num_values), validity, num_values)
          when .utf8_view?
            builder = Columnar::Utf8ViewArrayBuilder.new(num_values, pool: pool)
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
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          else
            raise UnsupportedError.new("Parquet PLAIN decoder does not support #{dt}")
          end
        end

        private def encode_int_as_i32_stats(
          col : Columnar::PrimitiveArray(T),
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
          col : Columnar::UInt32Array,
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
          col : Columnar::UInt64Array,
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
          col : Columnar::ListArray,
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
                  when Columnar::UInt64Array   then sb << vals.raw_value(idx)
                  when Columnar::Int64Array    then sb << vals.raw_value(idx)
                  when Columnar::Float64Array  then sb << vals.raw_value(idx)
                  when Columnar::Utf8ViewArray then vals[idx].to_json(sb)
                  else                              sb << "null"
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
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::PrimitiveArray(T) forall T
          buf = Columnar::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
          ptr = buf.as_ptr(T)
          begin
            num_values.times do |i|
              next if validity && validity.null?(i)
              raw = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
              ptr[i] = T.new!(raw)
            end
            Columnar::PrimitiveArray(T).new(buf, num_values, validity, dt)
          rescue ex
            buf.release
            raise ex
          end
        end

        private def decode_list_from_json(
          io : IO,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::ListArray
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
            Columnar::ListArray.from_uint64_lists(lists, pool: pool, element_name: elem_name)
          when .float64?
            lists = raw_strings.map do |s|
              if s
                parsed = JSON.parse(s).as_a
                parsed.map { |el| el.as_f? || el.as_i64.to_f64 }
              else
                nil
              end
            end
            Columnar::ListArray.from_float64_lists(lists, pool: pool, element_name: elem_name)
          when .int64?
            lists = raw_strings.map do |s|
              s ? JSON.parse(s).as_a.map(&.as_i64) : nil
            end
            Columnar::ListArray.from_int64_lists(lists, pool: pool)
          else
            lists = raw_strings.map do |s|
              s ? JSON.parse(s).as_a.map(&.to_s) : nil
            end
            Columnar::ListArray.from_utf8_lists(lists, pool: pool)
          end
        end

        private def encode_prim_stats(
          col : Columnar::PrimitiveArray(T),
          type : T.class,
          io : IO,
          null_count : Int64,
        ) : ColumnStatistics forall T
          min_v : T? = nil
          max_v : T? = nil
          ptr = col.values_ptr
          col.length.times do |i|
            next if col.null?(i)
            v = ptr[i]
            io.write_bytes(v, IO::ByteFormat::LittleEndian)
            {% if T == Float32 || T == Float64 %}
              next if v.nan?
            {% end %}
            min_v = v if min_v.nil? || v < min_v
            max_v = v if max_v.nil? || v > max_v
          end
          ColumnStatistics.new(
            min_v.nil? ? nil : encode_scalar_bytes(min_v),
            max_v.nil? ? nil : encode_scalar_bytes(max_v),
            null_count
          )
        end

        private def decode_prim(
          io : IO,
          type : T.class,
          dt : Columnar::DataType,
          num_values : Int32,
          validity : Columnar::ValidityBitmap?,
          pool : Columnar::MemoryPool,
        ) : Columnar::PrimitiveArray(T) forall T
          buf = Columnar::AlignedBuffer.allocate(num_values * sizeof(T), pool: pool, zero: true)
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
            Columnar::PrimitiveArray(T).new(buf, num_values, validity, dt)
          rescue ex
            buf.release
            raise ex
          end
        end

        private def encode_scalar_bytes(v : T) : Bytes forall T
          io = IO::Memory.new(sizeof(T))
          io.write_bytes(v, IO::ByteFormat::LittleEndian)
          io.to_slice
        end

        private def copy_bytes(src : Bytes) : Bytes
          copy = Bytes.new(src.size)
          src.copy_to(copy)
          copy
        end

        private def compare_bytes(a : Bytes, b : Bytes) : Int32
          min_len = Math.min(a.size, b.size)
          if min_len > 0
            c = Columnar::AlignedLibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), min_len.to_u64)
            return c if c != 0
          end
          a.size <=> b.size
        end
      end

      # Evaluates pushed-down predicates against Parquet `RowGroupMeta` min/max
      # statistics to prune entire row groups before reading any page bytes.
      module RowGroupPruner
        extend self

        # Returns `true` if the row group can be safely skipped (provably zero matches).
        def can_prune?(
          rg : RowGroupMeta,
          schema : Columnar::Schema,
          filters : Array(LogicalExpr),
        ) : Bool
          filters.any? { |f| filter_prunes_rg?(rg, schema, f) }
        end

        private def filter_prunes_rg?(
          rg : RowGroupMeta,
          schema : Columnar::Schema,
          expr : LogicalExpr,
        ) : Bool
          return false unless expr.is_a?(BinaryExpr) && expr.op.comparison?
          return false unless expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)

          col_name = expr.left.as(ColumnExpr).name
          lit = expr.right.as(LiteralExpr).value
          return false if lit.null?

          col_idx = schema.index_of?(col_name)
          return false unless col_idx
          stats = rg.columns[col_idx].statistics
          return false unless stats
          min_b = stats.min_value
          max_b = stats.max_value
          return false unless min_b && max_b

          dt = schema[col_idx].data_type
          case dt.kind
          when .int64?, .timestamp?, .duration?
            rg_min = IO::ByteFormat::LittleEndian.decode(Int64, min_b)
            rg_max = IO::ByteFormat::LittleEndian.decode(Int64, max_b)
            val = lit.cast_to(Columnar::DataType.int64).value.as(Int64)
            prune_range?(rg_min, rg_max, val, expr.op)
          when .int32?, .date32?
            rg_min = IO::ByteFormat::LittleEndian.decode(Int32, min_b)
            rg_max = IO::ByteFormat::LittleEndian.decode(Int32, max_b)
            val = lit.cast_to(Columnar::DataType.int32).value.as(Int32)
            prune_range?(rg_min, rg_max, val, expr.op)
          when .float64?
            rg_min = IO::ByteFormat::LittleEndian.decode(Float64, min_b)
            rg_max = IO::ByteFormat::LittleEndian.decode(Float64, max_b)
            val = lit.cast_to(Columnar::DataType.float64).value.as(Float64)
            prune_range?(rg_min, rg_max, val, expr.op)
          when .utf8_view?
            rg_min = String.new(min_b)
            rg_max = String.new(max_b)
            val = lit.value.as?(String)
            return false unless val
            prune_range?(rg_min, rg_max, val, expr.op)
          else
            false
          end
        rescue CastError
          false
        end

        private def prune_range?(rg_min, rg_max, val, op : BinaryOp) : Bool
          case op
          when .eq?  then val < rg_min || val > rg_max
          when .lt?  then rg_min >= val
          when .lte? then rg_min > val
          when .gt?  then rg_max <= val
          when .gte? then rg_max < val
          else            false
          end
        end
      end

      struct WriterOptions
        getter compression : Compression
        getter row_group_size : Int32

        def initialize(
          @compression : Compression = Compression::Gzip,
          @row_group_size : Int32 = 65_536,
        )
        end
      end

      # Spec-compliant Apache Parquet 1.0 streaming writer.
      class Writer
        def self.write_stream(
          stream : RecordBatchStream,
          io : IO,
          pool : Columnar::MemoryPool,
          options : WriterOptions = WriterOptions.new,
        ) : Int64
          schema = stream.schema
          io.write(MAGIC)

          row_groups = [] of RowGroupMeta
          total_rows = 0_i64
          buffered = [] of Columnar::RecordBatch
          buffered_rows = 0

          begin
            stream.each_batch do |batch|
              if batch.empty?
                batch.release
                next
              end
              buffered << batch
              buffered_rows += batch.row_count
              if buffered_rows >= options.row_group_size
                rg = write_row_group(io, buffered, schema, pool, options)
                row_groups << rg
                total_rows += rg.num_rows
                buffered.each(&.release)
                buffered.clear
                buffered_rows = 0
              end
            end

            unless buffered.empty?
              rg = write_row_group(io, buffered, schema, pool, options)
              row_groups << rg
              total_rows += rg.num_rows
              buffered.each(&.release)
              buffered.clear
            end
          ensure
            buffered.each(&.release)
          end

          # Build SchemaElement tree: root element + leaf column elements
          schema_elems = [SchemaElement.new("schema", num_children: schema.size)]
          schema.fields.each { |f| schema_elems << SchemaElement.from_querious_field(f) }

          meta = FileMetaData.new(schema_elems, total_rows, row_groups)
          footer_io = IO::Memory.new
          meta.write_thrift(ThriftCompact::Writer.new(footer_io))
          footer_bytes = footer_io.to_slice

          io.write(footer_bytes)
          io.write_bytes(footer_bytes.size.to_i32, IO::ByteFormat::LittleEndian)
          io.write(MAGIC)

          total_rows
        end

        private def self.write_row_group(
          io : IO,
          chunks : Array(Columnar::RecordBatch),
          schema : Columnar::Schema,
          pool : Columnar::MemoryPool,
          options : WriterOptions,
        ) : RowGroupMeta
          dense = Columnar::Kernels.concat_batches(chunks, schema, pool)
          begin
            col_metas = Array(ColumnChunkMeta).new(schema.size)
            total_uncompressed = 0_i64

            schema.fields.each_with_index do |field, idx|
              col = dense[idx]
              se = SchemaElement.from_querious_field(field)
              page_offset = io.pos.to_i64

              raw_page = IO::Memory.new
              if field.nullable?
                RleDefLevels.encode(col, raw_page)
              end
              stats = PlainCodec.encode_column(col, raw_page)
              uncompressed_bytes = raw_page.to_slice

              compressed_bytes = compress(uncompressed_bytes, options.compression)

              header = PageHeader.new(
                uncompressed_page_size: uncompressed_bytes.size,
                compressed_page_size: compressed_bytes.size,
                num_values: col.length,
                encoding: Encoding::Plain,
                def_level_encoding: Encoding::Rle,
                rep_level_encoding: Encoding::Rle,
              )
              header_io = IO::Memory.new
              header.write_thrift(ThriftCompact::Writer.new(header_io))
              header_bytes = header_io.to_slice

              io.write(header_bytes)
              io.write(compressed_bytes)

              chunk_uncomp = (header_bytes.size + uncompressed_bytes.size).to_i64
              chunk_comp = (header_bytes.size + compressed_bytes.size).to_i64
              total_uncompressed += chunk_uncomp

              col_metas << ColumnChunkMeta.new(
                physical_type: se.physical_type.not_nil!,
                encodings: [Encoding::Plain, Encoding::Rle],
                path_in_schema: [field.name],
                codec: options.compression,
                num_values: col.length.to_i64,
                total_uncompressed_size: chunk_uncomp,
                total_compressed_size: chunk_comp,
                data_page_offset: page_offset,
                statistics: stats,
              )
            end

            RowGroupMeta.new(col_metas, total_uncompressed, dense.row_count.to_i64)
          ensure
            dense.release
          end
        end

        private def self.compress(raw : Bytes, codec : Compression) : Bytes
          case codec
          when .uncompressed?
            raw
          when .gzip?
            buf = IO::Memory.new
            Compress::Gzip::Writer.open(buf) { |gz| gz.write(raw) }
            buf.to_slice
          else
            raise UnsupportedError.new("Parquet writer compression #{codec} not supported yet")
          end
        end
      end

      # Spec-compliant Apache Parquet footer & column-chunk reader.
      module Reader
        extend self

        def read_metadata(io : IO) : FileMetaData
          # Parquet layout: PAR1 ... [FileMetaData] [4-byte LE footer len] PAR1
          io.seek(-8, IO::Seek::End)
          footer_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          magic = Bytes.new(4)
          io.read_fully(magic)
          raise Error.new("Invalid Parquet trailing magic") unless magic == MAGIC

          io.seek(-(8 + footer_len), IO::Seek::End)
          footer_bytes = Bytes.new(footer_len)
          io.read_fully(footer_bytes)
          FileMetaData.read_thrift(ThriftCompact::Reader.new(IO::Memory.new(footer_bytes, writable: false)))
        end

        def read_column_chunk(
          io : IO,
          chunk : ColumnChunkMeta,
          field : Columnar::Field,
          pool : Columnar::MemoryPool,
        ) : Columnar::ColumnArray
          io.seek(chunk.data_page_offset, IO::Seek::Set)
          header = PageHeader.read_thrift(ThriftCompact::Reader.new(io))
          raise UnsupportedError.new("Unsupported Parquet page type #{header.page_type}") unless header.page_type.data_page?

          comp_bytes = Bytes.new(header.compressed_page_size)
          io.read_fully(comp_bytes) if header.compressed_page_size > 0
          page_bytes = decompress(comp_bytes, chunk.codec, header.uncompressed_page_size)
          page_io = IO::Memory.new(page_bytes, writable: false)

          validity : Columnar::ValidityBitmap? = nil
          if field.nullable?
            validity, _ = RleDefLevels.decode(page_io, header.num_values, pool)
          end

          begin
            PlainCodec.decode_column(page_io, field.data_type, header.num_values, validity, pool)
          rescue ex
            validity.try(&.release)
            raise ex
          end
        end

        private def decompress(bytes : Bytes, codec : Compression, uncompressed_size : Int32) : Bytes
          case codec
          when .uncompressed?
            bytes
          when .gzip?
            buf = IO::Memory.new(uncompressed_size)
            Compress::Gzip::Reader.open(IO::Memory.new(bytes, writable: false)) do |gz|
              IO.copy(gz, buf)
            end
            buf.to_slice
          else
            raise UnsupportedError.new("Parquet reader compression #{codec} not supported yet")
          end
        end
      end

      # Parquet `TableProvider` with projection pushdown, limit pushdown, and
      # row-group min/max statistics pruning.
      class ParquetTable
        include TableProvider

        getter store : IOStore::ObjectStore
        getter path : String
        getter metadata : FileMetaData
        getter schema : Columnar::Schema

        def initialize(@store : IOStore::ObjectStore, @path : String)
          @metadata = @store.open_read(@path) { |io| Reader.read_metadata(io) }
          @schema = @metadata.to_querious_schema
        end

        def boundedness : Boundedness
          Boundedness::Bounded
        end

        def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
          filters.map do |f|
            if f.is_a?(BinaryExpr) && f.op.comparison? && f.left.is_a?(ColumnExpr) && f.right.is_a?(LiteralExpr)
              FilterPushdown::Inexact
            else
              FilterPushdown::Unsupported
            end
          end
        end

        def scan(
          projection : Array(Int32)?,
          filters : Array(LogicalExpr),
          fetch : Int64?,
        ) : ExecutionPlan
          ParquetScanExec.new(@store, @path, @metadata, @schema, projection, filters, fetch)
        end
      end

      class ParquetScanExec < ExecutionPlan
        getter store : IOStore::ObjectStore
        getter path : String
        getter metadata : FileMetaData
        getter full_schema : Columnar::Schema
        getter schema : Columnar::Schema
        getter projection : Array(Int32)?
        getter filters : Array(LogicalExpr)
        getter fetch : Int64?
        getter pruned_row_groups : Int32

        @active_row_groups : Array(RowGroupMeta)

        def initialize(
          @store : IOStore::ObjectStore,
          @path : String,
          @metadata : FileMetaData,
          @full_schema : Columnar::Schema,
          @projection : Array(Int32)? = nil,
          @filters : Array(LogicalExpr) = [] of LogicalExpr,
          @fetch : Int64? = nil,
        )
          @schema = if proj = @projection
                      @full_schema.project(proj)
                    else
                      @full_schema
                    end
          @active_row_groups = [] of RowGroupMeta
          pruned = 0
          @metadata.row_groups.each do |rg|
            if RowGroupPruner.can_prune?(rg, @full_schema, @filters)
              pruned += 1
            else
              @active_row_groups << rg
            end
          end
          @pruned_row_groups = pruned
        end

        def boundedness : Boundedness
          Boundedness::Bounded
        end

        def children : Array(ExecutionPlan)
          [] of ExecutionPlan
        end

        def execute(partition : Int32, context : TaskContext) : RecordBatchStream
          col_indices = @projection || (0...@full_schema.size).to_a
          pool = context.memory_pool
          store = @store
          path = @path
          rgs = @active_row_groups
          full_schema = @full_schema
          out_schema = @schema
          fetch = @fetch

          ChannelBatchStream.spawn(out_schema, context) do |sender|
            emitted = 0_i64
            store.open_read(path) do |io|
              rgs.each do |rg|
                break if sender.cancelled?
                break if fetch && emitted >= fetch

                cols = Array(Columnar::ColumnArray).new(col_indices.size)
                begin
                  col_indices.each do |ci|
                    cols << Reader.read_column_chunk(io, rg.columns[ci], full_schema[ci], pool)
                  end
                  batch = Columnar::RecordBatch.new(out_schema, cols, rg.num_rows.to_i32, nil)
                rescue ex
                  cols.each(&.release)
                  raise ex
                end

                if fetch
                  rem = (fetch - emitted).to_i32
                  if batch.row_count > rem
                    sliced = batch.slice(0, rem)
                    batch.release
                    batch = sliced
                  end
                end

                emitted += batch.row_count
                break unless sender.send(batch)
              end
            end
            sender.send(Watermark::MAX)
          end
        end

        def describe(io : IO, indent : Int32 = 0) : Nil
          parts = ["ParquetScanExec: #{@path.inspect} row_groups=#{@active_row_groups.size}/#{@metadata.row_groups.size}"]
          parts << "pruned=#{@pruned_row_groups}" if @pruned_row_groups > 0
          if proj = @projection
            parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
          end
          if f = @fetch
            parts << "fetch=#{f}"
          end
          write_line(io, indent, parts.join(' '))
        end
      end
    end
  end
end
