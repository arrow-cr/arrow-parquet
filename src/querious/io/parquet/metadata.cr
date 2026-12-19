require "./thrift"
require "querious-columnar"

module Querious
  module IOFormat
    module Parquet
      MAGIC = "PAR1".to_slice

      # Parquet physical types (parquet.thrift `enum Type`)
      enum PhysicalType : Int32
        Boolean           = 0
        Int32             = 1
        Int64             = 2
        Int96             = 3
        Float             = 4
        Double            = 5
        ByteArray         = 6
        FixedLenByteArray = 7
      end

      # Parquet legacy ConvertedType (parquet.thrift `enum ConvertedType`)
      enum ConvertedType : Int32
        Utf8            =  0
        Date            =  6
        TimestampMillis =  9
        TimestampMicros = 10
        UInt8           = 11
        UInt16          = 12
        UInt32          = 13
        UInt64          = 14
        Int8            = 15
        Int16           = 16
        Int32           = 17
        Int64           = 18
      end

      # Parquet field repetition (parquet.thrift `enum FieldRepetitionType`)
      enum Repetition : Int32
        Required = 0
        Optional = 1
        Repeated = 2
      end

      # Parquet encodings (parquet.thrift `enum Encoding`)
      enum Encoding : Int32
        Plain           = 0
        PlainDictionary = 2
        Rle             = 3
        BitPacked       = 4
        RleDictionary   = 8
      end

      # Parquet compression codecs (parquet.thrift `enum CompressionCodec`)
      enum Compression : Int32
        Uncompressed = 0
        Snappy       = 1
        Gzip         = 2
        Lzo          = 3
        Brotli       = 4
        Lz4          = 5
        Zstd         = 6
      end

      enum PageType : Int32
        DataPage       = 0
        IndexPage      = 1
        DictionaryPage = 2
        DataPageV2     = 3
      end

      # Parquet Bloom filter algorithm union field IDs (parquet.thrift `union BloomFilterAlgorithm`)
      enum BloomFilterAlgorithm : Int32
        Unknown    = 0
        SplitBlock = 1
      end

      # Parquet Bloom filter hash strategy union field IDs (parquet.thrift `union BloomFilterHash`)
      enum BloomFilterHash : Int32
        Unknown = 0
        XxHash  = 1
      end

      # Parquet Bloom filter compression union field IDs (parquet.thrift `union BloomFilterCompression`)
      enum BloomFilterCompression : Int32
        Unknown      = 0
        Uncompressed = 1
      end

      # Apache Parquet `BloomFilterHeader` Thrift struct stored immediately before the raw SBBF bitset.
      struct BloomFilterHeader
        property num_bytes : Int32
        property algorithm : BloomFilterAlgorithm
        property hash : BloomFilterHash
        property compression : BloomFilterCompression

        def initialize(
          @num_bytes : Int32,
          @algorithm : BloomFilterAlgorithm = BloomFilterAlgorithm::SplitBlock,
          @hash : BloomFilterHash = BloomFilterHash::XxHash,
          @compression : BloomFilterCompression = BloomFilterCompression::Uncompressed,
        )
        end

        def supported? : Bool
          @algorithm.split_block? && @hash.xx_hash? && @compression.uncompressed?
        end

        def write_thrift(w : ThriftCompact::Writer) : Nil
          w.write_struct_begin
          w.write_i32_field(1_i16, @num_bytes)
          # field 2: BloomFilterAlgorithm union -> 1: SplitBlockAlgorithm {}
          w.write_struct_field_begin(2_i16)
          w.write_struct_field_begin(@algorithm.value.to_i16)
          w.write_struct_end
          w.write_struct_end
          # field 3: BloomFilterHash union -> 1: XxHash {}
          w.write_struct_field_begin(3_i16)
          w.write_struct_field_begin(@hash.value.to_i16)
          w.write_struct_end
          w.write_struct_end
          # field 4: BloomFilterCompression union -> 1: Uncompressed {}
          w.write_struct_field_begin(4_i16)
          w.write_struct_field_begin(@compression.value.to_i16)
          w.write_struct_end
          w.write_struct_end
          w.write_struct_end
        end

        def self.read_thrift(r : ThriftCompact::Reader) : BloomFilterHeader
          num_bytes = 0
          alg = BloomFilterAlgorithm::Unknown
          hash = BloomFilterHash::Unknown
          comp = BloomFilterCompression::Unknown

          r.read_struct do |fid, wt|
            case fid
            when 1 then num_bytes = r.read_i32
            when 2
              r.read_struct do |afid, awt|
                alg = BloomFilterAlgorithm.from_value?(afid.to_i32) || BloomFilterAlgorithm::Unknown
                r.skip(awt)
              end
            when 3
              r.read_struct do |hfid, hwt|
                hash = BloomFilterHash.from_value?(hfid.to_i32) || BloomFilterHash::Unknown
                r.skip(hwt)
              end
            when 4
              r.read_struct do |cfid, cwt|
                comp = BloomFilterCompression.from_value?(cfid.to_i32) || BloomFilterCompression::Unknown
                r.skip(cwt)
              end
            else
              r.skip(wt)
            end
          end

          new(num_bytes, alg, hash, comp)
        end
      end

      struct ColumnStatistics
        property min_value : Bytes?
        property max_value : Bytes?
        property null_count : Int64?

        def initialize(@min_value : Bytes? = nil, @max_value : Bytes? = nil, @null_count : Int64? = nil)
        end

        def write_thrift(w : ThriftCompact::Writer) : Nil
          w.write_struct_begin
          w.write_i64_field(3_i16, @null_count.not_nil!) if @null_count
          if max_v = @max_value
            w.write_binary_field(5_i16, max_v)
          end
          if min_v = @min_value
            w.write_binary_field(6_i16, min_v)
          end
          w.write_struct_end
        end

        def self.read_thrift(r : ThriftCompact::Reader) : ColumnStatistics
          min_v : Bytes? = nil
          max_v : Bytes? = nil
          legacy_min : Bytes? = nil
          legacy_max : Bytes? = nil
          null_c : Int64? = nil

          r.read_struct do |fid, wt|
            case fid
            when 1 then legacy_max = r.read_binary
            when 2 then legacy_min = r.read_binary
            when 3 then null_c = r.read_i64
            when 5 then max_v = r.read_binary
            when 6 then min_v = r.read_binary
            else        r.skip(wt)
            end
          end

          new(min_v || legacy_min, max_v || legacy_max, null_c)
        end
      end

      struct SchemaElement
        property physical_type : PhysicalType?
        property repetition : Repetition?
        property name : String
        property num_children : Int32?
        property converted_type : ConvertedType?
        property is_timestamp_nanos : Bool
        property is_timestamp_utc : Bool
        property logical_string : Bool
        property logical_date : Bool
        property logical_ts_unit : Columnar::TimeUnit?
        property logical_int_width : Int8?
        property logical_int_signed : Bool?

        def initialize(
          @name : String,
          @physical_type : PhysicalType? = nil,
          @repetition : Repetition? = nil,
          @num_children : Int32? = nil,
          @converted_type : ConvertedType? = nil,
          @is_timestamp_nanos : Bool = false,
          @is_timestamp_utc : Bool = true,
          @logical_string : Bool = false,
          @logical_date : Bool = false,
          @logical_ts_unit : Columnar::TimeUnit? = nil,
          @logical_int_width : Int8? = nil,
          @logical_int_signed : Bool? = nil,
        )
        end

        def write_thrift(w : ThriftCompact::Writer) : Nil
          w.write_struct_begin
          w.write_i32_field(1_i16, @physical_type.not_nil!.value) if @physical_type
          w.write_i32_field(3_i16, @repetition.not_nil!.value) if @repetition
          w.write_string_field(4_i16, @name)
          w.write_i32_field(5_i16, @num_children.not_nil!) if @num_children
          w.write_i32_field(6_i16, @converted_type.not_nil!.value) if @converted_type
          if @is_timestamp_nanos
            # LogicalType union (field 10) -> TimestampType (field 8) -> isAdjustedToUTC (1), unit (2) -> NANOS (3)
            w.write_struct_field_begin(10_i16)
            w.write_struct_field_begin(8_i16)
            w.write_bool_field(1_i16, @is_timestamp_utc)
            w.write_struct_field_begin(2_i16)
            w.write_struct_field_begin(3_i16) # NanoSeconds empty struct
            w.write_struct_end
            w.write_struct_end
            w.write_struct_end
            w.write_struct_end
          end
          w.write_struct_end
        end

        def self.read_thrift(r : ThriftCompact::Reader) : SchemaElement
          name = ""
          pt : PhysicalType? = nil
          rep : Repetition? = nil
          nc : Int32? = nil
          ct : ConvertedType? = nil
          ts_nanos = false
          ts_utc = true
          logical_string = false
          logical_date = false
          logical_ts_unit : Columnar::TimeUnit? = nil
          logical_int_width : Int8? = nil
          logical_int_signed : Bool? = nil

          r.read_struct do |fid, wt|
            case fid
            when 1 then pt = PhysicalType.from_value(r.read_i32)
            when 3 then rep = Repetition.from_value(r.read_i32)
            when 4 then name = r.read_string
            when 5 then nc = r.read_i32
            when 6
              raw_ct = r.read_i32
              ct = ConvertedType.from_value?(raw_ct)
            when 10
              # LogicalType union
              r.read_struct do |lt_fid, lt_wt|
                case lt_fid
                when 1 # StringType
                  logical_string = true
                  r.skip(lt_wt)
                when 6 # DateType
                  logical_date = true
                  r.skip(lt_wt)
                when 8 # TimestampType
                  r.read_struct do |ts_fid, ts_wt|
                    if ts_fid == 1
                      ts_utc = (ts_wt == ThriftCompact::BOOLEAN_TRUE)
                    elsif ts_fid == 2 # TimeUnit union
                      r.read_struct do |tu_fid, tu_wt|
                        case tu_fid
                        when 1 then logical_ts_unit = Columnar::TimeUnit::Millisecond
                        when 2 then logical_ts_unit = Columnar::TimeUnit::Microsecond
                        when 3
                          ts_nanos = true
                          logical_ts_unit = Columnar::TimeUnit::Nanosecond
                        end
                        r.skip(tu_wt)
                      end
                    else
                      r.skip(ts_wt)
                    end
                  end
                when 10 # IntType { 1: byte bitWidth, 2: bool isSigned }
                  r.read_struct do |int_fid, int_wt|
                    case int_fid
                    when 1 then logical_int_width = r.read_byte_val
                    when 2 then logical_int_signed = (int_wt == ThriftCompact::BOOLEAN_TRUE)
                    else        r.skip(int_wt)
                    end
                  end
                else
                  r.skip(lt_wt)
                end
              end
            else
              r.skip(wt)
            end
          end

          new(
            name, pt, rep, nc, ct, ts_nanos, ts_utc,
            logical_string, logical_date, logical_ts_unit, logical_int_width, logical_int_signed
          )
        end

        def to_querious_field : Columnar::Field
          nullable = @repetition != Repetition::Required
          dt = if @is_timestamp_nanos
                 Columnar::DataType.timestamp(Columnar::TimeUnit::Nanosecond, @is_timestamp_utc ? "UTC" : nil)
               elsif ts_unit = @logical_ts_unit
                 Columnar::DataType.timestamp(ts_unit, @is_timestamp_utc ? "UTC" : nil)
               elsif @logical_string
                 Columnar::DataType.utf8_view
               elsif @logical_date
                 Columnar::DataType.date32
               elsif (bw = @logical_int_width) && !(signed = @logical_int_signed).nil?
                 case {bw, signed}
                 when {8_i8, true}   then Columnar::DataType.int8
                 when {16_i8, true}  then Columnar::DataType.int16
                 when {32_i8, true}  then Columnar::DataType.int32
                 when {64_i8, true}  then Columnar::DataType.int64
                 when {8_i8, false}  then Columnar::DataType.uint8
                 when {16_i8, false} then Columnar::DataType.uint16
                 when {32_i8, false} then Columnar::DataType.uint32
                 when {64_i8, false} then Columnar::DataType.uint64
                 else                     physical_to_dt
                 end
               elsif ct = @converted_type
                 case ct
                 when .utf8?             then Columnar::DataType.utf8_view
                 when .date?             then Columnar::DataType.date32
                 when .timestamp_millis? then Columnar::DataType.timestamp(Columnar::TimeUnit::Millisecond)
                 when .timestamp_micros? then Columnar::DataType.timestamp(Columnar::TimeUnit::Microsecond)
                 when .int8?             then Columnar::DataType.int8
                 when .int16?            then Columnar::DataType.int16
                 when .int32?            then Columnar::DataType.int32
                 when .int64?            then Columnar::DataType.int64
                 when .u_int8?           then Columnar::DataType.uint8
                 when .u_int16?          then Columnar::DataType.uint16
                 when .u_int32?          then Columnar::DataType.uint32
                 when .u_int64?          then Columnar::DataType.uint64
                 else                         physical_to_dt
                 end
               else
                 physical_to_dt
               end
          Columnar::Field.new(@name, dt, nullable: nullable)
        end

        private def physical_to_dt : Columnar::DataType
          pt = @physical_type || raise UnsupportedError.new("Parquet leaf column #{@name.inspect} missing physical_type")
          case pt
          when .boolean?    then Columnar::DataType.boolean
          when .int32?      then Columnar::DataType.int32
          when .int64?      then Columnar::DataType.int64
          when .float?      then Columnar::DataType.float32
          when .double?     then Columnar::DataType.float64
          when .byte_array? then Columnar::DataType.binary_view
          else
            raise UnsupportedError.new("Unsupported Parquet physical type: #{@physical_type}")
          end
        end

        def self.from_querious_field(field : Columnar::Field) : SchemaElement
          rep = field.nullable? ? Repetition::Optional : Repetition::Required
          case field.data_type.kind
          when .boolean?     then new(field.name, PhysicalType::Boolean, rep)
          when .int8?        then new(field.name, PhysicalType::Int32, rep, converted_type: ConvertedType::Int8)
          when .int16?       then new(field.name, PhysicalType::Int32, rep, converted_type: ConvertedType::Int16)
          when .int32?       then new(field.name, PhysicalType::Int32, rep)
          when .int64?       then new(field.name, PhysicalType::Int64, rep)
          when .uint8?       then new(field.name, PhysicalType::Int32, rep, converted_type: ConvertedType::UInt8)
          when .uint16?      then new(field.name, PhysicalType::Int32, rep, converted_type: ConvertedType::UInt16)
          when .uint32?      then new(field.name, PhysicalType::Int32, rep, converted_type: ConvertedType::UInt32)
          when .uint64?      then new(field.name, PhysicalType::Int64, rep, converted_type: ConvertedType::UInt64)
          when .float32?     then new(field.name, PhysicalType::Float, rep)
          when .float64?     then new(field.name, PhysicalType::Double, rep)
          when .utf8_view?   then new(field.name, PhysicalType::ByteArray, rep, converted_type: ConvertedType::Utf8)
          when .binary_view? then new(field.name, PhysicalType::ByteArray, rep)
          when .date32?      then new(field.name, PhysicalType::Int32, rep, converted_type: ConvertedType::Date)
          when .timestamp?
            is_utc = !field.data_type.timezone.nil?
            case (field.data_type.time_unit || Columnar::TimeUnit::Nanosecond)
            when .millisecond? then new(field.name, PhysicalType::Int64, rep, converted_type: ConvertedType::TimestampMillis)
            when .microsecond? then new(field.name, PhysicalType::Int64, rep, converted_type: ConvertedType::TimestampMicros)
            else                    new(field.name, PhysicalType::Int64, rep, is_timestamp_nanos: true, is_timestamp_utc: is_utc)
            end
          when .list?
            new(field.name, PhysicalType::ByteArray, rep, converted_type: ConvertedType::Utf8)
          else
            raise UnsupportedError.new("Parquet writer does not support #{field.data_type}")
          end
        end
      end

      struct ColumnChunkMeta
        property physical_type : PhysicalType
        property encodings : Array(Encoding)
        property path_in_schema : Array(String)
        property codec : Compression
        property num_values : Int64
        property total_uncompressed_size : Int64
        property total_compressed_size : Int64
        property data_page_offset : Int64
        property statistics : ColumnStatistics?
        property dictionary_page_offset : Int64?
        property bloom_filter_offset : Int64?
        property bloom_filter_length : Int32?

        def initialize(
          @physical_type : PhysicalType,
          @encodings : Array(Encoding),
          @path_in_schema : Array(String),
          @codec : Compression,
          @num_values : Int64,
          @total_uncompressed_size : Int64,
          @total_compressed_size : Int64,
          @data_page_offset : Int64,
          @statistics : ColumnStatistics? = nil,
          @dictionary_page_offset : Int64? = nil,
          @bloom_filter_offset : Int64? = nil,
          @bloom_filter_length : Int32? = nil,
        )
        end

        def write_thrift(w : ThriftCompact::Writer) : Nil
          # ColumnChunk struct: field 2 = file_offset, field 3 = meta_data
          w.write_struct_begin
          w.write_i64_field(2_i16, @dictionary_page_offset || @data_page_offset)
          w.write_struct_field_begin(3_i16) # ColumnMetaData
          w.write_i32_field(1_i16, @physical_type.value)
          w.write_list_field_begin(2_i16, ThriftCompact::I32, @encodings.size)
          @encodings.each { |e| w.write_i32_value(e.value) }
          w.write_list_field_begin(3_i16, ThriftCompact::BINARY, @path_in_schema.size)
          @path_in_schema.each { |p| w.write_string_value(p) }
          w.write_i32_field(4_i16, @codec.value)
          w.write_i64_field(5_i16, @num_values)
          w.write_i64_field(6_i16, @total_uncompressed_size)
          w.write_i64_field(7_i16, @total_compressed_size)
          w.write_i64_field(9_i16, @data_page_offset)
          if dict_off = @dictionary_page_offset
            w.write_i64_field(11_i16, dict_off)
          end
          if st = @statistics
            w.write_field_header(12_i16, ThriftCompact::STRUCT)
            st.write_thrift(w)
          end
          if bf_off = @bloom_filter_offset
            w.write_i64_field(14_i16, bf_off)
          end
          if bf_len = @bloom_filter_length
            w.write_i32_field(15_i16, bf_len)
          end
          w.write_struct_end # ColumnMetaData
          w.write_struct_end # ColumnChunk
        end

        def self.read_thrift(r : ThriftCompact::Reader) : ColumnChunkMeta
          pt = PhysicalType::Int64
          encs = [] of Encoding
          path = [] of String
          codec = Compression::Uncompressed
          num_vals = 0_i64
          uncomp = 0_i64
          comp = 0_i64
          offset = 0_i64
          dict_offset : Int64? = nil
          stats : ColumnStatistics? = nil
          bf_offset : Int64? = nil
          bf_length : Int32? = nil

          r.read_struct do |fid, wt|
            if fid == 3 # meta_data
              r.read_struct do |mfid, mwt|
                case mfid
                when 1 then pt = PhysicalType.from_value(r.read_i32)
                when 2
                  _, sz = r.read_list_header
                  sz.times { encs << (Encoding.from_value?(r.read_i32) || Encoding::Plain) }
                when 3
                  _, sz = r.read_list_header
                  sz.times { path << r.read_string }
                when  4 then codec = Compression.from_value(r.read_i32)
                when  5 then num_vals = r.read_i64
                when  6 then uncomp = r.read_i64
                when  7 then comp = r.read_i64
                when  9 then offset = r.read_i64
                when 11 then dict_offset = r.read_i64
                when 12 then stats = ColumnStatistics.read_thrift(r)
                when 14 then bf_offset = r.read_i64
                when 15 then bf_length = r.read_i32
                else         r.skip(mwt)
                end
              end
            else
              r.skip(wt)
            end
          end

          new(pt, encs, path, codec, num_vals, uncomp, comp, offset, stats, dict_offset, bf_offset, bf_length)
        end
      end

      struct RowGroupMeta
        property columns : Array(ColumnChunkMeta)
        property total_byte_size : Int64
        property num_rows : Int64

        def initialize(@columns : Array(ColumnChunkMeta), @total_byte_size : Int64, @num_rows : Int64)
        end

        def write_thrift(w : ThriftCompact::Writer) : Nil
          w.write_struct_begin
          w.write_list_field_begin(1_i16, ThriftCompact::STRUCT, @columns.size)
          @columns.each(&.write_thrift(w))
          w.write_i64_field(2_i16, @total_byte_size)
          w.write_i64_field(3_i16, @num_rows)
          w.write_struct_end
        end

        def self.read_thrift(r : ThriftCompact::Reader) : RowGroupMeta
          cols = [] of ColumnChunkMeta
          tbs = 0_i64
          nr = 0_i64

          r.read_struct do |fid, wt|
            case fid
            when 1
              _, sz = r.read_list_header
              sz.times { cols << ColumnChunkMeta.read_thrift(r) }
            when 2 then tbs = r.read_i64
            when 3 then nr = r.read_i64
            else        r.skip(wt)
            end
          end

          new(cols, tbs, nr)
        end
      end

      struct FileMetaData
        property version : Int32
        property schema_elements : Array(SchemaElement)
        property num_rows : Int64
        property row_groups : Array(RowGroupMeta)
        property created_by : String

        def initialize(
          @schema_elements : Array(SchemaElement),
          @num_rows : Int64,
          @row_groups : Array(RowGroupMeta),
          @version : Int32 = 1,
          @created_by : String = "querious #{Querious::VERSION}",
        )
        end

        def to_querious_schema : Columnar::Schema
          # Element 0 is the root message group; elements 1..N are leaf columns
          fields = @schema_elements[1..].map(&.to_querious_field)
          Columnar::Schema.new(fields)
        end

        def write_thrift(w : ThriftCompact::Writer) : Nil
          w.write_struct_begin
          w.write_i32_field(1_i16, @version)
          w.write_list_field_begin(2_i16, ThriftCompact::STRUCT, @schema_elements.size)
          @schema_elements.each(&.write_thrift(w))
          w.write_i64_field(3_i16, @num_rows)
          w.write_list_field_begin(4_i16, ThriftCompact::STRUCT, @row_groups.size)
          @row_groups.each(&.write_thrift(w))
          w.write_string_field(6_i16, @created_by)
          leaf_count = Math.max(@schema_elements.size - 1, 0)
          if leaf_count > 0
            # FileMetaData.column_orders (field 7): list<ColumnOrder> with TYPE_ORDER (field 1)
            # Required by Parquet spec so compliant readers honor Statistics.min_value/max_value.
            w.write_list_field_begin(7_i16, ThriftCompact::STRUCT, leaf_count)
            leaf_count.times do
              w.write_struct_begin
              w.write_struct_field_begin(1_i16)
              w.write_struct_end
              w.write_struct_end
            end
          end
          w.write_struct_end
        end

        def self.read_thrift(r : ThriftCompact::Reader) : FileMetaData
          ver = 1
          elems = [] of SchemaElement
          nr = 0_i64
          rgs = [] of RowGroupMeta
          created = ""

          r.read_struct do |fid, wt|
            case fid
            when 1 then ver = r.read_i32
            when 2
              _, sz = r.read_list_header
              sz.times { elems << SchemaElement.read_thrift(r) }
            when 3 then nr = r.read_i64
            when 4
              _, sz = r.read_list_header
              sz.times { rgs << RowGroupMeta.read_thrift(r) }
            when 6 then created = r.read_string
            else        r.skip(wt)
            end
          end

          new(elems, nr, rgs, ver, created)
        end
      end

      struct PageHeader
        property page_type : PageType
        property uncompressed_page_size : Int32
        property compressed_page_size : Int32
        property num_values : Int32
        property encoding : Encoding
        property def_level_encoding : Encoding
        property rep_level_encoding : Encoding
        # DataPageHeaderV2 fields
        property num_nulls : Int32
        property num_rows : Int32
        property definition_levels_byte_length : Int32
        property repetition_levels_byte_length : Int32
        property? is_compressed : Bool

        def initialize(
          @uncompressed_page_size : Int32,
          @compressed_page_size : Int32,
          @num_values : Int32,
          @page_type : PageType = PageType::DataPage,
          @encoding : Encoding = Encoding::Plain,
          @def_level_encoding : Encoding = Encoding::Rle,
          @rep_level_encoding : Encoding = Encoding::Rle,
          @num_nulls : Int32 = 0,
          @num_rows : Int32 = 0,
          @definition_levels_byte_length : Int32 = 0,
          @repetition_levels_byte_length : Int32 = 0,
          @is_compressed : Bool = true,
        )
        end

        def write_thrift(w : ThriftCompact::Writer) : Nil
          w.write_struct_begin
          w.write_i32_field(1_i16, @page_type.value)
          w.write_i32_field(2_i16, @uncompressed_page_size)
          w.write_i32_field(3_i16, @compressed_page_size)
          case @page_type
          when .dictionary_page?
            # DictionaryPageHeader (field 7)
            w.write_struct_field_begin(7_i16)
            w.write_i32_field(1_i16, @num_values)
            w.write_i32_field(2_i16, @encoding.value)
            w.write_struct_end
          when .data_page_v2?
            # DataPageHeaderV2 (field 8)
            w.write_struct_field_begin(8_i16)
            w.write_i32_field(1_i16, @num_values)
            w.write_i32_field(2_i16, @num_nulls)
            w.write_i32_field(3_i16, @num_rows == 0 ? @num_values : @num_rows)
            w.write_i32_field(4_i16, @encoding.value)
            w.write_i32_field(5_i16, @definition_levels_byte_length)
            w.write_i32_field(6_i16, @repetition_levels_byte_length)
            w.write_bool_field(7_i16, @is_compressed)
            w.write_struct_end
          else
            # DataPageHeader (field 5)
            w.write_struct_field_begin(5_i16)
            w.write_i32_field(1_i16, @num_values)
            w.write_i32_field(2_i16, @encoding.value)
            w.write_i32_field(3_i16, @def_level_encoding.value)
            w.write_i32_field(4_i16, @rep_level_encoding.value)
            w.write_struct_end
          end
          w.write_struct_end
        end

        def self.read_thrift(r : ThriftCompact::Reader) : PageHeader
          pt = PageType::DataPage
          uncomp = 0
          comp = 0
          nv = 0
          enc = Encoding::Plain
          dl = Encoding::Rle
          rl = Encoding::Rle
          nn = 0
          nr = 0
          def_len = 0
          rep_len = 0
          is_comp = true

          r.read_struct do |fid, wt|
            case fid
            when 1 then pt = PageType.from_value(r.read_i32)
            when 2 then uncomp = r.read_i32
            when 3 then comp = r.read_i32
            when 5 # DataPageHeader
              r.read_struct do |dfid, dwt|
                case dfid
                when 1 then nv = r.read_i32
                when 2 then enc = Encoding.from_value?(r.read_i32) || Encoding::Plain
                when 3 then dl = Encoding.from_value?(r.read_i32) || Encoding::Rle
                when 4 then rl = Encoding.from_value?(r.read_i32) || Encoding::Rle
                else        r.skip(dwt)
                end
              end
            when 7 # DictionaryPageHeader
              r.read_struct do |dfid, dwt|
                case dfid
                when 1 then nv = r.read_i32
                when 2 then enc = Encoding.from_value?(r.read_i32) || Encoding::Plain
                else        r.skip(dwt)
                end
              end
            when 8 # DataPageHeaderV2
              r.read_struct do |dfid, dwt|
                case dfid
                when 1 then nv = r.read_i32
                when 2 then nn = r.read_i32
                when 3 then nr = r.read_i32
                when 4 then enc = Encoding.from_value?(r.read_i32) || Encoding::Plain
                when 5 then def_len = r.read_i32
                when 6 then rep_len = r.read_i32
                when 7 then is_comp = (dwt == ThriftCompact::BOOLEAN_TRUE)
                else        r.skip(dwt)
                end
              end
            else
              r.skip(wt)
            end
          end

          new(uncomp, comp, nv, pt, enc, dl, rl, nn, nr, def_len, rep_len, is_comp)
        end
      end
    end
  end
end
